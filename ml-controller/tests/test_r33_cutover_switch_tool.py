"""tools/r33_cutover_switch.py over in-memory KV and D1: order, rechecks, readback, rollback. No network."""
from argparse import Namespace
from copy import deepcopy
import json
import subprocess
from pathlib import Path
import sys
import types

import pytest

ROOT = Path(__file__).resolve().parents[2]
for entry in (str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import r33_cutover_switch as tool  # noqa: E402
from services import r33_switch  # noqa: E402
from test_r33_switch import _inputs  # noqa: E402

_REAL_VALIDATE_PACKET = r33_switch.validate_packet


class Learning:
    def __init__(self, pointer):
        self.rows, self.pointer = {}, dict(pointer)

    def query(self, sql, params):
        if 'active8_ensemble_pointer_v1' in sql:
            return [dict(self.pointer)]
        row = self.rows.get(params[0])
        return [dict(row)] if row else []

    def execute(self, sql, params):
        if sql.startswith('INSERT'):
            columns = sql[sql.index('(') + 1:sql.index(')')].split(',')[:-2]
            self.rows.setdefault(params[0], {**dict(zip(columns, params)), 'state': 'candidate'})
        elif sql.startswith('DELETE') and self.rows.get(params[0], {}).get('state') == 'candidate':
            del self.rows[params[0]]


def _valid_v4_gate(*, round_trip_cost=0.005, policy=None, status='admitted'):
    """Build a real v4 adj_close extreme_vol_admission gate via fit_admission (zero hand-rolled mocks)."""
    from services import l4_extreme_vol_admission as gate
    from test_l4_extreme_vol_admission import COHORT, RECEIPT, _table
    if status == 'admitted':
        table, ehat, vol = _table(days=40, high_excess=0.03, high_ehat=0.02)
    elif status == 'insufficient_evidence':
        table, ehat, vol = _table(days=10, high_excess=0.03, high_ehat=0.02)
    elif status == 'no_floor_lower_bound_positive':
        table, ehat, vol = _table(days=40, high_excess=-0.01, high_ehat=0.02)
    else:
        raise ValueError(status)
    return gate.fit_admission(
        table=table, ehat=ehat, vol=vol,
        params=gate.params_from_policy(policy or {}),
        round_trip_cost=round_trip_cost, cohort=COHORT,
        price_receipt=RECEIPT, serving_estimator='r33-purged-cv-hinge-v1',
    )


def _attach_gate(serving_table, gate_payload):
    from services.r33_isotonic_calibration import checksum as cal_checksum
    out = deepcopy(serving_table)
    if gate_payload is None:
        out.pop('extreme_vol_admission', None)
    else:
        out['extreme_vol_admission'] = deepcopy(gate_payload)
    body = {k: v for k, v in out.items() if k != 'payload_checksum'}
    out['payload_checksum'] = cal_checksum(body)
    return out


@pytest.fixture
def world(monkeypatch, tmp_path):
    inputs = _inputs()
    inputs['serving_table'] = _attach_gate(inputs['serving_table'], _valid_v4_gate(round_trip_cost=0.005))
    inputs['serving_sanity'] = {**inputs['serving_sanity'],
                                'serving_table_checksum': inputs['serving_table']['payload_checksum']}
    packet = r33_switch.prepare(**inputs)
    packet.update(controller_source_sha='s', serving_table_stored=False)
    r33_switch.seal(packet)
    (tmp_path / 'packet.json').write_text(json.dumps(packet))
    kv = {w['key']: deepcopy(w['before']) for w in packet['writes'].values()}
    learning = Learning(inputs['pointer'])
    writes = []

    def kv_write(key, value):
        writes.append(key)
        if value is None:
            kv.pop(key, None)
        else:
            kv[key] = deepcopy(value)

    monkeypatch.setattr(tool, '_kv_read', lambda key: deepcopy(kv.get(key)))
    monkeypatch.setattr(tool, '_kv_write', kv_write)
    monkeypatch.setattr(tool, '_snapshot_config', lambda *a: 'snapshot-1')
    monkeypatch.setattr(tool, '_learning', lambda: learning)
    worker = {'sha': 's'}    # the live Worker's provenance sourceSha (deploy_units.live_sha)
    monkeypatch.setattr(tool, '_worker_live_sha', lambda: worker['sha'])
    blobs = {}

    class Blob:
        def __init__(self, name): self.name = name
        def upload_from_string(self, body, **kw): blobs.setdefault(self.name, body)
        def download_as_bytes(self): return blobs[self.name]
    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=Blob, name='b'))
    deployed = {'source_sha': 's'}
    head = {'sha': 's'}
    monkeypatch.setattr(tool, '_local_head', lambda: head['sha'])
    dirty = []
    monkeypatch.setattr(tool, '_checkout_changes', lambda: list(dirty))
    monkeypatch.setattr(tool, '_behavior', lambda: {'runtime_admission': packet['writes']['grant']['key']})
    monkeypatch.setitem(sys.modules, 'runtime_context', types.SimpleNamespace(load_environment=lambda: dict(deployed)))
    monkeypatch.setattr(r33_switch, 'validate_packet', _validate_at(r33_switch.validate_packet))
    from services import active8_paper_admission, worker_config_client
    granted = packet['approval']['configuration']['trading_config']
    live = {'config': inputs['merged_config']}

    def merged():
        # The Worker merges raw KV over its defaults: swing exit fields in raw KV show in the merged config.
        if kv['trading:config'] == packet['writes']['kv-config']['after']:
            return deepcopy(granted)
        config, raw_exit = deepcopy(live['config']), kv['trading:config'].get('exit') or {}
        swing = {k: raw_exit[k] for k in r33_switch.EXIT_FIELDS if k in raw_exit}
        if swing:
            config['exit'] = {**config.get('exit', {}), **swing}
        return config
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', merged)
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval',
                        lambda admission, **kw: deepcopy(kv[packet['writes']['grant']['key']]
                                                         if admission == kv.get(active8_paper_admission.KEY) else None))

    def promote(packet, *, confirm):
        if confirm:
            learning.pointer.update({k: packet['ensemble_row'][k] for k in r33_switch.IDENTITY_KEYS})
        return {'status': 'ok'} if confirm else {'status': 'dry_run', 'can_promote': True}
    monkeypatch.setattr(tool, '_promote', promote)
    # Policy JSON fixture (single threshold owner per Wei 12/21 Q3 & 12/22 AQ).
    policy_path = tmp_path / 'r33_auto_promotion_policy.json'
    policy_path.write_text(json.dumps({
        'schema_version': 'r33-auto-promotion-policy-v1',
        'scope': 'paper',
        'thresholds': {
            'l3_monthly_nonregression': {
                'hac_level': 0.90,
                'min_upper_bound': 0.0,
                'min_paired_days': 20,
                'recipe_bh_q': 0.10,
                'recipe_net_excess_insufficient': 'undetermined',
            }
        },
    }))
    # The fixture's kv-config `before` is pre-R33 (no swing exit fields), so its rollback names them.
    run = lambda command, step, execute=False, swing=(None, None), policy=policy_path: tool.activate(
        Namespace(out=tmp_path, step=step, execute=execute, swing_hard_stop_pct=swing[0],
                  swing_max_hold_sessions=swing[1], policy=policy), undo=command == 'rollback')
    restored = deepcopy(packet['writes']['kv-config']['before'])
    restored['exit'] = {**restored.get('exit', {}), **ORL}
    return types.SimpleNamespace(packet=packet, kv=kv, learning=learning, writes=writes, run=run, live=live,
                                 restored=restored, policy_path=policy_path,
                                 out=tmp_path, blobs=blobs, deployed=deployed, head=head, dirty=dirty, worker=worker)


# The pre-R33 ORL swing exit (stop -8%, 20 sessions), named explicitly on a pre-R33 kv-config rollback.
ORL = {'swingHardStopPct': -.08, 'swingMaxHoldSessions': 20}
ORL_ARGS = (-.08, 20)


def _validate_at(validate):
    from test_r33_switch import NOW
    return lambda packet, now, rollback=False, nonregression_thresholds=None: validate(
        packet, now=NOW, rollback=rollback, nonregression_thresholds=nonregression_thresholds)


def test_steps_run_one_at_a_time_and_only_in_order(world):
    with pytest.raises(SystemExit, match='not the next step'):
        world.run('activate', 'admission', execute=True)
    world.run('activate', 'kv-config')
    assert world.writes == [] and (world.out / 'activate-kv-config-dry-run.json').exists()
    for step in r33_switch.STEPS:
        world.run('activate', step, execute=True)
    assert world.writes == ['trading:config', 'ml:active8:paper_admission:v1', world.packet['writes']['grant']['key']]
    assert world.kv['trading:config'] == world.packet['writes']['kv-config']['after']
    assert world.learning.rows[world.packet['ensemble_row']['artifact_id']]['knowledge_cutoff_date'] == '2026-10-26'
    assert list(world.blobs) == ['r33/monthly_candidates/c1/crossfit_serving_table.json']
    receipt = json.loads((world.out / 'activate-promotion-01-receipt.json').read_text())
    assert receipt['status'] == 'written_readback_verified'


def test_kv_config_refuses_when_the_live_grant_or_config_moved(world):
    world.live['config'] = {**world.live['config'], 'fees': {'commission': 0, 'tax': 0}}
    with pytest.raises(RuntimeError, match='prior_config_not_live_config'):
        world.run('activate', 'kv-config', execute=True)
    assert world.writes == []


def test_a_foreign_value_between_steps_is_drift_and_nothing_is_written(world):
    world.run('activate', 'kv-config', execute=True)
    world.kv['ml:active8:paper_admission:v1'] = {'someone': 'else'}
    with pytest.raises(RuntimeError, match='admission=drift'):
        world.run('activate', 'admission', execute=True)
    assert world.writes == ['trading:config']


def test_rollback_undoes_the_last_done_step_and_never_republishes_a_pointer(world):
    for step in r33_switch.STEPS[:4]:
        world.run('activate', step, execute=True)
    with pytest.raises(SystemExit, match='not the last done step'):
        world.run('rollback', 'grant', execute=True)
    world.run('rollback', 'r33-row', execute=True)
    assert world.learning.rows == {}
    for step in ('grant', 'admission'):
        world.run('rollback', step, execute=True)
    world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    assert world.kv == {**{w['key']: w['before'] for w in world.packet['writes'].values()},
                        'trading:config': world.restored}
    # The restored config is not this packet's `before` any more: a new cutover needs a new prepare.
    with pytest.raises(RuntimeError, match='live_state_drift:kv-config=drift'):
        world.run('activate', 'kv-config', execute=True)


def test_promotion_rollback_is_never_republished_by_the_tool(world):
    for step in r33_switch.STEPS:
        world.run('activate', step, execute=True)
    with pytest.raises(SystemExit, match='promotion rollback'):
        world.run('rollback', 'promotion', execute=True)


def test_a_pre_r33_kv_config_rollback_writes_the_named_swing_exit_rules(world):
    # The pre-cutover config kept the swing stop and age in code; the Worker now requires them in KV.
    assert not {'swingHardStopPct', 'swingMaxHoldSessions'} & set(world.packet['writes']['kv-config']['before']['exit'])
    world.run('activate', 'kv-config', execute=True)
    for swing, error in (((None, None), 'rollback_exit_rules_required'), ((0.0, 20), 'rollback_exit_rules_invalid'),
                         ((-.08, 0), 'rollback_exit_rules_invalid')):
        with pytest.raises(RuntimeError, match=error):
            world.run('rollback', 'kv-config', execute=True, swing=swing)
    with pytest.raises(SystemExit, match='both --swing-hard-stop-pct and --swing-max-hold-sessions'):
        world.run('rollback', 'kv-config', execute=True, swing=(-.08, None))
    assert world.writes == ['trading:config']
    world.run('rollback', 'kv-config', swing=ORL_ARGS)
    plan = json.loads((world.out / 'rollback-kv-config-dry-run.json').read_text())
    assert plan['write']['restored_exit_rules'] == ORL
    assert world.writes == ['trading:config']
    world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    restored = world.kv['trading:config']
    before = world.packet['writes']['kv-config']['before']
    # Only the two swing fields are added; every other byte is the recorded `before`.
    assert restored['exit'] == {**before['exit'], 'swingHardStopPct': -.08, 'swingMaxHoldSessions': 20}
    assert {k: v for k, v in restored.items() if k != 'exit'} == {k: v for k, v in before.items() if k != 'exit'}
    receipt = json.loads((world.out / 'rollback-kv-config-01-receipt.json').read_text())
    assert receipt['status'] == 'written_readback_verified' and receipt['write']['restored_exit_rules'] == ORL
    assert 'Paper serving fails closed' in receipt['followup']


def test_rollback_value_restores_a_recorded_before_exactly(world):
    packet = deepcopy(world.packet)
    # A packet prepared on an R33 config already records the swing fields: restored verbatim, inputs refused.
    packet['writes']['kv-config']['before']['exit'].update(swingHardStopPct=-.1, swingMaxHoldSessions=10)
    assert r33_switch.rollback_value(packet, 'kv-config') is packet['writes']['kv-config']['before']
    with pytest.raises(RuntimeError, match='rollback_exit_rules_already_recorded'):
        r33_switch.rollback_value(packet, 'kv-config', ORL)
    del packet['writes']['kv-config']['before']['exit']['swingMaxHoldSessions']
    with pytest.raises(RuntimeError, match='rollback_before_exit_rules_partial'):
        r33_switch.rollback_value(packet, 'kv-config', ORL)
    assert r33_switch.rollback_value(packet, 'grant') is packet['writes']['grant']['before']
    with pytest.raises(RuntimeError, match='rollback_exit_rules_only_for_kv_config'):
        r33_switch.rollback_value(packet, 'grant', ORL)
    assert r33_switch.rollback_merged_config({'exit': {'hardStopPct': -.1}}, ORL) == {'exit': {'hardStopPct': -.1, **ORL}}


def test_a_tampered_packet_is_refused(world):
    packet = json.loads((world.out / 'packet.json').read_text())
    packet['writes']['kv-config']['after']['exit']['swingHardStopPct'] = -.5
    (world.out / 'packet.json').write_text(json.dumps(packet))
    with pytest.raises(RuntimeError, match='packet_checksum_mismatch'):
        world.run('activate', 'kv-config', execute=True)


def test_readbacks_must_show_the_granted_config_and_the_cutover_grant(world, monkeypatch):
    from services import active8_paper_admission, worker_config_client
    stale, original = world.live['config'], worker_config_client.load_active_trading_config
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda: deepcopy(stale))
    # check_prior passes on the live config; the post-write merged readback still shows the old one.
    with pytest.raises(RuntimeError, match='worker_merged_config_not_the_granted_config'):
        world.run('activate', 'kv-config', execute=True)
    world.kv['trading:config'] = deepcopy(world.packet['writes']['kv-config']['before'])
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', original)
    world.run('activate', 'kv-config', execute=True)
    world.run('activate', 'admission', execute=True)
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda admission, **kw: {'other': True})
    with pytest.raises(RuntimeError, match='active_grant_not_the_cutover_grant'):
        world.run('activate', 'grant', execute=True)


def test_a_resealed_edit_is_still_refused_by_the_validators(world):
    packet = json.loads((world.out / 'packet.json').read_text())
    packet['writes']['kv-config']['after']['exit']['swingHardStopPct'] = 5
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))
    with pytest.raises(RuntimeError, match='raw_config_not_the_granted_change'):
        world.run('activate', 'kv-config', execute=True)
    assert world.writes == []


def test_a_new_controller_release_after_prepare_is_refused(world):
    world.deployed['source_sha'] = world.head['sha'] = 'other'
    with pytest.raises(SystemExit, match='deployed controller source changed'):
        world.run('activate', 'kv-config')


def test_a_checkout_that_is_not_the_deployed_source_is_refused(world):
    world.head['sha'] = 'pulled'
    with pytest.raises(SystemExit, match='is not the deployed controller source'):
        world.run('activate', 'kv-config')
    assert world.writes == []


def test_a_grant_key_that_is_not_the_deployed_runtime_key_is_refused(world, monkeypatch):
    monkeypatch.setattr(tool, '_behavior', lambda: {'runtime_admission': 'ml:active8:paper_runtime_approval:v1:other'})
    with pytest.raises(SystemExit, match='runtime_admission'):
        world.run('activate', 'kv-config')
    assert world.writes == []


def test_rollback_stays_available_after_a_new_controller_release(world):
    world.run('activate', 'kv-config', execute=True)
    world.deployed['source_sha'] = world.head['sha'] = 'later'
    with pytest.raises(SystemExit, match='deployed controller source changed'):
        world.run('activate', 'admission', execute=True)
    world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    assert world.kv['trading:config'] == world.restored


def test_a_step_whose_readback_failed_is_rechecked_before_the_next_step(world, monkeypatch):
    from services import active8_paper_admission, worker_config_client
    stale, original = world.live['config'], worker_config_client.load_active_trading_config
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda: deepcopy(stale))
    with pytest.raises(RuntimeError, match='worker_merged_config_not_the_granted_config'):
        world.run('activate', 'kv-config', execute=True)
    # KV holds the new value, so kv-config reads as done; the next step still refuses.
    with pytest.raises(RuntimeError, match='worker_merged_config_not_the_granted_config'):
        world.run('activate', 'admission', execute=True)
    assert world.writes == ['trading:config']
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', original)
    world.run('activate', 'admission', execute=True)
    verify = active8_paper_admission.verify_active_approval
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda admission, **kw: {'other': True})
    with pytest.raises(RuntimeError, match='active_grant_not_the_cutover_grant'):
        world.run('activate', 'grant', execute=True)
    with pytest.raises(RuntimeError, match='active_grant_not_the_cutover_grant'):
        world.run('activate', 'r33-row', execute=True)
    assert world.learning.rows == {}
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', verify)
    world.run('activate', 'r33-row', execute=True)


@pytest.mark.parametrize('race_at', [2, 3])   # 2: before the snapshot, 3: after it, right before the PUT
def test_every_write_rechecks_the_live_value_right_before_it(world, monkeypatch, race_at):
    reads = {'n': 0}
    real = tool._kv_read

    def racing(key):
        value = real(key)
        if key == 'trading:config':
            reads['n'] += 1
            if reads['n'] >= race_at:    # someone else wrote between the step check and the write
                return {'raced': True}
        return value
    monkeypatch.setattr(tool, '_kv_read', racing)
    with pytest.raises(RuntimeError, match='live_value_changed_before_write'):
        world.run('activate', 'kv-config', execute=True)
    assert world.writes == []


def test_rollback_rechecks_and_reads_back(world, monkeypatch):
    from services import worker_config_client
    world.run('activate', 'kv-config', execute=True)
    world.kv['trading:config'] = {'someone': 'else'}
    with pytest.raises(RuntimeError, match='drift'):
        world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    world.kv['trading:config'] = deepcopy(world.packet['writes']['kv-config']['after'])
    granted = world.packet['approval']['configuration']['trading_config']
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda: deepcopy(granted))
    with pytest.raises(RuntimeError, match='worker_merged_config_not_the_prior_config'):
        world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)


def test_r33_row_needs_the_stored_table_and_the_row_readback(world, monkeypatch):
    for step in r33_switch.STEPS[:3]:
        world.run('activate', step, execute=True)
    path = world.packet['approval']['approved_r33_cutover']['calibration']['serving_table_path']
    world.blobs[path] = b'{"other":1}'
    with pytest.raises(RuntimeError, match='stored_serving_table_differs'):
        world.run('activate', 'r33-row', execute=True)
    assert world.learning.rows == {}
    del world.blobs[path]
    monkeypatch.setattr(world.learning, 'execute', lambda sql, params: None)
    with pytest.raises(RuntimeError, match='r33_row_readback_mismatch'):
        world.run('activate', 'r33-row', execute=True)


def test_a_packet_whose_writes_differ_from_its_validated_values_is_refused(world):
    packet = json.loads((world.out / 'packet.json').read_text())
    packet['writes']['grant']['after'] = {**packet['writes']['grant']['after'], 'source_reference': 'edited'}
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))
    with pytest.raises(RuntimeError, match='packet_writes_not_the_validated_values'):
        world.run('activate', 'kv-config')


def test_promotion_needs_the_cutover_grant_active(world, monkeypatch):
    for step in r33_switch.STEPS[:4]:
        world.run('activate', step, execute=True)
    from services import active8_paper_admission
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda admission, **kw: {'other': True})
    with pytest.raises(RuntimeError, match='active_grant_not_the_cutover_grant'):
        world.run('activate', 'promotion', execute=True)
    assert {k: world.learning.pointer[k] for k in r33_switch.IDENTITY_KEYS} == world.packet['baseline_pointer']


def test_prepare_needs_the_deployed_checkout(world, tmp_path):
    world.head['sha'] = 'pulled'
    with pytest.raises(SystemExit, match='is not the deployed controller source'):
        tool.prepare(Namespace(out=tmp_path / 'new'))
    assert not (tmp_path / 'new').exists()


def test_a_blocked_publisher_fails_the_promotion_dry_run(world, monkeypatch):
    for step in r33_switch.STEPS[:4]:
        world.run('activate', step, execute=True)
    world.run('activate', 'promotion')
    assert json.loads((world.out / 'activate-promotion-dry-run.json').read_text())['publisher_dry_run']['can_promote']
    monkeypatch.setattr(tool, '_promote', lambda packet, *, confirm: {
        'status': 'blocked', 'decision': 'active8_bundle_contract_invalid', 'can_promote': False})
    with pytest.raises(SystemExit, match='publisher_dry_run_not_promotable:active8_bundle_contract_invalid'):
        world.run('activate', 'promotion')
    saved = json.loads((world.out / 'activate-promotion-dry-run.json').read_text())
    assert saved['publisher_dry_run']['status'] == 'blocked'    # kept for inspection
    assert {k: world.learning.pointer[k] for k in r33_switch.IDENTITY_KEYS} == world.packet['baseline_pointer']


def _full_fit_metadata(model, known='2026-10-30', **fit):
    return {'model_name': model, 'deployment_fit': {
        'performed': True, 'label_known_date_max': known, 'knowledge_cutoff_date': known,
        'input_scope': {'label_known_at_max': known, 'point_in_time_vintage_certified': True,
                        'pit_certification_sha256': '9' * 64}, **fit}}


@pytest.fixture
def prepare_world(world, monkeypatch, tmp_path):
    """prepare's reads up to the serving table: the label attestation runs on full-fit metadata."""
    import hashlib
    from test_r33_switch import LIVE_SERVING_MODELS, _bundle, _nonregression, _nonregression_provenance
    from services import d1_domain_client
    bundle = _bundle()
    bundle_bytes = json.dumps(bundle).encode()
    bundle_sha = hashlib.sha256(bundle_bytes).hexdigest()
    nr_raw, nr_sha = _nonregression(cohort_id=bundle['cohort_id'], bundle_sha256=bundle_sha)
    nr_path = r33_switch.nonregression_path(bundle['cohort_id'])
    prov_raw = _nonregression_provenance(
        series_sha256=nr_sha, new_cohort_id=bundle['cohort_id'],
        prev_cohort_id='old', serving_models=LIVE_SERVING_MODELS,
    )
    prov_path = r33_switch.nonregression_provenance_path(bundle['cohort_id'])
    live_bundle = {
        'cohort_id': 'old',
        'calibration': {'model_order': list(LIVE_SERVING_MODELS)},
        'artifacts': {m: {} for m in LIVE_SERVING_MODELS},
    }
    blobs = {
        'bundle.json': bundle_bytes,
        bundle['oof_checks']['path']: b'{}',
        nr_path: nr_raw,
        prov_path: prov_raw,
        'r33/monthly_candidates/old/bundle.json': json.dumps(live_bundle).encode(),
    }
    for model, item in bundle['artifacts'].items():
        blobs[item['metadata_path']] = json.dumps(_full_fit_metadata(model)).encode()

    class Blob:
        def __init__(self, name): self.name = name
        def exists(self): return self.name in blobs
        def download_as_bytes(self): return blobs[self.name]
        def download_as_text(self): return blobs[self.name].decode()
    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=Blob, name='b'))
    monkeypatch.setattr(d1_domain_client, 'client_for_domain',
                        lambda domain: types.SimpleNamespace(query=lambda sql, params: [{'plan_id': 'p' * 64}]))
    monkeypatch.setattr(r33_switch, 'check_oof_checks_report', lambda raw, bundle: {})
    # These tests are about the bundle; the config-changes guard has its own tests below.
    (tmp_path / 'no-config-changes').mkdir()
    monkeypatch.setattr(tool, 'CONFIG_CHANGES_DIR', tmp_path / 'no-config-changes')
    args = Namespace(out=tmp_path / 'prepare', bundle_path='bundle.json', serving_table=tmp_path / 'no-table.json',
                     nonregression_sha256=nr_sha, policy=world.policy_path)
    return types.SimpleNamespace(bundle=bundle, bundle_sha=bundle_sha, blobs=blobs, args=args, world=world)


@pytest.mark.parametrize('trainer', ['2026-10-30', '2026-10-29'])    # equal to / below the scope ceiling
def test_prepare_attests_full_fit_labels_from_deployment_fit(prepare_world, trainer):
    item = prepare_world.bundle['artifacts']['TabM']
    prepare_world.blobs[item['metadata_path']] = json.dumps(
        _full_fit_metadata('TabM', label_known_date_max=trainer)).encode()
    # Past the attestation, prepare reaches the serving table (absent here).
    with pytest.raises(FileNotFoundError, match='no-table.json'):
        tool.prepare(prepare_world.args)


@pytest.mark.parametrize('fit,reason', [
    ({'performed': False}, 'full_fit_not_performed'),
    ({'label_known_date_max': '2026-10-31'}, 'full_fit_label_known_max_exceeds_scope'),
    ({'input_scope': {'label_known_at_max': '2026-11-03', 'point_in_time_vintage_certified': True,
                      'pit_certification_sha256': '9' * 64}}, 'full_fit_label_known_max_after_cutoff'),
    ({'label_known_date_max': None, 'input_scope': {'point_in_time_vintage_certified': True,
                                                    'pit_certification_sha256': '9' * 64}},
     'full_fit_label_known_max_missing'),
    ({'input_scope': {'label_known_at_max': '2026-10-30', 'point_in_time_vintage_certified': False}},
     'full_fit_scope_not_pit_certified'),
    ({'input_scope': {'label_known_at_max': '2026-10-30', 'point_in_time_vintage_certified': True,
                      'pit_certification_sha256': '8' * 64}}, 'full_fit_scope_pit_receipt_mismatch'),
])
def test_prepare_refuses_an_unattested_full_fit_artifact(prepare_world, fit, reason):
    item = prepare_world.bundle['artifacts']['TabM']
    prepare_world.blobs[item['metadata_path']] = json.dumps(_full_fit_metadata('TabM', **fit)).encode()
    with pytest.raises(RuntimeError, match='r33_artifact_label_attestation_invalid:.*"TabM": "' + reason):
        tool.prepare(prepare_world.args)


def test_prepare_refuses_metadata_of_another_model(prepare_world):
    items = prepare_world.bundle['artifacts']
    prepare_world.blobs[items['TabM']['metadata_path']] = json.dumps(_full_fit_metadata('GNN')).encode()
    with pytest.raises(RuntimeError, match='"TabM": "full_fit_metadata_model_mismatch"'):
        tool.prepare(prepare_world.args)


def test_prepare_refuses_labels_after_the_bundle_cutoff(prepare_world):
    for model, item in prepare_world.bundle['artifacts'].items():
        prepare_world.blobs[item['metadata_path']] = json.dumps(_full_fit_metadata(model, known='2026-11-03')).encode()
    with pytest.raises(RuntimeError, match='full_fit_label_known_max_after_cutoff'):
        tool.prepare(prepare_world.args)


def test_prepare_refuses_fold_only_metadata(prepare_world):
    # A fold artifact's split_metadata attestation is not a deployment-fit attestation.
    item = prepare_world.bundle['artifacts']['GNN']
    prepare_world.blobs[item['metadata_path']] = json.dumps(
        {'model_name': 'GNN', 'split_metadata': {'train_label_known_max': '2026-10-30'}}).encode()
    with pytest.raises(RuntimeError, match='"GNN": "full_fit_not_performed"'):
        tool.prepare(prepare_world.args)


def test_a_dirty_checkout_at_the_deployed_sha_is_refused(world, tmp_path):
    world.dirty.append('ml-controller/services/model_artifact_registry.py')
    with pytest.raises(SystemExit, match='r33_cutover_checkout_dirty:ml-controller/services/model_artifact_registry.py'):
        world.run('activate', 'kv-config')
    with pytest.raises(SystemExit, match='r33_cutover_checkout_dirty'):
        tool.prepare(Namespace(out=tmp_path / 'new'))
    assert world.writes == [] and not (tmp_path / 'new').exists()
    world.dirty.clear()
    world.run('activate', 'kv-config')


def test_a_dirty_checkout_blocks_rollback_too(world):
    # Rollback may run on a later release (no HEAD check) but never on modified local code.
    world.run('activate', 'kv-config', execute=True)
    world.dirty.append('ml-controller/services/r33_switch.py')
    with pytest.raises(SystemExit, match='r33_cutover_checkout_dirty'):
        world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    assert world.kv['trading:config'] == world.packet['writes']['kv-config']['after']
    world.dirty.clear()
    world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    assert world.kv['trading:config'] == world.restored


def test_the_dirty_check_runs_before_the_environment_is_loaded(world, monkeypatch, tmp_path):
    def secrets():
        raise AssertionError('load_environment ran on a dirty checkout')
    monkeypatch.setitem(sys.modules, 'runtime_context', types.SimpleNamespace(load_environment=secrets))
    world.dirty.append('tools/release/runtime_context.py')
    for run in (lambda: tool.prepare(Namespace(out=tmp_path / 'new')), lambda: world.run('activate', 'kv-config'),
                lambda: world.run('rollback', 'kv-config')):
        with pytest.raises(SystemExit, match='r33_cutover_checkout_dirty'):
            run()


@pytest.fixture
def checkout(tmp_path):
    """A real git checkout laid out like the deployed clone (code dirs, audits/, ignored files)."""
    import subprocess
    repo = tmp_path / 'clone'

    def git(*args):
        subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True)
    for path, body in {'ml-controller/services/a.py': 'A = 1\n', 'tools/t.py': 'T = 1\n',
                       'audits/kept.json': '{}\n', '.gitignore': '__pycache__/\n.venv/\n*.pyc\n'}.items():
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text(body)
    subprocess.run(['git', 'init', '-q', str(repo)], check=True)
    git('add', '-A')
    git('-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-qm', 'base')
    return types.SimpleNamespace(repo=repo, git=git, changes=lambda: tool._checkout_changes(repo))


def test_checkout_changes_clean_tree_and_runbook_outputs_pass(checkout):
    assert checkout.changes() == []
    # The runbook's audits/ inputs and cutover --out directory, plus ignored runtime files.
    for path in ('audits/slicea-release/crossfit_serving_table.json', 'audits/slicea-cutover-x/packet.json',
                 'audits/slicea-cutover-x/notes.py', 'ml-controller/services/__pycache__/a.cpython-312.pyc',
                 'ml-controller/.venv/lib/site.py', 'ml-controller/services/scratch.txt'):
        (checkout.repo / path).parent.mkdir(parents=True, exist_ok=True)
        (checkout.repo / path).write_text('x')
    (checkout.repo / 'tools/.venv').symlink_to(checkout.repo / 'ml-controller/.venv')    # a linked venv
    assert checkout.changes() == []


def test_checkout_changes_ignore_the_callers_git_environment(checkout, monkeypatch, tmp_path):
    (checkout.repo / 'tools/t.py').write_text('T = 2\n')
    other = tmp_path / 'other'
    subprocess.run(['git', 'init', '-q', str(other)], check=True)
    monkeypatch.setenv('GIT_DIR', str(other / '.git'))
    monkeypatch.setenv('GIT_INDEX_FILE', str(other / '.git' / 'index'))
    assert checkout.changes() == ['tools/t.py']


@pytest.mark.parametrize('change,expected', [
    (lambda c: (c.repo / 'ml-controller/services/a.py').write_text('A = 2\n'), 'ml-controller/services/a.py'),
    (lambda c: ((c.repo / 'tools/t.py').write_text('T = 2\n'), c.git('add', 'tools/t.py')), 'tools/t.py'),
    (lambda c: (c.repo / 'ml-controller/services/a.py').unlink(), 'ml-controller/services/a.py'),
    (lambda c: ((c.repo / 'ml-controller/services/a.py').write_text('A = 3\n'),
                c.git('update-index', '--assume-unchanged', 'ml-controller/services/a.py')), 'ml-controller/services/a.py'),
    (lambda c: ((c.repo / 'tools/t.py').write_text('T = 3\n'),
                c.git('update-index', '--skip-worktree', 'tools/t.py')), 'tools/t.py'),
    (lambda c: (c.repo / 'ml-controller/services/json.py').write_text('x'), 'ml-controller/services/json.py'),
    (lambda c: (c.repo / 'tools/release_shadow.py').write_text('x'), 'tools/release_shadow.py'),
    # ignored by .gitignore but still importable (sys.path puts code dirs before the stdlib)
    (lambda c: (c.repo / 'ml-controller/ssl.pyc').write_bytes(b'x'), 'ml-controller/ssl.pyc'),
    (lambda c: (c.repo / 'tools/fast.cpython-312-darwin.so').write_bytes(b'x'), 'tools/fast.cpython-312-darwin.so'),
    # git lists these as one entry each and never expands them, yet each can shadow a package
    (lambda c: ((c.repo / 'ml-controller/json').mkdir(), (c.repo / 'ml-controller/json/__init__.py').write_text('x'),
                subprocess.run(['git', 'init', '-q', str(c.repo / 'ml-controller/json')], check=True)), 'ml-controller/json/'),
    (lambda c: ((c.repo.parent / 'elsewhere').mkdir(), (c.repo.parent / 'elsewhere/__init__.py').write_text('x'),
                (c.repo / 'tools/numpy').symlink_to(c.repo.parent / 'elsewhere')), 'tools/numpy'),
    (lambda c: (c.repo / 'tools/\u00e9.py').write_text('x'), 'tools/\u00e9.py'),
    (lambda c: (c.git('mv', 'tools/t.py', 'tools/u.py')), 'tools/u.py'),
])
def test_checkout_changes_report_modified_staged_hidden_and_untracked_code(checkout, change, expected):
    change(checkout)
    assert expected in checkout.changes()


def _held_table_world(prepare_world, monkeypatch, estimator):
    from services import r33_crossfit_serving as serving
    held = {'inputs': {'estimator': estimator}, 'payload_checksum': 'h' * 64}
    prepare_world.args.serving_table.write_text(json.dumps(held))
    seen = []

    def rebuild(bundle, *, bucket, ops_query, round_trip_cost, estimator, admission_of):
        # Plan A: the table's own extreme-vol gate (its recorded parameters) is what gets rebuilt.
        assert admission_of == held
        seen.append(estimator)
        return held, {'passed': True}
    monkeypatch.setattr(serving, 'rebuild_and_check', rebuild)
    monkeypatch.setattr(tool._bucket().blob, 'exists', lambda self: self.name in prepare_world.blobs, raising=False)
    return held, seen


@pytest.mark.parametrize('estimator', ['r33-purged-cv-hinge-v1', 'r33-purged-crossfit-recalibrated-v1'])
def test_prepare_rebuilds_with_the_tables_own_estimator_and_never_overwrites_its_stored_table(
        prepare_world, monkeypatch, estimator):
    from services import r33_crossfit_serving as serving
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX
    _, seen = _held_table_world(prepare_world, monkeypatch, estimator)
    path = f"{BUNDLE_PREFIX}/{prepare_world.bundle['cohort_id']}/{serving.table_name(estimator)}"
    prepare_world.blobs[path] = serving.table_bytes({'inputs': {'estimator': estimator}, 'payload_checksum': 's' * 64})
    with pytest.raises(RuntimeError, match='stored_serving_table_differs'):
        tool.prepare(prepare_world.args)
    assert seen == [estimator]


@pytest.mark.parametrize('migrated', [True, False])
def test_a_new_estimator_in_a_stored_cohort_goes_to_the_recalibration_check(prepare_world, monkeypatch, tmp_path,
                                                                            migrated):
    # The legacy table stays at its own path; prepare hands the live object and Wei's approval to
    # r33_switch.prepare, which refuses a same-cohort swap without that approval. Before learning
    # 0072 the second row of the cohort cannot be inserted, so prepare stops before any write.
    from services import r33_crossfit_serving as serving
    from services import r33_switch
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX
    held, _ = _held_table_world(prepare_world, monkeypatch, serving.HINGE_ESTIMATOR)
    cohort = prepare_world.bundle['cohort_id']
    prepare_world.blobs[f"{BUNDLE_PREFIX}/{cohort}/{serving.TABLE_NAME}"] = b'{"legacy": true}'
    live = {'artifact_id': 'r33-roster:' + cohort + ':live', 'payload_checksum': 'l' * 64}

    probe = json.loads((ROOT / 'scripts/d1/overrides.json').read_text())['probes']['learning'][tool.MIGRATION_0072]

    class Learning:
        def query(self, sql, params):
            if sql == probe:
                return [{'ok': 1 if migrated else 0}]
            if 'active8_ensemble_artifacts_v1' in sql:
                return [{'payload_json': json.dumps(live), 'payload_checksum': live['payload_checksum']}]
            return [{'plan_id': 'p' * 64, 'artifact_id': live['artifact_id'], 'cohort_id': cohort}]
    monkeypatch.setattr(tool, '_learning', lambda: Learning())
    approval = tmp_path / 'recalibration.json'
    approval.write_text(json.dumps({'schema_version': r33_switch.RECALIBRATION_SCHEMA}))
    (tmp_path / 'evidence.json').write_text('{}')
    (tmp_path / 'wei.json').write_text('{}')
    for name, value in dict(recalibration_approval=approval, source_evidence=tmp_path / 'evidence.json',
                            wei_approval=tmp_path / 'wei.json', swing_hard_stop_pct=-0.1, swing_max_hold_sessions=10,
                            business_date='2026-11-24', effective_signal_date='2026-11-24',
                            source_reference='SYNTHETIC', nonregression_sha256=None).items():
        setattr(prepare_world.args, name, value)
    captured = {}

    def stop(**kwargs):
        captured.update(kwargs)
        raise RuntimeError('reached_r33_switch_prepare')
    monkeypatch.setattr(r33_switch, 'prepare', stop)
    if not migrated:
        with pytest.raises(RuntimeError, match='recalibration_needs_learning_migration_0072'):
            tool.prepare(prepare_world.args)
        assert captured == {}
        return
    with pytest.raises(RuntimeError, match='reached_r33_switch_prepare'):
        tool.prepare(prepare_world.args)
    assert captured['serving_table'] == held and captured['live_ensemble'] == live
    assert captured['recalibration_approval'] == {'schema_version': r33_switch.RECALIBRATION_SCHEMA}


# --- CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS follow-ups ---

@pytest.mark.parametrize('live,unchanged', [('old', False), ('', True), ('', False)])
def test_kv_config_writes_nothing_unless_the_worker_serves_the_deployed_source(world, monkeypatch, live, unchanged):
    world.worker['sha'] = live
    monkeypatch.setattr(tool, '_worker_unit_unchanged', lambda old, new: unchanged)
    before = deepcopy(world.kv)
    with pytest.raises(RuntimeError, match='worker_not_the_deployed_source:' + (live or 'unreadable')):
        world.run('activate', 'kv-config', execute=True)
    assert world.writes == [] and world.kv == before


def test_an_older_worker_with_the_same_worker_unit_is_accepted(world, monkeypatch):
    world.worker['sha'] = 'older'
    seen = []
    monkeypatch.setattr(tool, '_worker_unit_unchanged', lambda old, new: seen.append((old, new)) or True)
    world.run('activate', 'kv-config', execute=True)
    assert seen == [('older', 's')] and world.writes == ['trading:config']
    receipt = json.loads(next(world.out.glob('activate-kv-config-*-receipt.json')).read_text())
    assert receipt['worker_source_sha'] == 'older'


def test_a_worker_sha_outside_this_history_is_not_the_same_worker_unit():
    assert tool._worker_unit_unchanged('0' * 40, 'HEAD') is False


def test_a_pending_config_changes_file_must_be_named_or_declined(monkeypatch, tmp_path):
    from test_r33_switch import _changes, _live_shaped_inputs
    merged = _live_shaped_inputs()['merged_config']
    args = _changes_dir(monkeypatch, tmp_path, pending=_changes())
    named = tmp_path / 'r33_cutover_config_changes_pending.json'
    with pytest.raises(SystemExit, match='config_changes_pending:r33_cutover_config_changes_pending.json'):
        tool._config_changes(args(), merged)
    assert tool._config_changes(args(no_config_changes=True), merged) is None
    assert tool._config_changes(args(config_changes=named), merged) == _changes()
    with pytest.raises(SystemExit, match='exclusive'):
        tool._config_changes(args(config_changes=named, no_config_changes=True), merged)
    # Once applied (the knobs gone, the guard live) the file no longer applies: nothing is pending.
    applied = r33_switch.apply_config_changes(merged, _changes())
    assert tool._config_changes(args(), applied) is None
    # A config with neither the knobs nor the guard is half applied: refused unless declined.
    with pytest.raises(SystemExit, match=r'config_changes_pending:r33_cutover_config_changes_pending.json\(partially_applied\)'):
        tool._config_changes(args(), _inputs()['merged_config'])


def test_prepare_passes_without_no_config_changes_when_tools_dir_has_no_changes_file(prepare_world, monkeypatch):
    from test_r33_switch import _live_shaped_inputs
    real_dir = tool.REPO / 'tools'
    assert list(real_dir.glob('r33_cutover_config_changes_*.json')) == []
    assert (real_dir / 'archive/r33_cutover_config_changes_20261207.json').is_file()
    monkeypatch.setattr(tool, 'CONFIG_CHANGES_DIR', real_dir)
    bare_args = Namespace(config_changes=None, no_config_changes=False)
    assert tool._config_changes(bare_args, _inputs()['merged_config']) is None
    assert tool._config_changes(bare_args, _live_shaped_inputs()['merged_config']) is None
    # prepare without --no-config-changes clears _config_changes and proceeds to serving_table.
    with pytest.raises(FileNotFoundError, match='no-table.json'):
        tool.prepare(prepare_world.args)


def _changes_dir(monkeypatch, tmp_path, **files):
    for name, value in files.items():
        (tmp_path / f'r33_cutover_config_changes_{name}.json').write_text(
            value if isinstance(value, str) else json.dumps(value))
    monkeypatch.setattr(tool, 'CONFIG_CHANGES_DIR', tmp_path)
    return lambda **kw: Namespace(**{'config_changes': None, 'no_config_changes': False, **kw})


def test_a_partially_applied_changes_file_is_pending_not_applied(monkeypatch, tmp_path):
    from test_r33_switch import _changes, _live_shaped_inputs
    args = _changes_dir(monkeypatch, tmp_path, a=_changes())
    merged = _live_shaped_inputs()['merged_config']
    del merged['alphaFramework']['riskOverlay']['liquidityLowVolume']    # one knob removed by hand
    assert r33_switch.config_changes_state(merged, _changes()) == 'partial'
    with pytest.raises(SystemExit, match=r'config_changes_pending:r33_cutover_config_changes_a.json\(partially_applied\)'):
        tool._config_changes(args(), merged)
    with pytest.raises(SystemExit, match='config_changes_not_pending:r33_cutover_config_changes_a.json:partial'):
        tool._config_changes(args(config_changes=tmp_path / 'r33_cutover_config_changes_a.json'), merged)
    assert tool._config_changes(args(no_config_changes=True), merged) is None    # an explicit decline
    # The guard alone live (knobs still stored) is partial too.
    merged = _live_shaped_inputs()['merged_config']
    merged['circuit']['lossGuard'] = _changes()['set'][r33_switch.LOSS_GUARD_PATH]
    with pytest.raises(SystemExit, match=r'\(partially_applied\)'):
        tool._config_changes(args(), merged)


@pytest.mark.parametrize('bad', [
    {'schema_version': 'r33-cutover-config-changes-v0'}, {'remove': ['trading:config.exit.swingHardStopPct']},
    {'set': {r33_switch.LOSS_GUARD_PATH: {'scale': 2}}}, 'not json'])
@pytest.mark.parametrize('flags', ['none', 'declined', 'named_other'])
def test_a_malformed_changes_file_fails_closed_naming_it(monkeypatch, tmp_path, bad, flags):
    from test_r33_switch import _changes, _live_shaped_inputs
    args = _changes_dir(monkeypatch, tmp_path, a=_changes(), b=bad if isinstance(bad, str) else {**_changes(), **bad})
    kw = {'none': {}, 'declined': {'no_config_changes': True},
          'named_other': {'config_changes': tmp_path / 'r33_cutover_config_changes_a.json'}}[flags]
    with pytest.raises(SystemExit, match='config_changes_invalid:r33_cutover_config_changes_b.json:'):
        tool._config_changes(args(**kw), _live_shaped_inputs()['merged_config'])


def test_a_named_file_does_not_wave_through_another_pending_file(monkeypatch, tmp_path):
    from test_r33_switch import _changes, _live_shaped_inputs
    merged = _live_shaped_inputs()['merged_config']
    other = {**_changes(), 'remove': [], 'set': {r33_switch.LOSS_GUARD_PATH: {
        **_changes()['set'][r33_switch.LOSS_GUARD_PATH], 'scale': 0.25}}}
    args = _changes_dir(monkeypatch, tmp_path, a=_changes(), b=other)
    named = tmp_path / 'r33_cutover_config_changes_a.json'
    with pytest.raises(SystemExit, match='config_changes_pending_not_named:r33_cutover_config_changes_b.json'):
        tool._config_changes(args(config_changes=named), merged)
    with pytest.raises(SystemExit, match='config_changes_pending:r33_cutover_config_changes_a.json,r33_cutover_config_changes_b.json'):
        tool._config_changes(args(), merged)
    # Once the other file is wholly live it no longer blocks the named one.
    (tmp_path / 'r33_cutover_config_changes_b.json').write_text(json.dumps({
        **_changes(), 'remove': ['trading:config.alphaFramework.riskOverlay.extremeVolSkipConfidenceMin'], 'set': {}}))
    del merged['alphaFramework']['riskOverlay']['extremeVolSkipConfidenceMin']
    with pytest.raises(SystemExit, match='config_changes_not_pending:r33_cutover_config_changes_a.json:partial'):
        tool._config_changes(args(config_changes=named), merged)
    merged = _live_shaped_inputs()['merged_config']
    (tmp_path / 'r33_cutover_config_changes_b.json').write_text(json.dumps({
        **_changes(), 'remove': [], 'set': {'trading:config.alphaFramework.riskOverlay.liquidityLowVolume':
                                            merged['alphaFramework']['riskOverlay']['liquidityLowVolume']}}))
    assert tool._config_changes(args(config_changes=named), merged) == _changes()


@pytest.mark.parametrize('live,unchanged,blocked', [('s', False, False), ('older', True, False),
                                                    ('old', False, True), ('', True, True)])
def test_the_kv_config_dry_run_shows_the_worker_check(world, monkeypatch, live, unchanged, blocked):
    world.worker['sha'] = live
    monkeypatch.setattr(tool, '_worker_unit_unchanged', lambda old, new: unchanged)
    if blocked:
        with pytest.raises(SystemExit, match='worker_check_blocks_kv_config:' + (live or 'unreadable')):
            world.run('activate', 'kv-config')
    else:
        world.run('activate', 'kv-config')
    plan = json.loads((world.out / 'activate-kv-config-dry-run.json').read_text())
    assert plan['worker_check'] == {'live_worker_sha': live or 'unreadable', 'controller_source_sha': 's',
                                    'serves_source': not blocked, 'kv_config_blocked': blocked}
    assert world.writes == []


@pytest.mark.parametrize('body', [None, {'provenance': {}}, {'provenance': {'sourceSha': 'main'}}])
def test_an_unreadable_worker_version_is_reported_in_cutover_terms(monkeypatch, capsys, body):
    import io
    import urllib.request

    def urlopen(request, timeout):
        if body is None:
            raise OSError('timed out')
        return io.BytesIO(json.dumps(body).encode())
    monkeypatch.setattr(urllib.request, 'urlopen', urlopen)
    assert tool._worker_live_sha() == ''
    err = capsys.readouterr().err
    assert 'deploying it' not in err and '::warning::' not in err
    assert err.startswith('worker live version unreadable (') and 'kv-config step is refused' in err
    check = tool._worker_check('s')
    assert check['live_worker_sha'] == 'unreadable' and check['kv_config_blocked'] is True
    with pytest.raises(RuntimeError, match='worker_not_the_deployed_source:unreadable'):
        tool._require_worker_serves('s')


def test_a_readable_worker_version_is_its_provenance_sha(monkeypatch, capsys):
    import io
    import urllib.request
    sha = 'a' * 40
    monkeypatch.setattr(urllib.request, 'urlopen',
                        lambda request, timeout: io.BytesIO(json.dumps({'provenance': {'sourceSha': sha}}).encode()))
    assert tool._worker_live_sha() == sha and capsys.readouterr().err == ''


def test_kv_readback_waits_out_a_stale_edge_cached_value():
    import r33_cutover_switch as tool
    replies, now, sleeps = iter([['old']] * 3 + [['new']]), [0.0], []
    def sleep(seconds):
        sleeps.append(seconds); now[0] += seconds
    assert tool._kv_readback_eventually('k', ['new'], read=lambda key: next(replies), clock=lambda: now[0], sleep=sleep)
    assert sleeps == [5, 5, 5]


def test_kv_readback_fails_once_the_window_passes():
    import r33_cutover_switch as tool
    now = [0.0]
    def sleep(seconds):
        now[0] += seconds
    assert not tool._kv_readback_eventually('k', ['new'], read=lambda key: ['old'], clock=lambda: now[0], sleep=sleep)
    assert now[0] == 90


# --- Card #641: tool-level nonregression guard (T10-T15) ---

def test_t10_prepare_refuses_when_nonregression_blob_is_missing(prepare_world):
    nr_path = r33_switch.nonregression_path(prepare_world.bundle['cohort_id'])
    del prepare_world.blobs[nr_path]
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_receipt_missing:' + nr_path):
        tool.prepare(prepare_world.args)
    assert not (prepare_world.args.out / 'packet.json').exists()
    assert prepare_world.world.writes == []


def test_t11_prepare_refuses_missing_nonregression_sha_before_rebuild_and_check(prepare_world, monkeypatch):
    from services import r33_crossfit_serving
    monkeypatch.setattr(r33_crossfit_serving, 'rebuild_and_check',
                        lambda *a, **kw: (_ for _ in ()).throw(AssertionError('rebuild_and_check should not run')))
    prepare_world.args.nonregression_sha256 = None
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_sha256_required'):
        tool.prepare(prepare_world.args)
    assert not (prepare_world.args.out / 'packet.json').exists()


def test_t12_prepare_blocks_and_saves_nonregression_json_before_rebuild(prepare_world, monkeypatch, capsys):
    from services import r33_crossfit_serving
    from test_r33_switch import _nonregression, _nonregression_provenance
    monkeypatch.setattr(r33_crossfit_serving, 'rebuild_and_check',
                        lambda *a, **kw: (_ for _ in ()).throw(AssertionError('rebuild_and_check should not run')))
    bad_raw, bad_sha = _nonregression(cohort_id='c1', bundle_sha256=prepare_world.bundle_sha,
                                      diffs={('composition', None, 'net_excess'): [-0.02] * 20})
    nr_path = r33_switch.nonregression_path('c1')
    prov_path = r33_switch.nonregression_provenance_path('c1')
    prepare_world.blobs[nr_path] = bad_raw
    prepare_world.blobs[prov_path] = _nonregression_provenance(series_sha256=bad_sha)
    prepare_world.args.nonregression_sha256 = bad_sha
    with pytest.raises(SystemExit, match='r33_switch:nonregression_would_block_cutover:composition:-:net_excess'):
        tool.prepare(prepare_world.args)
    saved = json.loads((prepare_world.args.out / 'nonregression.json').read_text())
    assert saved['would_block_cutover'] is True
    assert saved['blocking'] == ['composition:-:net_excess']
    assert not (prepare_world.args.out / 'packet.json').exists()
    assert prepare_world.world.writes == []
    stdout_summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert stdout_summary['would_block_cutover'] is True and stdout_summary['blocking'] == ['composition:-:net_excess']


def test_t13_prepare_with_valid_nonregression_writes_file_and_reaches_serving_table(prepare_world):
    # Bundle artifacts roster matches ensemble serving_table model_order set (design D7).
    assert set(sorted(prepare_world.bundle['artifacts'])) == set(_inputs()['serving_table']['model_order'])
    with pytest.raises(FileNotFoundError, match='no-table.json'):
        tool.prepare(prepare_world.args)
    saved = json.loads((prepare_world.args.out / 'nonregression.json').read_text())
    assert saved['would_block_cutover'] is False
    assert saved['path'] == 'r33/auto_promotion/c1/nonregression_series.json'


def test_t14_prepare_derives_receipt_path_from_bundle_cohort_not_pointer_cohort(prepare_world):
    from test_r33_switch import _nonregression
    # Place a valid-looking decoy at pointer cohort ('old'); remove real bundle cohort ('c1') blob.
    decoy_raw, decoy_sha = _nonregression(cohort_id='old', bundle_sha256=prepare_world.bundle_sha)
    prepare_world.blobs[r33_switch.nonregression_path('old')] = decoy_raw
    del prepare_world.blobs[r33_switch.nonregression_path('c1')]
    prepare_world.args.nonregression_sha256 = decoy_sha
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_receipt_missing:r33/auto_promotion/c1/nonregression_series.json'):
        tool.prepare(prepare_world.args)


def test_t15_rollback_dry_run_accepts_old_packet_without_nonregression(world):
    world.run('activate', 'kv-config', execute=True)
    # Rewrite packet.json as a pre-#641 packet (no 'nonregression' key) and reseal.
    packet = json.loads((world.out / 'packet.json').read_text())
    packet.pop('nonregression')
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))
    # Forward activate refuses it, while rollback dry-run succeeds.
    with pytest.raises(RuntimeError, match='r33_switch:packet_nonregression_invalid'):
        world.run('activate', 'admission')
    world.run('rollback', 'kv-config', swing=ORL_ARGS, policy=None)
    assert (world.out / 'rollback-kv-config-dry-run.json').exists()


# --- Card #413 S2 / S4 / S5: prepare, r33-row upload & end-to-end daily serving read ---


def _setup_full_prepare_world(world, monkeypatch, tmp_path, *, signal=0.01, fit_error=None,
                              calibration_cost=0.0037125):
    """Full in-memory tool.prepare world using synthetic pool_score_table (zero network)."""
    import hashlib
    from services import d1_domain_client, r33_calibration_job, r33_crossfit_serving as serving
    from services import r33_probability_table as prob
    from test_r33_rank_pool import _pool_table
    from test_r33_switch import LIVE_SERVING_MODELS, _bundle, _inputs as switch_inputs, _nonregression, _nonregression_provenance

    inp = switch_inputs()
    bundle = _bundle()
    bundle_path = inp['bundle_path']
    bundle_bytes = json.dumps(bundle).encode('utf-8')
    bundle_sha = hashlib.sha256(bundle_bytes).hexdigest()
    nr_raw, nr_sha = _nonregression(cohort_id=bundle['cohort_id'], bundle_sha256=bundle_sha)
    nr_path = r33_switch.nonregression_path(bundle['cohort_id'])
    prov_raw = _nonregression_provenance(
        series_sha256=nr_sha, new_cohort_id=bundle['cohort_id'],
        prev_cohort_id='old', serving_models=LIVE_SERVING_MODELS,
    )
    prov_path = r33_switch.nonregression_provenance_path(bundle['cohort_id'])
    live_bundle = {
        'cohort_id': 'old',
        'calibration': {'model_order': list(LIVE_SERVING_MODELS)},
        'artifacts': {m: {} for m in LIVE_SERVING_MODELS},
    }
    blobs = {
        bundle_path: bundle_bytes,
        bundle['oof_checks']['path']: b'{}',
        nr_path: nr_raw,
        prov_path: prov_raw,
        'r33/monthly_candidates/old/bundle.json': json.dumps(live_bundle).encode('utf-8'),
    }
    for model, item in bundle['artifacts'].items():
        blobs[item['metadata_path']] = json.dumps(_full_fit_metadata(model)).encode('utf-8')

    class Blob:
        def __init__(self, name):
            self.name = name

        def exists(self):
            return self.name in blobs

        def upload_from_string(self, body, **kw):
            from google.api_core.exceptions import PreconditionFailed
            if kw.get('if_generation_match') == 0 and self.name in blobs:
                raise PreconditionFailed('already exists')
            blobs[self.name] = body

        def download_as_bytes(self):
            return blobs[self.name]

        def download_as_text(self):
            return blobs[self.name].decode('utf-8')

    fake_bucket = types.SimpleNamespace(blob=Blob, name='b')
    monkeypatch.setattr(tool, '_bucket', lambda: fake_bucket)
    monkeypatch.setattr(tool, '_now', lambda: inp['approved_at'])
    monkeypatch.setattr(d1_domain_client, 'client_for_domain',
                        lambda domain: types.SimpleNamespace(query=lambda sql, params: [{'plan_id': inp['current_plan_id']}]))
    monkeypatch.setattr(d1_domain_client, 'client_proxy_for_domain',
                        lambda domain: types.SimpleNamespace(query=lambda sql, params: []))
    monkeypatch.setattr(r33_switch, 'check_oof_checks_report', lambda raw, b: inp['oof_checks_report'])
    (tmp_path / 'no-config-changes').mkdir(exist_ok=True)
    monkeypatch.setattr(tool, 'CONFIG_CHANGES_DIR', tmp_path / 'no-config-changes')

    from services.r33_isotonic_calibration import checksum as cal_checksum

    serving_table = deepcopy(inp['serving_table'])
    serving_table['inputs'] = {**serving_table['inputs'], 'min_block_weight': 1.0}
    serving_table = _attach_gate(serving_table, _valid_v4_gate(round_trip_cost=0.005))
    sanity = {**deepcopy(inp['serving_sanity']),
              'serving_table_checksum': serving_table['payload_checksum'],
              'top_block_mean_excess': 0.01}

    serving_file = tmp_path / 'serving_table.json'
    serving_file.write_bytes(serving.table_bytes(serving_table))
    evidence_file = tmp_path / 'evidence.json'
    evidence_file.write_text(json.dumps(inp['source_evidence']))
    wei_file = tmp_path / 'wei.json'
    wei_file.write_text(json.dumps(inp['wei_approval']))

    rebuild_costs = []

    def fake_rebuild(b, *, bucket, ops_query, round_trip_cost, estimator, admission_of):
        rebuild_costs.append(round_trip_cost)
        return serving_table, deepcopy(sanity)

    monkeypatch.setattr(serving, 'rebuild_and_check', fake_rebuild)

    if fit_error is not None:
        monkeypatch.setattr(serving, 'load_bundle_inputs',
                            lambda b, *, bucket, ops_query: (_ for _ in ()).throw(fit_error))
    else:
        source = {
            'payload_checksum': serving_table['inputs']['source_calibration_checksum'],
            'model_order': list(serving_table['model_order']),
            'variant': serving_table['variant'],
        }
        monkeypatch.setattr(serving, 'load_bundle_inputs', lambda b, *, bucket, ops_query: (source, 'oof', 'pool'))
        monkeypatch.setattr(r33_calibration_job, 'pool_score_table',
                            lambda oof, pool, *, models, variant: _pool_table(signal=signal))

    cost_calls = []

    if calibration_cost is not None:
        def fake_calibration_cost():
            cost_calls.append(calibration_cost)
            return calibration_cost

        monkeypatch.setattr(prob, 'current_round_trip_cost', fake_calibration_cost)
    else:
        from services import trading_config_loader

        loaded = types.SimpleNamespace(
            config={'fees': {'commission': 0.001425, 'tax': 0.003}},
            contract=types.SimpleNamespace(degraded=False, source='test'),
        )
        monkeypatch.setattr(trading_config_loader, 'load_merged_trading_config_with_contract', lambda: loaded)

    # Keep live merged_config fees distinct (0.005) from calibration_cost (0.0037125) to prove owner separation.
    out_dir = tmp_path / 'cutover_out'
    args = Namespace(
        out=out_dir,
        bundle_path=bundle_path,
        serving_table=serving_file,
        source_evidence=evidence_file,
        wei_approval=wei_file,
        source_reference=inp['source_reference'],
        business_date=inp['business_date'],
        effective_signal_date=inp['effective_signal_date'],
        swing_hard_stop_pct=inp['exit_rules']['swingHardStopPct'],
        swing_max_hold_sessions=inp['exit_rules']['swingMaxHoldSessions'],
        nonregression_sha256=nr_sha,
        policy=world.policy_path,
        recalibration_approval=None,
        config_changes=None,
        no_config_changes=False,
    )
    return types.SimpleNamespace(
        args=args, blobs=blobs, bucket=fake_bucket, serving_table=serving_table,
        rebuild_costs=rebuild_costs, cost_calls=cost_calls, out=out_dir,
    )


def test_s2_prepare_fits_probability_table_with_calibration_owner_cost_and_prints_summary(
        world, monkeypatch, tmp_path, capsys):
    from services import r33_ensemble, r33_probability_table as prob

    env = _setup_full_prepare_world(world, monkeypatch, tmp_path, signal=0.01, calibration_cost=0.0037125)
    tool.prepare(env.args)

    packet = json.loads((env.out / 'packet.json').read_text())
    pt = packet['probability_table']
    expected_path = prob.table_path_for(env.args.bundle_path, env.serving_table['payload_checksum'])

    assert pt['path'] == expected_path
    assert pt['serving_usable'] is True
    assert pt['skill'] is not None and pt['skill'] > 0
    # Calibration owner cost (0.0037125), NOT fees round_trip_cost (0.005).
    fees_cost = r33_ensemble.round_trip_cost(world.live['config']['fees'])
    assert fees_cost != 0.0037125
    assert env.rebuild_costs == [fees_cost]
    assert env.cost_calls == [0.0037125]
    assert pt['payload']['round_trip_cost'] == pytest.approx(0.0037125)
    assert pt['payload']['serving_table_checksum'] == env.serving_table['payload_checksum']

    lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    summary = lines[-1]['probability_table']
    assert summary == {
        'skill': pt['skill'],
        'serving_usable': True,
        'blocks': len(pt['payload']['blocks']),
        'path': expected_path,
    }


def test_s2_prepare_fit_failure_records_truncated_error_and_still_seals_packet(world, monkeypatch, tmp_path, capsys):
    long_error = RuntimeError('ops_d1_proxy_down:' + 'x' * 300)
    env = _setup_full_prepare_world(world, monkeypatch, tmp_path, fit_error=long_error)
    tool.prepare(env.args)

    packet = json.loads((env.out / 'packet.json').read_text())
    assert set(packet['probability_table']) == {'error'}
    assert packet['probability_table']['error'].startswith('ops_d1_proxy_down:')
    assert len(packet['probability_table']['error']) == 200
    from test_r33_switch import NOW, TEST_NR_THRESHOLDS
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)

    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])['probability_table']
    assert summary['serving_usable'] is False and summary['error'] == packet['probability_table']['error']


def test_s4_r33_row_uploads_probability_table_write_once_idempotent_and_reports_stdout(world, monkeypatch, capsys):
    from google.api_core.exceptions import PreconditionFailed
    from services import r33_probability_table as prob
    from test_r33_switch import _valid_prob_entry

    entry = _valid_prob_entry(world.packet, skill=0.05)
    packet = deepcopy(world.packet)
    packet['probability_table'] = entry
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))

    upload_calls = []

    class StrictBlob:
        def __init__(self, name):
            self.name = name

        def upload_from_string(self, body, **kw):
            upload_calls.append((self.name, kw.get('if_generation_match')))
            if kw.get('if_generation_match') == 0 and self.name in world.blobs:
                raise PreconditionFailed('exists')
            world.blobs[self.name] = body

        def download_as_bytes(self):
            return world.blobs[self.name]

    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=StrictBlob, name='stockvision-models'))

    for step in r33_switch.STEPS[:3]:
        world.run('activate', step, execute=True)
    capsys.readouterr()

    # First run uploads write-once and inserts D1 row; activate stdout exposes probability_table_path.
    world.run('activate', 'r33-row', execute=True)
    assert world.blobs[entry['path']] == prob.table_bytes(entry['payload'])
    assert world.learning.rows[packet['ensemble_row']['artifact_id']]['state'] == 'candidate'
    receipt1 = json.loads((world.out / 'activate-r33-row-01-receipt.json').read_text())
    assert receipt1['probability_table_path'] == entry['path']
    assert (entry['path'], 0) in upload_calls
    out1 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out1['probability_table_path'] == entry['path']

    # Rollback r33-row (removes D1 row, leaves write-once GCS blobs) and re-run -> PreconditionFailed is idempotent.
    world.run('rollback', 'r33-row', execute=True)
    assert world.learning.rows == {}
    capsys.readouterr()
    world.run('activate', 'r33-row', execute=True)
    assert world.learning.rows[packet['ensemble_row']['artifact_id']]['state'] == 'candidate'
    receipt2 = json.loads((world.out / 'activate-r33-row-02-receipt.json').read_text())
    assert receipt2['probability_table_path'] == entry['path']
    out2 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out2['probability_table_path'] == entry['path']


def test_s4_r33_row_continues_d1_insert_when_probability_table_differs_without_overwriting(world, monkeypatch, capsys):
    """F1: pre-existing different probability table at same path must NOT stall r33-row or overwrite GCS."""
    from google.api_core.exceptions import PreconditionFailed
    from test_r33_switch import _valid_prob_entry

    entry = _valid_prob_entry(world.packet, skill=0.05)
    packet = deepcopy(world.packet)
    packet['probability_table'] = entry
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))

    existing_other_cost = b'{"existing_other_cost":1}'
    world.blobs[entry['path']] = existing_other_cost

    class StrictBlob:
        def __init__(self, name):
            self.name = name

        def upload_from_string(self, body, **kw):
            assert kw.get('if_generation_match') == 0
            if self.name in world.blobs:
                raise PreconditionFailed('exists')
            world.blobs[self.name] = body

        def download_as_bytes(self):
            return world.blobs[self.name]

    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=StrictBlob, name='stockvision-models'))

    for step in r33_switch.STEPS[:3]:
        world.run('activate', step, execute=True)
    capsys.readouterr()

    world.run('activate', 'r33-row', execute=True)
    # D1 row IS inserted; original GCS object is NOT overwritten.
    assert world.learning.rows[packet['ensemble_row']['artifact_id']]['state'] == 'candidate'
    assert world.blobs[entry['path']] == existing_other_cost

    receipt = json.loads((world.out / 'activate-r33-row-01-receipt.json').read_text())
    assert receipt['probability_table'].startswith('failed:')
    assert 'stored_probability_table_differs' in receipt['probability_table']
    assert 'probability_table_path' not in receipt

    captured = capsys.readouterr()
    assert 'stored_probability_table_differs' in captured.err
    out = json.loads(captured.out.strip().splitlines()[-1])
    assert out['probability_table'] == receipt['probability_table']
    assert 'probability_table_path' not in out


def test_s4_r33_row_continues_d1_insert_on_gcs_upload_exception_and_redacts_bucket_and_url(world, monkeypatch, capsys):
    """F1: GCS upload error on probability table logs redacted warning to stderr and continues D1 INSERT."""
    from test_r33_switch import _valid_prob_entry

    entry = _valid_prob_entry(world.packet, skill=0.05)
    packet = deepcopy(world.packet)
    packet['probability_table'] = entry
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))

    class FlakyProbBlob:
        def __init__(self, name):
            self.name = name

        def upload_from_string(self, body, **kw):
            if self.name == entry['path']:
                raise ConnectionError(
                    '503 from https://storage.googleapis.com/upload/storage/v1/b/stockvision-models/o?name=p '
                    'for bucket stockvision-models ' + 'z' * 250
                )
            world.blobs.setdefault(self.name, body)

        def download_as_bytes(self):
            return world.blobs[self.name]

    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=FlakyProbBlob, name='stockvision-models'))

    for step in r33_switch.STEPS[:3]:
        world.run('activate', step, execute=True)
    capsys.readouterr()

    world.run('activate', 'r33-row', execute=True)
    # D1 row IS inserted; probability table blob was not written.
    assert world.learning.rows[packet['ensemble_row']['artifact_id']]['state'] == 'candidate'
    assert entry['path'] not in world.blobs

    receipt = json.loads((world.out / 'activate-r33-row-01-receipt.json').read_text())
    failed = receipt['probability_table']
    assert failed.startswith('failed:ConnectionError:')
    assert len(failed) <= len('failed:') + 200
    assert 'https://' not in failed and 'stockvision-models' not in failed
    assert '<redacted-url>' in failed and '<redacted-bucket>' in failed
    assert 'probability_table_path' not in receipt

    captured = capsys.readouterr()
    assert 'failed:ConnectionError:' in captured.err
    assert 'stockvision-models' not in captured.err and 'https://' not in captured.err
    out = json.loads(captured.out.strip().splitlines()[-1])
    assert out['probability_table'] == failed


def test_s4_r33_row_skips_upload_for_error_packet_and_records_skipped_reason(world):
    packet = deepcopy(world.packet)
    packet['probability_table'] = {'error': 'ops_timeout'}
    r33_switch.seal(packet)
    (world.out / 'packet.json').write_text(json.dumps(packet))

    for step in r33_switch.STEPS[:4]:
        world.run('activate', step, execute=True)

    assert list(world.blobs) == [packet['approval']['approved_r33_cutover']['calibration']['serving_table_path']]
    receipt = json.loads((world.out / 'activate-r33-row-01-receipt.json').read_text())
    assert receipt['probability_table'] == 'skipped:ops_timeout'
    assert 'probability_table_path' not in receipt


@pytest.mark.parametrize('signal,expect_usable', [(0.01, True), (0.0, False)])
def test_s5_e2e_prepare_r33_row_daily_loader_and_probability_for_view(
        world, monkeypatch, tmp_path, signal, expect_usable):
    from graphs import daily_pipeline_v2 as graph
    from services import r33_ensemble, r33_probability_table as prob, walk_forward_retrain

    env = _setup_full_prepare_world(world, monkeypatch, tmp_path, signal=signal, calibration_cost=None)
    tool.prepare(env.args)
    packet = json.loads((env.out / 'packet.json').read_text())
    assert packet['probability_table']['serving_usable'] is expect_usable
    assert packet['probability_table']['payload']['round_trip_cost'] == pytest.approx(0.0037125)

    # Run activate steps through r33-row on the newly prepared packet.
    from services import active8_paper_admission, worker_config_client
    kv = {w['key']: deepcopy(w['before']) for w in packet['writes'].values()}
    learning = Learning(packet['baseline_pointer'])
    granted = packet['approval']['configuration']['trading_config']

    monkeypatch.setattr(tool, '_kv_read', lambda key: deepcopy(kv.get(key)))
    monkeypatch.setattr(tool, '_kv_write', lambda key, value: kv.__setitem__(key, deepcopy(value)))
    monkeypatch.setattr(tool, '_learning', lambda: learning)
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config',
                        lambda: deepcopy(granted) if kv['trading:config'] == packet['writes']['kv-config']['after']
                        else deepcopy(world.live['config']))
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval',
                        lambda admission, **kw: deepcopy(kv[packet['writes']['grant']['key']]
                                                         if admission == kv.get(active8_paper_admission.KEY) else None))

    for step in r33_switch.STEPS[:4]:
        tool.activate(Namespace(out=env.out, step=step, execute=True,
                                swing_hard_stop_pct=None, swing_max_hold_sessions=None,
                                policy=env.args.policy), undo=False)

    # Both skill > 0 and skill <= 0 tables are uploaded to GCS (skill <= 0 stays as evidence).
    prob_path = packet['probability_table']['path']
    assert prob_path in env.blobs

    # Daily serving reads the table from the same fake bucket.
    monkeypatch.setattr(walk_forward_retrain, '_get_bucket', lambda: env.bucket)
    state = {'pipeline_modal_serving_context': {'serving_manifest': {'active8_ensemble': packet['ensemble']}}}
    loaded = graph._load_r33_probability_table(state)

    ev2 = {
        'schema_version': r33_ensemble.RUNTIME_SCHEMA,
        'signal': 'BUY',
        'calibration_checksum': packet['serving_table']['payload_checksum'],
        'r33': {'score': 0.5},
    }
    if expect_usable:
        assert loaded is not None
        p = prob.probability_for_view(loaded, ev2)
        assert p is not None and 0.0 <= p <= 1.0
    else:
        assert loaded is None
        assert prob.probability_for_view(loaded, ev2) is None


def test_t16_prepare_and_activate_require_valid_policy_file_and_respect_policy_thresholds(prepare_world, world, tmp_path):
    """Card #841 / Wei 12/21 Q3: CLI reads nonregression thresholds strictly from --policy (fail-closed)."""
    missing = tmp_path / 'does_not_exist_policy.json'
    prepare_world.args.policy = missing
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_policy_missing:'):
        tool.prepare(prepare_world.args)
    assert not (prepare_world.args.out / 'packet.json').exists()

    bad_policy = tmp_path / 'bad_policy.json'
    bad_policy.write_text(json.dumps({'schema_version': 'r33-auto-promotion-policy-v1', 'thresholds': {}}))
    prepare_world.args.policy = bad_policy
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_policy_invalid:'):
        tool.prepare(prepare_world.args)

    # Tightening policy min_paired_days to 25 blocks the 20-day fixture (proves CLI uses policy file).
    strict_policy = tmp_path / 'strict_policy.json'
    strict_policy.write_text(json.dumps({
        'schema_version': 'r33-auto-promotion-policy-v1',
        'thresholds': {
            'l3_monthly_nonregression': {
                'hac_level': 0.90, 'min_upper_bound': 0.0, 'min_paired_days': 25,
                'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'undetermined',
            }
        },
    }))
    prepare_world.args.policy = strict_policy
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_insufficient_days:.*n=20<25'):
        tool.prepare(prepare_world.args)

    # Forward activate refuses missing or mismatched policy thresholds.
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_policy_missing:'):
        world.run('activate', 'kv-config', policy=missing)
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_insufficient_days:.*n=20<25'):
        world.run('activate', 'kv-config', policy=strict_policy)


def test_t17_prepare_verifies_nonregression_provenance_fail_closed(prepare_world):
    """Card #907 / SPEC A4 & A6 #6: tool.prepare rejects missing/mismatched provenance before rebuild."""
    from test_r33_switch import _nonregression_provenance

    prov_path = r33_switch.nonregression_provenance_path('c1')
    nr_sha = prepare_world.args.nonregression_sha256

    # 1. Wrong prev_cohort_id
    prepare_world.blobs[prov_path] = _nonregression_provenance(series_sha256=nr_sha, prev_cohort_id='wrong-prev')
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_provenance_prev_cohort_mismatch'):
        tool.prepare(prepare_world.args)

    # 2. Wrong serving_models (differs from live bundle)
    prepare_world.blobs[prov_path] = _nonregression_provenance(
        series_sha256=nr_sha, prev_cohort_id='old', serving_models=('LightGBM', 'ExtraTrees')
    )
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_provenance_serving_models_mismatch'):
        tool.prepare(prepare_world.args)

    # 3. Wrong outputs.series_sha256
    prepare_world.blobs[prov_path] = _nonregression_provenance(series_sha256='0' * 64, prev_cohort_id='old')
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_provenance_series_sha_mismatch'):
        tool.prepare(prepare_world.args)

    # 4. Missing provenance blob
    del prepare_world.blobs[prov_path]
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_provenance_missing:' + prov_path):
        tool.prepare(prepare_world.args)
    assert not (prepare_world.args.out / 'packet.json').exists()


# --- Card #1015 SA #1 (offline prebuild-table) & SA #2 (fail-closed extreme_vol_admission gate) ---

@pytest.mark.parametrize('case,expected_err', [
    ('gate_missing', 'schema_mismatch:None!=l4-extreme-vol-admission-v4'),
    ('old_v3', 'schema_mismatch:l4-extreme-vol-admission-v3!=l4-extreme-vol-admission-v4'),
    ('old_v2', 'schema_mismatch:l4-extreme-vol-admission-v2!=l4-extreme-vol-admission-v4'),
    ('old_v1', 'schema_mismatch:l4-extreme-vol-admission-v1!=l4-extreme-vol-admission-v4'),
    ('raw_close_vol_def', 'vol_definition_mismatch'),
    ('checksum_tampered', 'extreme_vol_admission_checksum_invalid'),
    ('insufficient_evidence', 'status=invalid:reason=insufficient_evidence'),
    ('no_floor', 'status=invalid:reason=no_floor_lower_bound_positive'),
    ('cost_mismatch', 'round_trip_cost_changed'),
    ('params_mismatch', 'params_mismatch'),
    ('params_invalid', 'params_invalid'),
])
def test_prepare_blocks_and_exits_nonzero_on_invalid_extreme_vol_admission(
        world, monkeypatch, tmp_path, capsys, case, expected_err):
    from services import r33_crossfit_serving as serving
    from services.r33_isotonic_calibration import checksum as cal_checksum

    env = _setup_full_prepare_world(world, monkeypatch, tmp_path)
    gate = _valid_v4_gate(round_trip_cost=0.005)
    if case == 'gate_missing':
        mutated_gate = None
    elif case in ('old_v3', 'old_v2', 'old_v1'):
        body = {k: v for k, v in gate.items() if k != 'checksum'}
        body['schema_version'] = f"l4-extreme-vol-admission-{case.split('_')[1]}"
        mutated_gate = {**body, 'checksum': cal_checksum(body)}
    elif case == 'raw_close_vol_def':
        body = {k: v for k, v in gate.items() if k != 'checksum'}
        body['vol_definition'] = 'alpha_framework.overlay_volatility(raw closes through the signal date)'
        mutated_gate = {**body, 'checksum': cal_checksum(body)}
    elif case == 'checksum_tampered':
        mutated_gate = {**gate, 'ehat_floor': 0.999}
    elif case == 'insufficient_evidence':
        mutated_gate = _valid_v4_gate(round_trip_cost=0.005, status='insufficient_evidence')
    elif case == 'no_floor':
        mutated_gate = _valid_v4_gate(round_trip_cost=0.005, status='no_floor_lower_bound_positive')
    elif case == 'cost_mismatch':
        mutated_gate = _valid_v4_gate(round_trip_cost=0.006)
    elif case == 'params_mismatch':
        mutated_gate = _valid_v4_gate(round_trip_cost=0.005, policy={'riskOverlay': {'extremeVolThreshold': 0.08}})
    elif case == 'params_invalid':
        from services.paired_nav_journal import digest
        mutated_gate = gate
        bad_cfg = {**world.live['config'], 'alphaFramework': {'riskOverlay': {'extremeVolAdmissionConfidence': 1.0}}}
        world.live['config'] = bad_cfg
        grant_key = world.packet['writes']['grant']['key']
        world.kv[grant_key]['configuration']['trading_config'] = deepcopy(bad_cfg)
        world.kv[grant_key]['admission']['configuration']['trading_config'] = deepcopy(bad_cfg)
        world.kv[grant_key]['approval_checksum'] = digest(
            {k: v for k, v in world.kv[grant_key].items() if k != 'approval_checksum'})
        world.kv['ml:active8:paper_admission:v1']['configuration']['trading_config'] = deepcopy(bad_cfg)
    else:
        raise AssertionError(case)

    bad_table = _attach_gate(env.serving_table, mutated_gate)
    env.args.serving_table.write_bytes(serving.table_bytes(bad_table))
    sanity = {'schema_version': serving.SANITY_SCHEMA, 'passed': True, 'reasons': [],
              'round_trip_cost': 0.005, 'serving_table_checksum': bad_table['payload_checksum'],
              'top_block_mean_excess': 0.01, 'in_sample': True}
    monkeypatch.setattr(serving, 'rebuild_and_check', lambda *a, **kw: (bad_table, deepcopy(sanity)))

    capsys.readouterr()
    with pytest.raises(SystemExit) as excinfo:
        tool.prepare(env.args)
    assert 'r33_switch:extreme_vol_admission_invalid:' in str(excinfo.value)
    assert expected_err in str(excinfo.value)
    assert not (env.out / 'packet.json').exists()
    assert world.writes == []
    out_lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    assert out_lines[-1]['status'] == 'blocked_extreme_vol_admission'
    assert out_lines[-1]['cloud_writes'] == 0
    assert any(expected_err in err for err in out_lines[-1]['errors'])


def test_activate_blocks_invalid_extreme_vol_admission_while_rollback_allows_legacy_packet(world, capsys):
    # Forward activate refuses a packet carrying a pre-v4 / gate-less serving table (dry-run & execute).
    legacy_pkt = r33_switch.prepare(**_inputs())
    legacy_pkt.update(controller_source_sha='s', serving_table_stored=False)
    r33_switch.seal(legacy_pkt)
    (world.out / 'packet.json').write_text(json.dumps(legacy_pkt))
    # Simulate a legacy cutover that already ran kv-config before upgrading to v4 code.
    world.kv['trading:config'] = deepcopy(legacy_pkt['writes']['kv-config']['after'])

    capsys.readouterr()
    with pytest.raises(SystemExit, match='r33_switch:extreme_vol_admission_invalid:.*schema_mismatch:None!='):
        world.run('activate', 'admission')
    with pytest.raises(SystemExit, match='r33_switch:extreme_vol_admission_invalid:'):
        world.run('activate', 'admission', execute=True)
    assert world.writes == []  # zero writes on blocked forward activate

    # Rollback of a legacy packet stays available (never blocked by the v4 forward gate).
    world.run('rollback', 'kv-config', execute=True, swing=ORL_ARGS)
    assert world.kv['trading:config'] == world.restored


def _setup_prebuild_world(world, monkeypatch, *, candidate_cohort='c_jan', live_cohort='old',
                          nonregression_diffs=None, min_days=2, min_rows=1, degraded=False):
    import hashlib
    from services import d1_domain_client, r33_crossfit_serving as serving, trading_config_loader
    from test_l4_extreme_vol_admission import RECEIPT, _crossfit_fixtures
    from test_r33_switch import LIVE_SERVING_MODELS, _nonregression, _nonregression_provenance

    fixtures, oof, source, prices = _crossfit_fixtures()
    world.head['sha'] = 'new_pr997_sha'
    world.deployed['source_sha'] = 'old_deployed_sha'
    world.learning.pointer['cohort_id'] = live_cohort

    bundle = {
        'cohort_id': candidate_cohort,
        'manifest_path': 'm.json',
        'manifest_checksum': 'm' * 64,
        'calibration': source,
        'artifacts': {m: {} for m in source['model_order']},
    }
    bundle_path = f'r33/monthly_candidates/{candidate_cohort}/bundle.json'
    bundle_bytes = json.dumps(bundle).encode('utf-8')
    bundle_sha = hashlib.sha256(bundle_bytes).hexdigest()
    nr_raw, nr_sha = _nonregression(
        cohort_id=candidate_cohort,
        bundle_sha256=bundle_sha,
        diffs=nonregression_diffs,
    )
    nr_path = r33_switch.nonregression_path(candidate_cohort)
    prov_raw = _nonregression_provenance(
        series_sha256=nr_sha,
        new_cohort_id=candidate_cohort,
        prev_cohort_id=live_cohort,
        serving_models=LIVE_SERVING_MODELS,
    )
    prov_path = r33_switch.nonregression_provenance_path(candidate_cohort)
    live_bundle = {
        'cohort_id': live_cohort,
        'calibration': {'model_order': list(LIVE_SERVING_MODELS)},
        'artifacts': {m: {} for m in LIVE_SERVING_MODELS},
    }
    blobs = {
        bundle_path: bundle_bytes,
        nr_path: nr_raw,
        prov_path: prov_raw,
        f'r33/monthly_candidates/{live_cohort}/bundle.json': json.dumps(live_bundle).encode('utf-8'),
    }

    class ReadOnlyBlob:
        def __init__(self, name):
            self.name = name

        def exists(self):
            return self.name in blobs

        def download_as_bytes(self):
            return blobs[self.name]

        def upload_from_string(self, *a, **kw):
            raise AssertionError('prebuild-table must never write GCS')

    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=ReadOnlyBlob, name='b'))
    monkeypatch.setattr(d1_domain_client, 'client_proxy_for_domain',
                        lambda domain: types.SimpleNamespace(query=lambda sql, params: []))
    monkeypatch.setattr(serving, 'load_bundle_inputs', lambda b, *, bucket, ops_query: (source, oof, fixtures.POOL))
    monkeypatch.setattr(serving, 'load_admission_prices',
                        lambda b, *, bucket, oof, start=None: (prices, dict(RECEIPT)))
    loaded = types.SimpleNamespace(
        config={
            'fees': {'commission': 0.0005, 'tax': 0.0008},
            'alphaFramework': {'riskOverlay': {
                'extremeVolAdmissionMinDays': min_days,
                'extremeVolAdmissionMinRows': min_rows,
            }},
        },
        contract=types.SimpleNamespace(degraded=degraded, source='worker_admin_config'),
    )
    monkeypatch.setattr(trading_config_loader, 'load_merged_trading_config_with_contract', lambda: loaded)

    def make_args(out_dir, **overrides):
        base = dict(
            out=out_dir,
            bundle_path=bundle_path,
            nonregression_sha256=nr_sha,
            policy=world.policy_path,
            allow_no_extreme_vol_evidence_checksum=None,
        )
        base.update(overrides)
        return Namespace(**base)

    return types.SimpleNamespace(
        blobs=blobs, bundle=bundle, bundle_path=bundle_path, bundle_sha=bundle_sha,
        nr_sha=nr_sha, nr_path=nr_path, prov_path=prov_path, loaded=loaded, make_args=make_args,
    )


def test_prebuild_table_runs_before_deploy_with_zero_cloud_writes_and_verifies_v4(world, monkeypatch, tmp_path, capsys):
    from services import l4_extreme_vol_admission as gate, r33_crossfit_serving as serving

    env = _setup_prebuild_world(world, monkeypatch)

    # Dirty checkout is still refused before touching credentials.
    world.dirty.append('ml-controller/services/r33_crossfit_serving.py')
    with pytest.raises(SystemExit, match='r33_cutover_checkout_dirty'):
        tool.prebuild_table(env.make_args(tmp_path / 'prebuild'))
    world.dirty.clear()

    capsys.readouterr()
    out_dir = tmp_path / 'prebuild'
    tool.prebuild_table(env.make_args(out_dir))
    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])

    target = out_dir / serving.table_name(serving.HINGE_ESTIMATOR)
    assert target.is_file()
    written = json.loads(target.read_bytes())
    assert summary['status'] == 'prebuilt_locally'
    assert summary['cloud_writes'] == 0
    assert summary['local_head_sha'] == 'new_pr997_sha'
    assert summary['deployed_controller_sha'] == 'old_deployed_sha'
    assert summary['live_cohort_id'] == 'old'
    assert summary['candidate_cohort_id'] == 'c_jan'
    assert summary['nonregression']['nonregression_sha256'] == env.nr_sha
    assert summary['nonregression']['would_block_cutover'] is False
    assert summary['byte_identical'] is True
    assert summary['payload_checksum'] == written['payload_checksum']
    assert summary['extreme_vol_admission']['schema_version'] == gate.SCHEMA
    assert summary['extreme_vol_admission']['vol_definition'] == gate.VOL_DEFINITION
    assert summary['extreme_vol_admission']['price_basis'] == 'adj_close'
    assert summary['extreme_vol_admission']['status'] == 'valid'
    assert world.writes == []

    # Never overwrites an existing prebuilt table in the same --out directory.
    with pytest.raises(SystemExit, match='serving_table_exists'):
        tool.prebuild_table(env.make_args(out_dir))


def test_prebuild_table_blocks_same_cohort_as_live_and_writes_no_file(world, monkeypatch, tmp_path, capsys):
    """CR r3 required #1 (check 2): candidate cohort equal to live pointer cohort blocks pre-deploy."""
    env = _setup_prebuild_world(world, monkeypatch, candidate_cohort='old', live_cohort='old')
    out_dir = tmp_path / 'prebuild_same_cohort'
    capsys.readouterr()
    with pytest.raises(SystemExit, match='r33_switch:prebuild_same_cohort_as_live:old'):
        tool.prebuild_table(env.make_args(out_dir))
    assert not out_dir.exists()
    out_lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    assert out_lines[-1]['status'] == 'blocked_same_cohort_as_live'
    assert out_lines[-1]['cloud_writes'] == 0
    assert world.writes == []


def test_prebuild_table_blocks_nonregression_failure_and_provenance_mismatch_and_writes_no_file(
        world, monkeypatch, tmp_path):
    """CR r3 required #1 (check 1): prebuild-table runs prepare's exact nonregression + provenance gate."""
    from services import r33_crossfit_serving as serving
    from test_r33_switch import _nonregression_provenance

    # 1. Blocking non-regression receipt exits non-zero before rebuild and writes 0 files.
    env = _setup_prebuild_world(
        world, monkeypatch,
        nonregression_diffs={('composition', None, 'net_excess'): [-0.02] * 20},
    )
    monkeypatch.setattr(serving, 'build_serving_table',
                        lambda *a, **kw: (_ for _ in ()).throw(AssertionError('must not build on blocked nonregression')))
    out_nr = tmp_path / 'prebuild_nr_block'
    with pytest.raises(SystemExit, match='r33_switch:nonregression_would_block_cutover:composition:-:net_excess'):
        tool.prebuild_table(env.make_args(out_nr))
    assert not out_nr.exists()
    assert world.writes == []

    # 2. Provenance mismatch (wrong prev_cohort_id) also fails closed before build.
    env2 = _setup_prebuild_world(world, monkeypatch)
    env2.blobs[env2.prov_path] = _nonregression_provenance(
        series_sha256=env2.nr_sha, new_cohort_id='c_jan', prev_cohort_id='wrong-live',
    )
    out_prov = tmp_path / 'prebuild_prov_mismatch'
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_provenance_prev_cohort_mismatch'):
        tool.prebuild_table(env2.make_args(out_prov))
    assert not out_prov.exists()

    # 3. Missing nonregression_sha256 fails closed before build.
    out_missing_sha = tmp_path / 'prebuild_no_sha'
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_sha256_required'):
        tool.prebuild_table(env2.make_args(out_missing_sha, nonregression_sha256=None))
    assert not out_missing_sha.exists()


def test_prebuild_table_blocks_and_writes_no_file_when_gate_invalid_or_sanity_fails(world, monkeypatch, tmp_path, capsys):
    from services import r33_crossfit_serving as serving

    # Require min_days=999 so gate status becomes insufficient_evidence -> blocks without checksum ack.
    env = _setup_prebuild_world(world, monkeypatch, min_days=999, min_rows=1)

    out_gate = tmp_path / 'prebuild_bad_gate'
    capsys.readouterr()
    with pytest.raises(SystemExit, match='r33_switch:extreme_vol_admission_invalid:.*insufficient_evidence'):
        tool.prebuild_table(env.make_args(out_gate))
    assert not out_gate.exists()
    blocked_out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert blocked_out['status'] == 'blocked_extreme_vol_admission'
    assert blocked_out['statistical_no_evidence'] is True
    table_checksum = blocked_out['payload_checksum']
    assert len(table_checksum) == 64

    # Wrong checksum still blocks and writes no file.
    out_wrong = tmp_path / 'prebuild_wrong_checksum'
    with pytest.raises(SystemExit, match='no_evidence_checksum_mismatch'):
        tool.prebuild_table(env.make_args(out_wrong, allow_no_extreme_vol_evidence_checksum='0' * 64))
    assert not out_wrong.exists()

    # SA ruling: exact new table checksum allows statistical no-evidence prebuild locally.
    out_acked = tmp_path / 'prebuild_acked'
    capsys.readouterr()
    tool.prebuild_table(env.make_args(out_acked, allow_no_extreme_vol_evidence_checksum=table_checksum))
    ack_summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert ack_summary['status'] == 'prebuilt_locally'
    assert ack_summary['payload_checksum'] == table_checksum
    assert ack_summary['extreme_vol_admission']['no_evidence_acknowledged'] is True
    assert ack_summary['extreme_vol_admission']['acknowledged_serving_table_checksum'] == table_checksum
    assert (out_acked / serving.table_name(serving.HINGE_ESTIMATOR)).is_file()

    # Failed B-1 serving curve sanity also exits non-zero and writes no table file.
    monkeypatch.setattr(serving, 'serving_curve_sanity',
                        lambda *a, **kw: {'passed': False, 'reasons': ['top_block_not_above_cost']})
    out_sanity = tmp_path / 'prebuild_bad_sanity'
    with pytest.raises(SystemExit, match='r33_switch:serving_curve_sanity_failed:top_block_not_above_cost'):
        tool.prebuild_table(env.make_args(out_sanity))
    assert not out_sanity.exists()


def test_prebuild_table_blocks_on_byte_mismatch_and_degraded_config_contract(world, monkeypatch, tmp_path):
    """CR r3 suggestion #1: cover byte-for-byte rebuild check and degraded trading:config contract."""
    from services import r33_crossfit_serving as serving

    # 1. Degraded config contract must stop immediately and write no file.
    env_deg = _setup_prebuild_world(world, monkeypatch, degraded=True)
    out_deg = tmp_path / 'prebuild_degraded'
    with pytest.raises(RuntimeError, match='r33_gate_cost_contract_degraded:worker_admin_config'):
        tool.prebuild_table(env_deg.make_args(out_deg))
    assert not out_deg.exists()

    # 2. Byte-for-byte mismatch between built table and rebuild_and_check must stop and write no file.
    env_bm = _setup_prebuild_world(world, monkeypatch, degraded=False)
    monkeypatch.setattr(serving, 'rebuild_and_check',
                        lambda *a, **kw: ({'tampered': True}, {'passed': True}))
    out_bm = tmp_path / 'prebuild_byte_mismatch'
    with pytest.raises(RuntimeError, match='serving_table_not_rebuilt_from_archived_oof'):
        tool.prebuild_table(env_bm.make_args(out_bm))
    assert not out_bm.exists()


def test_prebuild_table_blocks_when_cloud_already_stores_different_table(world, monkeypatch, tmp_path):
    """CR r4 suggestion #4 (gap 1): prebuild-table must fail closed if GCS already holds a different table."""
    from services import r33_crossfit_serving as serving

    env = _setup_prebuild_world(world, monkeypatch)
    cloud_table_path = f"r33/monthly_candidates/c_jan/{serving.table_name(serving.HINGE_ESTIMATOR)}"
    env.blobs[cloud_table_path] = b'{"different_cloud_table": true}'

    out_diff = tmp_path / 'prebuild_cloud_diff'
    with pytest.raises(RuntimeError, match='stored_serving_table_differs'):
        tool.prebuild_table(env.make_args(out_diff))
    assert not out_diff.exists()
    assert world.writes == []

    # When GCS already holds the exact byte-identical table, prebuild-table succeeds cleanly.
    del env.blobs[cloud_table_path]
    out_ref = tmp_path / 'prebuild_ref'
    tool.prebuild_table(env.make_args(out_ref))
    exact_bytes = (out_ref / serving.table_name(serving.HINGE_ESTIMATOR)).read_bytes()
    env.blobs[cloud_table_path] = exact_bytes
    out_same = tmp_path / 'prebuild_cloud_same'
    tool.prebuild_table(env.make_args(out_same))
    assert (out_same / serving.table_name(serving.HINGE_ESTIMATOR)).read_bytes() == exact_bytes


@pytest.mark.parametrize('stat_status', ['insufficient_evidence', 'no_floor_lower_bound_positive'])
def test_prepare_and_activate_allow_acknowledged_statistical_no_evidence_and_seal_into_packet(
        world, monkeypatch, tmp_path, capsys, stat_status):
    """CR r3 SA ruling: statistical no-evidence passes ONLY with exact table checksum, sealed in packet.json."""
    from services import r33_crossfit_serving as serving

    env = _setup_full_prepare_world(world, monkeypatch, tmp_path)
    no_ev_gate = _valid_v4_gate(round_trip_cost=0.005, status=stat_status)
    no_ev_table = _attach_gate(env.serving_table, no_ev_gate)
    env.args.serving_table.write_bytes(serving.table_bytes(no_ev_table))
    sanity = {'schema_version': serving.SANITY_SCHEMA, 'passed': True, 'reasons': [],
              'round_trip_cost': 0.005, 'serving_table_checksum': no_ev_table['payload_checksum'],
              'top_block_mean_excess': 0.01, 'in_sample': True}
    monkeypatch.setattr(serving, 'rebuild_and_check', lambda *a, **kw: (no_ev_table, deepcopy(sanity)))

    # 1. Wrong checksum blocks and writes no packet.json.
    env.args.allow_no_extreme_vol_evidence_checksum = 'f' * 64
    with pytest.raises(SystemExit, match='no_evidence_checksum_mismatch'):
        tool.prepare(env.args)
    assert not (env.out / 'packet.json').exists()

    # 2. Exact serving table payload_checksum passes prepare and seals acknowledgement into packet.json.
    env.args.out = tmp_path / f'pkt_ack_{stat_status}'
    env.args.allow_no_extreme_vol_evidence_checksum = no_ev_table['payload_checksum']
    capsys.readouterr()
    tool.prepare(env.args)
    prep_out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert prep_out['status'] == 'prepared_locally'
    assert prep_out['extreme_vol_admission']['no_evidence_acknowledged'] is True

    pkt = json.loads((env.args.out / 'packet.json').read_text())
    ack = pkt['extreme_vol_admission_acknowledgement']
    assert ack['schema_version'] == tool.NO_EVIDENCE_ACK_SCHEMA
    assert ack['serving_table_checksum'] == no_ev_table['payload_checksum']
    assert ack['gate_checksum'] == no_ev_gate['checksum']
    assert ack['reason'] == stat_status

    # 3. Forward activate re-verifies the sealed acknowledgement cleanly (dry-run & execute).
    tool.activate(Namespace(out=env.args.out, step='kv-config', execute=False,
                            swing_hard_stop_pct=None, swing_max_hold_sessions=None, policy=world.policy_path),
                  undo=False)
    assert world.writes == []


@pytest.mark.parametrize('broken_case', ['old_v3', 'raw_close_vol_def', 'checksum_tampered', 'gate_missing'])
def test_broken_table_never_bypasses_even_with_allow_no_evidence_checksum_flag(
        world, monkeypatch, tmp_path, broken_case):
    """CR r3 SA ruling: broken/mismatched tables ALWAYS block even if exact table checksum is supplied."""
    from services import r33_crossfit_serving as serving
    from services.r33_isotonic_calibration import checksum as cal_checksum

    env = _setup_full_prepare_world(world, monkeypatch, tmp_path)
    gate = _valid_v4_gate(round_trip_cost=0.005)
    if broken_case == 'gate_missing':
        bad_gate = None
    elif broken_case == 'old_v3':
        body = {k: v for k, v in gate.items() if k != 'checksum'}
        body['schema_version'] = 'l4-extreme-vol-admission-v3'
        bad_gate = {**body, 'checksum': cal_checksum(body)}
    elif broken_case == 'raw_close_vol_def':
        body = {k: v for k, v in gate.items() if k != 'checksum'}
        body['vol_definition'] = 'alpha_framework.overlay_volatility(raw closes through the signal date)'
        bad_gate = {**body, 'checksum': cal_checksum(body)}
    elif broken_case == 'checksum_tampered':
        bad_gate = {**gate, 'ehat_floor': 0.999}
    else:
        raise AssertionError(broken_case)

    bad_table = _attach_gate(env.serving_table, bad_gate)
    env.args.serving_table.write_bytes(serving.table_bytes(bad_table))
    sanity = {'schema_version': serving.SANITY_SCHEMA, 'passed': True, 'reasons': [],
              'round_trip_cost': 0.005, 'serving_table_checksum': bad_table['payload_checksum'],
              'top_block_mean_excess': 0.01, 'in_sample': True}
    monkeypatch.setattr(serving, 'rebuild_and_check', lambda *a, **kw: (bad_table, deepcopy(sanity)))
    env.args.allow_no_extreme_vol_evidence_checksum = bad_table['payload_checksum']

    with pytest.raises(SystemExit, match='r33_switch:extreme_vol_admission_invalid:'):
        tool.prepare(env.args)
    assert not (env.out / 'packet.json').exists()
    assert world.writes == []


def _setup_reverse_cutover_world(world, monkeypatch, tmp_path, *, use_real_clock=False, load_delay_s=0.0):
    """Put the v4 c1 ensemble live and stage a prior archived v3 `old` ensemble for reverse-cutover tests."""
    import hashlib
    import time
    from services import active8_paper_admission, d1_domain_client, r33_calibration_job
    from services import r33_crossfit_serving as serving, worker_config_client
    from services.r33_isotonic_calibration import checksum as cal_checksum
    from test_r33_rank_pool import _pool_table
    from test_r33_switch import _bundle, _inputs as switch_inputs

    # First run the forward cutover so the v4 c1 ensemble is LIVE (post-promotion state).
    for step in r33_switch.STEPS:
        world.run('activate', step, execute=True)
    world.writes.clear()

    # Build a prior archived v3 ensemble (`old`) in GCS + learning D1 that we want to reinstate.
    inp = switch_inputs()
    prior_bundle = _bundle()
    prior_bundle['cohort_id'] = 'old'
    prior_bundle['manifest_checksum'] = 'e' * 64
    prior_bundle['oof_checks'] = {**prior_bundle['oof_checks'], 'path': 'r33/monthly_candidates/old/oof_checks.json'}
    for m, item in prior_bundle['artifacts'].items():
        item['artifact_id'] = f'{m}:old'
    prior_bundle_path = 'r33/monthly_candidates/old/bundle.json'
    prior_bundle_bytes = json.dumps(prior_bundle).encode('utf-8')
    prior_bundle_sha = hashlib.sha256(prior_bundle_bytes).hexdigest()

    v4_gate = _valid_v4_gate(round_trip_cost=0.005)
    v3_body = {k: v for k, v in v4_gate.items() if k != 'checksum'}
    v3_body['schema_version'] = 'l4-extreme-vol-admission-v3'
    v3_body['vol_definition'] = 'alpha_framework.overlay_volatility(raw closes through the signal date)'
    v3_gate = {**v3_body, 'checksum': cal_checksum(v3_body)}
    prior_table = deepcopy(inp['serving_table'])
    prior_table['inputs'] = {**prior_table['inputs'], 'min_block_weight': 1.0}
    prior_table = _attach_gate(prior_table, v3_gate)
    prior_table_path = f"r33/monthly_candidates/old/{serving.table_name(serving.estimator_of(prior_table))}"

    prior_ensemble = r33_switch.ensemble_from_bundle(
        prior_bundle, bundle_path=prior_bundle_path, bundle_sha256=prior_bundle_sha, serving_table=prior_table)
    prior_row = r33_switch.ensemble_row(prior_ensemble, prior_bundle, archive_uri='gs://b/' + prior_bundle_path)
    world.learning.rows[prior_row['artifact_id']] = {**prior_row, 'state': 'archived', 'production_effect': 0}

    blobs = {
        prior_bundle_path: prior_bundle_bytes,
        prior_bundle['oof_checks']['path']: b'{}',
        prior_table_path: serving.table_bytes(prior_table),
    }
    for model, item in prior_bundle['artifacts'].items():
        blobs[item['metadata_path']] = json.dumps(_full_fit_metadata(model)).encode('utf-8')

    class Blob:
        def __init__(self, name): self.name = name
        def exists(self): return self.name in blobs
        def download_as_bytes(self): return blobs[self.name]
        def download_as_text(self): return blobs[self.name].decode('utf-8')

    monkeypatch.setattr(tool, '_bucket', lambda: types.SimpleNamespace(blob=Blob, name='b'))
    if use_real_clock:
        # Keep real tool._now and restore real r33_switch.validate_packet (do NOT stub clock!).
        monkeypatch.setattr(r33_switch, 'validate_packet', _REAL_VALIDATE_PACKET)
    else:
        monkeypatch.setattr(tool, '_now', lambda: inp['approved_at'])
    monkeypatch.setattr(r33_switch, 'check_oof_checks_report', lambda raw, b: inp['oof_checks_report'])
    monkeypatch.setattr(d1_domain_client, 'client_for_domain',
                        lambda domain: types.SimpleNamespace(query=lambda sql, params: [{'plan_id': inp['current_plan_id']}]))
    monkeypatch.setattr(d1_domain_client, 'client_proxy_for_domain',
                        lambda domain: types.SimpleNamespace(query=lambda sql, params: []))
    source = {
        'payload_checksum': prior_table['inputs']['source_calibration_checksum'],
        'model_order': list(prior_table['model_order']),
        'variant': prior_table['variant'],
    }

    def fake_load_bundle_inputs(b, *, bucket, ops_query):
        if load_delay_s > 0:
            time.sleep(load_delay_s)
        return source, 'oof', 'pool'

    monkeypatch.setattr(serving, 'load_bundle_inputs', fake_load_bundle_inputs)
    monkeypatch.setattr(r33_calibration_job, 'pool_score_table',
                        lambda oof, pool, *, models, variant: _pool_table(signal=0.01))

    live_base = deepcopy(world.packet['approval']['configuration']['trading_config'])

    def live_merged():
        cfg = deepcopy(live_base)
        raw_kv = world.kv['trading:config']
        cfg['l4Distribution'] = deepcopy(raw_kv['l4Distribution'])
        cfg['exit'] = {**cfg.get('exit', {}), **(raw_kv.get('exit') or {})}
        return cfg

    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', live_merged)

    grant_key = world.packet['writes']['grant']['key']
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval',
                        lambda admission, **kw: deepcopy(world.kv[grant_key]
                                                         if admission == world.kv.get(active8_paper_admission.KEY) else None))

    reinstate_calls = []

    def fake_reinstate(pkt, *, learning_client, confirm=True, reason='r33_cutover_reverse'):
        reinstate_calls.append((pkt['ensemble_row']['artifact_id'], confirm, reason))
        world.learning.pointer.update({k: pkt['ensemble_row'][k] for k in r33_switch.IDENTITY_KEYS})
        world.learning.rows[pkt['ensemble_row']['artifact_id']].update(state='production', production_effect=1)
        return {'status': 'ok', 'readback_verified': True, 'decision': 'reinstate_active8_ensemble_atomic_bundle'}

    monkeypatch.setattr(r33_switch, 'promote_r33_reinstate', fake_reinstate)

    evidence_file = tmp_path / 'rev_evidence.json'
    evidence_file.write_text(json.dumps(inp['source_evidence']))
    wei_file = tmp_path / 'rev_wei.json'
    wei_file.write_text(json.dumps(inp['wei_approval']))

    def make_args(out_dir, *, execute=False, serving_table=None):
        return Namespace(
            out=out_dir,
            execute=execute,
            bundle_path=prior_bundle_path,
            serving_table=serving_table,
            source_evidence=evidence_file,
            wei_approval=wei_file,
            source_reference='SYNTHETIC-REVERSE',
            business_date=inp['business_date'],
            effective_signal_date=inp['effective_signal_date'],
            swing_hard_stop_pct=-0.08,
            swing_max_hold_sessions=20,
        )

    return types.SimpleNamespace(
        inp=inp, blobs=blobs, prior_bundle_path=prior_bundle_path,
        prior_table=prior_table, prior_table_path=prior_table_path,
        prior_row=prior_row, reinstate_calls=reinstate_calls, make_args=make_args,
    )


def test_reverse_cutover_dry_run_default_and_execute_reinstates_prior_v3_ensemble(
        world, monkeypatch, tmp_path, capsys):
    """CR r3 required #2: executable post-promotion rollback subcommand (dry-run default + --execute)."""
    env = _setup_reverse_cutover_world(world, monkeypatch, tmp_path)
    rev_out = tmp_path / 'reverse_out'
    rev_args = env.make_args(rev_out, execute=False)

    # 1. Worker blocked -> dry-run exits non-zero with 0 writes.
    world.worker['sha'] = 'stale_worker'
    monkeypatch.setattr(tool, '_worker_unit_unchanged', lambda old, new: False)
    with pytest.raises(SystemExit, match='worker_check_blocks_kv_config:stale_worker'):
        tool.reverse_cutover(rev_args)
    assert world.writes == []
    world.worker['sha'] = 's'

    # 2. Default dry-run succeeds with 0 writes, saves reverse-packet.json & dry-run JSON.
    capsys.readouterr()
    tool.reverse_cutover(rev_args)
    dry = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert dry['mode'] == 'dry_run'
    assert dry['action'] == 'reverse_cutover'
    assert dry['cloud_writes'] == 0
    assert dry['target_cohort_id'] == 'old'
    assert dry['target_artifact_id'] == env.prior_row['artifact_id']
    assert dry['target_serving_table_schema_version'] == 'l4-extreme-vol-admission-v3'
    assert dry['worker_check']['serves_source'] is True
    assert world.writes == []
    assert (rev_out / 'reverse-packet.json').is_file()
    assert (rev_out / 'reverse-cutover-dry-run.json').is_file()

    # 3. --execute loads reverse-packet.json (no extra args needed), runs all 5 steps + reinstate, writes receipt.
    capsys.readouterr()
    tool.reverse_cutover(Namespace(out=rev_out, execute=True))
    exec_out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert exec_out['status'] == 'rolled_back'
    assert exec_out['steps_completed'] == list(r33_switch.STEPS)
    assert exec_out['target_cohort_id'] == 'old'
    assert exec_out['target_serving_table_schema_version'] == 'l4-extreme-vol-admission-v3'
    assert world.learning.pointer['cohort_id'] == 'old'
    assert world.learning.pointer['artifact_id'] == env.prior_row['artifact_id']
    assert len(env.reinstate_calls) == 1 and env.reinstate_calls[0][1] is True
    assert (rev_out / 'reverse-cutover-01-receipt.json').is_file()

    # 4. Re-running reverse-cutover --execute after completion is idempotent (already_completed=True, 0 new writes).
    writes_before = len(world.writes)
    capsys.readouterr()
    tool.reverse_cutover(Namespace(out=rev_out, execute=True))
    rerun = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert rerun['status'] == 'rolled_back' and rerun['already_completed'] is True
    assert len(world.writes) == writes_before


def test_reverse_cutover_real_clock_with_slow_bundle_load_passes_dry_run_and_execute(
        world, monkeypatch, tmp_path, capsys):
    """CR r4 required #1: real wall-clock test with >1s bundle load (no stubbed _now / validate_packet).

    Regression guard: capturing `now` before loading DB/config/GCS and reusing it after `_now()`
    fails with `active8_paper_admission_invalid` whenever loading takes >1s in production.
    """
    env = _setup_reverse_cutover_world(world, monkeypatch, tmp_path, use_real_clock=True, load_delay_s=1.25)
    rev_out = tmp_path / 'reverse_real_clock'

    capsys.readouterr()
    tool.reverse_cutover(env.make_args(rev_out, execute=False))
    dry = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert dry['mode'] == 'dry_run'
    assert dry['cloud_writes'] == 0
    assert (rev_out / 'reverse-packet.json').is_file()
    assert world.writes == []

    capsys.readouterr()
    tool.reverse_cutover(Namespace(out=rev_out, execute=True))
    exec_out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert exec_out['status'] == 'rolled_back'
    assert exec_out['steps_completed'] == list(r33_switch.STEPS)
    assert world.learning.pointer['cohort_id'] == 'old'
    assert world.learning.pointer['artifact_id'] == env.prior_row['artifact_id']


def test_reverse_cutover_execute_refuses_without_persisted_reverse_packet(world, monkeypatch, tmp_path):
    """CR r4 suggestion #1: --execute must fail closed unless reverse-packet.json was persisted by dry-run."""
    env = _setup_reverse_cutover_world(world, monkeypatch, tmp_path)
    rev_out = tmp_path / 'reverse_no_packet'

    # Even when all prepare arguments are passed alongside --execute, refuse without reverse-packet.json.
    with pytest.raises(SystemExit, match='r33_switch:reverse_cutover_execute_requires_prepared_packet:'):
        tool.reverse_cutover(env.make_args(rev_out, execute=True))
    assert not rev_out.exists()
    assert world.writes == []
    assert world.learning.pointer['cohort_id'] == 'c1'


def test_reverse_cutover_checks_deployed_version_packet_version_and_archived_table(
        world, monkeypatch, tmp_path):
    """CR r4 suggestion #4 (gaps 2–4): cover deployed-version, packet-version, and archived-table checks."""
    env = _setup_reverse_cutover_world(world, monkeypatch, tmp_path)

    # Gap 2: deployed-version check (_require_deployed_checkout) rejects mismatched local HEAD.
    world.head['sha'] = 'unreleased_local_sha'
    with pytest.raises(SystemExit, match='is not the deployed controller source'):
        tool.reverse_cutover(env.make_args(tmp_path / 'rev_bad_head', execute=False))
    assert world.writes == []
    world.head['sha'] = 's'

    # Gap 4a: archived-table comparison during prepare rejects local --serving-table differing from GCS.
    tampered_table = tmp_path / 'tampered_prior_table.json'
    tampered_payload = deepcopy(env.prior_table)
    tampered_payload['payload_checksum'] = '0' * 64
    tampered_table.write_text(json.dumps(tampered_payload))
    out_tampered = tmp_path / 'rev_tampered_local'
    with pytest.raises(RuntimeError, match='stored_serving_table_differs'):
        tool.reverse_cutover(env.make_args(out_tampered, execute=False, serving_table=tampered_table))
    assert not (out_tampered / 'reverse-packet.json').exists()
    assert world.writes == []

    # Gap 4b: archived-table missing in GCS fails closed during prepare.
    saved_blob = env.blobs.pop(env.prior_table_path)
    out_missing = tmp_path / 'rev_missing_blob'
    with pytest.raises(RuntimeError, match='stored_serving_table_missing:'):
        tool.reverse_cutover(env.make_args(out_missing, execute=False))
    assert not (out_missing / 'reverse-packet.json').exists()
    env.blobs[env.prior_table_path] = saved_blob

    # Prepare a valid reverse-packet.json first to test packet-version and dry-run archived-table checks.
    rev_out = tmp_path / 'rev_prepared'
    tool.reverse_cutover(env.make_args(rev_out, execute=False))
    assert (rev_out / 'reverse-packet.json').is_file()

    # Gap 3: packet-version check rejects when deployed controller SHA changed after reverse-packet prepare.
    world.deployed['source_sha'] = 'newer_deployed_sha'
    world.head['sha'] = 'newer_deployed_sha'
    with pytest.raises(SystemExit, match='deployed controller source changed since reverse-packet prepare'):
        tool.reverse_cutover(Namespace(out=rev_out, execute=False))
    with pytest.raises(SystemExit, match='deployed controller source changed since reverse-packet prepare'):
        tool.reverse_cutover(Namespace(out=rev_out, execute=True))
    assert world.writes == []
    world.deployed['source_sha'] = 's'
    world.head['sha'] = 's'

    # Gap 4c: archived-table comparison during dry-run rejects if GCS archived blob drifted after prepare.
    env.blobs[env.prior_table_path] = b'{"drifted_archived_table": true}'
    with pytest.raises(RuntimeError, match='stored_serving_table_differs'):
        tool.reverse_cutover(Namespace(out=rev_out, execute=False))
    assert world.writes == []


def test_reverse_cutover_exits_nonzero_when_execute_returns_rollback_failed(world, monkeypatch, tmp_path):
    """CR r3 required #2: a failed execute_reverse_cutover must exit non-zero and record a receipt."""
    rev_out = tmp_path / 'rev_fail'
    rev_out.mkdir()
    pkt = deepcopy(world.packet)
    pkt['rollback'] = True
    r33_switch.seal(pkt)
    (rev_out / 'reverse-packet.json').write_text(json.dumps(pkt))
    world.learning.rows[pkt['ensemble_row']['artifact_id']] = {
        **pkt['ensemble_row'], 'state': 'archived', 'production_effect': 0,
    }
    monkeypatch.setattr(r33_switch, 'execute_reverse_cutover', lambda *a, **kw: {
        'status': 'rollback_failed',
        'already_completed': False,
        'failed_step': 'promotion',
        'error': 'reinstate_rejected',
        'unwound': True,
        'steps_completed': ['kv-config', 'admission', 'grant', 'r33-row'],
        'steps_unwound': ['grant', 'admission', 'kv-config'],
        'step_states': None,
        'receipts': {},
    })
    with pytest.raises(SystemExit, match='r33_switch:reverse_cutover_failed:promotion:reinstate_rejected'):
        tool.reverse_cutover(Namespace(out=rev_out, execute=True))
    receipt = json.loads((rev_out / 'reverse-cutover-01-receipt.json').read_text())
    assert receipt['status'] == 'rollback_failed' and receipt['unwound'] is True
