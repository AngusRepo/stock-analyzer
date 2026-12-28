"""Card #1031: tests for l4-policy-covariance-estimator-change-v1 (prepare-covariance-estimator).

Covers:
- Off (absent) -> On (constant_correlation_lw_v1) -> Rollback (absent, NOT rewritten to pairwise_fallback_v1):
  policy identities & receipts for all 3 steps, proving rollback restores exact prior identity.
- Chaining with OPB v3 in a single policy chain (fixed order, single authorization), both orders,
  and mid-chain failure atomicity (swapped/tampered/broken link rejects the whole chain).
- Unauthorized / mismatched authorization phrase blocking (prepare, grant, activate).
- Strict value allowlist, require_matched_risk_horizon=True guard, no-op rejection, smuggled field rejection.
- Manifest update notice printed without leaking raw trading:config values.
"""
from __future__ import annotations

from copy import deepcopy
import json
import sys

import pytest

from services.l4_distribution_runtime import distribution_policy_identity
from services.l4_policy_activation import (
    COVARIANCE_ESTIMATOR_SCHEMA,
    COVARIANCE_ESTIMATOR_VALUES,
    OPB_CHANGE_SCHEMA,
    chain_states,
    covariance_estimator_change_document,
    expected_configuration,
    next_covariance_estimator_policy,
    policy_grants,
    step_writes,
    validate_activation_chain,
    with_policy_activations,
)
from services.l4_release_packet import (
    POLICY_PACKET_SCHEMAS,
    prepare_policy_covariance_estimator_packet,
    prepare_policy_opb_packet,
)
from services.paired_nav_journal import digest
from test_l4_policy_activation import (
    R,
    T,
    _ActivateWorld,
    _prepare,
    _v2_world,
    _v3_opb,
)


def _sealed_v2_world(*, require_matched_risk_horizon=True, covariance_estimator=None, include_key=False):
    raw, merged, risk = _v2_world()
    sealed = {
        'schema_version': 'l4-sealed-execution-v1',
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
        'require_matched_risk_horizon': require_matched_risk_horizon,
        'minimum_covariance_windows': 20,
    }
    if include_key:
        sealed['covariance_estimator'] = covariance_estimator
    for cfg in (raw, merged):
        cfg['l4Distribution']['sealedExecution'] = deepcopy(sealed)
        l4 = cfg['l4Distribution']
        l4['opb']['approved_policy_identity'] = distribution_policy_identity(l4, l4['artifact']['l3_identity'])
    return raw, merged, risk


def _cov_packet(raw=None, merged=None, risk=None, estimator='constant_correlation_lw_v1',
                source_reference='Wei 12/28 AQ R1'):
    if raw is None:
        raw, merged, risk = _sealed_v2_world()
    return prepare_policy_covariance_estimator_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        covariance_estimator=estimator,
        engineering_receipt={'card': 1031, 'sha': 'a' * 40},
        source_reference=source_reference,
    )


def test_covariance_estimator_off_on_rollback_identities_and_no_rewrite_to_pairwise():
    raw, merged, risk = _sealed_v2_world()
    id_off = raw['l4Distribution']['opb']['approved_policy_identity']
    assert 'covariance_estimator' not in raw['l4Distribution']['sealedExecution']

    packet = _cov_packet(raw=raw, merged=merged, risk=risk, estimator='constant_correlation_lw_v1')
    assert packet['schema_version'] == 'l4-policy-covariance-estimator-packet-v1'
    assert packet['schema_version'] in POLICY_PACKET_SCHEMAS
    assert packet['activation']['schema_version'] == COVARIANCE_ESTIMATOR_SCHEMA
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['previous_policy_identity'] == id_off

    id_on = packet['approved_policy_identity']
    assert id_on != id_off
    assert packet['next_config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'
    assert packet['next_config']['l4Distribution']['opb']['approved_policy_identity'] == id_on
    assert packet['next_merged_config']['l4Distribution'] == packet['next_config']['l4Distribution']
    assert packet['next_risk_config'] == risk

    # Rollback restores exact prior config (absent covariance_estimator, NOT rewritten to pairwise_fallback_v1).
    assert packet['rollback_config'] == raw
    assert 'covariance_estimator' not in packet['rollback_config']['l4Distribution']['sealedExecution']
    assert packet['rollback_config']['l4Distribution']['opb']['approved_policy_identity'] == id_off

    # Proving why rollback MUST NOT rewrite to pairwise_fallback_v1: explicit pairwise_fallback_v1 has a 3rd identity.
    explicit_r0 = _cov_packet(
        raw=packet['next_config'],
        merged=packet['next_merged_config'],
        risk=packet['next_risk_config'],
        estimator='pairwise_fallback_v1',
    )
    id_explicit_r0 = explicit_r0['approved_policy_identity']
    assert id_explicit_r0 != id_off
    assert id_explicit_r0 != id_on

    # Step writes forward (S->P1) and rollback (P1->S).
    states = chain_states([packet])
    assert states[0] == {T: raw, R: risk}
    assert states[1] == {T: packet['next_config'], R: risk}
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])
    assert step_writes([packet], {T: packet['next_config'], R: risk}, 0) == (1, [(T, packet['next_config'], raw)])

    # Replay via expected_configuration reproduces next_merged_config exactly.
    t1, r1 = expected_configuration({'trading_config': merged, 'risk_config': risk}, packet['activation'])
    assert t1 == packet['next_merged_config']
    assert r1 == risk


@pytest.mark.parametrize('bad_value', [
    None, True, False, 0, 1, '', 'ledoit_wolf', 'R1', 'CONSTANT_CORRELATION_LW_V1', ['constant_correlation_lw_v1'],
])
def test_covariance_estimator_rejects_invalid_values(bad_value):
    _, merged, _ = _sealed_v2_world()
    with pytest.raises(ValueError, match='covariance_estimator_value'):
        next_covariance_estimator_policy(merged['l4Distribution'], bad_value)


def test_covariance_estimator_enforces_preconditions_and_rejects_noop():
    assert COVARIANCE_ESTIMATOR_VALUES == frozenset({'pairwise_fallback_v1', 'constant_correlation_lw_v1'})

    # R1 requires require_matched_risk_horizon=True.
    _, merged_unmatched, _ = _sealed_v2_world(require_matched_risk_horizon=False)
    with pytest.raises(ValueError, match='covariance_estimator_requires_matched_risk_horizon'):
        next_covariance_estimator_policy(merged_unmatched['l4Distribution'], 'constant_correlation_lw_v1')

    # Missing sealedExecution fails closed.
    _, merged_no_sealed, _ = _v2_world()
    merged_no_sealed['l4Distribution'].pop('sealedExecution', None)
    with pytest.raises(ValueError, match='covariance_estimator_sealed_execution_missing'):
        next_covariance_estimator_policy(merged_no_sealed['l4Distribution'], 'constant_correlation_lw_v1')

    # No-op rejected.
    _, merged_r1, _ = _sealed_v2_world(covariance_estimator='constant_correlation_lw_v1', include_key=True)
    with pytest.raises(ValueError, match='covariance_estimator_noop'):
        next_covariance_estimator_policy(merged_r1['l4Distribution'], 'constant_correlation_lw_v1')

    # Corrupted source policy identity rejected.
    _, merged_bad_id, _ = _sealed_v2_world()
    merged_bad_id['l4Distribution']['opb']['approved_policy_identity'] = '0' * 64
    with pytest.raises(ValueError, match='covariance_estimator_source_identity'):
        next_covariance_estimator_policy(merged_bad_id['l4Distribution'], 'constant_correlation_lw_v1')

    # Missing/whitespace source_reference rejected.
    _, merged, _ = _sealed_v2_world()
    for bad_ref in ('', '   ', None):
        with pytest.raises(ValueError, match='review_reference'):
            covariance_estimator_change_document(
                merged,
                covariance_estimator='constant_correlation_lw_v1',
                engineering_receipt_checksum='e' * 64,
                source_reference=bad_ref,
            )


def test_covariance_estimator_chains_with_opb_in_fixed_order_and_fails_atomically_on_mid_chain_error():
    raw, merged, risk = _sealed_v2_world()
    flags = {'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': 'false',
                                                       'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}
    before = {'trading_config': merged, 'risk_config': risk}

    def after(trading, r=risk):
        return {'trading_config': deepcopy(trading), 'risk_config': deepcopy(r), **deepcopy(flags)}

    # Order 1: OPB v3 first -> R1 second (1/11 cutover chain).
    p1_opb = prepare_policy_opb_packet(
        raw_config=raw, merged_config=merged, risk_config=risk,
        opb=_v3_opb(), engineering_receipt={'r': 1}, source_reference='Wei 12/28 AQ 1/11',
    )
    p2_r1 = prepare_policy_covariance_estimator_packet(
        raw_config=p1_opb['next_config'], merged_config=p1_opb['next_merged_config'],
        risk_config=p1_opb['next_risk_config'], covariance_estimator='constant_correlation_lw_v1',
        engineering_receipt={'r': 2}, source_reference='Wei 12/28 AQ 1/11',
    )
    chain = [p1_opb['activation'], p2_r1['activation']]
    good = after(p2_r1['next_merged_config'])
    validate_activation_chain(before, good, chain)
    assert good['trading_config'] == merged

    manifest, behavior = with_policy_activations({}, {'runtime_admission': 'S'}, chain=chain, keys=['P1', 'P2'])
    assert [a['schema_version'] for a in manifest['policy_activations']] == [OPB_CHANGE_SCHEMA, COVARIANCE_ESTIMATOR_SCHEMA]
    assert behavior['policy_runtime_admissions'] == ['P1', 'P2']

    # Order 2: R1 first -> OPB v3 second also composes cleanly.
    q1_r1 = prepare_policy_covariance_estimator_packet(
        raw_config=raw, merged_config=merged, risk_config=risk,
        covariance_estimator='constant_correlation_lw_v1',
        engineering_receipt={'r': 1}, source_reference='Wei 12/28 AQ 1/11',
    )
    q2_opb = prepare_policy_opb_packet(
        raw_config=q1_r1['next_config'], merged_config=q1_r1['next_merged_config'],
        risk_config=q1_r1['next_risk_config'], opb=_v3_opb(),
        engineering_receipt={'r': 2}, source_reference='Wei 12/28 AQ 1/11',
    )
    assert q2_opb['next_config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'
    validate_activation_chain(before, after(q2_opb['next_merged_config']), [q1_r1['activation'], q2_opb['activation']])

    # Mid-chain failure #1: swapped order rejected atomically (nothing restored/admitted).
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(p2_r1['next_merged_config']), [p2_r1['activation'], p1_opb['activation']])

    # Mid-chain failure #2: tampered second activation (bad estimator or tampered checksum) rejects whole chain.
    bad_step2 = {**deepcopy(p2_r1['activation']), 'covariance_estimator': 'bogus_v9'}
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(p2_r1['next_merged_config']), [p1_opb['activation'], bad_step2])

    # Mid-chain failure #3: smuggled extra change alongside covariance_estimator rejected atomically.
    smuggled = deepcopy(p2_r1['next_merged_config'])
    smuggled['l4Distribution']['sealedExecution']['minimum_covariance_windows'] = 10
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(smuggled), chain)

    smuggled_constraint = deepcopy(p2_r1['next_merged_config'])
    smuggled_constraint['l4Distribution']['constraints']['risk_aversion'] = 99.0
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(smuggled_constraint), chain)

    smuggled_risk = deepcopy(risk)
    smuggled_risk['position']['maxSingleNamePct'] = 0.50
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(p2_r1['next_merged_config'], smuggled_risk), chain)


def _cov_activate_world(tmp_path, monkeypatch, *, at, authorization='Wei 12/28 AQ 換，1/11 一起上'):
    from services import active8_nav_adoption, active8_paper_admission
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    raw, merged, risk = _sealed_v2_world()
    packet = _cov_packet(raw=raw, merged=merged, risk=risk)
    world.chain, world.states = [packet], chain_states([packet])
    source = {
        'admission': {'a': 1},
        'source_reference': authorization,
        'approval_checksum': 's' * 64,
        'configuration': {'trading_config': merged, 'risk_config': risk},
    }
    p1 = {
        'admission': {'a': 1},
        'source_reference': authorization,
        'approval_checksum': 'p' * 64,
        'configuration': {'trading_config': packet['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(packet['activation'])]},
    }
    world.grants = [source, p1]
    (world.controller / 'services/native_execution_behavior_release.json').write_text(
        json.dumps({
            'runtime_admission': 'grant:s',
            'policy_runtime_admissions': ['grant:p1'],
            'authorization': authorization,
        }),
        encoding='utf-8',
    )
    world.kv = {'grant:s': source, 'grant:p1': p1, **json.loads(json.dumps(world.states[at]))}
    (world.out / 'policy-chain.json').write_text(json.dumps(world.chain), encoding='utf-8')
    (world.out / 'policy-grants.json').write_text(json.dumps([p1]), encoding='utf-8')
    live = lambda: (p1 if world.kv['trading:config'] == packet['next_config'] else source)
    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live())
    return world, packet, raw


def test_activate_off_to_on_to_rollback_receipts_identities_and_manifest_notice(tmp_path, monkeypatch, capsys):
    auth = 'Wei 12/28 AQ 換，1/11 一起上'
    world, packet, raw = _cov_activate_world(tmp_path, monkeypatch, at=0, authorization=auth)
    id_off = raw['l4Distribution']['opb']['approved_policy_identity']
    id_on = packet['approved_policy_identity']
    assert id_off != id_on

    # Step 1: off -> on (S -> P1) with matching authorization phrase.
    base_argv = list(sys.argv)
    sys.argv = [*base_argv, '--authorization', auth, '--to', '1', '--execute']
    world.sync_admission()
    world.tool.main()
    out_on = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    receipt_on = world.receipt('activation-source-P1-receipt.json')
    assert receipt_on['status'] == 'config_written_readback_verified'
    assert receipt_on['manifest_update_required']['file'] == 'config/kv/manifest.json'
    assert receipt_on['manifest_update_required']['update_fields'] == ['keys.trading:config.digest']
    assert out_on['manifest_update_required']['changed_config_path'] == 'l4Distribution.sealedExecution.covariance_estimator'
    assert world.kv['trading:config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'
    assert world.kv['trading:config']['l4Distribution']['opb']['approved_policy_identity'] == id_on

    # Step 2: on -> rollback (P1 -> source), restoring absent covariance_estimator and exact id_off.
    sys.argv = [*base_argv, '--authorization', auth, '--to', 'source', '--execute']
    world.tool.main()
    capsys.readouterr()
    receipt_rb = world.receipt('activation-P1-source-receipt.json')
    assert receipt_rb['status'] == 'config_written_readback_verified'
    assert world.kv['trading:config'] == raw
    assert 'covariance_estimator' not in world.kv['trading:config']['l4Distribution']['sealedExecution']
    assert world.kv['trading:config']['l4Distribution']['opb']['approved_policy_identity'] == id_off


def test_activate_blocks_unauthorized_and_mismatched_authorization_phrase(tmp_path, monkeypatch):
    auth = 'Wei 12/28 AQ 換，1/11 一起上'
    world, _, raw = _cov_activate_world(tmp_path, monkeypatch, at=0, authorization=auth)
    base_argv = list(sys.argv)
    world.sync_admission()

    # Mismatched authorization phrase -> blocked before any KV write.
    sys.argv = [*base_argv, '--authorization', 'wrong phrase', '--to', '1', '--execute']
    with pytest.raises(RuntimeError, match='activation_authorization_mismatch'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # Empty authorization phrase -> blocked before any KV write.
    sys.argv = [*base_argv, '--authorization', '', '--to', '1', '--execute']
    with pytest.raises(RuntimeError, match='activation_authorization_mismatch'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # Missing --admission-dir (unauthorized) -> blocked.
    sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--to', '1', '--execute']
    with pytest.raises(SystemExit, match='needs --admission-dir'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # Tampered s_grant source_reference vs behavior authorization -> blocked.
    world.grants[0]['source_reference'] = 'other authorization'
    world.sync_admission()
    sys.argv = [*base_argv, '--to', '1', '--execute']
    with pytest.raises(RuntimeError, match='admission_authorization_mismatch'):
        world.tool.main()
    assert world.kv['trading:config'] == raw


def test_prepare_covariance_estimator_cli_prints_manifest_fields_without_raw_values(tmp_path, monkeypatch, capsys):
    from services import worker_config_client
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _sealed_v2_world()
    sentinel = 'SECRET_CONFIG_SENTINEL_DO_NOT_PRINT'
    raw['fees'] = {'commission': 0.001425, 'sentinel': sentinel}
    merged['fees'] = {'commission': 0.001425, 'sentinel': sentinel}
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]

    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base,
        '--covariance-estimator', 'constant_correlation_lw_v1',
    ])
    tool.main()
    stdout = capsys.readouterr().out
    assert sentinel not in stdout
    payload = json.loads(stdout)
    assert payload['status'] == 'prepared_locally'
    assert payload['cloud_writes'] == 0
    assert payload['covariance_estimator'] == 'constant_correlation_lw_v1'
    assert payload['previous_policy_identity'] != payload['next_policy_identity']
    assert payload['manifest_update_required']['file'] == 'config/kv/manifest.json'
    assert payload['manifest_update_required']['update_fields'] == ['keys.trading:config.digest']
    assert payload['manifest_update_required']['changed_config_path'] == 'l4Distribution.sealedExecution.covariance_estimator'

    # Unauthorized prepare (whitespace source_reference) is refused.
    (out / 'policy-chain.json').unlink()
    bad_base = list(base)
    bad_base[bad_base.index('--source-reference') + 1] = '   '
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *bad_base,
        '--covariance-estimator', 'constant_correlation_lw_v1',
    ])
    with pytest.raises(SystemExit, match='needs --engineering-receipt and --source-reference'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()


from test_strategy_nav_runtime_approval import (CLOCK, RISK_DEFAULTS, V1_POLICY, seal,  # noqa: E402,F401
                                                validate_runtime_approval, source_grant, native_runner)


def test_covariance_estimator_and_opb_chain_validates_on_real_grant_path(source_grant):
    from services.l4_policy_activation import activation_document, opb_change_document
    admission, approval, manifest = source_grant
    prior = approval['prior_runtime_approval']
    config = prior['configuration']
    v1 = deepcopy(V1_POLICY)
    v1['sealedExecution'] = {
        'schema_version': 'l4-sealed-execution-v1',
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
        'require_matched_risk_horizon': True,
        'minimum_covariance_windows': 20,
    }
    trading = {**config['trading_config'], 'l4Distribution': v1,
               'position': {'maxPctOfPortfolio': .25, 'maxPositions': 5},
               'circuit': {'maxPositionPct': .08, 'highVolReducedPosPct': .04}}
    risk = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
            'position': {'maxSingleNamePct': .25}, 'order': {}}
    _, v2_trading, v2_risk = activation_document(
        trading, risk, lookback=252, cost_objective='entry_round_trip_v1',
        risk_defaults=RISK_DEFAULTS, engineering_receipt_checksum='c' * 64, source_reference='S',
    )
    config['trading_config'], config['risk_config'] = v2_trading, v2_risk
    config['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    seal(prior)
    manifest['prior_approval_checksum'] = prior['approval_checksum']
    manifest['prior_configuration_checksum'] = digest(config)
    for name in ('trading_config', 'risk_config'):
        approval['configuration'][name] = deepcopy(config[name])
    approval['configuration']['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'

    a1, t1 = opb_change_document(
        v2_trading, opb=_v3_opb(),
        engineering_receipt_checksum='d' * 64, source_reference='Wei 12/28 AQ 1/11',
    )
    a2, t2 = covariance_estimator_change_document(
        t1, covariance_estimator='constant_correlation_lw_v1',
        engineering_receipt_checksum='e' * 64, source_reference='Wei 12/28 AQ 1/11',
    )
    manifest['policy_activations'] = [a1, a2]
    approval['approved_strategy_nav_source_change']['release_manifest_checksum'] = digest(manifest)
    source = seal(approval)
    p1, p2 = policy_grants(source, [
        {'activation': a1, 'next_merged_config': t1, 'next_risk_config': deepcopy(v2_risk)},
        {'activation': a2, 'next_merged_config': t2, 'next_risk_config': deepcopy(v2_risk)},
    ])
    assert validate_runtime_approval(source, admission, now=CLOCK) == source
    assert validate_runtime_approval(p1, admission, now=CLOCK) == p1
    assert validate_runtime_approval(p2, admission, now=CLOCK) == p2
    assert 'covariance_estimator' not in source['configuration']['trading_config']['l4Distribution']['sealedExecution']
    assert p2['configuration']['trading_config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'

    # Tampered P2 (smuggled extra field) fails closed on real grant validator.
    tampered = deepcopy(p2)
    tampered['configuration']['trading_config']['position']['maxPositions'] = 9
    seal(tampered)
    with pytest.raises(RuntimeError):
        validate_runtime_approval(tampered, admission, now=CLOCK)
