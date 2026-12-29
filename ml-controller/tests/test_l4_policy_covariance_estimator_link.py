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
from pathlib import Path
import re
import subprocess
import sys

import pytest

REPO = Path(__file__).resolve().parents[2]
_BASE_TRADING_CONFIG_TS = (REPO / 'worker/src/lib/tradingConfig.ts').read_text(encoding='utf-8')
# Strip covariance_estimator / delistingAutoSell so negative tests work both before and after PR #1003/#996 merge.
UNSUPPORTED_TRADING_CONFIG_TS = re.sub(
    r",?\s*'covariance_estimator'",
    '',
    re.sub(
        r'function\s+resolveDelistingAutoSellConfig\b',
        'function _removedResolveDelistingAutoSellConfig',
        re.sub(r'^\s*delistingAutoSell\??:.*$', '', _BASE_TRADING_CONFIG_TS, flags=re.M),
    ),
)
PR1003_TRADING_CONFIG_TS = (
    UNSUPPORTED_TRADING_CONFIG_TS.replace(
        "const keys=new Set(['schema_version','rotation_mode','expiry',",
        "const keys=new Set(['covariance_estimator','schema_version','rotation_mode','expiry',",
        1,
    )
)
PR996_AND_PR1003_TRADING_CONFIG_TS = PR1003_TRADING_CONFIG_TS.replace(
    '  mlTraining?: MlTrainingConfig\n',
    '  mlTraining?: MlTrainingConfig\n  delistingAutoSell?: DelistingAutoSellConfig\n',
    1,
).replace(
    'export interface MlTrainingConfig {\n  priceLookbackSessions: number\n}',
    'export interface MlTrainingConfig {\n  priceLookbackSessions: number\n}\n\nexport interface DelistingAutoSellConfig {\n  enabled?: boolean\n}',
    1,
).replace(
    'function mergeConfig(partial: Partial<any>): TradingConfig {',
    'export function resolveDelistingAutoSellConfig(raw: unknown) { return { values: { enabled: true }, warnings: [], source: "trading:config" } }\nfunction mergeConfig(partial: Partial<any>): TradingConfig {\n  const resolvedDelistingAutoSell = resolveDelistingAutoSellConfig(partial.delistingAutoSell)',
    1,
)


def _enable_worker_health(monkeypatch, tool, *, live_sha='a' * 40, ts_text=PR1003_TRADING_CONFIG_TS):
    """Wrap mocked runtime_context.request to serve /api/health and stub git show for the mocked live SHA."""
    orig_request = sys.modules['runtime_context'].request

    def wrapped_request(url, *, method='GET', body=None, headers=None, timeout=120):
        if url.endswith('/api/health') and method == 'GET':
            return {'http_status': 200, 'body': {'ok': True, 'provenance': {'sourceSha': live_sha}}}
        return orig_request(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = wrapped_request
    monkeypatch.setattr(tool, 'read_worker_trading_config_at_sha', lambda sha, repo=REPO: ts_text)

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
    _enable_worker_health(monkeypatch, world.tool, ts_text=PR1003_TRADING_CONFIG_TS)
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
    _enable_worker_health(monkeypatch, tool, ts_text=PR1003_TRADING_CONFIG_TS)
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


# --- CR r1 Mutation M5 + SA #2 (post-model-cutover remove-field rollback) -------------------------

def test_covariance_estimator_rejects_forged_previous_policy_identity_mutation_m5():
    """CR r1 suggestion #3 (Mutation M5): forging previous_policy_identity must fail even if checksums match."""
    raw, merged, risk = _sealed_v2_world()
    packet = _cov_packet(raw=raw, merged=merged, risk=risk, estimator='constant_correlation_lw_v1')
    forged = {**deepcopy(packet['activation']), 'previous_policy_identity': '0' * 64}
    with pytest.raises(ValueError, match='covariance_estimator_change'):
        expected_configuration({'trading_config': merged, 'risk_config': risk}, forged)

    forged_prev_est = {**deepcopy(packet['activation']), 'previous_covariance_estimator': 'pairwise_fallback_v1'}
    with pytest.raises(ValueError, match='covariance_estimator_change'):
        expected_configuration({'trading_config': merged, 'risk_config': risk}, forged_prev_est)


def test_sa2_remove_covariance_estimator_after_model_cutover_restores_exact_pre_enable_identity(
    source_grant, tmp_path, monkeypatch, capsys
):
    """SA #2: after a monthly model cutover while R1 is enabled, old chain rollback fails with drift;
    removing covariance_estimator via --remove-covariance-estimator produces the EXACT pre-enable
    policy identity for that model (NOT explicit pairwise_fallback_v1)."""
    from services import worker_config_client
    from services.l4_policy_activation import activation_document

    # 1. Simulate a post-model-cutover policy (new model checksum + new l3_identity):
    #    - Pre-enable (absent covariance_estimator) -> id_pre_enable
    #    - Enabled (constant_correlation_lw_v1)     -> id_r1_on
    #    - Explicit pairwise_fallback_v1            -> id_explicit_r0 (FORBIDDEN for rollback)
    raw_new_model_absent, merged_new_model_absent, risk = _sealed_v2_world()
    for cfg in (raw_new_model_absent, merged_new_model_absent):
        cfg['l4Distribution']['artifact']['model_checksum'] = '9' * 64
        cfg['l4Distribution']['artifact']['l3_identity']['artifact_id'] = 'r33-post-cutover-20260111'
        l4 = cfg['l4Distribution']
        l4['opb']['approved_policy_identity'] = distribution_policy_identity(l4, l4['artifact']['l3_identity'])
    id_pre_enable = raw_new_model_absent['l4Distribution']['opb']['approved_policy_identity']

    # Old pre-cutover chain cannot roll back after model cutover (reproduces CR r1 finding).
    old_raw, old_merged, old_risk = _sealed_v2_world()
    old_packet = _cov_packet(raw=old_raw, merged=old_merged, risk=old_risk, estimator='constant_correlation_lw_v1')
    enabled_after_cutover = _cov_packet(
        raw=raw_new_model_absent, merged=merged_new_model_absent, risk=risk,
        estimator='constant_correlation_lw_v1',
    )
    raw_post_cutover_r1 = enabled_after_cutover['next_config']
    merged_post_cutover_r1 = enabled_after_cutover['next_merged_config']
    id_r1_on = enabled_after_cutover['approved_policy_identity']
    assert id_r1_on != id_pre_enable
    with pytest.raises(ValueError, match='production_config_drift_or_step_not_adjacent'):
        step_writes([old_packet], {T: raw_post_cutover_r1, R: risk}, 0)

    # Explicit pairwise_fallback_v1 produces a DIFFERENT identity (proving why rewrite is forbidden).
    explicit_r0 = _cov_packet(
        raw=raw_post_cutover_r1, merged=merged_post_cutover_r1, risk=risk,
        estimator='pairwise_fallback_v1',
    )
    assert explicit_r0['approved_policy_identity'] != id_pre_enable

    # 2. SA #2 remove-field mode restores the EXACT pre-enable policy identity!
    remove_packet = prepare_policy_covariance_estimator_packet(
        raw_config=raw_post_cutover_r1,
        merged_config=merged_post_cutover_r1,
        risk_config=risk,
        remove=True,
        engineering_receipt={'card': 1031, 'sa': 2},
        source_reference='Wei SA #2 rollback remove field',
    )
    assert remove_packet['activation']['action'] == 'remove'
    assert remove_packet['activation']['covariance_estimator'] is None
    assert remove_packet['activation']['previous_covariance_estimator'] == 'constant_correlation_lw_v1'
    assert 'covariance_estimator' not in remove_packet['next_config']['l4Distribution']['sealedExecution']
    assert remove_packet['approved_policy_identity'] == id_pre_enable
    assert remove_packet['next_config'] == raw_new_model_absent
    assert remove_packet['next_merged_config'] == merged_new_model_absent

    # Reject removing when already absent, or passing both value and remove=True, or tampered action.
    with pytest.raises(ValueError, match='covariance_estimator_absent_nothing_to_remove'):
        next_covariance_estimator_policy(merged_new_model_absent['l4Distribution'], None, remove=True)
    with pytest.raises(ValueError, match='covariance_estimator_value'):
        next_covariance_estimator_policy(merged_post_cutover_r1['l4Distribution'], 'pairwise_fallback_v1', remove=True)
    tampered_remove = {**deepcopy(remove_packet['activation']), 'covariance_estimator': 'pairwise_fallback_v1'}
    with pytest.raises(ValueError, match='covariance_estimator_change'):
        expected_configuration({'trading_config': merged_post_cutover_r1, 'risk_config': risk}, tampered_remove)
    tampered_action = {**deepcopy(remove_packet['activation']), 'action': 'bogus'}
    with pytest.raises(ValueError, match='covariance_estimator_change'):
        expected_configuration({'trading_config': merged_post_cutover_r1, 'risk_config': risk}, tampered_action)

    # 3. Validate remove-field link on the REAL grant validator (validate_runtime_approval).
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
    risk_s = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
              'position': {'maxSingleNamePct': .25}, 'order': {}}
    _, v2_absent, v2_risk = activation_document(
        trading, risk_s, lookback=252, cost_objective='entry_round_trip_v1',
        risk_defaults=RISK_DEFAULTS, engineering_receipt_checksum='c' * 64, source_reference='S',
    )
    id_v2_absent = v2_absent['l4Distribution']['opb']['approved_policy_identity']
    _, v2_with_r1 = covariance_estimator_change_document(
        v2_absent, covariance_estimator='constant_correlation_lw_v1',
        engineering_receipt_checksum='d' * 64, source_reference='enable R1',
    )
    # Start a new grant chain from v2_with_r1 (simulating post-cutover live state with R1 enabled).
    config['trading_config'], config['risk_config'] = deepcopy(v2_with_r1), deepcopy(v2_risk)
    config['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    seal(prior)
    manifest['prior_approval_checksum'] = prior['approval_checksum']
    manifest['prior_configuration_checksum'] = digest(config)
    for name in ('trading_config', 'risk_config'):
        approval['configuration'][name] = deepcopy(config[name])
    approval['configuration']['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    a_rm, t_rm = covariance_estimator_change_document(
        v2_with_r1, remove=True,
        engineering_receipt_checksum='e' * 64, source_reference='Wei SA #2 remove R1',
    )
    assert t_rm['l4Distribution']['opb']['approved_policy_identity'] == id_v2_absent
    assert 'covariance_estimator' not in t_rm['l4Distribution']['sealedExecution']
    manifest['policy_activations'] = [a_rm]
    approval['approved_strategy_nav_source_change']['release_manifest_checksum'] = digest(manifest)
    s_post = seal(approval)
    (p1_rm,) = policy_grants(s_post, [{'activation': a_rm, 'next_merged_config': t_rm, 'next_risk_config': deepcopy(v2_risk)}])
    assert validate_runtime_approval(s_post, admission, now=CLOCK) == s_post
    assert validate_runtime_approval(p1_rm, admission, now=CLOCK) == p1_rm

    # 4. CLI --remove-covariance-estimator works & rejects mutually exclusive/missing flags.
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    kv = {'trading:config': raw_post_cutover_r1, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config',
                        lambda *a, **kw: json.loads(json.dumps(merged_post_cutover_r1)))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]

    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base, '--remove-covariance-estimator',
    ])
    tool.main()
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out['action'] == 'remove'
    assert cli_out['covariance_estimator'] is None
    assert cli_out['next_policy_identity'] == id_pre_enable

    # Passing both flags or neither flag fails closed.
    for bad_flags in (
        ['--covariance-estimator', 'pairwise_fallback_v1', '--remove-covariance-estimator'],
        [],
    ):
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-covariance-estimator', *base, *bad_flags])
        with pytest.raises(SystemExit, match='exactly one of --covariance-estimator or --remove-covariance-estimator'):
            tool.main()


# --- SA #1 (activate-chain atomic preflight + auto reverse rollback) & SA #3 (1/11 -> 1/15 chain) --

def _post_111_three_step_world(tmp_path, monkeypatch, *, authorization='Wei 1/11 cutover chain'):
    """Post-1/11 model-cutover 3-step chain:
      P1: OPB v3
      P2: covariance_estimator = constant_correlation_lw_v1
      P3: delistingAutoSell.enabled = false (staged for 1/15 trial emergency disable; NOT activated on 1/11)
    """
    from services import active8_nav_adoption, active8_paper_admission
    from services.l4_release_packet import prepare_policy_delisting_auto_sell_packet

    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    raw, merged, risk = _sealed_v2_world()
    p1 = prepare_policy_opb_packet(
        raw_config=raw, merged_config=merged, risk_config=risk,
        opb=_v3_opb(), engineering_receipt={'step': 1}, source_reference=authorization,
    )
    p2 = prepare_policy_covariance_estimator_packet(
        raw_config=p1['next_config'], merged_config=p1['next_merged_config'], risk_config=p1['next_risk_config'],
        covariance_estimator='constant_correlation_lw_v1',
        engineering_receipt={'step': 2}, source_reference=authorization,
    )
    p3 = prepare_policy_delisting_auto_sell_packet(
        raw_config=p2['next_config'], merged_config=p2['next_merged_config'], risk_config=p2['next_risk_config'],
        enabled=False, engineering_receipt={'step': 3}, source_reference=authorization,
    )
    world.chain = [p1, p2, p3]
    world.states = chain_states(world.chain)
    source = {
        'admission': {'a': 1}, 'source_reference': authorization, 'approval_checksum': '0' * 64,
        'configuration': {'trading_config': merged, 'risk_config': risk},
    }
    g1 = {
        'admission': {'a': 1}, 'source_reference': authorization, 'approval_checksum': '1' * 64,
        'configuration': {'trading_config': p1['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1['activation'])]},
    }
    g2 = {
        'admission': {'a': 1}, 'source_reference': authorization, 'approval_checksum': '2' * 64,
        'configuration': {'trading_config': p2['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1['activation']), digest(p2['activation'])]},
    }
    g3 = {
        'admission': {'a': 1}, 'source_reference': authorization, 'approval_checksum': '3' * 64,
        'configuration': {'trading_config': p3['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [
            digest(p1['activation']), digest(p2['activation']), digest(p3['activation']),
        ]},
    }
    world.grants = [source, g1, g2, g3]
    (world.controller / 'services/native_execution_behavior_release.json').write_text(
        json.dumps({
            'runtime_admission': 'grant:s',
            'policy_runtime_admissions': ['grant:p1', 'grant:p2', 'grant:p3'],
            'authorization': authorization,
        }),
        encoding='utf-8',
    )
    world.kv = {'grant:s': source, 'grant:p1': g1, 'grant:p2': g2, 'grant:p3': g3,
                **json.loads(json.dumps(world.states[0]))}
    (world.out / 'policy-chain.json').write_text(json.dumps(world.chain), encoding='utf-8')
    (world.out / 'policy-grants.json').write_text(json.dumps([g1, g2, g3]), encoding='utf-8')

    def live():
        for idx, state in enumerate(world.states):
            if world.kv['trading:config'] == state['trading:config']:
                return world.grants[idx]
        raise AssertionError('unexpected KV state')

    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live())
    _enable_worker_health(monkeypatch, world.tool, ts_text=PR996_AND_PR1003_TRADING_CONFIG_TS)
    world.sync_admission()
    return world, raw


def test_sa1_and_sa3_post_111_chain_activates_p1_p2_atomically_and_stages_p3_for_115_emergency(
    tmp_path, monkeypatch, capsys
):
    """SA #1 + SA #3: on 1/11 after model cutover, activate-chain --to 2 activates OPB + R1 atomically
    while delistingAutoSell stays ON (absent) and P3 is pre-staged for instant 1/15 disable."""
    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    base_cmd = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth]

    # Dry-run preflight simulates both steps without writing KV.
    sys.argv = [*base_cmd, '--to', '2']
    world.tool.main()
    dry = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert dry['mode'] == 'dry_run' and dry['preflight_passed'] is True
    assert [(s['from'], s['to']) for s in dry['steps']] == [('source', 'P1'), ('P1', 'P2')]
    assert world.kv['trading:config'] == raw

    # Execute 1/11 chain S -> P1 -> P2 (leaves P3 staged for 1/15).
    sys.argv = [*base_cmd, '--to', '2', '--execute']
    world.tool.main()
    done = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert done['status'] == 'config_written_readback_verified'
    assert done['from'] == 'source' and done['to'] == 'P2'
    assert [(s['from'], s['to']) for s in done['completed_steps']] == [('source', 'P1'), ('P1', 'P2')]
    assert world.kv['trading:config']['l4Distribution']['opb']['schema_version'] == 'l4-opb-selection-arms-v3'
    assert world.kv['trading:config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'
    assert 'delistingAutoSell' not in world.kv['trading:config']  # still default ON

    # On 1/15 incident: P3 is already staged -> instant one-step disable, preserving OPB + R1.
    sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '3', '--execute']
    world.tool.main()
    out_p3 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out_p3['status'] == 'config_written_readback_verified'
    assert world.kv['trading:config']['delistingAutoSell'] == {'enabled': False}
    assert world.kv['trading:config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'

    # Rollback P3 -> P2 restores default ON without touching OPB + R1.
    sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    world.tool.main()
    capsys.readouterr()
    assert 'delistingAutoSell' not in world.kv['trading:config']
    assert world.kv['trading:config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'


def test_sa1_activate_chain_step2_failure_auto_rolls_back_step1_with_readback(tmp_path, monkeypatch):
    """SA #1: when step 2 fails mid-chain, step 1 MUST NOT remain applied; automatic reverse rollback
    restores source with full readback and exits non-zero."""
    from services import active8_paper_admission

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_verify = active8_paper_admission.verify_active_approval
    calls = {'n': 0}

    def fail_on_step2_verify(adm):
        calls['n'] += 1
        # Call 1 = step 1 (P1) passes; Call 2 = step 2 (P2) fails post-write verification!
        if calls['n'] == 2:
            raise RuntimeError('simulated_step2_verification_failure')
        return orig_verify(adm)

    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', fail_on_step2_verify)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match=r'chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()

    # Step 1 is NOT left behind: KV is byte-identical to source (pre-chain)!
    assert world.kv['trading:config'] == raw
    assert 'covariance_estimator' not in world.kv['trading:config']['l4Distribution']['sealedExecution']
    assert world.kv['trading:config']['l4Distribution']['opb']['schema_version'] != 'l4-opb-selection-arms-v3'
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert receipt['status'] == 'rolled_back_after_step_failure'
    assert receipt['failed_step'] == 'P1->P2'
    assert receipt['rolled_back_to'] == 'source'
    assert [(r['from'], r['to'], r['status']) for r in receipt['rollback_steps']] == [
        ('P2', 'P1', 'rolled_back_readback_verified'),
        ('P1', 'source', 'rolled_back_readback_verified'),
    ]


def test_sa1_activate_chain_rollback_failure_exits_nonzero_and_reports_exact_stopped_step(tmp_path, monkeypatch, capsys):
    """SA #1: if automatic reverse rollback also fails, exits non-zero and explicitly reports stopped_at."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, _ = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_request = sys.modules['runtime_context'].request
    p1_cfg = world.states[1]['trading:config']
    p2_cfg = world.states[2]['trading:config']
    p3_cfg = world.states[3]['trading:config']
    failed_p3_once = {'done': False}

    def failing_request(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            # Step 3 write fails; rollback P3->P2 succeeds (still at P2); rollback P2->P1 fails -> stopped_at=P2!
            if key == 'trading:config' and body == p3_cfg and not failed_p3_once['done']:
                failed_p3_once['done'] = True
                return {'http_status': 500, 'body': {'success': False}}
            if key == 'trading:config' and body == p1_cfg and failed_p3_once['done']:
                return {'http_status': 500, 'body': {'success': False}}
        return orig_request(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = failing_request
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '3', '--execute']
    with pytest.raises(RuntimeError, match=r'chain_rollback_failed:failed_step=P2->P3:rollback_failed_at=P2->P1:stopped_at=P2'):
        world.tool.main()

    err = capsys.readouterr().err
    assert '"stopped_at": "P2"' in err
    assert world.kv['trading:config'] == p2_cfg
    receipt = world.receipt('activation-chain-source-P3-receipt.json')
    assert receipt['status'] == 'rollback_failed'
    assert receipt['failed_step'] == 'P2->P3'
    assert receipt['rollback_failed_step'] == 'P2->P1'
    assert receipt['stopped_at'] == 'P2'


@pytest.mark.parametrize('failure', ['foreign_write', 'verify_down', 'ctrl_c'])
def test_sa1_rollback_never_leaves_step1_or_overwrites_another_writer(tmp_path, monkeypatch, failure):
    """Step 2 fails for good: this run's values all go back, but a value another writer put there stays."""
    from services import active8_paper_admission

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    foreign = {**json.loads(json.dumps(world.states[1]['trading:config'])), 'otherWriter': {'v': 1}}
    orig_verify = active8_paper_admission.verify_active_approval
    calls = {'n': 0}

    def verify(adm):
        calls['n'] += 1
        if calls['n'] == 1:
            return orig_verify(adm)
        if failure == 'ctrl_c' and calls['n'] > 2:
            return orig_verify(adm)
        if failure == 'foreign_write':
            world.kv['trading:config'] = json.loads(json.dumps(foreign))
        raise KeyboardInterrupt() if failure == 'ctrl_c' else RuntimeError('verify_down')

    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', verify)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    status, stopped, kv = {
        'foreign_write': ('rollback_failed', None, foreign),
        'verify_down': ('rollback_unverified', 'source', raw),
        'ctrl_c': ('rolled_back_after_step_failure', 'source', raw),
    }[failure]
    with pytest.raises(RuntimeError):
        world.tool.main()
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert world.kv['trading:config'] == kv
    assert receipt['status'] == status
    if stopped:
        assert receipt['stopped_at'] == stopped
    else:
        assert 'unknown' in receipt['stopped_at']
        assert 'production_config_changed_before_rollback_write' in receipt['rollback_failure_reason']


def test_sa1_chain_rechecks_live_value_before_each_step_write(tmp_path, monkeypatch):
    """trading:config moved by another writer between P1 and P2: no P2 write and no rollback over it."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, _ = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    foreign = {**json.loads(json.dumps(world.states[1]['trading:config'])), 'otherWriter': {'v': 1}}
    orig_request = sys.modules['runtime_context'].request
    index_writes = {'n': 0}

    def request(url, *, method='GET', body=None, headers=None, timeout=120):
        reply = orig_request(url, method=method, body=body, headers=headers, timeout=timeout)
        if method == 'PUT' and unquote(url.split('/values/')[1].split('?')[0]) == 'trading:config:snapshot_index':
            index_writes['n'] += 1
            if index_writes['n'] == 2:   # snapshot of step 2 written, step 2 itself not yet
                world.kv['trading:config'] = json.loads(json.dumps(foreign))
        return reply

    sys.modules['runtime_context'].request = request
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_rollback_failed:failed_step=P1->P2'):
        world.tool.main()
    assert world.kv['trading:config'] == foreign
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert receipt['failure_reason'].startswith('production_config_changed_before_write')


def test_sa1_and_sa3_command_help_documents_fixed_111_order_and_115_delisting_placement():
    """SA #1 & SA #3: --help / docstring documents 1/11 fixed cutover order, SA #2 remove, SA #3 placement, and --authorization."""
    proc = subprocess.run(
        [sys.executable, str(REPO / 'tools/activate_l4_policy.py'), '--help'],
        capture_output=True, text=True, check=True, timeout=30,
    )
    help_text = proc.stdout
    assert 'r33_cutover_switch.py' in help_text
    assert '1/11' in help_text
    assert '1/15' in help_text
    assert '--remove-covariance-estimator' in help_text
    assert 'activate-chain' in help_text
    assert '--authorization' in help_text


# --- SA #4: Live Worker config validator guardrail (covariance_estimator) --------------------------

def test_sa4_live_worker_guardrail_rejects_unrecognized_covariance_estimator_on_prepare_and_activate(
    tmp_path, monkeypatch
):
    """SA #4: when live Worker tradingConfig.ts does NOT yet recognize covariance_estimator (e.g. current main
    before PR #1003), BOTH prepare-covariance-estimator AND activate / activate-chain directly refuse."""
    from services import worker_config_client

    # 1. Direct parser check against pre-PR#1003 tradingConfig.ts vs PR#1003 source + real git show check.
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    assert tool.worker_trading_config_recognizes_field(
        UNSUPPORTED_TRADING_CONFIG_TS, 'l4Distribution.sealedExecution.covariance_estimator',
    ) is False
    assert tool.worker_trading_config_recognizes_field(
        PR1003_TRADING_CONFIG_TS, 'l4Distribution.sealedExecution.covariance_estimator',
    ) is True
    head_sha = subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip()
    head_ts = tool.read_worker_trading_config_at_sha(head_sha, repo=REPO)
    assert 'export interface TradingConfig' in head_ts and 'export function validateTradingConfig' in head_ts

    # Live Worker running pre-PR #1003 tradingConfig.ts rejects prepare-covariance-estimator directly!
    raw, merged, risk = _sealed_v2_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    _enable_worker_health(monkeypatch, tool, live_sha=head_sha, ts_text=UNSUPPORTED_TRADING_CONFIG_TS)
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base,
        '--covariance-estimator', 'constant_correlation_lw_v1',
    ])
    with pytest.raises(RuntimeError, match=r'live_worker_config_validator_unrecognized_field:l4Distribution\.sealedExecution\.covariance_estimator'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()

    # 2. Unreachable / malformed /api/health fails closed too.
    sys.modules['runtime_context'].request = lambda url, **kw: {'http_status': 503, 'body': 'down'}
    with pytest.raises(RuntimeError, match='live_worker_provenance_unavailable'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()

    # 3. Unknown SHA not in local git clone fails closed too (using real read_worker_trading_config_at_sha).
    monkeypatch.undo()
    unk_dir = tmp_path / 'unk'
    unk_dir.mkdir()
    tool2, _clock2, out2, _calls2 = _prepare(unk_dir, monkeypatch, [{'http_status': 200, 'body': {}}])
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    sys.modules['runtime_context'].request = lambda url, **kw: {
        'http_status': 200, 'body': {'ok': True, 'provenance': {'sourceSha': 'f' * 40}},
    }
    base2 = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base2,
        '--covariance-estimator', 'constant_correlation_lw_v1',
    ])
    with pytest.raises(RuntimeError, match='live_worker_trading_config_source_unavailable'):
        tool2.main()
    assert not (out2 / 'policy-chain.json').exists()

    # 4. activate AND activate-chain also refuse BEFORE any KV write when live Worker doesn't recognize it!
    auth = 'Wei 12/28 AQ 換，1/11 一起上'
    world, _, raw_before = _cov_activate_world(tmp_path / 'act', monkeypatch, at=0, authorization=auth)
    _enable_worker_health(monkeypatch, world.tool, ts_text=UNSUPPORTED_TRADING_CONFIG_TS)
    world.sync_admission()
    base_act = ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path / 'act'),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '1', '--execute']
    sys.argv = base_act
    with pytest.raises(RuntimeError, match=r'live_worker_config_validator_unrecognized_field:l4Distribution\.sealedExecution\.covariance_estimator'):
        world.tool.main()
    assert world.kv['trading:config'] == raw_before

    # activate-chain preflight rejects the whole chain (both dry-run and --execute) with 0 KV writes!
    world3, raw3 = _post_111_three_step_world(tmp_path / 'chain', monkeypatch, authorization=auth)
    _enable_worker_health(monkeypatch, world3.tool, ts_text=UNSUPPORTED_TRADING_CONFIG_TS)
    for extra in ([], ['--execute']):
        sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path / 'chain'),
                    '--out', str(world3.out), '--controller', str(world3.controller),
                    '--admission-dir', str(world3.admission), '--authorization', auth, '--to', '2', *extra]
        with pytest.raises(RuntimeError, match=r'live_worker_config_validator_unrecognized_field:l4Distribution\.sealedExecution\.covariance_estimator'):
            world3.tool.main()
        assert world3.kv['trading:config'] == raw3  # Step 1 (OPB) was NEVER written!


def test_sa1_preflight_failure_on_step2_writes_zero_kv_for_step1(tmp_path, monkeypatch):
    """SA #1: if preflight fails on step 2 (e.g. pinned runtime mismatch), step 1 is NEVER written."""
    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_pinned = world.tool.pinned_before_write
    seen = {'n': 0}

    def fail_step2_pinned(expected, *args, **kwargs):
        seen['n'] += 1
        if seen['n'] == 2:
            raise RuntimeError('runtime_configuration_not_pinned_before_write')
        return orig_pinned(expected, *args, **kwargs)

    monkeypatch.setattr(world.tool, 'pinned_before_write', fail_step2_pinned)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='runtime_configuration_not_pinned_before_write'):
        world.tool.main()
    assert seen['n'] == 2
    assert world.kv['trading:config'] == raw
    assert not (world.out / 'activation-chain-source-P2-receipt.json').exists()


def test_sa3_post_111_three_step_chain_with_delisting_off_validates_on_real_grant_path(source_grant):
    """SA #3: real validate_runtime_approval admits the full post-1/11 chain
    [P1: OPB v3, P2: covariance_estimator=constant_correlation_lw_v1, P3: delistingAutoSell.enabled=false]."""
    from services.l4_policy_activation import activation_document, delisting_auto_sell_change_document, opb_change_document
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

    a1, t1 = opb_change_document(v2_trading, opb=_v3_opb(), engineering_receipt_checksum='1' * 64, source_reference='Wei 1/11')
    a2, t2 = covariance_estimator_change_document(t1, covariance_estimator='constant_correlation_lw_v1',
                                                  engineering_receipt_checksum='2' * 64, source_reference='Wei 1/11')
    a3, t3 = delisting_auto_sell_change_document(t2, enabled=False,
                                                 engineering_receipt_checksum='3' * 64, source_reference='Wei 1/11 pre-1/15')
    manifest['policy_activations'] = [a1, a2, a3]
    approval['approved_strategy_nav_source_change']['release_manifest_checksum'] = digest(manifest)
    source = seal(approval)
    p1, p2, p3 = policy_grants(source, [
        {'activation': a1, 'next_merged_config': t1, 'next_risk_config': deepcopy(v2_risk)},
        {'activation': a2, 'next_merged_config': t2, 'next_risk_config': deepcopy(v2_risk)},
        {'activation': a3, 'next_merged_config': t3, 'next_risk_config': deepcopy(v2_risk)},
    ])
    for grant in (source, p1, p2, p3):
        assert validate_runtime_approval(grant, admission, now=CLOCK) == grant
    assert 'delistingAutoSell' not in p2['configuration']['trading_config']
    assert p3['configuration']['trading_config']['delistingAutoSell'] == {'enabled': False}
    assert p3['configuration']['trading_config']['l4Distribution']['sealedExecution']['covariance_estimator'] == 'constant_correlation_lw_v1'
