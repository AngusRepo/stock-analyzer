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


_BASE_PORTFOLIO_PY = (REPO / 'ml-controller/services/l4_portfolio.py').read_text(encoding='utf-8')
UNFIXED_PORTFOLIO_PY = re.sub(
    r'^\s*L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1\b.*$',
    '',
    _BASE_PORTFOLIO_PY,
    flags=re.M,
)
PR1016_CERTIFIED_PORTFOLIO_PY = UNFIXED_PORTFOLIO_PY + '\nL4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n'


def _enable_worker_health(
    monkeypatch,
    tool,
    *,
    live_sha='a' * 40,
    ts_text=PR1003_TRADING_CONFIG_TS,
    portfolio_py=PR1016_CERTIFIED_PORTFOLIO_PY,
):
    """Wrap mocked runtime_context.request to serve /api/health and stub git show for mocked Worker & controller SHAs."""
    orig_request = sys.modules['runtime_context'].request

    def wrapped_request(url, *, method='GET', body=None, headers=None, timeout=120):
        if url.endswith('/api/health') and method == 'GET':
            return {'http_status': 200, 'body': {'ok': True, 'provenance': {'sourceSha': live_sha}}}
        return orig_request(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = wrapped_request
    monkeypatch.setattr(tool, 'read_worker_trading_config_at_sha', lambda sha, repo=REPO: ts_text)
    monkeypatch.setattr(tool, 'read_controller_portfolio_at_sha', lambda sha, repo=REPO: portfolio_py)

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
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_request = sys.modules['runtime_context'].request
    p1_cfg = world.states[1]['trading:config']
    p2_cfg = world.states[2]['trading:config']
    p3_cfg = world.states[3]['trading:config']
    failed_p3_once = {'done': False}

    def failing_request(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            # Step 3 write fails; rollback P3->P2 succeeds (still at P2); KV PUT stays down from P2->P1 onwards -> stopped_at=P2!
            if key == 'trading:config' and body == p3_cfg and not failed_p3_once['done']:
                failed_p3_once['done'] = True
                return {'http_status': 500, 'body': {'success': False}}
            if key == 'trading:config' and body in (p1_cfg, raw) and failed_p3_once['done']:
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
    assert 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1' in help_text
    assert 'PR #1016' in help_text
    assert 'already_at_target' in help_text
    assert help_text.index('0. Precondition') < help_text.index('1. Run monthly model cutover')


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


# --- CR r3 SA #1: Live controller R1 solver-fix gate (PR #1016 marker) ----------------------------

def test_cr_r3_r1_solver_fix_marker_ast_parser_and_default_absent():
    """CR r3 SA #1: default repo l4_portfolio.py has NO R1 marker; only exact top-level bool True passes."""
    import sys as _sys
    tools_dir = str(REPO / 'tools')
    if tools_dir not in _sys.path:
        _sys.path.insert(0, tools_dir)
    import activate_l4_policy as tool

    assert tool.R1_SOLVER_FIX_MARKER == 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1'
    assert tool.R1_SOLVER_FIX_CONTROLLER_FILE == 'ml-controller/services/l4_portfolio.py'
    # Current real file MUST evaluate False until PR #1016 passes CR and adds the marker.
    assert tool.controller_portfolio_has_r1_solver_fix(_BASE_PORTFOLIO_PY) is False
    head_sha = subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip()
    assert tool.controller_portfolio_has_r1_solver_fix(tool.read_controller_portfolio_at_sha(head_sha, repo=REPO)) is False

    # Comments, strings, False, non-bool 1, nested defs, or overridden False MUST fail.
    for negative in (
        '',
        '# L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n',
        'DOC = "L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True"\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = False\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = 1\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = "true"\n',
        'def f():\n    L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\nL4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = False\n',
        'def broken(:\n',
    ):
        assert tool.controller_portfolio_has_r1_solver_fix(negative) is False, negative

    # Exact top-level bool True (plain or type-annotated) MUST pass.
    for positive in (
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1: bool = True\n',
        PR1016_CERTIFIED_PORTFOLIO_PY,
    ):
        assert tool.controller_portfolio_has_r1_solver_fix(positive) is True

    # Unknown or malformed controller SHA fails closed.
    with pytest.raises(RuntimeError, match='live_controller_provenance_unavailable'):
        tool.require_live_controller_r1_solver_fix(None, repo=REPO)
    with pytest.raises(RuntimeError, match='live_controller_provenance_unavailable'):
        tool.require_live_controller_r1_solver_fix('not-a-sha', repo=REPO)
    with pytest.raises(RuntimeError, match='live_controller_portfolio_source_unavailable'):
        tool.require_live_controller_r1_solver_fix('f' * 40, repo=REPO)


def test_cr_r3_r1_solver_fix_gate_blocks_prepare_activate_chain_and_exempts_remove_rollback_and_r0(
    tmp_path, monkeypatch, capsys
):
    """CR r3 SA #1: when live controller lacks L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True,
    prepare-covariance-estimator, activate, and activate-chain MUST refuse constant_correlation_lw_v1
    with 0 writes; pairwise_fallback_v1, --remove-covariance-estimator, rollback, P1-only, and P2->P3 are exempt."""
    from services import worker_config_client

    # 1. prepare-covariance-estimator --covariance-estimator constant_correlation_lw_v1 blocked (0 files written).
    raw, merged, risk = _sealed_v2_world()
    prep_dir = tmp_path / 'prep'
    prep_dir.mkdir()
    tool, _clock, out, _calls = _prepare(prep_dir, monkeypatch, [{'http_status': 200, 'body': {}}])
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    _enable_worker_health(monkeypatch, tool, ts_text=PR1003_TRADING_CONFIG_TS, portfolio_py=UNFIXED_PORTFOLIO_PY)
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]

    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base,
        '--covariance-estimator', 'constant_correlation_lw_v1',
    ])
    with pytest.raises(RuntimeError, match=r'live_controller_r1_solver_fix_missing:marker=L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()

    # 2. prepare-covariance-estimator --covariance-estimator pairwise_fallback_v1 is EXEMPT.
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base,
        '--covariance-estimator', 'pairwise_fallback_v1',
    ])
    tool.main()
    out_r0 = json.loads(capsys.readouterr().out)
    assert out_r0['covariance_estimator'] == 'pairwise_fallback_v1'
    assert (out / 'policy-chain.json').is_file()

    # 3. prepare-covariance-estimator --remove-covariance-estimator is EXEMPT even without marker.
    raw_r1, merged_r1, risk_r1 = _sealed_v2_world(covariance_estimator='constant_correlation_lw_v1', include_key=True)
    prep_rm_dir = tmp_path / 'prep_rm'
    prep_rm_dir.mkdir()
    tool_rm, _, out_rm, _ = _prepare(prep_rm_dir, monkeypatch, [{'http_status': 200, 'body': {}}])
    kv_rm = {'trading:config': raw_r1, 'trading:risk_config': risk_r1}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv_rm[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged_r1)))
    _enable_worker_health(monkeypatch, tool_rm, ts_text=UNSUPPORTED_TRADING_CONFIG_TS, portfolio_py=UNFIXED_PORTFOLIO_PY)
    base_rm = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-covariance-estimator', *base_rm, '--remove-covariance-estimator',
    ])
    tool_rm.main()
    assert json.loads(capsys.readouterr().out)['action'] == 'remove'

    # 4. activate --to 1 (enabling R1) blocked on BOTH dry-run and --execute with 0 KV writes.
    auth = 'Wei 1/11 cutover chain'
    act_dir = tmp_path / 'act'
    act_dir.mkdir()
    world_act, _, raw_act = _cov_activate_world(act_dir, monkeypatch, at=0, authorization=auth)
    _enable_worker_health(monkeypatch, world_act.tool, ts_text=PR1003_TRADING_CONFIG_TS, portfolio_py=UNFIXED_PORTFOLIO_PY)
    world_act.sync_admission()
    for extra in ([], ['--execute']):
        sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(act_dir),
                    '--out', str(world_act.out), '--controller', str(world_act.controller),
                    '--admission-dir', str(world_act.admission), '--authorization', auth, '--to', '1', *extra]
        with pytest.raises(RuntimeError, match='live_controller_r1_solver_fix_missing'):
            world_act.tool.main()
        assert world_act.kv['trading:config'] == raw_act

    # 5. activate-chain --to 2 (OPB + R1) blocked in preflight (both dry-run & --execute) with 0 KV writes (Step 1 OPB NOT written!).
    ch_dir = tmp_path / 'ch'
    ch_dir.mkdir()
    world_ch, raw_ch = _post_111_three_step_world(ch_dir, monkeypatch, authorization=auth)
    _enable_worker_health(monkeypatch, world_ch.tool, ts_text=PR996_AND_PR1003_TRADING_CONFIG_TS, portfolio_py=UNFIXED_PORTFOLIO_PY)
    for extra in ([], ['--execute']):
        sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(ch_dir),
                    '--out', str(world_ch.out), '--controller', str(world_ch.controller),
                    '--admission-dir', str(world_ch.admission), '--authorization', auth, '--to', '2', *extra]
        with pytest.raises(RuntimeError, match='live_controller_r1_solver_fix_missing'):
            world_ch.tool.main()
        assert world_ch.kv['trading:config'] == raw_ch

    # 6. activate-chain --to 1 (OPB only, not enabling R1) is ALLOWED without marker!
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(ch_dir),
                '--out', str(world_ch.out), '--controller', str(world_ch.controller),
                '--admission-dir', str(world_ch.admission), '--authorization', auth, '--to', '1', '--execute']
    world_ch.tool.main()
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])['to'] == 'P1'

    # 7. Already at P2 (R1 on): P2->P3 (delisting disable) and P3->source rollback are EXEMPT without marker!
    world_ch.kv['trading:config'] = deepcopy(world_ch.states[2]['trading:config'])
    sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(ch_dir),
                '--out', str(world_ch.out), '--controller', str(world_ch.controller),
                '--admission-dir', str(world_ch.admission), '--authorization', auth, '--to', '3', '--execute']
    world_ch.tool.main()
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])['to'] == 'P3'

    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(ch_dir),
                '--out', str(world_ch.out), '--controller', str(world_ch.controller),
                '--admission-dir', str(world_ch.admission), '--authorization', auth, '--to', 'source', '--execute']
    world_ch.tool.main()
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])['to'] == 'source'
    assert world_ch.kv['trading:config'] == raw_ch


# --- CR r3 SA #2: All 3 rollback holes + multi-key continue-on-failure + Ctrl-C reason ------------

def test_cr_r3_rollback_hole_a_snapshot_index_broken_still_restores_source(tmp_path, monkeypatch, capsys):
    """CR r3 #3 Repro A: snapshot index unreadable from step 2 onwards MUST NOT abort rollback;
    KV is restored back to source, snapshot failure is logged as warning, exits non-zero."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_req = sys.modules['runtime_context'].request
    orig_kv_get = sys.modules['runtime_context'].kv_get
    tc_puts = {'n': 0}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            if unquote(url.split('/values/')[1].split('?')[0]) == 'trading:config':
                tc_puts['n'] += 1
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    def wrapped_kv_get(key):
        if key == 'trading:config:snapshot_index' and tc_puts['n'] >= 1:
            return {'http_status': 500, 'body': None}
        return orig_kv_get(key)

    sys.modules['runtime_context'].request = wrapped_req
    sys.modules['runtime_context'].kv_get = wrapped_kv_get
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()

    assert world.kv['trading:config'] == raw  # Step 1 NOT stranded!
    err = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert err['stopped_at'] == 'source'
    assert err['not_rolled_back'] == []
    assert any('rollback_snapshot_failed' in w for w in err['rollback_warnings'])
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert receipt['status'] == 'rolled_back_after_step_failure'
    assert any('rollback_snapshot_failed' in w for w in receipt['rollback_warnings'])


def test_cr_r3_rollback_hole_b_receipt_disk_gone_still_restores_source_and_prints_stopped_at(
    tmp_path, monkeypatch, capsys
):
    """CR r3 #3 Repro B: local receipt OSError (disk full / drive gone) after step 2 MUST NOT abort rollback;
    KV is restored back to source, stderr prints stopped_at + receipt warning, exits non-zero."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_req = sys.modules['runtime_context'].request
    orig_save = world.tool.save
    tc_puts = {'n': 0}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            if unquote(url.split('/values/')[1].split('?')[0]) == 'trading:config':
                tc_puts['n'] += 1
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    def failing_save(out_dir, name, value):
        if tc_puts['n'] >= 2:
            raise OSError('disk gone')
        return orig_save(out_dir, name, value)

    sys.modules['runtime_context'].request = wrapped_req
    monkeypatch.setattr(world.tool, 'save', failing_save)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()

    assert world.kv['trading:config'] == raw  # Restored all the way to source!
    err = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert err['stopped_at'] == 'source'
    assert err['not_rolled_back'] == []
    assert any('receipt_save_failed:disk gone' in w for w in err['rollback_warnings'])


def test_cr_r3_rollback_hole_c_transient_read_disconnect_retried_3x_but_foreign_never_overwritten(
    tmp_path, monkeypatch, capsys
):
    """CR r3 #3 Repro C + SA #2: transient read disconnects during rollback are retried up to 3 times
    and restore source cleanly; a foreign write is NEVER retried or overwritten."""
    from urllib.parse import unquote
    from services import active8_paper_admission

    class TransientDisconnect(Exception):
        pass

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_req = sys.modules['runtime_context'].request
    orig_kv_get = sys.modules['runtime_context'].kv_get
    orig_verify = active8_paper_admission.verify_active_approval
    tc_puts = {'n': 0}
    verify_calls = {'n': 0}
    blip_reads = {'n': 0}

    def fail_step2(adm):
        verify_calls['n'] += 1
        if verify_calls['n'] == 2:
            raise RuntimeError('step2_verify_failed')
        return orig_verify(adm)

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            if unquote(url.split('/values/')[1].split('?')[0]) == 'trading:config':
                tc_puts['n'] += 1
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    def flaky_kv_get(key):
        # After rollback step 1 (P2->P1, 3rd trading:config PUT), fail the pre-write read for P1->source 3 times!
        if key == 'trading:config' and tc_puts['n'] == 3:
            blip_reads['n'] += 1
            if blip_reads['n'] in (2, 3, 4):  # 1st read is readback of P1; next 3 reads fail -> 4th succeeds!
                raise TransientDisconnect('blip')
        return orig_kv_get(key)

    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', fail_step2)
    sys.modules['runtime_context'].request = wrapped_req
    sys.modules['runtime_context'].kv_get = flaky_kv_get
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()

    assert world.kv['trading:config'] == raw
    assert blip_reads['n'] >= 5
    err = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert err['stopped_at'] == 'source'


def test_cr_r3_sa2_rollback_continues_remaining_keys_on_single_key_failure_and_lists_all(
    tmp_path, monkeypatch, capsys
):
    """CR r3 SA #2: in a multi-key chain (P1: trading:risk_config, P2: trading:config), when rolling back
    trading:config fails (foreign write), rollback MUST continue restoring trading:risk_config to source,
    report both rolled_back and not_rolled_back + stopped_at, and exit non-zero."""
    from services import active8_nav_adoption, active8_paper_admission
    from services.l4_release_packet import prepare_policy_risk_value_packet
    from test_l4_policy_activation import _owned_portfolio

    auth = 'Wei multi-key chain'
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    raw, merged, risk = _sealed_v2_world()
    risk = {
        **risk,
        'portfolio': {
            **risk.get('portfolio', {}),
            **_owned_portfolio(),
            'greenTargetExposure': 0.90,
            'yellowTargetExposure': 0.75,
            'orangeTargetExposure': 0.45,
            'redTargetExposure': 0.20,
            'blackTargetExposure': 0.0,
        },
        'position': {
            **risk['position'],
            'minCorrelationOverlap': 20,
            'maxPerSector': 2,
            'maxSectorExposurePct': 0.5,
            'correlationThreshold': 0.7,
            'correlationWindow': 60,
        },
    }
    p1_risk = prepare_policy_risk_value_packet(
        raw_config=raw, merged_config=merged, risk_config=risk,
        risk_changes={'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}},
        engineering_receipt={'step': 1}, source_reference=auth,
    )
    p2_cov = prepare_policy_covariance_estimator_packet(
        raw_config=p1_risk['next_config'],
        merged_config=p1_risk['next_merged_config'],
        risk_config=p1_risk['next_risk_config'],
        covariance_estimator='constant_correlation_lw_v1',
        engineering_receipt={'step': 2}, source_reference=auth,
    )
    world.chain = [p1_risk, p2_cov]
    world.states = chain_states(world.chain)
    source = {
        'admission': {'a': 1}, 'source_reference': auth, 'approval_checksum': '0' * 64,
        'configuration': {'trading_config': merged, 'risk_config': risk},
    }
    g1 = {
        'admission': {'a': 1}, 'source_reference': auth, 'approval_checksum': '1' * 64,
        'configuration': {'trading_config': p1_risk['next_merged_config'], 'risk_config': p1_risk['next_risk_config']},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1_risk['activation'])]},
    }
    g2 = {
        'admission': {'a': 1}, 'source_reference': auth, 'approval_checksum': '2' * 64,
        'configuration': {'trading_config': p2_cov['next_merged_config'], 'risk_config': p2_cov['next_risk_config']},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1_risk['activation']), digest(p2_cov['activation'])]},
    }
    world.grants = [source, g1, g2]
    (world.controller / 'services/native_execution_behavior_release.json').write_text(
        json.dumps({'runtime_admission': 'grant:s', 'policy_runtime_admissions': ['grant:p1', 'grant:p2'], 'authorization': auth}),
        encoding='utf-8',
    )
    world.kv = {'grant:s': source, 'grant:p1': g1, 'grant:p2': g2, **deepcopy(world.states[0])}
    (world.out / 'policy-chain.json').write_text(json.dumps(world.chain), encoding='utf-8')
    (world.out / 'policy-grants.json').write_text(json.dumps([g1, g2]), encoding='utf-8')

    def live():
        for idx, state in enumerate(world.states):
            if world.kv['trading:config'] == state['trading:config'] and world.kv['trading:risk_config'] == state['trading:risk_config']:
                return world.grants[idx]
        raise AssertionError('unexpected KV state')

    foreign_tc = {**deepcopy(world.states[2]['trading:config']), 'otherWriter': {'v': 99}}
    verify_calls = {'n': 0}

    def fail_step2_with_foreign_tc(adm):
        verify_calls['n'] += 1
        if verify_calls['n'] == 2:
            world.kv['trading:config'] = deepcopy(foreign_tc)
            raise RuntimeError('step2_verify_failed')
        return live()

    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', fail_step2_with_foreign_tc)
    _enable_worker_health(monkeypatch, world.tool, ts_text=PR1003_TRADING_CONFIG_TS)
    world.sync_admission()

    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_rollback_failed:failed_step=P1->P2:rollback_failed_at=P2->P1'):
        world.tool.main()

    # trading:config foreign value preserved, AND trading:risk_config STILL rolled back to source!
    assert world.kv['trading:config'] == foreign_tc
    assert world.kv['trading:risk_config'] == risk
    err = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert err['status'] == 'rollback_failed'
    assert any(item['key'] == 'trading:risk_config' and item['status'] == 'kv_restored' for item in err['rolled_back'])
    assert any(item['key'] == 'trading:config' and 'production_config_changed_before_rollback_write' in item['reason']
               for item in err['not_rolled_back'])
    assert 'unknown' in err['stopped_at'] and 'source' in err['stopped_at']


def test_cr_r3_ctrlc_records_exception_type_and_post_step_save_does_not_duplicate_rollback(tmp_path, monkeypatch):
    """CR r3 suggestions: KeyboardInterrupt records 'KeyboardInterrupt' (not blank ''), and Ctrl-C right
    after step 2 completion save does not duplicate P2->P1 in rollback_steps."""
    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_save = world.tool.save

    def interrupt_after_step2_complete(out_dir, name, value):
        orig_save(out_dir, name, value)
        if len(value.get('completed_steps', [])) == 2 and value.get('status') == 'writing':
            raise KeyboardInterrupt()

    monkeypatch.setattr(world.tool, 'save', interrupt_after_step2_complete)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='reason=KeyboardInterrupt'):
        world.tool.main()

    assert world.kv['trading:config'] == raw
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert receipt['failure_reason'] == 'KeyboardInterrupt'
    assert [(r['from'], r['to']) for r in receipt['rollback_steps']] == [('P2', 'P1'), ('P1', 'source')]


# --- CR r3 SA #3: activate-chain --execute requires --to ------------------------------------------

def test_cr_r3_sa3_activate_chain_execute_requires_explicit_to(tmp_path, monkeypatch, capsys):
    """CR r3 SA #3: omitting --to on `activate-chain --execute` MUST fail closed with 0 KV writes
    (prevents accidentally walking to P3 and disabling delistingAutoSell on 1/11); dry-run still works."""
    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    base_cmd = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth]

    # --execute without --to -> immediate SystemExit, 0 KV writes!
    sys.argv = [*base_cmd, '--execute']
    with pytest.raises(SystemExit, match='activate-chain --execute needs explicit --to'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # Dry-run without --to still works and previews full chain without writing KV.
    sys.argv = base_cmd
    world.tool.main()
    dry = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert dry['mode'] == 'dry_run' and dry['to'] == 'P3'
    assert world.kv['trading:config'] == raw


# --- CR r3 suggestion: emergency rollback from P3 when Worker is old or /api/health is down -------

@pytest.mark.parametrize('worker_mode', ['old_worker', 'health_down'])
def test_cr_r3_rollback_from_p3_allowed_when_worker_old_or_health_down(tmp_path, monkeypatch, worker_mode):
    """CR r3 suggestion: rolling back from P3 -> P2 (activate) or P3 -> source (activate-chain)
    MUST NOT be blocked when live Worker was reverted or /api/health is unreachable."""
    auth = 'Wei 1/11 cutover chain'
    for target_cmd, target_to, expected_idx in (
        ('activate', '2', 2),
        ('activate-chain', 'source', 0),
    ):
        sub = tmp_path / f'{worker_mode}_{target_cmd}'
        sub.mkdir()
        world, _ = _post_111_three_step_world(sub, monkeypatch, authorization=auth)
        world.kv['trading:config'] = deepcopy(world.states[3]['trading:config'])
        if worker_mode == 'old_worker':
            monkeypatch.setattr(world.tool, 'read_worker_trading_config_at_sha',
                                lambda sha, repo=REPO: UNSUPPORTED_TRADING_CONFIG_TS)
        else:
            monkeypatch.setattr(world.tool, 'fetch_live_worker_source_sha',
                                lambda req: (_ for _ in ()).throw(RuntimeError('live_worker_provenance_unavailable')))
        sys.argv = ['activate_l4_policy.py', target_cmd, '--workspace-root', str(sub),
                    '--out', str(world.out), '--controller', str(world.controller),
                    '--admission-dir', str(world.admission), '--authorization', auth,
                    '--to', target_to, '--execute']
        world.tool.main()
        assert world.kv['trading:config'] == world.states[expected_idx]['trading:config']


# --- CR r3 SA #5: 2 Mutation-killing tests --------------------------------------------------------

@pytest.mark.parametrize('fail_step_put', [1, 2])
def test_cr_r3_sa5_mutation_kill_register_before_put_rolls_back_when_write_lands_then_disconnects(
    tmp_path, monkeypatch, fail_step_put
):
    """CR r3 SA #5 mutation #1 ('先寫後登記'): if PUT succeeds on KV server and THEN drops the connection,
    registering `current_step_written` BEFORE `put()` ensures auto-rollback restores KV to source!
    Mutating `current_step_written.append(...)` to after `put()` causes this test to FAIL RED."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_req = sys.modules['runtime_context'].request
    tc_puts = {'n': 0}

    def land_then_disconnect(url, *, method='GET', body=None, headers=None, timeout=120):
        reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
        if method == 'PUT' and '/values/' in url:
            if unquote(url.split('/values/')[1].split('?')[0]) == 'trading:config':
                tc_puts['n'] += 1
                if tc_puts['n'] == fail_step_put:
                    raise ConnectionError('connection_reset_after_kv_write_landed')
        return reply

    sys.modules['runtime_context'].request = land_then_disconnect
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    expected_step = 'source->P1' if fail_step_put == 1 else 'P1->P2'
    with pytest.raises(RuntimeError, match=f'chain_step_failed_and_rolled_back:failed_step={expected_step}:rolled_back_to=source'):
        world.tool.main()

    assert world.kv['trading:config'] == raw
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert receipt['status'] == 'rolled_back_after_step_failure'
    assert receipt['stopped_at'] == 'source'


def test_cr_r3_sa5_mutation_kill_activate_chain_enforces_authorization_and_admission(tmp_path, monkeypatch):
    """CR r3 SA #5 mutation #2 ('activate-chain 不核對授權'): `activate-chain` MUST enforce verbatim
    `--authorization` and `--admission-dir` before any cloud read or KV write (both dry-run and --execute).
    Skipping authorization verification on `activate-chain` causes this test to FAIL RED."""
    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)

    # 1. Wrong --authorization rejected on BOTH dry-run and --execute with 0 KV writes.
    for extra in ([], ['--execute']):
        sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                    '--out', str(world.out), '--controller', str(world.controller),
                    '--admission-dir', str(world.admission), '--authorization', 'WRONG AUTHORIZATION',
                    '--to', '2', *extra]
        with pytest.raises(RuntimeError, match='activation_authorization_mismatch'):
            world.tool.main()
        assert world.kv['trading:config'] == raw

    # 2. Missing --admission-dir rejected with 0 KV writes.
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(SystemExit, match='activate-chain needs --admission-dir'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # 3. Manifest missing authorization phrase rejected when --authorization is passed.
    beh_path = world.controller / 'services/native_execution_behavior_release.json'
    beh = json.loads(beh_path.read_text(encoding='utf-8'))
    beh.pop('authorization', None)
    beh_path.write_text(json.dumps(beh), encoding='utf-8')
    world.sync_admission()
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='activation_authorization_missing'):
        world.tool.main()
    assert world.kv['trading:config'] == raw


# --- CR r4 Must-Fix #1 + Suggestions: _rollback_put re-read before retry, AST & traffic guards ---

@pytest.mark.parametrize('scenario', ['A1_land_disconnect_foreign', 'A2_readback_wait_foreign', 'A2b_500_then_foreign'])
@pytest.mark.parametrize('rb_step', [1, 2])
def test_cr_r4_rollback_retry_never_overwrites_foreign_value(tmp_path, monkeypatch, scenario, rb_step):
    """CR r4 Must-Fix #1 (all 6 repro cases: A1, A2, A2b x rollback step 1 & step 2):
    `_rollback_put` MUST re-read before every retry and stop immediately during readback
    wait if a foreign value appears — NEVER overwriting another writer's live config."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    monkeypatch.setattr(world.tool, 'ROLLBACK_IO_RETRY_DELAY_S', 0.0)
    monkeypatch.setattr(world.tool, 'KV_READBACK_INTERVAL_SECONDS', 0.0)
    monkeypatch.setattr(world.tool, 'KV_READBACK_WINDOW_SECONDS', 0.02)

    # Trigger rollback after P2 write (so rollback has 2 steps: P2->P1 [rb_step=1] and P1->source [rb_step=2]).
    orig_req = sys.modules['runtime_context'].request
    orig_kv_get = sys.modules['runtime_context'].kv_get
    foreign_val = {**deepcopy(raw), 'foreign_writer_marker': f'{scenario}_step{rb_step}'}
    state = {'fwd_puts': 0, 'in_rollback': False, 'rb_puts': 0, 'injected': False}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config':
                if not state['in_rollback']:
                    state['fwd_puts'] += 1
                    reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                    if state['fwd_puts'] == 2:
                        # Fail P1->P2 post-write (simulates step 2 verification/transport failure -> 2-step rollback)
                        state['in_rollback'] = True
                        raise ConnectionError('post_p2_failure_triggers_2step_rollback')
                    return reply
                # In rollback
                state['rb_puts'] += 1
                if state['rb_puts'] == rb_step and not state['injected']:
                    state['injected'] = True
                    if scenario == 'A1_land_disconnect_foreign':
                        # Rollback PUT succeeds on KV, response drops, THEN foreign writer overwrites KV
                        orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                        world.kv['trading:config'] = deepcopy(foreign_val)
                        raise ConnectionError('rollback_put_response_dropped')
                    if scenario == 'A2_readback_wait_foreign':
                        # Rollback PUT succeeds, then during readback wait foreign writer overwrites KV
                        reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                        world.kv['trading:config'] = deepcopy(foreign_val)
                        return reply
                    if scenario == 'A2b_500_then_foreign':
                        # Rollback PUT rejected 500, before retry foreign writer overwrites KV
                        world.kv['trading:config'] = deepcopy(foreign_val)
                        return {'http_status': 500, 'body': {'success': False}}
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = wrapped_req
    sys.modules['runtime_context'].kv_get = orig_kv_get
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='production_config_changed_before_rollback_write:trading:config'):
        world.tool.main()

    # Foreign writer's value MUST survive intact (NEVER overwritten by rollback retry!)
    assert world.kv['trading:config'] == foreign_val
    receipt = world.receipt('activation-chain-source-P2-receipt.json')
    assert receipt['status'] == 'rollback_failed'


def test_cr_r4_rollback_put_disconnect_without_foreign_writer_still_rolls_back_to_source(tmp_path, monkeypatch):
    """Benign A1 case: rollback PUT lands on KV then drops response, NO foreign writer ->
    retry re-reads restore_val, treats as already restored, and cleanly reaches source."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    monkeypatch.setattr(world.tool, 'ROLLBACK_IO_RETRY_DELAY_S', 0.0)
    orig_req = sys.modules['runtime_context'].request
    state = {'fwd_puts': 0, 'in_rollback': False, 'dropped_once': False}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config':
                if not state['in_rollback']:
                    state['fwd_puts'] += 1
                    reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                    if state['fwd_puts'] == 2:
                        state['in_rollback'] = True
                        raise ConnectionError('post_p2_failure')
                    return reply
                if not state['dropped_once']:
                    state['dropped_once'] = True
                    orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                    raise ConnectionError('rollback_put_response_dropped_no_foreign')
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = wrapped_req
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()
    assert world.kv['trading:config'] == raw


def test_cr_r4_rollback_put_refuses_blind_retry_when_kv_unreadable(tmp_path, monkeypatch):
    """If rollback PUT gets 500 and subsequent KV reads fail, MUST NOT blindly re-send PUT."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    monkeypatch.setattr(world.tool, 'ROLLBACK_IO_RETRY_DELAY_S', 0.0)
    orig_req = sys.modules['runtime_context'].request
    orig_kv_get = sys.modules['runtime_context'].kv_get
    state = {'fwd_puts': 0, 'in_rollback': False, 'rb_puts': 0, 'fail_reads': False}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config':
                if not state['in_rollback']:
                    state['fwd_puts'] += 1
                    reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                    if state['fwd_puts'] == 2:
                        state['in_rollback'] = True
                        raise ConnectionError('post_p2_failure')
                    return reply
                state['rb_puts'] += 1
                state['fail_reads'] = True
                return {'http_status': 500, 'body': {'success': False}}
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    def wrapped_kv_get(name):
        if state['fail_reads'] and name == 'trading:config':
            raise ConnectionError('kv_read_outage')
        return orig_kv_get(name)

    sys.modules['runtime_context'].request = wrapped_req
    sys.modules['runtime_context'].kv_get = wrapped_kv_get
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_rollback_failed'):
        world.tool.main()
    # Only the single initial rollback PUT attempt happened — zero blind retries after reads failed!
    assert state['rb_puts'] == 1


def test_cr_r4_own_value_survives_rollback_read_outage_then_recovery(tmp_path, monkeypatch):
    """CR r4 suggestion #1: if first rollback step fails all reads (leaving P2 behind),
    second rollback step still recognizes P2 as our own value and restores source."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    monkeypatch.setattr(world.tool, 'ROLLBACK_IO_RETRY_DELAY_S', 0.0)
    orig_req = sys.modules['runtime_context'].request
    orig_kv_get = sys.modules['runtime_context'].kv_get
    state = {'fwd_puts': 0, 'in_rollback': False, 'rb_reads_left_to_fail': 4}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config' and not state['in_rollback']:
                state['fwd_puts'] += 1
                reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                if state['fwd_puts'] == 2:
                    state['in_rollback'] = True
                    raise ConnectionError('post_p2_failure')
                return reply
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    def wrapped_kv_get(name):
        if state['in_rollback'] and name == 'trading:config' and state['rb_reads_left_to_fail'] > 0:
            state['rb_reads_left_to_fail'] -= 1
            raise ConnectionError('transient_read_outage')
        return orig_kv_get(name)

    sys.modules['runtime_context'].request = wrapped_req
    sys.modules['runtime_context'].kv_get = wrapped_kv_get
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()
    assert world.kv['trading:config'] == raw


def _import_activate_tool():
    import importlib.util
    spec = importlib.util.spec_from_file_location('activate_l4_policy_r4', REPO / 'tools/activate_l4_policy.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_cr_r4_ast_marker_rejects_if_del_augassign_and_multi_target(monkeypatch):
    """CR r4 SA follow-up: marker must appear as a single top-level True assignment with zero
    subsequent `if`/re-assign/`del`/aug-assign/multi-target mutations anywhere in the file."""
    tool = _import_activate_tool()
    assert tool.controller_portfolio_has_r1_solver_fix('L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n') is True
    assert tool.controller_portfolio_has_r1_solver_fix('L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1: bool = True\n') is True
    for bad in (
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\nif True:\n    L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = False\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\ndel L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\nL4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 &= False\n',
        'x = L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n',
        'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\ndef f():\n    L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = False\n',
    ):
        assert tool.controller_portfolio_has_r1_solver_fix(bad) is False, bad


def test_cr_r4_live_controller_traffic_must_be_100pct_on_latest_ready_revision(monkeypatch):
    """CR r4 suggestion #3: when Cloud Run traffic metadata is present, enabling R1 requires
    latest_ready_revision to receive 100% of live traffic."""
    tool = _import_activate_tool()
    sha = 'a' * 40
    monkeypatch.setattr(tool, 'read_controller_portfolio_at_sha', lambda *_a, **_kw: 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n')
    ok_rel = {
        'source_sha': sha,
        'latest_ready_revision': 'ml-controller-00100',
        'traffic': [{'revisionName': 'ml-controller-00100', 'percent': 100}],
    }
    assert tool.require_live_controller_r1_solver_fix(sha, release=ok_rel)['live_controller_sha'] == sha

    split_rel = {
        'source_sha': sha,
        'latest_ready_revision': 'ml-controller-00100',
        'traffic': [{'revisionName': 'ml-controller-00099', 'percent': 100}],
    }
    with pytest.raises(RuntimeError, match='live_controller_latest_revision_not_serving_100pct'):
        tool.require_live_controller_r1_solver_fix(sha, release=split_rel)


def test_cr_r4_final_receipt_disk_failure_prints_verified_notice_to_stderr(tmp_path, monkeypatch, capsys):
    """CR r4 suggestion #4: if disk fails ONLY on the final receipt write after all KV writes
    and readbacks succeeded, print a clear stderr notice that config WAS written and verified."""
    auth = 'Wei 1/11 cutover chain'
    world, _ = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    orig_save = world.tool.save

    def fail_final_save(out_dir, name, obj):
        if name.endswith('-receipt.json') and isinstance(obj, dict) and obj.get('status') == 'config_written_readback_verified':
            raise OSError('disk_full_on_final_receipt')
        return orig_save(out_dir, name, obj)

    monkeypatch.setattr(world.tool, 'save', fail_final_save)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(OSError, match='disk_full_on_final_receipt'):
        world.tool.main()
    err = capsys.readouterr().err
    assert 'config_written_readback_verified' in err
    assert '設定已完成並驗證' in err


# --- CR r5 Must-Fix #1 (60s KV edge-cache rollback tests) + 2 SA mutation guards -----------------

def _install_kv_edge_cache(world, monkeypatch, *, ttl_s: float = 60.0):
    """Wrap `runtime_context.kv_get` with a 60s read cache that PUT does NOT invalidate
    (matching Cloudflare KV REST read behavior documented in `kv_readback_eventually`)."""
    tool = world.tool
    tool.kv_readback_eventually.__kwdefaults__.update(clock=world.clock, sleep=world.clock.sleep)
    assert tool.time.monotonic is world.clock
    rc = sys.modules['runtime_context']
    orig_get = rc.kv_get
    cache = {}

    def cached_get(key):
        if key in cache and world.clock() < cache[key][1]:
            return json.loads(json.dumps(cache[key][0]))
        val = orig_get(key)
        cache[key] = (json.loads(json.dumps(val)), world.clock() + ttl_s)
        return val

    rc.kv_get = cached_get
    return cached_get, cache


def _install_stale_exec(world, monkeypatch, cached_get):
    from services import active8_nav_adoption, active8_paper_admission

    def cur_grant():
        body = cached_get('trading:config')['body']
        idx = world.states.index({'trading:config': body, 'trading:risk_config': world.kv['trading:risk_config']})
        return world.grants[idx]

    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: cur_grant()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: cur_grant())


def _state_index(world) -> int:
    for i, st in enumerate(world.states):
        if world.kv.get('trading:config') == st['trading:config']:
            return i
    return -1


@pytest.mark.parametrize('exec_mode', ['stale_exec', 'fresh_exec'])
@pytest.mark.parametrize('start_at,to_arg,fail_put_n', [(0, '1', 1), (1, '2', 1), (0, '2', 1), (0, '2', 2), (2, '3', 1), (2, 'source', 1)])
@pytest.mark.parametrize('err_kind', ['disconnect', 'http_500'])
def test_cr_r5_edge_cache_forward_landed_error_always_rolls_back(tmp_path, monkeypatch, start_at, to_arg, fail_put_n, exec_mode, err_kind):
    """CR r5 Must-Fix #1: with 60s KV edge cache, when a forward PUT actually lands on KV but
    the response drops or returns 500, rollback MUST wait past the 60s cache before re-reading
    so it never treats the stale pre-PUT cached value as 'already restored'."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, _ = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    world.kv['trading:config'] = deepcopy(world.states[start_at]['trading:config'])
    cached_get, _ = _install_kv_edge_cache(world, monkeypatch, ttl_s=60.0)
    if exec_mode == 'stale_exec':
        _install_stale_exec(world, monkeypatch, cached_get)

    orig_req = sys.modules['runtime_context'].request
    tc_puts = {'n': 0}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config':
                tc_puts['n'] += 1
                if tc_puts['n'] == fail_put_n:
                    if err_kind == 'disconnect':
                        raise ConnectionError('reset_after_land')
                    raise RuntimeError('kv_write_failed:trading:config')
        return reply

    sys.modules['runtime_context'].request = wrapped_req
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', to_arg, '--execute']
    with pytest.raises(RuntimeError):
        world.tool.main()
    assert _state_index(world) == start_at, f'KV stayed at P{_state_index(world)} instead of rolling back to P{start_at}'


@pytest.mark.parametrize('start_at,to_arg', [(1, '2'), (0, '1')])
def test_cr_r5_edge_cache_disconnect_plus_unreadable_snapshot_index_still_rolls_back(tmp_path, monkeypatch, start_at, to_arg):
    """CR r5 Must-Fix #1 (most dangerous case): forward PUT lands & disconnects + snapshot index
    returns 500 during rollback -> must STILL roll back live KV to start_at (never falsely report rolled back)."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, _ = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    world.kv['trading:config'] = deepcopy(world.states[start_at]['trading:config'])
    cached_get, _ = _install_kv_edge_cache(world, monkeypatch, ttl_s=60.0)
    _install_stale_exec(world, monkeypatch, cached_get)

    rc = sys.modules['runtime_context']
    orig_req = rc.request
    tc_puts = {'n': 0}

    def wrapped_get(k):
        if k.endswith('index') and tc_puts['n'] >= 1:
            return {'http_status': 500, 'body': None}
        return cached_get(k)

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config':
                tc_puts['n'] += 1
                if tc_puts['n'] == 1:
                    raise ConnectionError('reset_after_land')
        return reply

    rc.kv_get = wrapped_get
    rc.request = wrapped_req
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', to_arg, '--execute']
    with pytest.raises(RuntimeError):
        world.tool.main()
    assert _state_index(world) == start_at


@pytest.mark.parametrize('kind', ['A1_disconnect_foreign', 'A2b_500_foreign'])
@pytest.mark.parametrize('rb_step', [1, 2])
def test_cr_r5_edge_cache_foreign_writer_never_overwritten(tmp_path, monkeypatch, kind, rb_step):
    """CR r5 Must-Fix #1 + CR r4 Must-Fix #1 combined: even under 60s KV edge cache, a foreign
    write during rollback retry MUST be observed after cache settle and NEVER overwritten."""
    from urllib.parse import unquote

    auth = 'Wei 1/11 cutover chain'
    world, raw = _post_111_three_step_world(tmp_path, monkeypatch, authorization=auth)
    _install_kv_edge_cache(world, monkeypatch, ttl_s=60.0)
    orig_req = sys.modules['runtime_context'].request
    foreign_val = {**deepcopy(raw), 'foreign_edge_cache_marker': f'{kind}_{rb_step}'}
    state = {'fwd_puts': 0, 'in_rb': False, 'rb_puts': 0, 'injected': False}

    def wrapped_req(url, *, method='GET', body=None, headers=None, timeout=120):
        if method == 'PUT' and '/values/' in url:
            key = unquote(url.split('/values/')[1].split('?')[0])
            if key == 'trading:config':
                if not state['in_rb']:
                    state['fwd_puts'] += 1
                    reply = orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                    if state['fwd_puts'] == 2:
                        state['in_rb'] = True
                        raise ConnectionError('trigger_2step_rollback')
                    return reply
                state['rb_puts'] += 1
                if state['rb_puts'] == rb_step and not state['injected']:
                    state['injected'] = True
                    if kind == 'A1_disconnect_foreign':
                        orig_req(url, method=method, body=body, headers=headers, timeout=timeout)
                        world.kv['trading:config'] = deepcopy(foreign_val)
                        raise ConnectionError('rb_drop_after_foreign')
                    world.kv['trading:config'] = deepcopy(foreign_val)
                    return {'http_status': 500, 'body': {'success': False}}
        return orig_req(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = wrapped_req
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='production_config_changed_before_rollback_write:trading:config'):
        world.tool.main()
    assert world.kv['trading:config'] == foreign_val


def test_cr_r5_mutation_guards_r1_ast_not_substring_and_step_down_to_r1_checks_marker(tmp_path, monkeypatch):
    """CR r5 SA mutation guards:
    1. Replacing AST marker parser with plain substring search MUST fail end-to-end `activate-chain`
       when `l4_portfolio.py` only has the marker in a comment or nested function.
    2. Stepping DOWN from P3 -> P2 (where P2 still enables R1) MUST still require the R1 marker."""
    auth = 'Wei 1/11 cutover chain'

    # Guard 1: commented / nested marker rejected end-to-end on activate-chain --to 2
    for fake_py in (
        '# L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n',
        'def _not_top_level():\n    L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True\n',
        'DOC = "L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True"\n',
    ):
        world, raw = _post_111_three_step_world(tmp_path / f'g1_{abs(hash(fake_py))}', monkeypatch, authorization=auth)
        monkeypatch.setattr(world.tool, 'read_controller_portfolio_at_sha', lambda *_a, _txt=fake_py, **_kw: _txt)
        sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(world.tmp),
                    '--out', str(world.out), '--controller', str(world.controller),
                    '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
        with pytest.raises(RuntimeError, match='live_controller_r1_solver_fix_missing'):
            world.tool.main()
        assert world.kv['trading:config'] == raw

    # Guard 2: stepping BACKWARD from a non-R1 state back into an R1-enabled state MUST check marker
    # (turning R1 ON via rollback is just as unsafe without PR #1016; turning R1 OFF stays exempt).
    world_back, raw_back = _post_111_three_step_world(tmp_path / 'g2_back', monkeypatch, authorization=auth)
    p1_b, p2_b = world_back.chain[0], world_back.chain[1]
    p3_disable_r1 = prepare_policy_covariance_estimator_packet(
        raw_config=p2_b['next_config'], merged_config=p2_b['next_merged_config'], risk_config=p2_b['next_risk_config'],
        covariance_estimator='pairwise_fallback_v1', engineering_receipt={'step': 'disable_r1'}, source_reference=auth,
    )
    g3_disable_r1 = {
        'admission': {'a': 1}, 'source_reference': auth, 'approval_checksum': '9' * 64,
        'configuration': {'trading_config': p3_disable_r1['next_merged_config'], 'risk_config': p3_disable_r1['next_risk_config']},
        'approved_l4_execution_policy_change': {'activation_checksums': [
            digest(p1_b['activation']), digest(p2_b['activation']), digest(p3_disable_r1['activation']),
        ]},
    }
    world_back.chain = [p1_b, p2_b, p3_disable_r1]
    world_back.states = chain_states(world_back.chain)
    world_back.grants[3] = g3_disable_r1
    world_back.kv['grant:p3'] = g3_disable_r1
    world_back.kv['trading:config'] = deepcopy(world_back.states[3]['trading:config'])
    (world_back.out / 'policy-chain.json').write_text(json.dumps(world_back.chain), encoding='utf-8')
    (world_back.out / 'policy-grants.json').write_text(json.dumps(world_back.grants[1:]), encoding='utf-8')
    world_back.sync_admission()
    monkeypatch.setattr(world_back.tool, 'read_controller_portfolio_at_sha', lambda *_a, **_kw: '# no marker\n')
    assert world_back.tool.transition_enables_r1(world_back.states[3]['trading:config'], world_back.states[2]['trading:config'], forward=False) is True
    assert world_back.tool.transition_enables_r1(world_back.states[2]['trading:config'], world_back.states[1]['trading:config'], forward=False) is False
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(world_back.tmp),
                '--out', str(world_back.out), '--controller', str(world_back.controller),
                '--admission-dir', str(world_back.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match='live_controller_r1_solver_fix_missing'):
        world_back.tool.main()
    assert _state_index(world_back) == 3


