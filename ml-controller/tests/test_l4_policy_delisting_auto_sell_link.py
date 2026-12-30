"""Card #1032: tests for l4-policy-delisting-auto-sell-change-v1 (prepare-delisting-auto-sell).

Covers:
- On (absent/default true) -> Off (false) -> On (true), plus explicit true -> false -> rollback & continue-from.
- Unauthorized / missing / whitespace source_reference, missing admission, mismatched authorization phrase.
- Smuggled extra field changes (in delistingAutoSell, trading:config, l4Distribution, risk_config) rejected.
- Non-boolean values and no-op toggles rejected.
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
# Strip delistingAutoSell so negative tests work both before and after PR #996 merges.
UNSUPPORTED_DELISTING_TS = re.sub(
    r'function\s+resolveDelistingAutoSellConfig\b',
    'function _removedResolveDelistingAutoSellConfig',
    re.sub(r'^\s*delistingAutoSell\??:.*$', '', _BASE_TRADING_CONFIG_TS, flags=re.M),
)
PR996_TRADING_CONFIG_TS = UNSUPPORTED_DELISTING_TS.replace(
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


def _enable_worker_health(monkeypatch, tool, *, live_sha='b' * 40, ts_text=PR996_TRADING_CONFIG_TS):
    orig_request = sys.modules['runtime_context'].request

    def wrapped_request(url, *, method='GET', body=None, headers=None, timeout=120):
        if url.endswith('/api/health') and method == 'GET':
            return {'http_status': 200, 'body': {'ok': True, 'provenance': {'sourceSha': live_sha}}}
        return orig_request(url, method=method, body=body, headers=headers, timeout=timeout)

    sys.modules['runtime_context'].request = wrapped_request
    monkeypatch.setattr(tool, 'read_worker_trading_config_at_sha', lambda sha, repo=REPO: ts_text)

from services.l4_policy_activation import (
    DELISTING_AUTO_SELL_SCHEMA,
    apply_delisting_auto_sell,
    chain_states,
    delisting_auto_sell_change_document,
    expected_configuration,
    policy_grants,
    step_writes,
    validate_activation_chain,
    with_policy_activations,
)
from services.l4_release_packet import (
    POLICY_PACKET_SCHEMAS,
    prepare_policy_delisting_auto_sell_packet,
)
from services.paired_nav_journal import digest
from test_l4_policy_activation import (
    R,
    T,
    _ActivateWorld,
    _prepare,
    _v2_world,
)


def _delisting_world(*, initial_enabled=None):
    raw, merged, risk = _v2_world()
    raw = {**deepcopy(raw), 'position': {'maxPositions': 5}}
    merged = {**deepcopy(merged), 'position': {'maxPositions': 5, 'minPositionValue': 30000}}
    if initial_enabled is not None:
        raw['delistingAutoSell'] = {'enabled': initial_enabled}
        merged['delistingAutoSell'] = {'enabled': initial_enabled}
    return raw, merged, risk


def _delisting_packet(raw=None, merged=None, risk=None, *, enabled=False, source_reference='Wei 12/28 AQ delisting'):
    if raw is None:
        raw, merged, risk = _delisting_world()
    return prepare_policy_delisting_auto_sell_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        enabled=enabled,
        engineering_receipt={'card': 1032, 'sha': 'c' * 40},
        source_reference=source_reference,
    )


def test_delisting_auto_sell_on_off_on_chain_roundtrip_and_distinct_identities():
    raw, merged, risk = _delisting_world()  # absent == default ON (true)
    flags = {'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': 'false',
                                                       'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}

    # Step 1: On (absent) -> Off (false)
    p1_off = _delisting_packet(raw=raw, merged=merged, risk=risk, enabled=False)
    assert p1_off['schema_version'] == 'l4-policy-delisting-auto-sell-packet-v1'
    assert p1_off['schema_version'] in POLICY_PACKET_SCHEMAS
    assert p1_off['activation']['schema_version'] == DELISTING_AUTO_SELL_SCHEMA
    assert p1_off['activation']['previous_enabled'] is None
    assert p1_off['activation']['enabled'] is False
    assert p1_off['write_order'] == p1_off['rollback_order'] == ['trading:config']
    assert p1_off['next_config']['delistingAutoSell'] == {'enabled': False}
    assert p1_off['next_merged_config']['delistingAutoSell'] == {'enabled': False}
    assert p1_off['next_config']['l4Distribution'] == raw['l4Distribution']
    assert p1_off['next_risk_config'] == risk

    # Step 2: Off (false) -> On (true)
    p2_on = _delisting_packet(
        raw=p1_off['next_config'],
        merged=p1_off['next_merged_config'],
        risk=p1_off['next_risk_config'],
        enabled=True,
    )
    assert p2_on['activation']['previous_enabled'] is False
    assert p2_on['activation']['enabled'] is True
    assert p2_on['next_config']['delistingAutoSell'] == {'enabled': True}
    assert p2_on['next_merged_config']['delistingAutoSell'] == {'enabled': True}
    assert p2_on['rollback_config'] == p1_off['next_config']

    # Chain replay through validate_activation_chain (S -> P1 -> P2)
    before = {'trading_config': merged, 'risk_config': risk}
    after_p1 = {'trading_config': deepcopy(p1_off['next_merged_config']), 'risk_config': deepcopy(risk), **deepcopy(flags)}
    after_p2 = {'trading_config': deepcopy(p2_on['next_merged_config']), 'risk_config': deepcopy(risk), **deepcopy(flags)}
    validate_activation_chain(before, after_p1, [p1_off['activation']])
    assert after_p1['trading_config'] == merged
    validate_activation_chain(before, after_p2, [p1_off['activation'], p2_on['activation']])
    assert after_p2['trading_config'] == merged

    # Chain states & step writes for S -> P1 (off) -> P2 (on) -> P1 (off) -> S (absent)
    chain = [p1_off, p2_on]
    states = chain_states(chain)
    assert 'delistingAutoSell' not in states[0][T]
    assert states[1][T]['delistingAutoSell'] == {'enabled': False}
    assert states[2][T]['delistingAutoSell'] == {'enabled': True}
    assert step_writes(chain, states[0], 1) == (0, [(T, states[0][T], states[1][T])])
    assert step_writes(chain, states[1], 2) == (1, [(T, states[1][T], states[2][T])])
    assert step_writes(chain, states[2], 1) == (2, [(T, states[2][T], states[1][T])])

    # Release manifest registration accepts both steps.
    manifest, behavior = with_policy_activations(
        {}, {'runtime_admission': 'S'},
        chain=[p1_off['activation'], p2_on['activation']],
        keys=['P1', 'P2'],
    )
    assert [a['schema_version'] for a in manifest['policy_activations']] == [
        DELISTING_AUTO_SELL_SCHEMA, DELISTING_AUTO_SELL_SCHEMA,
    ]
    assert behavior['policy_runtime_admissions'] == ['P1', 'P2']

    # Explicit true -> false -> true (via expected_configuration) also works cleanly.
    raw_true, merged_true, risk_true = _delisting_world(initial_enabled=True)
    off_from_true = _delisting_packet(raw=raw_true, merged=merged_true, risk=risk_true, enabled=False)
    assert off_from_true['activation']['previous_enabled'] is True
    t_off, r_off = expected_configuration({'trading_config': merged_true, 'risk_config': risk_true}, off_from_true['activation'])
    assert t_off['delistingAutoSell'] == {'enabled': False} and r_off == risk_true
    on_again = _delisting_packet(raw=off_from_true['next_config'], merged=t_off, risk=r_off, enabled=True)
    t_on, _ = expected_configuration({'trading_config': t_off, 'risk_config': r_off}, on_again['activation'])
    assert t_on['delistingAutoSell'] == {'enabled': True}


@pytest.mark.parametrize('bad_enabled', [1, 0, 'true', 'false', None, [], {'enabled': True}])
def test_delisting_auto_sell_rejects_non_booleans(bad_enabled):
    _, merged, _ = _delisting_world()
    with pytest.raises(ValueError, match='delisting_auto_sell_not_bool'):
        apply_delisting_auto_sell(merged, bad_enabled)


def test_delisting_auto_sell_rejects_noop_malformed_section_and_smuggled_fields():
    raw, merged, risk = _delisting_world()
    flags = {'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': 'false',
                                                       'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}

    # No-op rejected
    _, merged_off, _ = _delisting_world(initial_enabled=False)
    with pytest.raises(ValueError, match='delisting_auto_sell_noop'):
        apply_delisting_auto_sell(merged_off, False)
    _, merged_on, _ = _delisting_world(initial_enabled=True)
    with pytest.raises(ValueError, match='delisting_auto_sell_noop'):
        apply_delisting_auto_sell(merged_on, True)

    # Malformed existing section rejected
    for bad_section in ('false', True, ['enabled'], {'enabled': 'false'}, {'enabled': True, 'extra': 1}):
        bad_cfg = {**deepcopy(merged), 'delistingAutoSell': bad_section}
        with pytest.raises(ValueError, match='delisting_auto_sell_section_invalid'):
            apply_delisting_auto_sell(bad_cfg, False)

    # Smuggled extra fields in `after` rejected by validate_activation_chain
    p1 = _delisting_packet(raw=raw, merged=merged, risk=risk, enabled=False)
    before = {'trading_config': merged, 'risk_config': risk}

    def after(trading, r=risk):
        return {'trading_config': deepcopy(trading), 'risk_config': deepcopy(r), **deepcopy(flags)}

    smuggled_cases = [
        ({**deepcopy(p1['next_merged_config']), 'delistingAutoSell': {'enabled': False, 'extra': 1}}, risk),
        ({**deepcopy(p1['next_merged_config']), 'position': {**merged['position'], 'maxPositions': 9}}, risk),
        ({**deepcopy(p1['next_merged_config']), 'fees': {'commission': 0.99}}, risk),
        ({**deepcopy(p1['next_merged_config']), 'l4Distribution': {**merged['l4Distribution'], 'constraints': {**merged['l4Distribution']['constraints'], 'risk_aversion': 99.0}}}, risk),
        (p1['next_merged_config'], {**deepcopy(risk), 'position': {**risk['position'], 'maxSingleNamePct': 0.5}}),
        (merged, risk),  # no change at all
    ]
    for bad_trading, bad_risk in smuggled_cases:
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(bad_trading, bad_risk), [p1['activation']])

    # Tampered activation checksum / previous_enabled rejected
    for field, val in (('next_delisting_auto_sell_checksum', '0' * 64), ('previous_enabled', True)):
        forged = {**deepcopy(p1['activation']), field: val}
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(p1['next_merged_config']), [forged])

    # Non-paper scope and missing/whitespace source_reference rejected
    non_paper = deepcopy(merged)
    non_paper['l4Distribution']['scope'] = 'private_research'
    with pytest.raises(ValueError, match='delisting_auto_sell_source_policy'):
        delisting_auto_sell_change_document(non_paper, enabled=False, engineering_receipt_checksum='e' * 64, source_reference='x')
    for bad_ref in ('', '   ', None):
        with pytest.raises(ValueError, match='review_reference'):
            delisting_auto_sell_change_document(merged, enabled=False, engineering_receipt_checksum='e' * 64, source_reference=bad_ref)


def _delisting_activate_world(tmp_path, monkeypatch, *, authorization='Wei 12/28 AQ delisting toggle'):
    from services import active8_nav_adoption, active8_paper_admission
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    raw, merged, risk = _delisting_world()
    p1_off = _delisting_packet(raw=raw, merged=merged, risk=risk, enabled=False)
    p2_on = _delisting_packet(
        raw=p1_off['next_config'], merged=p1_off['next_merged_config'], risk=p1_off['next_risk_config'], enabled=True,
    )
    world.chain = [p1_off, p2_on]
    world.states = chain_states(world.chain)
    source = {
        'admission': {'a': 1},
        'source_reference': authorization,
        'approval_checksum': 's' * 64,
        'configuration': {'trading_config': merged, 'risk_config': risk},
    }
    g1 = {
        'admission': {'a': 1},
        'source_reference': authorization,
        'approval_checksum': '1' * 64,
        'configuration': {'trading_config': p1_off['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1_off['activation'])]},
    }
    g2 = {
        'admission': {'a': 1},
        'source_reference': authorization,
        'approval_checksum': '2' * 64,
        'configuration': {'trading_config': p2_on['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1_off['activation']), digest(p2_on['activation'])]},
    }
    world.grants = [source, g1, g2]
    (world.controller / 'services/native_execution_behavior_release.json').write_text(
        json.dumps({
            'runtime_admission': 'grant:s',
            'policy_runtime_admissions': ['grant:p1', 'grant:p2'],
            'authorization': authorization,
        }),
        encoding='utf-8',
    )
    world.kv = {'grant:s': source, 'grant:p1': g1, 'grant:p2': g2, **json.loads(json.dumps(world.states[0]))}
    (world.out / 'policy-chain.json').write_text(json.dumps(world.chain), encoding='utf-8')
    (world.out / 'policy-grants.json').write_text(json.dumps([g1, g2]), encoding='utf-8')

    def live():
        cur = world.kv['trading:config'].get('delistingAutoSell')
        if cur == {'enabled': False}:
            return g1
        if cur == {'enabled': True}:
            return g2
        return source

    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live())
    _enable_worker_health(monkeypatch, world.tool, ts_text=PR996_TRADING_CONFIG_TS)
    return world, raw


def test_activate_delisting_auto_sell_on_off_on_and_auth_blocks(tmp_path, monkeypatch, capsys):
    auth = 'Wei 12/28 AQ delisting toggle'
    world, raw = _delisting_activate_world(tmp_path, monkeypatch, authorization=auth)
    base_argv = list(sys.argv)
    world.sync_admission()

    # Unauthorized (missing --admission-dir) -> blocked.
    sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--to', '1', '--execute']
    with pytest.raises(SystemExit, match='needs --admission-dir'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # Mismatched authorization phrase -> blocked, 0 KV writes.
    sys.argv = [*base_argv, '--authorization', 'mismatched phrase', '--to', '1', '--execute']
    with pytest.raises(RuntimeError, match='activation_authorization_mismatch'):
        world.tool.main()
    assert world.kv['trading:config'] == raw

    # Step 1: On (absent) -> Off (false)
    sys.argv = [*base_argv, '--authorization', auth, '--to', '1', '--execute']
    world.tool.main()
    out1 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out1['status'] == 'config_written_readback_verified'
    assert out1['manifest_update_required']['changed_config_path'] == 'delistingAutoSell.enabled'
    assert world.kv['trading:config']['delistingAutoSell'] == {'enabled': False}

    # Step 2: Off (false) -> On (true)
    sys.argv = [*base_argv, '--authorization', auth, '--to', '2', '--execute']
    world.tool.main()
    out2 = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out2['status'] == 'config_written_readback_verified'
    assert world.kv['trading:config']['delistingAutoSell'] == {'enabled': True}


def test_prepare_delisting_auto_sell_cli_and_no_value_leak(tmp_path, monkeypatch, capsys):
    from services import worker_config_client
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _delisting_world()
    sentinel = 'DELISTING_RAW_SENTINEL_NEVER_PRINT'
    raw['fees'] = {'commission': 0.001425, 'sentinel': sentinel}
    merged['fees'] = {'commission': 0.001425, 'sentinel': sentinel}
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    _enable_worker_health(monkeypatch, tool, ts_text=PR996_TRADING_CONFIG_TS)
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]

    # Step 1: prepare false (off)
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-delisting-auto-sell', *base, '--delisting-auto-sell', 'false',
    ])
    tool.main()
    stdout = capsys.readouterr().out
    assert sentinel not in stdout
    payload = json.loads(stdout)
    assert payload['delisting_auto_sell_enabled'] is False
    assert payload['manifest_update_required']['update_fields'] == ['keys.trading:config.digest']

    # Step 2: append true (on) to the same chain
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-delisting-auto-sell', *base, '--delisting-auto-sell', 'true',
    ])
    tool.main()
    payload2 = json.loads(capsys.readouterr().out)
    assert payload2['chain_length'] == 2
    assert payload2['delisting_auto_sell_enabled'] is True
    chain = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert len(chain) == 2
    assert chain[0]['next_config']['delistingAutoSell'] == {'enabled': False}
    assert chain[1]['next_config']['delistingAutoSell'] == {'enabled': True}

    # Wrong flag pairing rejected
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-risk', *base, '--delisting-auto-sell', 'false',
    ])
    with pytest.raises(SystemExit, match='--delisting-auto-sell goes with prepare-delisting-auto-sell'):
        tool.main()


from test_strategy_nav_runtime_approval import (CLOCK, RISK_DEFAULTS, V1_POLICY, seal,  # noqa: E402,F401
                                                validate_runtime_approval, source_grant, native_runner)


def test_delisting_auto_sell_on_off_on_validates_on_real_grant_path_and_rejects_tamper(source_grant):
    from services.l4_policy_activation import activation_document
    admission, approval, manifest = source_grant
    prior = approval['prior_runtime_approval']
    config = prior['configuration']
    trading = {**config['trading_config'], 'l4Distribution': deepcopy(V1_POLICY),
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

    a1, t1 = delisting_auto_sell_change_document(
        v2_trading, enabled=False,
        engineering_receipt_checksum='d' * 64, source_reference='Wei 12/28 AQ delisting off',
    )
    a2, t2 = delisting_auto_sell_change_document(
        t1, enabled=True,
        engineering_receipt_checksum='e' * 64, source_reference='Wei 12/28 AQ delisting on',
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
    assert 'delistingAutoSell' not in source['configuration']['trading_config']
    assert p1['configuration']['trading_config']['delistingAutoSell'] == {'enabled': False}
    assert p2['configuration']['trading_config']['delistingAutoSell'] == {'enabled': True}

    tampered = deepcopy(p1)
    tampered['configuration']['trading_config']['position']['maxPositions'] = 8
    seal(tampered)
    with pytest.raises(RuntimeError):
        validate_runtime_approval(tampered, admission, now=CLOCK)


# --- SA #4: Live Worker config validator guardrail (delistingAutoSell) -----------------------------

@pytest.mark.parametrize('target_flag', ['false', 'true'])
def test_sa4_live_worker_guardrail_rejects_unrecognized_delisting_auto_sell_on_prepare_and_activate(
    tmp_path, monkeypatch, target_flag
):
    """SA #4: when live Worker tradingConfig.ts does NOT yet recognize delistingAutoSell (e.g. current main
    before PR #996), BOTH prepare-delisting-auto-sell AND activate / activate-chain directly refuse."""
    from services import worker_config_client

    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    assert tool.worker_trading_config_recognizes_field(
        UNSUPPORTED_DELISTING_TS, 'delistingAutoSell.enabled',
    ) is False
    assert tool.worker_trading_config_recognizes_field(
        PR996_TRADING_CONFIG_TS, 'delistingAutoSell.enabled',
    ) is True
    # Type declaration alone without mergeConfig wiring is still rejected.
    type_only = UNSUPPORTED_DELISTING_TS.replace(
        '  mlTraining?: MlTrainingConfig\n',
        '  mlTraining?: MlTrainingConfig\n  delistingAutoSell?: { enabled?: boolean }\n',
        1,
    )
    assert tool.worker_trading_config_recognizes_field(type_only, 'delistingAutoSell.enabled') is False

    # Live Worker running pre-PR #996 tradingConfig.ts rejects prepare-delisting-auto-sell directly!
    head_sha = subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip()
    raw, merged, risk = _delisting_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    _enable_worker_health(monkeypatch, tool, live_sha=head_sha, ts_text=UNSUPPORTED_DELISTING_TS)
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-delisting-auto-sell', *base, '--delisting-auto-sell', target_flag,
    ])
    with pytest.raises(RuntimeError, match=r'live_worker_config_validator_unrecognized_field:delistingAutoSell\.enabled'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()

    # activate AND activate-chain also refuse BEFORE any KV write when live Worker doesn't recognize it!
    auth = 'Wei 12/28 AQ delisting toggle'
    world, raw_before = _delisting_activate_world(tmp_path / 'act', monkeypatch, authorization=auth)
    _enable_worker_health(monkeypatch, world.tool, ts_text=UNSUPPORTED_DELISTING_TS)
    world.sync_admission()
    sys.argv = ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path / 'act'),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '1', '--execute']
    with pytest.raises(RuntimeError, match=r'live_worker_config_validator_unrecognized_field:delistingAutoSell\.enabled'):
        world.tool.main()
    assert world.kv['trading:config'] == raw_before

    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path / 'act'),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match=r'live_worker_config_validator_unrecognized_field:delistingAutoSell\.enabled'):
        world.tool.main()
    assert world.kv['trading:config'] == raw_before


def test_sa1_activate_chain_delisting_off_on_auto_rolls_back_on_step2_failure(tmp_path, monkeypatch):
    """SA #1: in a 2-step delisting chain (S -> P1 off -> P2 on), if step 2 fails, step 1 auto-rolls back to S."""
    from services import active8_paper_admission

    auth = 'Wei 12/28 AQ delisting toggle'
    world, raw = _delisting_activate_world(tmp_path, monkeypatch, authorization=auth)
    world.sync_admission()
    orig_verify = active8_paper_admission.verify_active_approval
    calls = {'n': 0}

    def fail_step2(adm):
        calls['n'] += 1
        if calls['n'] == 2:
            raise RuntimeError('simulated_step2_delisting_failure')
        return orig_verify(adm)

    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', fail_step2)
    sys.argv = ['activate_l4_policy.py', 'activate-chain', '--workspace-root', str(tmp_path),
                '--out', str(world.out), '--controller', str(world.controller),
                '--admission-dir', str(world.admission), '--authorization', auth, '--to', '2', '--execute']
    with pytest.raises(RuntimeError, match=r'chain_step_failed_and_rolled_back:failed_step=P1->P2:rolled_back_to=source'):
        world.tool.main()
    assert world.kv['trading:config'] == raw
    assert 'delistingAutoSell' not in world.kv['trading:config']
