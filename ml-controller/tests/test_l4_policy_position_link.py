"""Position link (l4-policy-position-change-v1): board#644 turns on the 13:20 second_waiting limit fill.

trading:config.position.l4SecondWaitingDeadlineFill has no code default (absent means off) and is part of the
merged config, i.e. the Paper grant identity. It is written by a policy-chain step (activate_l4_policy
prepare-position), add-only, real booleans only, with the policy and risk_config unchanged.
"""
from copy import deepcopy

import pytest

from services.l4_policy_activation import chain_states, step_writes
from test_l4_policy_activation import R, T, _ActivateWorld, _prepare, _v2_world

POSITION_DECLARED = {'l4SecondWaitingDeadlineFill': True}


def _position_world():
    """The v2 world with a Worker-merged position section (defaults under the raw position section)."""
    raw, merged, risk = _v2_world()
    raw = {**deepcopy(raw), 'position': {'maxPositions': 6}}
    merged = {**deepcopy(merged), 'position': {'maxPositions': 6, 'maxSinglePosition': .2, 'kelly': {'fraction': .25}}}
    return raw, merged, risk


def _position_packet(raw=None, merged=None, risk=None, fields=POSITION_DECLARED):
    from services.l4_release_packet import prepare_policy_position_packet
    world = _position_world()
    return prepare_policy_position_packet(
        raw_config=world[0] if raw is None else raw, merged_config=world[1] if merged is None else merged,
        risk_config=world[2] if risk is None else risk, position_fields=fields, engineering_receipt={'r': 'position'},
        source_reference='test-only')


def test_position_packet_adds_only_the_declared_switch_to_trading_config():
    from services.l4_policy_activation import POSITION_SCHEMA, declared_risk_fields
    from services.paired_nav_journal import digest
    raw, merged, risk = _position_world()
    packet = _position_packet()
    assert packet['schema_version'] == 'l4-policy-position-packet-v1'
    assert packet['activation']['schema_version'] == POSITION_SCHEMA
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['next_config'] == {**raw, 'position': {**raw['position'], 'l4SecondWaitingDeadlineFill': True}}
    assert packet['next_merged_config'] == {**merged, 'position': {**merged['position'], 'l4SecondWaitingDeadlineFill': True}}
    assert packet['rollback_config'] == raw and packet['rollback_risk_config'] == packet['next_risk_config'] == risk
    assert packet['next_merged_config']['l4Distribution'] == merged['l4Distribution']
    activation = packet['activation']
    assert activation['previous_policy_checksum'] == activation['next_policy_checksum'] == digest(merged['l4Distribution'])
    assert activation['previous_position_checksum'] == digest(merged['position'])
    assert activation['next_position_checksum'] == digest(packet['next_merged_config']['position'])
    assert packet['approved_policy_identity'] == merged['l4Distribution']['opb']['approved_policy_identity']
    assert declared_risk_fields(activation) == {}
    states = chain_states([packet])
    assert states[0] == {T: raw, R: risk} and states[1] == {T: packet['next_config'], R: risk}
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])
    assert step_writes([packet], {T: packet['next_config'], R: risk}, 0) == (1, [(T, packet['next_config'], raw)])


def test_position_link_without_a_raw_position_section_still_merges_to_the_declared_change():
    raw, merged, risk = _position_world()
    bare = {k: v for k, v in raw.items() if k != 'position'}
    packet = _position_packet(raw=bare, merged=merged, risk=risk)
    assert packet['next_config']['position'] == {'l4SecondWaitingDeadlineFill': True}
    assert packet['next_merged_config']['position']['l4SecondWaitingDeadlineFill'] is True


@pytest.mark.parametrize('fields,reason', [
    ({}, 'position_fields'), ({'maxPositions': 7}, 'position_fields'),
    ({'l4EntryContinuationDeadline': '13:20'}, 'position_fields'),
    ({'l4SecondWaitingDeadlineFill': True, 'maxSinglePosition': .3}, 'position_fields'),
    ({'l4SecondWaitingDeadlineFill': 1}, 'position_field_not_bool'),
    ({'l4SecondWaitingDeadlineFill': 0}, 'position_field_not_bool'),
    ({'l4SecondWaitingDeadlineFill': 'true'}, 'position_field_not_bool'),
    ({'l4SecondWaitingDeadlineFill': None}, 'position_field_not_bool')])
def test_position_link_refuses_unknown_keys_and_non_booleans(fields, reason):
    from services.l4_policy_activation import position_change_document
    _, merged, _ = _position_world()
    with pytest.raises(ValueError, match=reason):
        position_change_document(merged, position_fields=fields, engineering_receipt_checksum='e' * 64,
                                 source_reference='x')


def test_position_link_is_add_only():
    raw, merged, risk = _position_world()
    present = {**merged, 'position': {**merged['position'], 'l4SecondWaitingDeadlineFill': False}}
    with pytest.raises(ValueError, match='position_field_present:l4SecondWaitingDeadlineFill'):
        _position_packet(raw=raw, merged=present, risk=risk)
    with pytest.raises(ValueError, match='position_field_present:l4SecondWaitingDeadlineFill'):
        _position_packet(raw={**raw, 'position': {**raw['position'], 'l4SecondWaitingDeadlineFill': True}},
                         merged=merged, risk=risk)
    with pytest.raises(ValueError, match='position_section'):
        _position_packet(raw={**raw, 'position': 'x'}, merged=merged, risk=risk)
    with pytest.raises(ValueError, match='l4_policy_position_raw_policy_not_merged_policy'):
        _position_packet(raw={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}}, merged=merged,
                         risk=risk)
    with pytest.raises(ValueError, match='position_change_source_policy'):
        _position_packet(merged={**merged, 'l4Distribution': {**merged['l4Distribution'], 'scope': 'live'}})


def test_grant_validator_recomputes_the_position_link_and_rejects_any_other_config():
    from services.l4_policy_activation import POSITION_SCHEMA, validate_activation_chain, with_policy_activations
    from services.l4_release_packet import prepare_policy_change_packet
    _, merged, risk = _position_world()
    packet = _position_packet()
    flags = {'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': 'false',
                                                       'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}
    before = {'trading_config': merged, 'risk_config': risk}

    def after(trading):
        return {'trading_config': deepcopy(trading), 'risk_config': deepcopy(risk), **deepcopy(flags)}
    good = after(packet['next_merged_config'])
    validate_activation_chain(before, good, [packet['activation']])
    assert good['trading_config'] == merged      # restored for the pin
    pos = merged['position']
    for bad in ({**merged, 'position': {**pos, 'l4SecondWaitingDeadlineFill': False}},
                {**merged, 'position': {**pos, 'l4SecondWaitingDeadlineFill': True, 'maxPositions': 8}},
                {**merged, 'position': {**pos, 'l4SecondWaitingDeadlineFill': 1}},
                merged):
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(bad), [packet['activation']])
    # A forged activation that smuggles another position field (checksums recomputed) is refused by the whitelist.
    from services.paired_nav_journal import digest
    smuggled_pos = {**pos, 'l4SecondWaitingDeadlineFill': True, 'maxPositions': 8}
    forged = {**packet['activation'], 'position_added_fields': {'l4SecondWaitingDeadlineFill': True, 'maxPositions': 8},
              'next_position_checksum': digest(smuggled_pos)}
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after({**merged, 'position': smuggled_pos}), [forged])
    # An activation whose checksums do not match its declared field is refused too.
    stale = {**packet['activation'], 'next_position_checksum': digest(pos)}
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(packet['next_merged_config']), [stale])
    # A constraints change may follow the position link; the release binds both as P1, P2.
    nxt = prepare_policy_change_packet(packet, changes={'risk_aversion': 3.}, engineering_receipt={'r': 2},
                                       source_reference='test')
    assert nxt['next_merged_config']['position']['l4SecondWaitingDeadlineFill'] is True
    validate_activation_chain(before, after(nxt['next_merged_config']), [packet['activation'], nxt['activation']])
    manifest, _ = with_policy_activations({}, {'runtime_admission': 'S'},
                                          chain=[packet['activation'], nxt['activation']], keys=['P1', 'P2'])
    assert manifest['policy_activations'][0]['schema_version'] == POSITION_SCHEMA


def _position_activate_world(tmp_path, monkeypatch, *, at):
    """_ActivateWorld with S = the position world and P1 = its position link (trading:config only)."""
    import json
    from services import active8_nav_adoption, active8_paper_admission
    from services.paired_nav_journal import digest
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    _, merged, risk = _position_world()
    packet = _position_packet()
    world.chain, world.states = [packet], chain_states([packet])
    source = {'admission': {'a': 1}, 'approval_checksum': 's' * 64,
              'configuration': {'trading_config': merged, 'risk_config': risk}}
    p1 = {'admission': {'a': 1}, 'approval_checksum': 'p' * 64,
          'configuration': {'trading_config': packet['next_merged_config'], 'risk_config': risk},
          'approved_l4_execution_policy_change': {'activation_checksums': [digest(packet['activation'])]}}
    world.grants = [source, p1]
    world.kv = {'grant:s': source, 'grant:p1': p1, **json.loads(json.dumps(world.states[at]))}
    (world.out / 'policy-chain.json').write_text(json.dumps(world.chain), encoding='utf-8')
    (world.out / 'policy-grants.json').write_text(json.dumps([p1]), encoding='utf-8')
    live = lambda: (p1 if world.kv['trading:config'] == packet['next_config'] else source)
    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live())
    return world, packet


def test_activate_dry_run_to_the_position_link_plans_one_trading_config_write(tmp_path, monkeypatch):
    from services.paired_nav_journal import digest
    world, packet = _position_activate_world(tmp_path, monkeypatch, at=0)
    before = dict(world.kv)
    world.activate('1', execute=False)
    plan = world.receipt('activation-source-P1-dry-run.json')
    assert plan['writes'] == [{'key': 'trading:config', 'from_checksum': digest(packet['rollback_config']),
                               'to_checksum': digest(packet['next_config'])}]
    assert plan['grant_checksum'] == 'p' * 64 and world.kv == before


@pytest.mark.parametrize('at,to,receipt', [(0, '1', 'activation-source-P1-receipt.json'),
                                           (1, 'source', 'activation-P1-source-receipt.json')])
def test_activate_moves_the_position_link_and_the_risk_view_must_not_move(tmp_path, monkeypatch, at, to, receipt):
    world, packet = _position_activate_world(tmp_path, monkeypatch, at=at)
    world.activate(to)
    assert world.receipt(receipt)['status'] == 'config_written_readback_verified'
    assert world.kv['trading:config'] == (packet['next_config'] if to == '1' else packet['rollback_config'])
    assert world.kv['trading:config']['position'].get('l4SecondWaitingDeadlineFill') is (True if to == '1' else None)
    assert world.kv['trading:risk_config'] == packet['rollback_risk_config']


def test_prepare_position_cli_packets_the_live_step(tmp_path, monkeypatch):
    import json
    import sys
    from services import worker_config_client
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _position_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base,
                                      '--position-set', 'l4SecondWaitingDeadlineFill=true'])
    tool.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['activation']['position_added_fields'] == POSITION_DECLARED and packet['controller_source_sha'] == 'e' * 40
    assert packet['next_config']['position']['l4SecondWaitingDeadlineFill'] is True and packet['rollback_config'] == raw
    (out / 'policy-chain.json').unlink()
    for bad, reason in (('l4SecondWaitingDeadlineFill=1', 'position_field_not_bool'),
                        ('l4SecondWaitingDeadlineFill="true"', 'position_field_not_bool'),
                        ('l4SecondWaitingDeadlineFill=NaN', 'non-finite')):
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base, '--position-set', bad])
        with pytest.raises((SystemExit, ValueError), match=reason):
            tool.main()
        assert not (out / 'policy-chain.json').exists()
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base,
                                      '--position-set', 'l4SecondWaitingDeadlineFill=true',
                                      '--position-set', 'l4SecondWaitingDeadlineFill=false'])
    with pytest.raises(SystemExit, match='--position-set needs distinct KEY=JSON items'):
        tool.main()
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-risk', *base,
                                      '--position-set', 'l4SecondWaitingDeadlineFill=true'])
    with pytest.raises(SystemExit, match='--position-set goes with prepare-position'):
        tool.main()
    # A trading:config write between the two reads leaves no packet behind.
    reads = []

    def moving_kv(key):
        reads.append(key)
        body = json.loads(json.dumps(kv[key]))
        if key == 'trading:config' and reads.count(key) > 1:
            body['position'] = {**body['position'], 'maxPositions': 7}
        return {'http_status': 200, 'body': body}
    sys.modules['runtime_context'].kv_get = moving_kv
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base,
                                      '--position-set', 'l4SecondWaitingDeadlineFill=true'])
    with pytest.raises(RuntimeError, match='configuration_changed_during_prepare'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()


# The real grant path: policy_grants -> validate_runtime_approval / validate_source_release, nothing stubbed.
from test_strategy_nav_runtime_approval import (CLOCK, RISK_DEFAULTS, V1_POLICY, seal,  # noqa: E402,F401
                                                validate_runtime_approval, source_grant, native_runner)


def _position_grant_chain(grant):
    from services.l4_policy_activation import activation_document, position_change_document, policy_grants
    from services.paired_nav_journal import digest
    admission, approval, manifest = grant
    prior = approval['prior_runtime_approval']
    config = prior['configuration']
    trading = {**config['trading_config'], 'l4Distribution': deepcopy(V1_POLICY),
               'position': {'maxPctOfPortfolio': .25, 'maxPositions': 5},
               'circuit': {'maxPositionPct': .08, 'highVolReducedPosPct': .04}}
    risk = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
            'position': {'maxSingleNamePct': .25}, 'order': {}}
    _, v2_trading, v2_risk = activation_document(trading, risk, lookback=252, cost_objective='entry_round_trip_v1',
        risk_defaults=RISK_DEFAULTS, engineering_receipt_checksum='c' * 64, source_reference='S')
    config['trading_config'], config['risk_config'] = v2_trading, v2_risk
    config['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    seal(prior)
    manifest['prior_approval_checksum'] = prior['approval_checksum']
    manifest['prior_configuration_checksum'] = digest(config)
    for name in ('trading_config', 'risk_config'):
        approval['configuration'][name] = deepcopy(config[name])
    approval['configuration']['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    activation, next_config = position_change_document(v2_trading, position_fields=POSITION_DECLARED,
        engineering_receipt_checksum='d' * 64, source_reference='position')
    manifest['policy_activations'] = [activation]
    approval['approved_strategy_nav_source_change']['release_manifest_checksum'] = digest(manifest)
    source = seal(approval)
    (p1,) = policy_grants(source, [{'activation': activation, 'next_merged_config': next_config,
                                    'next_risk_config': deepcopy(v2_risk)}])
    return admission, source, p1


def test_position_p1_grant_validates_on_the_real_grant_path(source_grant):
    admission, source, p1 = _position_grant_chain(source_grant)
    assert validate_runtime_approval(source, admission, now=CLOCK) == source
    assert validate_runtime_approval(p1, admission, now=CLOCK) == p1
    assert p1['configuration']['trading_config']['position']['l4SecondWaitingDeadlineFill'] is True
    assert 'l4SecondWaitingDeadlineFill' not in source['configuration']['trading_config']['position']


@pytest.mark.parametrize('fault', ['int_one', 'false', 'extra_field', 'risk', 'policy', 'drop'])
def test_tampered_position_p1_grant_fails_closed(source_grant, fault):
    admission, _, p1 = _position_grant_chain(source_grant)
    cfg = p1['configuration']
    pos = cfg['trading_config']['position']
    if fault == 'int_one':
        pos['l4SecondWaitingDeadlineFill'] = 1
    elif fault == 'false':
        pos['l4SecondWaitingDeadlineFill'] = False
    elif fault == 'extra_field':
        pos['maxPositions'] = 8
    elif fault == 'risk':
        cfg['risk_config']['portfolio']['dailyPnlLossLimitPct'] = -.05
    elif fault == 'policy':
        cfg['trading_config']['l4Distribution']['constraints']['risk_aversion'] = 9.
    else:
        del pos['l4SecondWaitingDeadlineFill']
    seal(p1)
    with pytest.raises(RuntimeError):
        validate_runtime_approval(p1, admission, now=CLOCK)


# --- board#934 (board#802 follow-up): trading:config.position.l4UnfillableFeedback ---

UNFILLABLE_FEEDBACK = {'enabled': True, 'consecutiveSessions': 2, 'blockSessions': 3}
UNFILLABLE_FEEDBACK_DECLARED = {'l4UnfillableFeedback': UNFILLABLE_FEEDBACK}


def test_unfillable_feedback_packet_adds_only_the_block_and_validator_checks_every_knob():
    from services.l4_policy_activation import POSITION_SCHEMA, validate_activation_chain
    from services.paired_nav_journal import digest
    raw, merged, risk = _position_world()
    fields = deepcopy(UNFILLABLE_FEEDBACK_DECLARED)
    packet = _position_packet(raw=raw, merged=merged, risk=risk, fields=fields)
    # Deepcopy isolation: mutating the caller's input dict must not mutate packet configs or activation.
    fields['l4UnfillableFeedback']['consecutiveSessions'] = 5
    assert packet['activation']['schema_version'] == POSITION_SCHEMA
    assert packet['activation']['position_added_fields'] == UNFILLABLE_FEEDBACK_DECLARED
    assert packet['next_config'] == {**raw, 'position': {**raw['position'], **UNFILLABLE_FEEDBACK_DECLARED}}
    assert packet['next_merged_config'] == {**merged, 'position': {**merged['position'], **UNFILLABLE_FEEDBACK_DECLARED}}
    assert packet['rollback_config'] == raw and packet['rollback_risk_config'] == packet['next_risk_config'] == risk
    assert packet['next_merged_config']['l4Distribution'] == merged['l4Distribution']
    assert packet['next_config']['position']['l4UnfillableFeedback'] is not packet['next_merged_config']['position']['l4UnfillableFeedback']
    flags = {'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': 'false',
                                                       'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}
    before = {'trading_config': merged, 'risk_config': risk}

    def after(trading):
        return {'trading_config': deepcopy(trading), 'risk_config': deepcopy(risk), **deepcopy(flags)}

    good = after(packet['next_merged_config'])
    validate_activation_chain(before, good, [packet['activation']])
    assert good['trading_config'] == merged
    pos = merged['position']
    # Changing any single knob (or omitting/adding fields) must be rejected by validate_activation_chain.
    for mutated_block in (
        {**UNFILLABLE_FEEDBACK, 'enabled': False},
        {**UNFILLABLE_FEEDBACK, 'consecutiveSessions': 3},
        {**UNFILLABLE_FEEDBACK, 'blockSessions': 4},
        {**UNFILLABLE_FEEDBACK, 'extra': 1},
        {'enabled': True, 'consecutiveSessions': 2},
    ):
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after({**merged, 'position': {**pos, 'l4UnfillableFeedback': mutated_block}}),
                                      [packet['activation']])
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(merged), [packet['activation']])
    # Forged activation with an out-of-range block (checksums recomputed) is rejected too.
    bad_block = {**UNFILLABLE_FEEDBACK, 'blockSessions': 11}
    bad_pos = {**pos, 'l4UnfillableFeedback': bad_block}
    forged = {**packet['activation'], 'position_added_fields': {'l4UnfillableFeedback': bad_block},
              'next_position_checksum': digest(bad_pos)}
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after({**merged, 'position': bad_pos}), [forged])


@pytest.mark.parametrize('block', [
    True,
    None,
    [],
    {},
    {'enabled': True, 'consecutiveSessions': 2},
    {'enabled': True, 'blockSessions': 3},
    {'consecutiveSessions': 2, 'blockSessions': 3},
    {**UNFILLABLE_FEEDBACK, 'extra': 1},
    {**UNFILLABLE_FEEDBACK, 'enabled': 1},
    {**UNFILLABLE_FEEDBACK, 'enabled': 0},
    {**UNFILLABLE_FEEDBACK, 'enabled': 'true'},
    {**UNFILLABLE_FEEDBACK, 'enabled': None},
    {**UNFILLABLE_FEEDBACK, 'consecutiveSessions': 0},
    {**UNFILLABLE_FEEDBACK, 'consecutiveSessions': 6},
    {**UNFILLABLE_FEEDBACK, 'consecutiveSessions': True},
    {**UNFILLABLE_FEEDBACK, 'consecutiveSessions': 2.0},
    {**UNFILLABLE_FEEDBACK, 'consecutiveSessions': '2'},
    {**UNFILLABLE_FEEDBACK, 'blockSessions': 0},
    {**UNFILLABLE_FEEDBACK, 'blockSessions': 11},
    {**UNFILLABLE_FEEDBACK, 'blockSessions': False},
    {**UNFILLABLE_FEEDBACK, 'blockSessions': 3.0},
])
def test_unfillable_feedback_refuses_invalid_shape_types_and_bounds(block):
    from services.l4_policy_activation import position_change_document
    _, merged, _ = _position_world()
    with pytest.raises(ValueError, match='^l4_policy_activation_invalid:position_unfillable_feedback$'):
        position_change_document(merged, position_fields={'l4UnfillableFeedback': block},
                                 engineering_receipt_checksum='e' * 64, source_reference='x')


@pytest.mark.parametrize('block', [
    {'enabled': False, 'consecutiveSessions': 1, 'blockSessions': 1},
    {'enabled': True, 'consecutiveSessions': 5, 'blockSessions': 10},
])
def test_unfillable_feedback_accepts_boundary_values_and_stays_add_only(block):
    raw, merged, risk = _position_world()
    packet = _position_packet(raw=raw, merged=merged, risk=risk, fields={'l4UnfillableFeedback': block})
    assert packet['next_config']['position']['l4UnfillableFeedback'] == block
    assert packet['next_merged_config']['position']['l4UnfillableFeedback'] == block
    with pytest.raises(ValueError, match='position_field_present:l4UnfillableFeedback'):
        _position_packet(raw=raw, merged={**merged, 'position': {**merged['position'], 'l4UnfillableFeedback': block}},
                         risk=risk, fields={'l4UnfillableFeedback': block})
    with pytest.raises(ValueError, match='position_field_present:l4UnfillableFeedback'):
        _position_packet(raw={**raw, 'position': {**raw['position'], 'l4UnfillableFeedback': block}},
                         merged=merged, risk=risk, fields={'l4UnfillableFeedback': block})


def test_unfillable_feedback_bounds_match_worker_trading_config_ts():
    import re
    from pathlib import Path
    from services.l4_policy_activation import UNFILLABLE_FEEDBACK_BOUNDS
    ts_path = Path(__file__).resolve().parents[2] / 'worker' / 'src' / 'lib' / 'tradingConfig.ts'
    text = ts_path.read_text(encoding='utf-8')
    match = re.search(r'export const L4_UNFILLABLE_FEEDBACK_BOUNDS = Object\.freeze\(\{\n(.*?)\n\}\)', text, re.S)
    assert match, 'L4_UNFILLABLE_FEEDBACK_BOUNDS not found in worker/src/lib/tradingConfig.ts'
    ts_bounds = {}
    for key, low, high in re.findall(r'^\s*(\w+):\s*\[(\d+),\s*(\d+)\]', match.group(1), re.M):
        ts_bounds[key] = (int(low), int(high))
    assert ts_bounds, 'no bounds parsed from L4_UNFILLABLE_FEEDBACK_BOUNDS'
    assert UNFILLABLE_FEEDBACK_BOUNDS == ts_bounds


def test_prepare_position_cli_accepts_unfillable_feedback_json_block(tmp_path, monkeypatch):
    import json
    import sys
    from services import worker_config_client
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _position_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    arg = 'l4UnfillableFeedback={"enabled":true,"consecutiveSessions":2,"blockSessions":3}'
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base, '--position-set', arg])
    tool.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['activation']['position_added_fields'] == UNFILLABLE_FEEDBACK_DECLARED
    assert packet['next_config']['position']['l4UnfillableFeedback'] == UNFILLABLE_FEEDBACK
    assert packet['next_merged_config']['position']['l4UnfillableFeedback'] == UNFILLABLE_FEEDBACK
    assert packet['rollback_config'] == raw
    (out / 'policy-chain.json').unlink()
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base,
                                      '--position-set', 'l4UnfillableFeedback={"enabled":true,"consecutiveSessions":6,"blockSessions":3}'])
    with pytest.raises(ValueError, match='position_unfillable_feedback'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()


def test_unfillable_feedback_packet_next_merged_matches_real_worker_merge():
    import json
    import os
    import subprocess
    from pathlib import Path
    from services.l4_policy_activation import UNFILLABLE_FEEDBACK_BOUNDS
    worker_dir = Path(__file__).resolve().parents[2] / 'worker'
    raw, _, risk = _position_world()
    script = """
const esbuild = require('esbuild');
const code = `import {
  buildChampionTradingConfig,
  L4_UNFILLABLE_FEEDBACK_BOUNDS,
  resolveL4UnfillableFeedbackConfig,
} from './src/lib/tradingConfig';
const payload = JSON.parse(process.env.UF_PAYLOAD);
const merged = buildChampionTradingConfig(payload);
console.log(JSON.stringify({
  merged,
  bounds: L4_UNFILLABLE_FEEDBACK_BOUNDS,
  resolved: resolveL4UnfillableFeedbackConfig(merged),
}));`;
const built = esbuild.buildSync({stdin:{contents:code,resolveDir:process.cwd(),loader:'ts'},
  bundle:true,platform:'node',format:'cjs',write:false});
eval(built.outputFiles[0].text);
"""

    def worker_merge(raw_cfg):
        done = subprocess.run(['node', '-e', script], cwd=worker_dir,
                              env={**os.environ, 'UF_PAYLOAD': json.dumps(raw_cfg)},
                              capture_output=True, encoding='utf-8', check=True, timeout=60)
        return json.loads(done.stdout)

    before = worker_merge(raw)
    assert 'l4UnfillableFeedback' not in before['merged']['position']
    assert before['bounds'] == {k: list(v) for k, v in UNFILLABLE_FEEDBACK_BOUNDS.items()}
    packet = _position_packet(raw=raw, merged=before['merged'], risk=risk, fields=UNFILLABLE_FEEDBACK_DECLARED)
    after = worker_merge(packet['next_config'])
    assert after['merged']['position']['l4UnfillableFeedback'] == packet['next_merged_config']['position']['l4UnfillableFeedback']
    assert after['merged']['position'] == packet['next_merged_config']['position']
    assert after['resolved'] == {'values': UNFILLABLE_FEEDBACK, 'warnings': []}


def test_unfillable_feedback_p1_grant_validates_and_tampered_block_fails_closed(source_grant):
    from services.l4_policy_activation import activation_document, position_change_document, policy_grants
    from services.paired_nav_journal import digest
    admission, approval, manifest = source_grant
    prior = approval['prior_runtime_approval']
    config = prior['configuration']
    trading = {**config['trading_config'], 'l4Distribution': deepcopy(V1_POLICY),
               'position': {'maxPctOfPortfolio': .25, 'maxPositions': 5},
               'circuit': {'maxPositionPct': .08, 'highVolReducedPosPct': .04}}
    risk = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
            'position': {'maxSingleNamePct': .25}, 'order': {}}
    _, v2_trading, v2_risk = activation_document(trading, risk, lookback=252, cost_objective='entry_round_trip_v1',
        risk_defaults=RISK_DEFAULTS, engineering_receipt_checksum='c' * 64, source_reference='S')
    config['trading_config'], config['risk_config'] = v2_trading, v2_risk
    config['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    seal(prior)
    manifest['prior_approval_checksum'] = prior['approval_checksum']
    manifest['prior_configuration_checksum'] = digest(config)
    for name in ('trading_config', 'risk_config'):
        approval['configuration'][name] = deepcopy(config[name])
    approval['configuration']['native_execution_policy']['variables']['LIVE_EXECUTION_SUBMIT_GUARD_ENABLED'] = '0'
    activation, next_config = position_change_document(v2_trading, position_fields=UNFILLABLE_FEEDBACK_DECLARED,
        engineering_receipt_checksum='d' * 64, source_reference='unfillable-feedback')
    manifest['policy_activations'] = [activation]
    approval['approved_strategy_nav_source_change']['release_manifest_checksum'] = digest(manifest)
    source = seal(approval)
    (p1,) = policy_grants(source, [{'activation': activation, 'next_merged_config': next_config,
                                    'next_risk_config': deepcopy(v2_risk)}])
    assert validate_runtime_approval(source, admission, now=CLOCK) == source
    assert validate_runtime_approval(p1, admission, now=CLOCK) == p1
    assert p1['configuration']['trading_config']['position']['l4UnfillableFeedback'] == UNFILLABLE_FEEDBACK
    for bad_field, bad_val in (('enabled', False), ('consecutiveSessions', 3), ('blockSessions', 4)):
        tampered = deepcopy(p1)
        tampered['configuration']['trading_config']['position']['l4UnfillableFeedback'][bad_field] = bad_val
        seal(tampered)
        with pytest.raises(RuntimeError):
            validate_runtime_approval(tampered, admission, now=CLOCK)


# ── board#816 F3: position.executionQuoteMaxAgeMs via prepare-position ────────
EXECUTION_QUOTE_MAX_AGE_6KEY = {
    'book': 1500,
    'l5Board': 3000,
    'l5OddLot': 600_000,
    'signal': 90_000,
    'oddLotConnectionAlive': 60_000,
    'oddLotStaleBoardPriceMaxTicks': 5,
}
EXECUTION_QUOTE_MAX_AGE_DECLARED = {'executionQuoteMaxAgeMs': EXECUTION_QUOTE_MAX_AGE_6KEY}


def test_execution_quote_max_age_bounds_match_worker_trading_config_ts():
    import re
    from pathlib import Path
    from services.l4_policy_activation import EXECUTION_QUOTE_MAX_AGE_BOUNDS
    ts_path = Path(__file__).resolve().parents[2] / 'worker' / 'src' / 'lib' / 'tradingConfig.ts'
    text = ts_path.read_text(encoding='utf-8')
    match = re.search(r'export const EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS.*?Object\.freeze\(\{\n(.*?)\n\s*\}\)', text, re.S)
    assert match, 'EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS not found in worker/src/lib/tradingConfig.ts'
    ts_bounds = {}
    for key, low, high in re.findall(r'^\s*(\w+):\s*\[([0-9_]+),\s*([0-9_]+)\]', match.group(1), re.M):
        ts_bounds[key] = (int(low.replace('_', '')), int(high.replace('_', '')))
    assert ts_bounds, 'no bounds parsed from EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS'
    assert EXECUTION_QUOTE_MAX_AGE_BOUNDS == ts_bounds


def test_prepare_position_cli_accepts_and_validates_execution_quote_max_age_ms(tmp_path, monkeypatch):
    import json
    import sys
    from services import worker_config_client
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _position_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]

    # Valid 6-key block succeeds.
    arg = 'executionQuoteMaxAgeMs=' + json.dumps(EXECUTION_QUOTE_MAX_AGE_6KEY, separators=(',', ':'))
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base, '--position-set', arg])
    tool.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['activation']['position_added_fields'] == EXECUTION_QUOTE_MAX_AGE_DECLARED
    assert packet['next_config']['position']['executionQuoteMaxAgeMs'] == EXECUTION_QUOTE_MAX_AGE_6KEY
    assert packet['next_merged_config']['position']['executionQuoteMaxAgeMs'] == EXECUTION_QUOTE_MAX_AGE_6KEY
    assert packet['rollback_config'] == raw

    # Valid 4-key block (omitting optional oddLotConnectionAlive & oddLotStaleBoardPriceMaxTicks) also succeeds.
    (out / 'policy-chain.json').unlink()
    four_key = {'book': 1500, 'l5Board': 3000, 'l5OddLot': 300_000, 'signal': 90_000}
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base,
                                      '--position-set', 'executionQuoteMaxAgeMs=' + json.dumps(four_key)])
    tool.main()
    (packet4,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet4['next_config']['position']['executionQuoteMaxAgeMs'] == four_key

    # Out-of-range, unknown key, missing required key, non-int, and cross-field violations fail closed.
    bad_blocks = [
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'book': 499},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'book': 10_001},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'l5Board': 30_001},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'l5OddLot': 1_800_001},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'signal': 4_999},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'oddLotConnectionAlive': 4_999},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'oddLotConnectionAlive': 300_001},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'oddLotStaleBoardPriceMaxTicks': 0},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'oddLotStaleBoardPriceMaxTicks': 21},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'oddLotStaleBoardPriceMaxTicks': True},
        {**EXECUTION_QUOTE_MAX_AGE_6KEY, 'unknownKey': 1},
        {'book': 1500, 'l5Board': 3000, 'l5OddLot': 600_000},  # missing signal
        {'book': 4000, 'l5Board': 3000, 'l5OddLot': 600_000, 'signal': 90_000},  # book > l5Board
        {'book': 4000, 'l5Board': 5000, 'l5OddLot': 3000, 'signal': 90_000},     # book > l5OddLot
    ]
    for bad in bad_blocks:
        if (out / 'policy-chain.json').exists():
            (out / 'policy-chain.json').unlink()
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-position', *base,
                                          '--position-set', 'executionQuoteMaxAgeMs=' + json.dumps(bad)])
        with pytest.raises(ValueError, match='position_execution_quote_max_age'):
            tool.main()
        assert not (out / 'policy-chain.json').exists(), bad
