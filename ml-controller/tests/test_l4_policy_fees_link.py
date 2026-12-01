"""Fees link (l4-policy-fees-change-v1): L4 decides on the rebated commission (Wei 12/2, option 2).

trading:config.fees.commissionDiscountFactor is written explicitly by a policy-chain step
(activate_l4_policy prepare-fees), add-only, with the policy and risk_config unchanged.
"""
from copy import deepcopy

import pytest

from services.l4_policy_activation import chain_states, step_writes
from test_l4_policy_activation import R, T, _ActivateWorld, _prepare, _v2_world

FEES_DECLARED = {'commissionDiscountFactor': .25}


def _fees_world():
    """The v2 world with the Worker-merged fees (defaults under the raw fees section)."""
    raw, merged, risk = _v2_world()
    merged = {**deepcopy(merged), 'fees': {'commission': .001425, 'tax': .003, 'dayTradeTax': .0015, 'minCommission': 20}}
    return raw, merged, risk


def _fees_packet(raw=None, merged=None, risk=None, fields=FEES_DECLARED):
    from services.l4_release_packet import prepare_policy_fees_packet
    world = _fees_world()
    return prepare_policy_fees_packet(
        raw_config=world[0] if raw is None else raw, merged_config=world[1] if merged is None else merged,
        risk_config=world[2] if risk is None else risk, fees_fields=fields, engineering_receipt={'r': 'fees'},
        source_reference='test-only')


def test_fees_packet_adds_only_the_declared_fees_field_to_trading_config():
    from services.l4_policy_activation import FEES_SCHEMA, declared_risk_fields
    from services.paired_nav_journal import digest
    raw, merged, risk = _fees_world()
    packet = _fees_packet()
    assert packet['schema_version'] == 'l4-policy-fees-packet-v1' and packet['activation']['schema_version'] == FEES_SCHEMA
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['next_config'] == {**raw, 'fees': {**raw['fees'], 'commissionDiscountFactor': .25}}
    assert packet['next_merged_config'] == {**merged, 'fees': {**merged['fees'], 'commissionDiscountFactor': .25}}
    assert packet['rollback_config'] == raw and packet['rollback_risk_config'] == packet['next_risk_config'] == risk
    # The policy and its identity are untouched; no risk field is declared (the Worker risk view must not move).
    assert packet['next_merged_config']['l4Distribution'] == merged['l4Distribution']
    activation = packet['activation']
    assert activation['previous_policy_checksum'] == activation['next_policy_checksum'] == digest(merged['l4Distribution'])
    assert packet['approved_policy_identity'] == merged['l4Distribution']['opb']['approved_policy_identity']
    assert declared_risk_fields(activation) == {}
    states = chain_states([packet])
    assert states[0] == {T: raw, R: risk} and states[1] == {T: packet['next_config'], R: risk}
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])
    assert step_writes([packet], {T: packet['next_config'], R: risk}, 0) == (1, [(T, packet['next_config'], raw)])


def test_fees_link_without_a_raw_fees_section_still_merges_to_the_declared_change():
    raw, merged, risk = _fees_world()
    bare = {k: v for k, v in raw.items() if k != 'fees'}
    packet = _fees_packet(raw=bare, merged=merged, risk=risk)
    assert packet['next_config']['fees'] == {'commissionDiscountFactor': .25}
    assert packet['next_merged_config']['fees']['commissionDiscountFactor'] == .25


@pytest.mark.parametrize('fields,reason', [
    ({}, 'fees_fields'), ({'commission': .0005}, 'fees_fields'), ({'minCommission': 1}, 'fees_fields'),
    ({'commissionDiscountFactor': .25, 'tax': .001}, 'fees_fields'),
    ({'commissionDiscountFactor': 0}, 'fees_commission_discount_factor_range'),
    ({'commissionDiscountFactor': 1.5}, 'fees_commission_discount_factor_range'),
    ({'commissionDiscountFactor': float('nan')}, 'fees_commission_discount_factor_range'),
    ({'commissionDiscountFactor': '0.25'}, 'fees_commission_discount_factor_range'),
    ({'commissionDiscountFactor': True}, 'fees_commission_discount_factor_range')])
def test_fees_link_refuses_charged_rates_and_out_of_range_factors(fields, reason):
    from services.l4_policy_activation import fees_change_document
    _, merged, _ = _fees_world()
    with pytest.raises(ValueError, match=reason):
        fees_change_document(merged, fees_fields=fields, engineering_receipt_checksum='e' * 64, source_reference='x')


def test_fees_link_is_add_only_and_follows_fee_terms():
    from services.strategy_ab import FEE_TERMS
    raw, merged, risk = _fees_world()
    present = {**merged, 'fees': {**merged['fees'], 'commissionDiscountFactor': .25}}
    with pytest.raises(ValueError, match='fees_field_present:commissionDiscountFactor'):
        _fees_packet(raw=raw, merged=present, risk=risk)
    with pytest.raises(ValueError, match='fees_field_present:commissionDiscountFactor'):
        _fees_packet(raw={**raw, 'fees': {'commissionDiscountFactor': None}}, merged=merged, risk=risk)
    # One value with the monthly gate and the A/B rebate terms (strategy_ab.FEE_TERMS), which read FEE_TERMS.
    assert FEE_TERMS['discount_factor'] == FEES_DECLARED['commissionDiscountFactor']
    with pytest.raises(ValueError, match='fees_discount_not_fee_terms'):
        _fees_packet(fields={'commissionDiscountFactor': .5})
    with pytest.raises(ValueError, match='l4_policy_fees_raw_policy_not_merged_policy'):
        _fees_packet(raw={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}}, merged=merged, risk=risk)


def test_grant_validator_recomputes_the_fees_link_and_rejects_any_other_config():
    from services.l4_policy_activation import FEES_SCHEMA, validate_activation_chain, with_policy_activations
    from services.l4_release_packet import prepare_policy_change_packet
    _, merged, risk = _fees_world()
    packet = _fees_packet()
    flags = {'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': 'false',
                                                       'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}
    before = {'trading_config': merged, 'risk_config': risk}

    def after(trading):
        return {'trading_config': deepcopy(trading), 'risk_config': deepcopy(risk), **deepcopy(flags)}
    good = after(packet['next_merged_config'])
    validate_activation_chain(before, good, [packet['activation']])
    assert good['trading_config'] == merged      # restored for the pin
    for bad in ({**merged, 'fees': {**merged['fees'], 'commissionDiscountFactor': .3}},
                {**merged, 'fees': {**merged['fees'], 'commissionDiscountFactor': .25, 'commission': .0005}},
                merged):
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(bad), [packet['activation']])
    forged = {**packet['activation'], 'fees_added_fields': {'commissionDiscountFactor': .3}}
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after({**merged, 'fees': {**merged['fees'], 'commissionDiscountFactor': .3}}),
                                  [forged])
    # A self-consistent activation for another factor (checksums recomputed) is refused on validation too.
    from services import strategy_ab
    from services.l4_policy_activation import fees_change_document
    with pytest.MonkeyPatch.context() as mp:
        mp.setitem(strategy_ab.FEE_TERMS, 'discount_factor', .5)
        other, other_merged = fees_change_document(merged, fees_fields={'commissionDiscountFactor': .5},
                                                   engineering_receipt_checksum='e' * 64, source_reference='x')
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(other_merged), [other])
    # A constraints change may follow the fees link; the release binds both as P1, P2.
    nxt = prepare_policy_change_packet(packet, changes={'risk_aversion': 3.}, engineering_receipt={'r': 2},
                                       source_reference='test')
    assert nxt['next_merged_config']['fees']['commissionDiscountFactor'] == .25
    validate_activation_chain(before, after(nxt['next_merged_config']), [packet['activation'], nxt['activation']])
    manifest, _ = with_policy_activations({}, {'runtime_admission': 'S'},
                                          chain=[packet['activation'], nxt['activation']], keys=['P1', 'P2'])
    assert manifest['policy_activations'][0]['schema_version'] == FEES_SCHEMA


def _fees_activate_world(tmp_path, monkeypatch, *, at):
    """_ActivateWorld with S = the fees world and P1 = its fees link (trading:config only)."""
    import json
    from services import active8_nav_adoption, active8_paper_admission
    from services.paired_nav_journal import digest
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    _, merged, risk = _fees_world()
    packet = _fees_packet()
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


def test_activate_dry_run_to_the_fees_link_plans_one_trading_config_write(tmp_path, monkeypatch):
    from services.paired_nav_journal import digest
    world, packet = _fees_activate_world(tmp_path, monkeypatch, at=0)
    before = dict(world.kv)
    world.activate('1', execute=False)
    plan = world.receipt('activation-source-P1-dry-run.json')
    assert plan['writes'] == [{'key': 'trading:config', 'from_checksum': digest(packet['rollback_config']),
                               'to_checksum': digest(packet['next_config'])}]
    assert plan['grant_checksum'] == 'p' * 64 and world.kv == before


@pytest.mark.parametrize('at,to,receipt', [(0, '1', 'activation-source-P1-receipt.json'),
                                           (1, 'source', 'activation-P1-source-receipt.json')])
def test_activate_moves_the_fees_link_and_the_worker_risk_view_must_not_move(tmp_path, monkeypatch, at, to, receipt):
    world, packet = _fees_activate_world(tmp_path, monkeypatch, at=at)
    world.activate(to)
    assert world.receipt(receipt)['status'] == 'config_written_readback_verified'
    assert world.kv['trading:config'] == (packet['next_config'] if to == '1' else packet['rollback_config'])
    assert world.kv['trading:config']['fees'].get('commissionDiscountFactor') == (.25 if to == '1' else None)
    assert world.kv['trading:risk_config'] == packet['rollback_risk_config']


def test_prepare_fees_cli_packets_the_live_step(tmp_path, monkeypatch):
    import json
    import sys
    from services import worker_config_client
    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _fees_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(merged)))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-fees', *base,
                                      '--fees-set', 'commissionDiscountFactor=0.25'])
    tool.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['activation']['fees_added_fields'] == FEES_DECLARED and packet['controller_source_sha'] == 'e' * 40
    assert packet['next_config']['fees']['commissionDiscountFactor'] == .25 and packet['rollback_config'] == raw
    (out / 'policy-chain.json').unlink()
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-fees', *base,
                                      '--fees-set', 'commissionDiscountFactor=NaN'])
    with pytest.raises(SystemExit, match='non-finite'):
        tool.main()
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-risk', *base,
                                      '--fees-set', 'commissionDiscountFactor=0.25'])
    with pytest.raises(SystemExit, match='--fees-set goes with prepare-fees'):
        tool.main()
