"""Intraday dead-fields removal link (l4-policy-intraday-dead-fields-removal-v1, board#903).

After board#821 replaced intraday rescore confidence decay with true swing exit rule alerts,
four fields in `trading:config.intraday` (`rescoreExitThreshold`, `rescoreWarnThreshold`,
`rescoreDecaySensitivity`, `maxRescoreExitsPerDay`) have no remaining reader. Because Worker
`mergeConfig()` spreads `partial.intraday` into the merged config (part of the Paper grant
identity), removing them from KV must travel as a reviewed policy-chain link
(`activate_l4_policy prepare-intraday-dead-fields`) alongside a new-grant train.
"""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from services.l4_policy_activation import (
    INTRADAY_DEAD_FIELDS,
    INTRADAY_DEAD_FIELDS_SCHEMA,
    SCHEMAS,
    chain_states,
    step_writes,
)
from test_l4_policy_activation import R, T, _ActivateWorld, _prepare, _v2_world

DEAD_INTRADAY_VALUES = {
    'rescoreExitThreshold': 0.4,
    'rescoreWarnThreshold': 0.55,
    'rescoreDecaySensitivity': 5,
    'maxRescoreExitsPerDay': 2,
}
LIVE_INTRADAY_VALUES = {
    'rescoreEnabled': True,
    'rescoreCooldownMin': 60,
}
EXPECTED_REMOVED_KEYS = sorted(DEAD_INTRADAY_VALUES)


def _intraday_world(*, raw_intraday=None, merged_intraday=None):
    """The v2 world carrying the 4 retired intraday fields alongside the 2 live fields."""
    raw, merged, risk = _v2_world()
    r_intra = {**LIVE_INTRADAY_VALUES, **DEAD_INTRADAY_VALUES} if raw_intraday is None else deepcopy(raw_intraday)
    m_intra = {**LIVE_INTRADAY_VALUES, **DEAD_INTRADAY_VALUES} if merged_intraday is None else deepcopy(merged_intraday)
    raw = {**deepcopy(raw), 'intraday': r_intra}
    merged = {**deepcopy(merged), 'intraday': m_intra}
    return raw, merged, risk


def _intraday_packet(raw=None, merged=None, risk=None):
    from services.l4_release_packet import prepare_policy_intraday_dead_fields_packet
    world = _intraday_world()
    return prepare_policy_intraday_dead_fields_packet(
        raw_config=world[0] if raw is None else raw,
        merged_config=world[1] if merged is None else merged,
        risk_config=world[2] if risk is None else risk,
        engineering_receipt={'card': 903},
        source_reference='board#903-test',
    )


def test_intraday_dead_fields_packet_removes_only_the_four_retired_keys():
    from services.l4_policy_activation import declared_risk_fields, expected_configuration
    from services.l4_release_packet import POLICY_PACKET_SCHEMAS, prepare_policy_change_packet
    from services.paired_nav_journal import digest

    assert INTRADAY_DEAD_FIELDS_SCHEMA in SCHEMAS
    assert 'l4-policy-intraday-dead-fields-packet-v1' in POLICY_PACKET_SCHEMAS
    assert INTRADAY_DEAD_FIELDS == frozenset(DEAD_INTRADAY_VALUES)

    raw, merged, risk = _intraday_world()
    raw_in, merged_in, risk_in = deepcopy(raw), deepcopy(merged), deepcopy(risk)
    packet = _intraday_packet(raw=raw_in, merged=merged_in, risk=risk_in)

    # Deepcopy isolation: mutating caller inputs does not alter packet contents.
    raw_in['intraday']['rescoreCooldownMin'] = 999
    merged_in['intraday']['rescoreEnabled'] = False
    risk_in['portfolio']['dailyPnlLossLimitPct'] = -0.99

    activation = packet['activation']
    assert packet['schema_version'] == 'l4-policy-intraday-dead-fields-packet-v1'
    assert activation['schema_version'] == INTRADAY_DEAD_FIELDS_SCHEMA
    assert activation['scope'] == 'paper'
    assert activation['maturity_transfer'] is False and activation['account_reset'] is False
    assert activation['removed_intraday_keys'] == EXPECTED_REMOVED_KEYS
    assert declared_risk_fields(activation) == {}

    # Exact intraday result: the 4 retired keys gone, the 2 live keys preserved byte-for-byte.
    for cfg in (packet['next_config'], packet['next_merged_config']):
        assert cfg['intraday'] == LIVE_INTRADAY_VALUES
        for dead in DEAD_INTRADAY_VALUES:
            assert dead not in cfg['intraday']

    # Every other top-level section in raw/merged trading:config and risk_config is untouched byte-for-byte.
    assert {k: v for k, v in packet['next_config'].items() if k != 'intraday'} == {
        k: v for k, v in raw.items() if k != 'intraday'
    }
    assert {k: v for k, v in packet['next_merged_config'].items() if k != 'intraday'} == {
        k: v for k, v in merged.items() if k != 'intraday'
    }
    assert packet['next_risk_config'] == packet['rollback_risk_config'] == risk
    assert packet['rollback_config'] == raw
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['remote_mutations_executed'] is False
    assert packet['deployment_requires_separate_authorization'] is True

    # Checksums & policy identity stay aligned.
    assert activation['previous_policy_checksum'] == activation['next_policy_checksum'] == digest(merged['l4Distribution'])
    assert activation['previous_intraday_checksum'] == digest(merged['intraday'])
    assert activation['next_intraday_checksum'] == digest(packet['next_merged_config']['intraday'])
    assert packet['approved_policy_identity'] == merged['l4Distribution']['opb']['approved_policy_identity']

    # Step writes forward & rollback.
    states = chain_states([packet])
    assert states[0] == {T: raw, R: risk} and states[1] == {T: packet['next_config'], R: risk}
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])
    assert step_writes([packet], {T: packet['next_config'], R: risk}, 0) == (1, [(T, packet['next_config'], raw)])

    # expected_configuration recomputes the exact merged view.
    state = {'trading_config': merged, 'risk_config': risk}
    assert expected_configuration(state, activation) == (packet['next_merged_config'], risk)

    # A constraints change may follow cleanly in the same chain.
    nxt = prepare_policy_change_packet(
        packet, changes={'risk_aversion': 3.0}, engineering_receipt={'r': 2}, source_reference='board#903-next',
    )
    assert nxt['next_merged_config']['intraday'] == LIVE_INTRADAY_VALUES
    assert len(chain_states([packet, nxt])) == 3


def test_intraday_dead_fields_preserves_custom_live_values_and_supports_partial_subset():
    raw, merged, risk = _intraday_world(
        raw_intraday={
            'rescoreEnabled': False,
            'rescoreCooldownMin': 30,
            'rescoreExitThreshold': 0.4,
            'maxRescoreExitsPerDay': 2,
        },
        merged_intraday={
            'rescoreEnabled': False,
            'rescoreCooldownMin': 30,
            'rescoreExitThreshold': 0.4,
            'maxRescoreExitsPerDay': 2,
        },
    )
    packet = _intraday_packet(raw=raw, merged=merged, risk=risk)
    assert packet['activation']['removed_intraday_keys'] == ['maxRescoreExitsPerDay', 'rescoreExitThreshold']
    assert packet['next_config']['intraday'] == {'rescoreEnabled': False, 'rescoreCooldownMin': 30}
    assert packet['next_merged_config']['intraday'] == {'rescoreEnabled': False, 'rescoreCooldownMin': 30}


def test_intraday_dead_fields_link_fails_closed_on_idempotency_and_malformed_inputs():
    from services.l4_policy_activation import intraday_dead_fields_change_document

    raw, merged, risk = _intraday_world()
    packet = _intraday_packet(raw=raw, merged=merged, risk=risk)

    # Running a second time after all 4 keys are gone fails closed (nothing to remove).
    with pytest.raises(ValueError, match='intraday_dead_fields_nothing_to_remove'):
        _intraday_packet(raw=packet['next_config'], merged=packet['next_merged_config'], risk=risk)

    # Non-paper scope fails closed.
    live_merged = {**deepcopy(merged), 'l4Distribution': {**deepcopy(merged['l4Distribution']), 'scope': 'live'}}
    with pytest.raises(ValueError, match='intraday_dead_fields_source_policy'):
        intraday_dead_fields_change_document(
            live_merged, engineering_receipt_checksum='a' * 64, source_reference='t',
        )

    # Missing or non-dict intraday in merged fails closed.
    for bad_merged in (
        {k: v for k, v in merged.items() if k != 'intraday'},
        {**deepcopy(merged), 'intraday': None},
        {**deepcopy(merged), 'intraday': 'invalid'},
    ):
        with pytest.raises(ValueError, match='intraday_dead_fields_source'):
            intraday_dead_fields_change_document(
                bad_merged, engineering_receipt_checksum='a' * 64, source_reference='t',
            )

    # Missing review reference fails closed.
    with pytest.raises(ValueError, match='review_reference'):
        intraday_dead_fields_change_document(merged, engineering_receipt_checksum='', source_reference='t')
    with pytest.raises(ValueError, match='review_reference'):
        intraday_dead_fields_change_document(merged, engineering_receipt_checksum='a' * 64, source_reference='')

    # Raw/merged policy mismatch fails closed.
    raw_bad_policy = {**deepcopy(raw), 'l4Distribution': {**deepcopy(raw['l4Distribution']), 'scope': 'live'}}
    with pytest.raises(ValueError, match='l4_policy_intraday_dead_fields_raw_policy_not_merged_policy'):
        _intraday_packet(raw=raw_bad_policy, merged=merged, risk=risk)

    # Raw missing intraday section fails closed.
    raw_no_intraday = {k: v for k, v in raw.items() if k != 'intraday'}
    with pytest.raises(ValueError, match='l4_policy_intraday_dead_fields_raw_intraday_missing'):
        _intraday_packet(raw=raw_no_intraday, merged=merged, risk=risk)

    # Raw missing one of the dead keys present in merged fails closed.
    raw_partial = deepcopy(raw)
    del raw_partial['intraday']['rescoreExitThreshold']
    with pytest.raises(ValueError, match='l4_policy_intraday_dead_fields_raw_mismatch'):
        _intraday_packet(raw=raw_partial, merged=merged, risk=risk)

    # Raw carrying an extra dead key absent in merged fails closed.
    merged_partial = deepcopy(merged)
    del merged_partial['intraday']['rescoreWarnThreshold']
    with pytest.raises(ValueError, match='l4_policy_intraday_dead_fields_raw_mismatch'):
        _intraday_packet(raw=raw, merged=merged_partial, risk=risk)

    # Raw/merged live intraday value drift fails closed.
    raw_drifted = deepcopy(raw)
    raw_drifted['intraday']['rescoreCooldownMin'] = 90
    with pytest.raises(ValueError, match='l4_policy_intraday_dead_fields_raw_not_merged_intraday'):
        _intraday_packet(raw=raw_drifted, merged=merged, risk=risk)


def test_grant_validator_recomputes_intraday_dead_fields_and_rejects_tampering():
    from services.l4_policy_activation import (
        LIVE_FLAGS,
        expected_configuration,
        validate_activation_chain,
        with_policy_activations,
    )
    from services.l4_release_packet import prepare_policy_change_packet
    from services.paired_nav_journal import digest

    raw, merged, risk = _intraday_world()
    packet = _intraday_packet(raw=raw, merged=merged, risk=risk)
    flags = {'native_execution_policy': {'variables': {flag: 'false' for flag in LIVE_FLAGS}}}
    before = {'trading_config': deepcopy(merged), 'risk_config': deepcopy(risk)}

    def after(trading, risk_override=None):
        return {
            'trading_config': deepcopy(trading),
            'risk_config': deepcopy(risk if risk_override is None else risk_override),
            **deepcopy(flags),
        }

    good = after(packet['next_merged_config'])
    validate_activation_chain(before, good, [packet['activation']])
    assert good['trading_config'] == merged

    # Leaving ANY ONE of the 4 dead fields behind must fail closed!
    for dead_key, dead_val in DEAD_INTRADAY_VALUES.items():
        left_behind = deepcopy(packet['next_merged_config'])
        left_behind['intraday'][dead_key] = dead_val
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(left_behind), [packet['activation']])

    # Dropping or mutating a live intraday key, mutating another section, or mutating risk_config fails closed!
    drop_enabled = deepcopy(packet['next_merged_config'])
    del drop_enabled['intraday']['rescoreEnabled']
    mutate_cooldown = deepcopy(packet['next_merged_config'])
    mutate_cooldown['intraday']['rescoreCooldownMin'] = 120
    mutate_exit = deepcopy(packet['next_merged_config'])
    mutate_exit['exit'] = {'hardStopPct': -0.25}
    for bad_trading in (merged, drop_enabled, mutate_cooldown, mutate_exit):
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(bad_trading), [packet['activation']])

    bad_risk = deepcopy(risk)
    bad_risk['portfolio']['dailyPnlLossLimitPct'] = -0.05
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, after(packet['next_merged_config'], risk_override=bad_risk),
                                  [packet['activation']])

    # Forged activations fail closed in expected_configuration & validate_activation_chain.
    state = {'trading_config': merged, 'risk_config': risk}
    for forged in (
        {**packet['activation'], 'removed_intraday_keys': EXPECTED_REMOVED_KEYS[:-1]},
        {**packet['activation'], 'removed_intraday_keys': sorted([*EXPECTED_REMOVED_KEYS, 'rescoreEnabled'])},
        {**packet['activation'], 'previous_intraday_checksum': '0' * 64},
        {**packet['activation'], 'next_intraday_checksum': digest(merged['intraday'])},
    ):
        with pytest.raises(ValueError, match='intraday_dead_fields_change'):
            expected_configuration(state, forged)
        with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
            validate_activation_chain(before, after(packet['next_merged_config']), [forged])

    # Multi-link chain (intraday removal -> constraints change) binds cleanly into release manifest.
    nxt = prepare_policy_change_packet(
        packet, changes={'risk_aversion': 3.0}, engineering_receipt={'r': 2}, source_reference='board#903-p2',
    )
    validate_activation_chain(before, after(nxt['next_merged_config']), [packet['activation'], nxt['activation']])
    manifest, behavior = with_policy_activations(
        {}, {'runtime_admission': 'S'}, chain=[packet['activation'], nxt['activation']], keys=['P1', 'P2'],
    )
    assert manifest['policy_activations'][0]['schema_version'] == INTRADAY_DEAD_FIELDS_SCHEMA
    assert behavior['policy_runtime_admissions'] == ['P1', 'P2']


def test_intraday_dead_fields_packet_matches_real_worker_merge_and_validation():
    """Real Worker buildChampionTradingConfig & validateTradingConfig parity before/after removal."""
    worker_dir = Path(__file__).resolve().parents[2] / 'worker'
    fixture_path = worker_dir / 'test-fixtures/daily-market-risk/policy-source-readback.json'
    fixture_raw = json.loads(fixture_path.read_text(encoding='utf-8'))['trading:config']

    # Build a raw config shaped like prod (including all 4 dead intraday fields + live intraday fields).
    raw, _, risk = _intraday_world(
        raw_intraday=deepcopy(fixture_raw['intraday']),
        merged_intraday=deepcopy(fixture_raw['intraday']),
    )
    # Keep a minimal raw config whose intraday section has the 4 dead keys + custom/default live keys.
    script = """
const esbuild = require('esbuild');
const code = `import {
  buildChampionTradingConfig,
  DEFAULT_TRADING_CONFIG,
} from './src/lib/tradingConfig';
const payload = JSON.parse(process.env.INTRA_PAYLOAD);
const merged = buildChampionTradingConfig(payload);
console.log(JSON.stringify({
  merged,
  defaultIntradayKeys: Object.keys(DEFAULT_TRADING_CONFIG.intraday).sort(),
}));`;
const built = esbuild.buildSync({stdin:{contents:code,resolveDir:process.cwd(),loader:'ts'},
  bundle:true,platform:'node',format:'cjs',write:false});
eval(built.outputFiles[0].text);
"""

    def worker_merge(raw_cfg):
        done = subprocess.run(
            ['node', '-e', script],
            cwd=worker_dir,
            env={**os.environ, 'INTRA_PAYLOAD': json.dumps(raw_cfg)},
            capture_output=True,
            encoding='utf-8',
            check=True,
            timeout=60,
        )
        return json.loads(done.stdout)

    before = worker_merge(raw)
    assert before['defaultIntradayKeys'] == ['rescoreCooldownMin', 'rescoreEnabled']
    for dead in DEAD_INTRADAY_VALUES:
        assert dead in before['merged']['intraday']

    packet = _intraday_packet(raw=raw, merged=before['merged'], risk=risk)
    after = worker_merge(packet['next_config'])
    assert after['merged']['intraday'] == packet['next_merged_config']['intraday'] == LIVE_INTRADAY_VALUES
    assert after['merged'] == packet['next_merged_config']

    # Also verify raw KV that omitted live intraday keys (relying on Worker defaults) still matches byte-for-byte.
    raw_dead_only = {**deepcopy(raw), 'intraday': deepcopy(DEAD_INTRADAY_VALUES)}
    before_dead_only = worker_merge(raw_dead_only)
    packet_dead_only = _intraday_packet(raw=raw_dead_only, merged=before_dead_only['merged'], risk=risk)
    after_dead_only = worker_merge(packet_dead_only['next_config'])
    assert packet_dead_only['next_config']['intraday'] == {}
    assert after_dead_only['merged']['intraday'] == LIVE_INTRADAY_VALUES
    assert after_dead_only['merged'] == packet_dead_only['next_merged_config']


def _intraday_activate_world(tmp_path, monkeypatch, *, at):
    from services import active8_nav_adoption, active8_paper_admission
    from services.paired_nav_journal import digest

    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    raw, merged, risk = _intraday_world()
    packet = _intraday_packet(raw=raw, merged=merged, risk=risk)
    world.chain, world.states = [packet], chain_states([packet])
    source = {
        'admission': {'a': 1},
        'approval_checksum': 's' * 64,
        'configuration': {'trading_config': merged, 'risk_config': risk},
    }
    p1 = {
        'admission': {'a': 1},
        'approval_checksum': 'p' * 64,
        'configuration': {'trading_config': packet['next_merged_config'], 'risk_config': risk},
        'approved_l4_execution_policy_change': {'activation_checksums': [digest(packet['activation'])]},
    }
    world.grants = [source, p1]
    world.kv = {'grant:s': source, 'grant:p1': p1, **json.loads(json.dumps(world.states[at]))}
    (world.out / 'policy-chain.json').write_text(json.dumps(world.chain), encoding='utf-8')
    (world.out / 'policy-grants.json').write_text(json.dumps([p1]), encoding='utf-8')
    live = lambda: (p1 if world.kv['trading:config'] == packet['next_config'] else source)
    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live())
    return world, packet


def test_activate_dry_run_plans_one_trading_config_write_without_mutating_kv(tmp_path, monkeypatch):
    from services.paired_nav_journal import digest

    world, packet = _intraday_activate_world(tmp_path, monkeypatch, at=0)
    before = deepcopy(world.kv)
    world.activate('1', execute=False)
    plan = world.receipt('activation-source-P1-dry-run.json')
    assert plan['writes'] == [{
        'key': 'trading:config',
        'from_checksum': digest(packet['rollback_config']),
        'to_checksum': digest(packet['next_config']),
    }]
    assert plan['grant_checksum'] == 'p' * 64 and world.kv == before


@pytest.mark.parametrize('at,to,receipt', [
    (0, '1', 'activation-source-P1-receipt.json'),
    (1, 'source', 'activation-P1-source-receipt.json'),
])
def test_activate_moves_intraday_dead_fields_forward_and_rollback(tmp_path, monkeypatch, at, to, receipt):
    world, packet = _intraday_activate_world(tmp_path, monkeypatch, at=at)
    world.activate(to)
    assert world.receipt(receipt)['status'] == 'config_written_readback_verified'
    expected_cfg = packet['next_config'] if to == '1' else packet['rollback_config']
    assert world.kv['trading:config'] == expected_cfg
    assert world.kv['trading:risk_config'] == packet['rollback_risk_config']
    if to == '1':
        assert world.kv['trading:config']['intraday'] == LIVE_INTRADAY_VALUES
    else:
        assert world.kv['trading:config']['intraday'] == {**LIVE_INTRADAY_VALUES, **DEAD_INTRADAY_VALUES}


def test_prepare_intraday_dead_fields_cli_first_link_toctou_and_continue_from(tmp_path, monkeypatch):
    from services import worker_config_client
    from services.paired_nav_journal import digest

    tool, _clock, out, _calls = _prepare(tmp_path, monkeypatch, [{'http_status': 200, 'body': {}}])
    raw, merged, risk = _intraday_world()
    kv = {'trading:config': raw, 'trading:risk_config': risk}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': deepcopy(kv[key])}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: deepcopy(merged))
    base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]

    # 1. First link (from live KV) succeeds locally with 0 cloud writes.
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-intraday-dead-fields', *base])
    tool.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['activation']['schema_version'] == INTRADAY_DEAD_FIELDS_SCHEMA
    assert packet['activation']['removed_intraday_keys'] == EXPECTED_REMOVED_KEYS
    assert packet['next_config']['intraday'] == LIVE_INTRADAY_VALUES
    assert packet['rollback_config'] == raw
    assert packet['controller_source_sha'] == 'e' * 40

    # 2. Appending a second prepare-intraday-dead-fields to the same chain fails closed (nothing left to remove).
    with pytest.raises(ValueError, match='intraday_dead_fields_nothing_to_remove'):
        tool.main()

    # 3. TOCTOU concurrent mutation on trading:config between first and second read fails closed.
    (out / 'policy-chain.json').unlink()
    reads = []

    def moving_kv(key):
        reads.append(key)
        body = deepcopy(kv[key])
        if key == 'trading:config' and reads.count(key) > 1:
            body['intraday']['rescoreCooldownMin'] = 90
        return {'http_status': 200, 'body': body}

    sys.modules['runtime_context'].kv_get = moving_kv
    with pytest.raises(RuntimeError, match='configuration_changed_during_prepare'):
        tool.main()
    assert not (out / 'policy-chain.json').exists()

    # 4. --continue-from an existing chain starts a new chain cleanly from --step 1.
    from services.l4_release_packet import prepare_policy_fees_packet
    raw_fees = {**deepcopy(raw), 'fees': {'commission': 0.001425}}
    merged_fees = {**deepcopy(merged), 'fees': {'commission': 0.001425}}
    prev_pkt = prepare_policy_fees_packet(
        raw_config=raw_fees,
        merged_config=merged_fees,
        risk_config=risk,
        fees_fields={'commissionDiscountFactor': 0.25},
        engineering_receipt={'r': 'prev'},
        source_reference='prev-chain',
    )
    prev_chain_path = tmp_path / 'prev-chain.json'
    prev_chain_path.write_text(json.dumps([prev_pkt]), encoding='utf-8')
    cont_out = tmp_path / 'continued-out'
    cont_args = [str(cont_out) if a == str(out) else a for a in base]
    monkeypatch.setattr(sys, 'argv', [
        'activate_l4_policy.py', 'prepare-intraday-dead-fields', *cont_args,
        '--continue-from', str(prev_chain_path), '--step', '1',
    ])
    tool.main()
    (cont_pkt,) = json.loads((cont_out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert cont_pkt['continued_from']['step'] == 1
    assert cont_pkt['continued_from']['activation_checksum'] == digest(prev_pkt['activation'])
    assert cont_pkt['rollback_config'] == prev_pkt['next_config']
    assert cont_pkt['next_config']['intraday'] == LIVE_INTRADAY_VALUES
    assert cont_pkt['next_config']['fees']['commissionDiscountFactor'] == 0.25


# Real grant authorization path: policy_grants -> validate_runtime_approval / validate_source_release.
from test_strategy_nav_runtime_approval import (  # noqa: E402,F401
    CLOCK,
    RISK_DEFAULTS,
    V1_POLICY,
    native_runner,
    seal,
    source_grant,
    validate_runtime_approval,
)


def _intraday_grant_chain(grant):
    from services.l4_policy_activation import (
        activation_document,
        intraday_dead_fields_change_document,
        policy_grants,
    )
    from services.paired_nav_journal import digest

    admission, approval, manifest = grant
    prior = approval['prior_runtime_approval']
    config = prior['configuration']
    trading = {
        **config['trading_config'],
        'l4Distribution': deepcopy(V1_POLICY),
        'position': {'maxPctOfPortfolio': 0.25, 'maxPositions': 5},
        'circuit': {'maxPositionPct': 0.08, 'highVolReducedPosPct': 0.04},
        'intraday': {**LIVE_INTRADAY_VALUES, **DEAD_INTRADAY_VALUES},
    }
    risk = {
        'system': {'killSwitch': False},
        'portfolio': {'dailyPnlLossLimitPct': -0.03},
        'position': {'maxSingleNamePct': 0.25},
        'order': {},
    }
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
    activation, next_config = intraday_dead_fields_change_document(
        v2_trading, engineering_receipt_checksum='d' * 64, source_reference='board#903',
    )
    manifest['policy_activations'] = [activation]
    approval['approved_strategy_nav_source_change']['release_manifest_checksum'] = digest(manifest)
    source = seal(approval)
    (p1,) = policy_grants(source, [{
        'activation': activation,
        'next_merged_config': next_config,
        'next_risk_config': deepcopy(v2_risk),
    }])
    return admission, source, p1


def test_intraday_dead_fields_p1_grant_validates_on_real_grant_path(source_grant):
    admission, source, p1 = _intraday_grant_chain(source_grant)
    assert validate_runtime_approval(source, admission, now=CLOCK) == source
    assert validate_runtime_approval(p1, admission, now=CLOCK) == p1
    assert p1['configuration']['trading_config']['intraday'] == LIVE_INTRADAY_VALUES
    for dead in DEAD_INTRADAY_VALUES:
        assert dead in source['configuration']['trading_config']['intraday']
        assert dead not in p1['configuration']['trading_config']['intraday']


@pytest.mark.parametrize('fault', [
    'keep_exit_threshold',
    'keep_warn_threshold',
    'keep_decay_sensitivity',
    'keep_max_exits',
    'drop_rescore_enabled',
    'mutate_cooldown',
    'risk',
    'policy',
])
def test_tampered_intraday_dead_fields_p1_grant_fails_closed(source_grant, fault):
    admission, _, p1 = _intraday_grant_chain(source_grant)
    cfg = p1['configuration']
    intra = cfg['trading_config']['intraday']
    if fault == 'keep_exit_threshold':
        intra['rescoreExitThreshold'] = 0.4
    elif fault == 'keep_warn_threshold':
        intra['rescoreWarnThreshold'] = 0.55
    elif fault == 'keep_decay_sensitivity':
        intra['rescoreDecaySensitivity'] = 5
    elif fault == 'keep_max_exits':
        intra['maxRescoreExitsPerDay'] = 2
    elif fault == 'drop_rescore_enabled':
        del intra['rescoreEnabled']
    elif fault == 'mutate_cooldown':
        intra['rescoreCooldownMin'] = 120
    elif fault == 'risk':
        cfg['risk_config']['portfolio']['dailyPnlLossLimitPct'] = -0.05
    else:
        cfg['trading_config']['l4Distribution']['constraints']['risk_aversion'] = 9.0
    seal(p1)
    with pytest.raises(RuntimeError):
        validate_runtime_approval(p1, admission, now=CLOCK)
