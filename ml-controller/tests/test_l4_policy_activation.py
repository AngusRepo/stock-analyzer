"""The v1 -> v2 activation transform keeps every absolute cap and only fills absent risk fields."""
from pathlib import Path
import re

import pytest

from services.l4_policy_activation import (CHANGE_SCHEMA, LEGACY_LOSS_STREAK_SCALE, LEGACY_MOMENTUM_ZONE_SCALE,
    LEGACY_SEVERE_HIGH_VOL_SCALE, SCHEMA, apply_risk_fields, chain_states, circuit_position_scales,
    missing_risk_fields, next_trading_config, step_writes, with_policy_activations)

WORKER = Path(__file__).resolve().parents[2] / 'worker/src/lib'


def test_legacy_scales_match_worker_constants():
    # LEGACY_SEVERE_HIGH_VOL_SCALE is a historical v1->v2 activation constant (Worker removed
    # cc.highVolReducedPosPct fallback once circuit.positionScales became sole P3/P4 owner in board#134 PR-A).
    assert LEGACY_SEVERE_HIGH_VOL_SCALE == 0.5
    zone = (WORKER / 'momentumZone.ts').read_text(encoding='utf-8')
    block = re.search(r'ZONE_MULTIPLIER: Record<MomentumZone, number> = \{([^}]*)\}', zone).group(1)
    assert {k: float(v) for k, v in re.findall(r'(RED|YELLOW): ([0-9.]+)', block)} == LEGACY_MOMENTUM_ZONE_SCALE
    # LEGACY_LOSS_STREAK_SCALE is a historical v1->v2 activation constant (Worker removed P5_LOSS_POSITION_SCALE
    # once circuit.lossGuard.scale became the sole P5 owner in #242/#588 Phase 2).
    assert LEGACY_LOSS_STREAK_SCALE == 0.5


def test_scales_reproduce_absolute_caps_and_reject_invalid_caps():
    scales = circuit_position_scales({'maxPositionPct': .08, 'highVolReducedPosPct': .04})
    assert .08 * scales['highVol'] == .04 and .08 * scales['highVol'] * scales['severeHighVol'] == .02
    with pytest.raises(ValueError, match='circuit_caps'):
        circuit_position_scales({'maxPositionPct': .08, 'highVolReducedPosPct': .09})


def test_risk_fill_adds_absent_fields_only():
    risk = {'system': {'killSwitch': True}, 'portfolio': {}, 'position': {}, 'order': {}}
    filled = missing_risk_fields(risk, {'system': {'killSwitch': False, 'clockSkewTolerance': 30},
        'portfolio': {'orangeTargetExposure': .45}, 'position': {}, 'order': {}})
    assert filled == {'system.clockSkewTolerance': 30, 'portfolio.orangeTargetExposure': .45}
    assert apply_risk_fields(risk, filled)['system'] == {'killSwitch': True, 'clockSkewTolerance': 30}
    with pytest.raises(ValueError, match='risk_field_present'):
        apply_risk_fields(risk, {'system.killSwitch': False})


def test_raw_config_must_carry_the_name_cap_it_moves():
    with pytest.raises(ValueError, match='position_name_cap_missing'):
        next_trading_config({'position': {}}, l4={}, scales={})


T, R = 'trading:config', 'trading:risk_config'
# S -> P1 moves both keys (risk first), P1 -> P2 changes trading:config only.
CHAIN = [{'rollback_config': 't0', 'rollback_risk_config': 'r0', 'next_config': 't1', 'next_risk_config': 'r1',
          'write_order': [R, T], 'rollback_order': [T, R]},
         {'rollback_config': 't1', 'rollback_risk_config': 'r1', 'next_config': 't2', 'next_risk_config': 'r1',
          'write_order': [T], 'rollback_order': [T]}]


@pytest.mark.parametrize('trading,risk,target,start,writes', [
    ('t0', 'r0', 1, 0, [(R, 'r0', 'r1'), (T, 't0', 't1')]),
    ('t0', 'r1', 1, 0, [(T, 't0', 't1')]),  # resume after the risk write landed
    ('t1', 'r1', 2, 1, [(T, 't1', 't2')]),  # the unchanged risk key is not rewritten
    ('t2', 'r1', 1, 2, [(T, 't2', 't1')]),
    ('t1', 'r1', 0, 1, [(T, 't1', 't0'), (R, 'r1', 'r0')]),
    ('t0', 'r1', 0, 1, [(R, 'r1', 'r0')]),  # resume a rollback after its trading write
    ('t2', 'r1', 2, 2, [])])
def test_step_writes_moves_one_adjacent_step(trading, risk, target, start, writes):
    assert step_writes(CHAIN, {T: trading, R: risk}, target) == (start, writes)


@pytest.mark.parametrize('trading,risk,target,reason', [
    ('t0', 'r0', 2, 'step_not_adjacent'), ('t2', 'r1', 0, 'step_not_adjacent'),
    ('tx', 'r0', 1, 'drift'), ('t1', 'r0', 1, 'drift'), ('t2', 'r0', 2, 'drift'),
    ('t0', 'r0', 3, 'step_target'), ('t0', 'r0', -1, 'step_target'), ('t0', 'r0', '1', 'step_target')])
def test_step_writes_refuses_drift_and_jumps(trading, risk, target, reason):
    with pytest.raises(ValueError, match=reason):
        step_writes(CHAIN, {T: trading, R: risk}, target)


def test_chain_states_require_linked_packets():
    assert [s[T] for s in chain_states(CHAIN)] == ['t0', 't1', 't2']
    for field, value in (('rollback_config', 't9'), ('rollback_risk_config', 'r0'), ('write_order', ['other'])):
        broken = [CHAIN[0], {**CHAIN[1], field: value}]
        with pytest.raises(ValueError, match='chain_not_linked'):
            chain_states(broken)


def test_release_policy_keys_bind_one_key_per_reviewed_activation():
    chain = [{'schema_version': SCHEMA}, {'schema_version': CHANGE_SCHEMA}]
    manifest, behavior = with_policy_activations({'policy_activation': {}, 'scope': 'paper'},
        {'runtime_admission': 'S', 'policy_runtime_admission': 'old'}, chain=chain, keys=['P1', 'P2'])
    assert manifest == {'scope': 'paper', 'policy_activations': chain}
    assert behavior == {'runtime_admission': 'S', 'policy_runtime_admissions': ['P1', 'P2']}
    for keys, activations in ((['P1'], chain), (['P1', 'P1'], chain), (['S', 'P2'], chain),
                              (['P1', 'P2'], [chain[0], {'schema_version': 'l4-execution-policy-activation-v1'}])):
        with pytest.raises(ValueError, match='release_policy_keys'):
            with_policy_activations({}, {'runtime_admission': 'S'}, chain=activations, keys=keys)


def _risk_world():
    policy = {'scope': 'paper', 'artifact': {'model_checksum': 'a' * 64}, 'constraints': {'max_positions': 5},
              'opb': {'enabled': True, 'approved_policy_identity': 'b' * 64}}
    raw = {'l4Distribution': policy, 'exit': {'hardStopPct': -.1}}
    merged = {**raw, 'fees': {'commission': .001425, 'tax': .003}}
    # board#736: every KV-owned portfolio field present (activation refuses a risk_config without one).
    return raw, merged, {'position': {'maxSingleNamePct': .25, 'maxPerSector': 2, 'correlationThreshold': .65, 'correlationWindow': 60},
                         'portfolio': _owned_portfolio()}


def _owned_portfolio():
    import sys
    from pathlib import Path
    tools = str(Path(__file__).resolve().parents[2] / 'tools')
    if tools not in sys.path:
        sys.path.insert(0, tools)
    from risk_config_owned_fields import kv_owned_fields
    portfolio = {}
    for path in kv_owned_fields():
        if not path.startswith('portfolio.'):
            continue
        parts = path.split('.')[1:]
        cur = portfolio
        for seg in parts[:-1]:
            if not isinstance(cur.get(seg), dict):
                cur[seg] = {}
            cur = cur[seg]
        if not isinstance(cur.get(parts[-1]), dict):
            cur[parts[-1]] = 1
    return portfolio


def test_risk_packet_writes_only_risk_config_and_links_into_the_chain():
    """K20 P1 (G0b): risk-only link; trading:config stays byte-equal and a later change links after it."""
    from services.l4_release_packet import prepare_policy_risk_packet
    raw, merged, risk = _risk_world()
    packet = prepare_policy_risk_packet(raw_config=raw, merged_config=merged, risk_config=risk,
        risk_fields={'position.minCorrelationOverlap': 20}, engineering_receipt={'r': 1}, source_reference='test')
    assert packet['write_order'] == packet['rollback_order'] == ['trading:risk_config']
    assert packet['next_config'] == packet['rollback_config'] == raw
    assert packet['next_risk_config'] == {**risk, 'position': {**risk['position'], 'minCorrelationOverlap': 20}}
    states = chain_states([packet])
    assert states[0][T] == states[1][T] == raw and states[1][R] == packet['next_risk_config']
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(R, risk, packet['next_risk_config'])])
    with pytest.raises(ValueError, match='l4_policy_risk_raw_policy_not_merged_policy'):
        prepare_policy_risk_packet(raw_config={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}},
            merged_config=merged, risk_config=risk, risk_fields={'position.minCorrelationOverlap': 20},
            engineering_receipt={'r': 1}, source_reference='test')


def test_effective_risk_change_allows_only_the_declared_field():
    import sys
    tools = str(Path(__file__).resolve().parents[2] / 'tools')
    if tools not in sys.path:
        sys.path.insert(0, tools)
    from activate_l4_policy import effective_risk_change_allowed as allowed
    before = {'position': {'maxSingleNamePct': .25, 'minCorrelationOverlap': 10}, 'portfolio': {'cap': 1}}
    after = {'position': {'maxSingleNamePct': .25, 'minCorrelationOverlap': 20}, 'portfolio': {'cap': 1}}
    declared = {'position.minCorrelationOverlap': 20}
    assert allowed(before, after, declared, forward=True)
    assert not allowed(before, {**after, 'position': {**after['position'], 'minCorrelationOverlap': 21}}, declared, forward=True)
    assert not allowed(before, {**after, 'portfolio': {'cap': 2}}, declared, forward=True)
    assert allowed(after, before, declared, forward=False)          # rollback: declared fields not compared
    assert not allowed(before, after, {}, forward=True)              # an undeclared move is refused


def _tools():
    import sys
    tools = str(Path(__file__).resolve().parents[2] / 'tools')
    if tools not in sys.path:
        sys.path.insert(0, tools)
    import activate_l4_policy
    return activate_l4_policy


class _Clock:
    """Fake monotonic clock: sleep advances it, so a poll loop runs without waiting."""
    def __init__(self):
        self.now, self.sleeps = 0.0, []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def _fake_time(monkeypatch, tool):
    import types
    clock = _Clock()
    monkeypatch.setattr(tool, 'time', types.SimpleNamespace(monotonic=clock, sleep=clock.sleep))
    return clock


STALE = {'position': {'maxSingleNamePct': .25, 'minCorrelationOverlap': 0}, 'portfolio': {'cap': 1}}
FRESH = {'position': {'maxSingleNamePct': .25, 'minCorrelationOverlap': 20}, 'portfolio': {'cap': 1}}
DECLARED = {'position.minCorrelationOverlap': 20}


def test_worker_risk_view_is_polled_until_the_edge_cache_shows_the_write(monkeypatch):
    """The Worker reads KV through a ~60 s edge cache: a stale view right after the write is not drift."""
    tool = _tools()
    clock = _fake_time(monkeypatch, tool)
    views, timeouts = iter([STALE] * 12 + [FRESH]), []
    after = tool.wait_for_worker_risk_view(lambda t: timeouts.append(t) or next(views), STALE, DECLARED, forward=True)
    assert after == FRESH and clock.sleeps == [5.0] * 12 and clock.now == 60.0
    assert timeouts == [15.0] * 13          # every read is itself bounded


@pytest.mark.parametrize('view,reason', [
    (STALE, 'worker_effective_risk_config_changed'),                                     # never turns
    ({**FRESH, 'portfolio': {'cap': 2}}, 'worker_effective_risk_config_changed'),       # undeclared move
    (None, 'worker_risk_config_unavailable')])
def test_worker_risk_view_poll_is_bounded(monkeypatch, view, reason):
    tool = _tools()
    clock = _fake_time(monkeypatch, tool)
    with pytest.raises(RuntimeError, match=reason):
        tool.wait_for_worker_risk_view(lambda t: view, STALE, DECLARED, forward=True)
    assert clock.now == 120.0 and len(clock.sleeps) == 24


def test_worker_risk_view_poll_retries_transport_errors_within_the_same_bound(monkeypatch):
    import httpx
    tool = _tools()
    clock = _fake_time(monkeypatch, tool)
    script = iter([httpx.ReadTimeout('read'), httpx.RemoteProtocolError('Server disconnected'),
                   httpx.ConnectError('refused'), FRESH])

    def fetch(timeout):
        item = next(script)
        if isinstance(item, Exception):
            raise item
        return item
    assert tool.wait_for_worker_risk_view(fetch, STALE, DECLARED, forward=True) == FRESH and clock.now == 15.0

    def down(timeout):
        raise httpx.ReadTimeout('read')
    clock.now, clock.sleeps = 0.0, []
    with pytest.raises(RuntimeError, match='worker_risk_config_unavailable'):
        tool.wait_for_worker_risk_view(down, STALE, DECLARED, forward=True)
    assert clock.now == 120.0
    with pytest.raises(ValueError):            # anything else is not retried
        tool.wait_for_worker_risk_view(lambda t: (_ for _ in ()).throw(ValueError('bug')), STALE, DECLARED, forward=True)


@pytest.mark.parametrize('reply,view', [
    ({'http_status': 200, 'body': {'source': 'kv', 'effective': FRESH}}, FRESH),
    ({'http_status': 500, 'body': {'source': 'kv', 'effective': FRESH}}, None),
    ({'http_status': 401, 'body': 'unauthorized'}, None),
    # A KV read error / missing key: the Worker answers 200 with its FAIL_CLOSED view.
    ({'http_status': 200, 'body': {'source': 'error', 'effective': STALE}}, None),
    ({'http_status': 200, 'body': {'source': 'missing', 'effective': STALE}}, None),
    ({'http_status': 200, 'body': {'source': 'kv'}}, None)])
def test_worker_risk_view_reader_counts_only_a_kv_backed_200(reply, view):
    tool, timeouts = _tools(), []
    fetch = tool.worker_risk_view_reader(lambda timeout: timeouts.append(timeout) or reply)
    assert fetch(7.5) == view and timeouts == [7.5]


def test_a_resumed_step_checks_the_target_values_not_an_empty_declaration():
    """start == target (every write landed, `before` read after it): the target packet's declared values."""
    from services.l4_release_packet import prepare_policy_risk_packet
    tool = _tools()
    raw, merged, risk = _risk_world()
    packet = prepare_policy_risk_packet(raw_config=raw, merged_config=merged, risk_config=risk,
        risk_fields=DECLARED, engineering_receipt={'r': 1}, source_reference='test')
    assert tool.risk_view_expectation([packet], 0, 1) == (DECLARED, (), True)      # forward S -> P1
    assert tool.risk_view_expectation([packet], 1, 0) == (DECLARED, (), False)     # rollback P1 -> S
    declared, free, forward = tool.risk_view_expectation([packet], 1, 1)           # resumed at P1
    assert (declared, free, forward) == (DECLARED, (), True)
    for before in (STALE, FRESH):   # `before` may be either side of the edge cache
        assert tool.effective_risk_change_allowed(before, FRESH, declared, forward=forward, free=free)
        assert not tool.effective_risk_change_allowed(before, STALE, declared, forward=forward, free=free)
    declared, free, forward = tool.risk_view_expectation([packet], 0, 0)           # resumed rollback at S
    assert (declared, free, forward) == ({}, ('position.minCorrelationOverlap',), True)
    assert tool.effective_risk_change_allowed(FRESH, STALE, declared, forward=forward, free=free)
    assert not tool.effective_risk_change_allowed(FRESH, {**STALE, 'portfolio': {'cap': 2}}, declared,
                                                  forward=forward, free=free)


@pytest.mark.parametrize('value', [0, 1, 2, 61, 20.5, '20', True, None])
def test_a_risk_only_link_refuses_an_out_of_range_position_field(value):
    """minCorrelationOverlap must satisfy FormalPositionRiskParams (3..correlationWindow) at prepare time."""
    from services.l4_policy_activation import risk_change_document
    raw, _, risk = _risk_world()
    with pytest.raises(ValueError, match='risk_position_range'):
        risk_change_document(raw, risk, risk_fields={'position.minCorrelationOverlap': value},
                             engineering_receipt_checksum='e' * 64, source_reference='x')
    # The window bounds the overlap: without correlationWindow no overlap is valid.
    no_window = {'position': {k: v for k, v in risk['position'].items() if k != 'correlationWindow'}}
    with pytest.raises(ValueError, match='risk_position_range'):
        risk_change_document(raw, no_window, risk_fields=DECLARED, engineering_receipt_checksum='e' * 64,
                             source_reference='x')
    activation, next_risk = risk_change_document(raw, risk, risk_fields=DECLARED,
                                                 engineering_receipt_checksum='e' * 64, source_reference='x')
    assert next_risk['position']['minCorrelationOverlap'] == 20


# --- activate_l4_policy main(): the Worker risk view call site (fakes only, no cloud call) --------

class _ActivateWorld:
    """S and the risk-only P1 staged; KV, the Worker, gcloud and D1 are fakes."""
    WORKER_URL = 'https://worker.test'

    def __init__(self, tmp_path, monkeypatch, *, at):
        import json
        import sys
        import types
        from urllib.parse import unquote
        import services
        from services import active8_nav_adoption, active8_paper_admission
        from services.l4_policy_activation import chain_states
        from services.l4_release_packet import prepare_policy_risk_packet
        from services.paired_nav_journal import digest
        self.tool, self.tmp = _tools(), tmp_path
        self.clock = _fake_time(monkeypatch, self.tool)
        raw, merged, risk = _risk_world()
        packet = prepare_policy_risk_packet(raw_config=raw, merged_config=merged, risk_config=risk,
            risk_fields=DECLARED, engineering_receipt={'r': 1}, source_reference='test')
        self.chain, self.states = [packet], chain_states([packet])
        source = {'admission': {'a': 1}, 'approval_checksum': 's' * 64,
                  'configuration': {'trading_config': merged, 'risk_config': packet['rollback_risk_config']}}
        p1 = {'admission': {'a': 1}, 'approval_checksum': 'p' * 64,
              'configuration': {'trading_config': packet['next_merged_config'], 'risk_config': packet['next_risk_config']},
              'approved_l4_execution_policy_change': {'activation_checksums': [digest(packet['activation'])]}}
        self.grants = [source, p1]
        self.kv = {'grant:s': source, 'grant:p1': p1, **json.loads(json.dumps(self.states[at]))}
        self.out, self.controller = tmp_path / 'out', tmp_path / 'controller'
        self.admission = tmp_path / 'admission'
        (self.controller / 'services').mkdir(parents=True)
        (self.controller / 'services/native_execution_behavior_release.json').write_text(
            json.dumps({'runtime_admission': 'grant:s', 'policy_runtime_admissions': ['grant:p1']}), encoding='utf-8')
        (self.controller / 'services/strategy_nav_source_release.json').write_text(
            json.dumps({'source': 'test'}), encoding='utf-8')
        self.out.mkdir()
        (self.out / 'policy-chain.json').write_text(json.dumps(self.chain), encoding='utf-8')
        (self.out / 'policy-grants.json').write_text(json.dumps([p1]), encoding='utf-8')
        self.sync_admission()
        self.script, self.worker_timeouts, self.expectations = [], [], []

        def kv_get(key):
            return {'http_status': 200, 'body': json.loads(json.dumps(self.kv[key]))} if key in self.kv \
                else {'http_status': 404, 'body': None}

        def request(url, *, method='GET', body=None, headers=None, timeout=120):
            if url.startswith(self.WORKER_URL):
                assert url == self.WORKER_URL + '/api/admin/risk-config' and method == 'GET'
                self.worker_timeouts.append(timeout)
                item = self.script.pop(0) if self.script else 'live'
                if isinstance(item, Exception):
                    raise item
                return item if isinstance(item, dict) else {'http_status': 200, 'body': {
                    'source': 'kv', 'effective': self.view(0 if item == 'stale' else None)}}
            assert method == 'PUT' and '/values/' in url
            self.kv[unquote(url.split('/values/')[1].split('?')[0])] = json.loads(json.dumps(body))
            return {'http_status': 200, 'body': {'success': True}}

        fake = types.ModuleType('runtime_context')
        fake.load_environment = lambda: {'source_sha': 'e' * 40}
        fake.kv_get, fake.request = kv_get, request
        fake.worker = lambda *a, **kw: pytest.fail('activate reads the Worker only through the bounded reader')
        fake.gc = lambda *args: b'[]'
        paper = types.SimpleNamespace(query=lambda sql, params=None: [])
        d1 = types.ModuleType('services.d1_domain_client')
        d1.client_for_domain = lambda domain: paper
        monkeypatch.setitem(sys.modules, 'runtime_context', fake)
        monkeypatch.setitem(sys.modules, 'services.d1_domain_client', d1)
        monkeypatch.setattr(services, 'd1_domain_client', d1, raising=False)
        monkeypatch.setattr(sys, 'path', list(sys.path))
        monkeypatch.setenv('CLOUDSDK_PYTHON', sys.executable)
        for name, value in (('STOCKVISION_WORKER_URL', self.WORKER_URL), ('STOCKVISION_AUTH_TOKEN', 'test-only'),
                            ('CF_ACCOUNT_ID', 'acct'), ('CF_KV_NAMESPACE_ID', 'ns'), ('CF_API_TOKEN', 'test-only')):
            monkeypatch.setenv(name, value)
        live_grant = lambda: next(g for g in self.grants if g['configuration']['risk_config'] == self.kv['trading:risk_config'])
        monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live_grant()['configuration'])
        monkeypatch.setattr(active8_paper_admission, 'validate_runtime_approval', lambda grant, adm, now=None: None)
        monkeypatch.setattr(active8_paper_admission, 'runtime_configuration_identity', lambda config: config)
        monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live_grant())
        expectation = self.tool.risk_view_expectation

        def spy(chain, start, target):
            self.expectations.append((start, target))
            return expectation(chain, start, target)
        monkeypatch.setenv('NATIVE_PAPER_RUNNER', '')
        monkeypatch.setattr(self.tool, 'risk_view_expectation', spy)
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'activate', '--workspace-root', str(tmp_path),
                                          '--out', str(self.out), '--controller', str(self.controller),
                                          '--admission-dir', str(self.admission)])

    def sync_admission(self):
        """Bind self.admission to the current controller manifests, policy-chain.json, and S grant."""
        import hashlib
        import json
        sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
        self.admission.mkdir(exist_ok=True)
        bundle = self.admission / 'native-paper.cjs'
        bundle.write_bytes(b'test-bundle')
        s_grant = self.grants[0]
        (self.admission / 'source-grant.json').write_text(json.dumps(s_grant), encoding='utf-8')
        receipt = {
            'mode': 'new-grant',
            'native_bundle_sha256': sha(bundle),
            'new_key': 'grant:s',
            'approval_checksum': s_grant['approval_checksum'],
            'manifest_sha256': {name: sha(self.controller / 'services' / name)
                                for name in self.tool.ADMITTED_MANIFESTS},
            'policy_chain_sha256': sha(self.out / 'policy-chain.json'),
        }
        (self.admission / 'admission-receipt.json').write_text(json.dumps(receipt), encoding='utf-8')

    def view(self, state=None):
        """The Worker effective view of a raw risk_config: the KV-owned overlap fails closed to 0."""
        import json
        raw = json.loads(json.dumps(self.kv['trading:risk_config'] if state is None
                                    else self.states[state]['trading:risk_config']))
        raw['position'].setdefault('minCorrelationOverlap', 0)
        return raw

    def activate(self, to, *, execute=True):
        import sys
        self.sync_admission()
        sys.argv += ['--to', to] + (['--execute'] if execute else [])
        self.tool.main()

    def receipt(self, name):
        import json
        return json.loads((self.out / name).read_text(encoding='utf-8'))


@pytest.mark.parametrize('at,to,step,receipt', [
    (0, '1', (0, 1), 'activation-source-P1-receipt.json'),        # forward S -> P1
    (1, '1', (1, 1), 'activation-P1-P1-receipt.json')])           # resumed: every write landed
def test_activate_checks_the_worker_view_of_exactly_this_step(tmp_path, monkeypatch, at, to, step, receipt):
    world = _ActivateWorld(tmp_path, monkeypatch, at=at)
    world.script = ['live', 'stale', 'stale', 'stale']           # the edge cache lags the write
    world.activate(to)
    assert world.expectations == [step]
    assert world.kv['trading:risk_config'] == world.states[step[1]]['trading:risk_config']
    assert world.receipt(receipt)['status'] == 'config_written_readback_verified'
    assert world.worker_timeouts and all(0 < t <= 15.0 for t in world.worker_timeouts)


def test_activate_rollback_refuses_a_risk_config_missing_a_kv_owned_field(tmp_path, monkeypatch):
    """board#736 write guard (Wei 12/17): this link adds the KV-owned position.minCorrelationOverlap, so its rollback
    value lacks it; activate refuses before any write or receipt, and KV keeps P1."""
    import json
    world = _ActivateWorld(tmp_path, monkeypatch, at=1)
    before = json.loads(json.dumps(world.kv))
    with pytest.raises(RuntimeError, match=r'^risk_config_write_refused_missing_kv_owned:P1->source:\["position.minCorrelationOverlap"\]$'):
        world.activate('source')
    assert world.kv == before and world.expectations == []
    assert not (world.out / 'activation-P1-source-receipt.json').exists()


def test_activate_forward_refuses_a_worker_view_other_than_the_declared_value(tmp_path, monkeypatch):
    """A swapped start/target would read as a rollback, where the declared field is not compared."""
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    wrong = world.view(1)
    wrong['position']['minCorrelationOverlap'] = 21
    world.script = ['live'] + [{'http_status': 200, 'body': {'source': 'kv', 'effective': wrong}}] * 100
    with pytest.raises(RuntimeError, match='worker_effective_risk_config_changed'):
        world.activate('1')
    assert world.expectations == [(0, 1)] and world.clock.now == 120.0
    assert world.receipt('activation-source-P1-receipt.json')['status'] == 'writing'


@pytest.mark.parametrize('reply', [
    {'http_status': 503, 'body': 'unavailable'},
    {'http_status': 200, 'body': {'source': 'error', 'effective': {'position': {}}}},
    'transport'])
def test_activate_after_the_write_fails_closed_when_the_worker_view_is_unavailable(tmp_path, monkeypatch, reply):
    import httpx
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    world.script = ['live'] + [httpx.ReadTimeout('read') if reply == 'transport' else reply] * 100
    with pytest.raises(RuntimeError, match='worker_risk_config_unavailable'):
        world.activate('1')
    assert world.clock.now == 120.0 and world.receipt('activation-source-P1-receipt.json')['status'] == 'writing'


def test_activate_recovers_from_transport_errors_after_the_write(tmp_path, monkeypatch):
    import httpx
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    world.script = ['live', httpx.ReadTimeout('read'), httpx.RemoteProtocolError('Server disconnected'), 'stale']
    world.activate('1')
    assert world.receipt('activation-source-P1-receipt.json')['status'] == 'config_written_readback_verified'


@pytest.mark.parametrize('reply', [
    {'http_status': 200, 'body': {'source': 'error', 'effective': {'position': {}}}},   # KV read error: FAIL_CLOSED
    {'http_status': 200, 'body': {'source': 'missing', 'effective': {'position': {}}}},
    {'http_status': 500, 'body': 'boom'},
    'transport'])
@pytest.mark.parametrize('execute', [True, False])
def test_activate_reads_the_before_view_bounded_and_fails_closed_before_any_write(tmp_path, monkeypatch, reply, execute):
    import httpx
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    world.script = [httpx.ConnectError('refused') if reply == 'transport' else reply] * 100
    with pytest.raises(RuntimeError, match='worker_risk_config_unavailable'):
        world.activate('1', execute=execute)
    assert world.clock.now == 120.0 and world.expectations == []
    assert world.kv['trading:risk_config'] == world.states[0]['trading:risk_config']
    assert not list(world.out.glob('activation-*'))


def test_activate_before_view_survives_a_transient_error(tmp_path, monkeypatch):
    import httpx
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    world.script = [httpx.ConnectError('refused'), {'http_status': 502, 'body': 'x'}, 'live']
    world.activate('1')
    assert world.receipt('activation-source-P1-receipt.json')['status'] == 'config_written_readback_verified'


# --- activate_l4_policy prepare: the Worker risk defaults come only from a KV-backed view ----------

def _prepare(tmp_path, monkeypatch, script):
    """Run `prepare` with fakes; `script` is the Worker replies in order (then the last one repeats)."""
    import json
    import sys
    import types
    from services import worker_config_client
    from test_strategy_nav_runtime_approval import V1_POLICY
    tool = _tools()
    clock = _fake_time(monkeypatch, tool)
    raw = {'l4Distribution': json.loads(json.dumps(V1_POLICY)), 'position': {'maxPctOfPortfolio': .25, 'maxPositions': 5},
           'circuit': {'maxPositionPct': .08, 'highVolReducedPosPct': .04}, 'fees': {'commission': .001425}}
    risk = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
            'position': {'maxSingleNamePct': .25, 'maxPerSector': 2, 'correlationThreshold': .65,
                         'correlationWindow': 60}, 'order': {}}
    kv, worker_calls = {'trading:config': raw, 'trading:risk_config': risk}, []

    def request(url, *, method='GET', body=None, headers=None, timeout=120):
        assert url == 'https://worker.test/api/admin/risk-config' and method == 'GET' and timeout <= 15.0
        worker_calls.append(timeout)
        item = script[min(len(worker_calls), len(script)) - 1]
        if isinstance(item, Exception):
            raise item
        return json.loads(json.dumps(item))

    fake = types.ModuleType('runtime_context')
    fake.load_environment = lambda: {'source_sha': 'e' * 40}
    fake.kv_get = lambda key: {'http_status': 200, 'body': json.loads(json.dumps(kv[key]))}
    fake.request = request
    fake.worker = lambda *a, **kw: pytest.fail('prepare reads the Worker only through the bounded reader')
    fake.gc = lambda *args: json.dumps({'spec': {'template': {'spec': {'containers': [{'env': []}]}}}}).encode()
    monkeypatch.setitem(sys.modules, 'runtime_context', fake)
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: json.loads(json.dumps(raw)))
    monkeypatch.setattr(sys, 'path', list(sys.path))
    monkeypatch.setenv('CLOUDSDK_PYTHON', sys.executable)
    monkeypatch.setenv('STOCKVISION_WORKER_URL', 'https://worker.test')
    monkeypatch.setenv('STOCKVISION_AUTH_TOKEN', 'test-only')
    (tmp_path / 'receipt.json').write_text('{"receipt": "p1"}', encoding='utf-8')
    out = tmp_path / 'out'
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare', '--workspace-root', str(tmp_path),
        '--out', str(out), '--engineering-receipt', str(tmp_path / 'receipt.json'),
        '--source-reference', 'test-only', '--cost-objective', 'single_side_v1'])
    return tool, clock, out, worker_calls


def test_prepare_takes_the_risk_defaults_from_a_kv_backed_worker_view(tmp_path, monkeypatch):
    import httpx
    import json
    from test_strategy_nav_runtime_approval import RISK_DEFAULTS
    good = {'http_status': 200, 'body': {'source': 'kv', 'effective': RISK_DEFAULTS}}
    tool, clock, out, calls = _prepare(tmp_path, monkeypatch, [httpx.ReadTimeout('read'), {'http_status': 503,
        'body': 'x'}, {'http_status': 200, 'body': {'source': 'error', 'effective': {'position': {}}}}, good])
    tool.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['worker_effective_risk_config'] == RISK_DEFAULTS and len(calls) == 4 and clock.now == 15.0
    assert packet['activation']['risk_config_filled_fields']   # absent raw fields came from the KV-backed view


@pytest.mark.parametrize('reply', [
    {'http_status': 503, 'body': 'unavailable'},
    {'http_status': 401, 'body': {'source': 'kv', 'effective': {'position': {}}}},
    # A KV read error / missing key: the Worker answers 200 with its FAIL_CLOSED view.
    {'http_status': 200, 'body': {'source': 'error', 'effective': {'position': {'maxSingleNamePct': 0}}}},
    {'http_status': 200, 'body': {'source': 'missing', 'effective': {'position': {'maxSingleNamePct': 0}}}},
    'transport'])
def test_prepare_never_packets_a_fail_closed_worker_view(tmp_path, monkeypatch, reply):
    import httpx
    tool, clock, out, calls = _prepare(tmp_path, monkeypatch, [httpx.ConnectError('refused') if reply == 'transport'
                                                               else reply])
    with pytest.raises(RuntimeError, match='worker_risk_config_unavailable'):
        tool.main()
    assert clock.now == 120.0 and len(calls) == 25
    assert not (out / 'policy-chain.json').exists() and list(out.iterdir()) == []


# --- OPB v2 -> v3 schema change (l4-policy-opb-schema-change-v1) ----------------------------------

def _v2_world():
    """Live raw / merged trading:config at a v2 policy (V1_POLICY after the owner move) and its risk_config."""
    from copy import deepcopy
    from services.l4_release_packet import S_ALLOCATOR_RETURN_HISTORY_LOOKBACK, prepare_policy_v2_packet
    from test_strategy_nav_runtime_approval import RISK_DEFAULTS, V1_POLICY
    raw = {'l4Distribution': deepcopy(V1_POLICY), 'position': {'maxPctOfPortfolio': .25, 'maxPositions': 5},
           'circuit': {'maxPositionPct': .08, 'highVolReducedPosPct': .04}, 'fees': {'commission': .001425}}
    risk = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
            'position': {'maxSingleNamePct': .25}, 'order': {}}
    v2 = prepare_policy_v2_packet(raw_config=raw, merged_config=deepcopy(raw), risk_config=risk,
        risk_defaults=RISK_DEFAULTS, lookback=S_ALLOCATOR_RETURN_HISTORY_LOOKBACK, cost_objective='entry_round_trip_v1',
        engineering_receipt={'r': 'v2'}, source_reference='test-only v2')
    return v2['next_config'], v2['next_merged_config'], v2['next_risk_config']


def _v3_opb(**overrides):
    from copy import deepcopy
    from test_strategy_nav_runtime_approval import V3_OPB
    return {**deepcopy(V3_OPB), **overrides}


def test_opb_change_replaces_only_the_opb_block_and_recomputes_the_identity():
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_selection import is_v3
    from services.l4_policy_activation import OPB_CHANGE_SCHEMA, SCHEMAS, expected_configuration, opb_change_document
    from services.paired_nav_journal import digest
    raw, merged, risk = _v2_world()
    assert OPB_CHANGE_SCHEMA in SCHEMAS
    activation, config = opb_change_document(merged, opb=_v3_opb(), engineering_receipt_checksum='e' * 64,
                                             source_reference='x')
    old, new = merged['l4Distribution'], config['l4Distribution']
    assert is_v3(new) and {k: v for k, v in new.items() if k != 'opb'} == {k: v for k, v in old.items() if k != 'opb'}
    assert {k: v for k, v in new['opb'].items() if k not in ('approved_policy_identity', 'migration')} == _v3_opb()
    assert new['opb']['migration']['source_policy_identity'] == old['opb']['approved_policy_identity']
    assert new['opb']['approved_policy_identity'] == distribution_policy_identity(new, new['artifact']['l3_identity'])
    assert {k: v for k, v in config.items() if k != 'l4Distribution'} == {
        k: v for k, v in merged.items() if k != 'l4Distribution'}
    assert activation['schema_version'] == OPB_CHANGE_SCHEMA and activation['opb'] == _v3_opb()
    assert activation['previous_policy_checksum'] == digest(old) and activation['next_policy_checksum'] == digest(new)
    state = {'trading_config': merged, 'risk_config': risk}
    assert expected_configuration(state, activation) == (config, risk)
    for field, value in (('next_policy_checksum', '0' * 64), ('next_policy_identity', '0' * 64),
                         ('opb', _v3_opb(hac_lag_sessions=3)), ('previous_policy_checksum', '0' * 64),
                         ('maturity_transfer', True), ('engineering_receipt_checksum', '')):
        with pytest.raises(ValueError):
            expected_configuration(state, {**activation, field: value})


def _required_v3_keys():
    from services.l4_opb_selection import V3_CONFIG_KEYS
    from services.l4_policy_activation import OPB_V3_OPTIONAL_KEYS
    return sorted(V3_CONFIG_KEYS - {'approved_policy_identity', 'migration'} - OPB_V3_OPTIONAL_KEYS)


@pytest.mark.parametrize('missing', _required_v3_keys())
def test_opb_change_requires_every_v3_knob_written_out(missing):
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    opb = {k: v for k, v in _v3_opb().items() if k != missing}
    with pytest.raises(ValueError, match='opb_change_(field_missing:' + missing + '|target_not_v3)'):
        next_opb_policy(merged['l4Distribution'], opb)


@pytest.mark.parametrize('opb,reason', [
    ({'approved_policy_identity': 'b' * 64}, 'opb_change_unknown_or_derived_field'),
    ({'exploration': .05}, 'opb_change_unknown_or_derived_field'),
    ({'enabled': 1}, 'opb_change_enabled'),
    ({'schema_version': 'l4-opb-relative-arms-v2'}, 'opb_change_target_not_v3'),
    ({'family_error_rate': .6}, 'family_error_rate_invalid'),
    ({'market_proxy': '2330'}, 'market_proxy_invalid'),
    ({'cutover_warm_start': {'enabled': True, 'max_observations': 61}}, 'cutover_warm_start_invalid'),
    ({'arms': [{'id': 'base'}, {'id': 'half', 'exposure_fraction': .5}]}, 'forbidden_override'),
    ({'arms': [{'id': 'alpha_tilt', 'risk_aversion': .5}]}, 'base_arm_required')])
def test_opb_change_refuses_an_invalid_v3_block(opb, reason):
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    with pytest.raises(ValueError, match=reason):
        next_opb_policy(merged['l4Distribution'], _v3_opb(**opb))


def test_opb_change_derives_the_v2_to_v3_migration_record_from_the_source_policy():
    from copy import deepcopy
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    source = deepcopy(merged['l4Distribution'])
    policy = next_opb_policy(source, _v3_opb())
    assert source == merged['l4Distribution']
    assert policy['opb']['migration'] == {
        'source_policy_identity': source['opb']['approved_policy_identity'],
        'arm_semantic': 'allocator_selection_override',
        'replaced_v2_arms': source['opb']['arms'],
        'v2_migration': source['opb']['migration']}
    assert policy['opb']['migration']['v2_migration']['arm_semantic'] == 'fraction_of_risk_envelope'
    # The record is inside the identity: it names what this policy replaced.
    assert policy['opb']['approved_policy_identity'] == distribution_policy_identity(policy, policy['artifact']['l3_identity'])
    stripped = deepcopy(policy)
    del stripped['opb']['migration']
    assert distribution_policy_identity(stripped, stripped['artifact']['l3_identity']) != policy['opb']['approved_policy_identity']


def test_opb_change_migration_follows_the_source_policy_it_replaces():
    from copy import deepcopy
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    other = deepcopy(merged['l4Distribution'])
    other['opb']['migration'] = {**other['opb']['migration'], 'exploration_removed': .2}
    other['opb']['approved_policy_identity'] = distribution_policy_identity(other, other['artifact']['l3_identity'])
    a = next_opb_policy(merged['l4Distribution'], _v3_opb())['opb']
    b = next_opb_policy(other, _v3_opb())['opb']
    assert b['migration']['source_policy_identity'] == other['opb']['approved_policy_identity']
    assert b['migration']['v2_migration']['exploration_removed'] == .2
    assert a['migration'] != b['migration'] and a['approved_policy_identity'] != b['approved_policy_identity']


@pytest.mark.parametrize('record', ['derived', 'other'])
def test_opb_change_refuses_a_caller_supplied_migration_even_when_it_matches(record):
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    derived = next_opb_policy(merged['l4Distribution'], _v3_opb())['opb']['migration']
    supplied = derived if record == 'derived' else {'source_policy_identity': 'b' * 64}
    with pytest.raises(ValueError, match='opb_change_unknown_or_derived_field'):
        next_opb_policy(merged['l4Distribution'], _v3_opb(migration=supplied))


@pytest.mark.parametrize('identity', [None, '', 7, 'b' * 64, 'stale'])
def test_opb_change_refuses_a_source_whose_identity_is_not_its_own(identity):
    """The source identity is recomputed from the v2 policy; a well-formed but wrong 64-hex
    value, or the identity of the policy before an edit, fails closed."""
    from copy import deepcopy
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    source = deepcopy(merged['l4Distribution'])
    assert source['opb']['approved_policy_identity'] == distribution_policy_identity(
        source, source['artifact']['l3_identity'])
    if identity == 'stale':
        source['constraints']['risk_aversion'] = source['constraints']['risk_aversion'] + 1.
    else:
        source['opb']['approved_policy_identity'] = identity
    with pytest.raises(ValueError, match='opb_change_source_identity'):
        next_opb_policy(source, _v3_opb())


@pytest.mark.parametrize('source', ['v1', 'live_scope', 'no_opb'])
def test_opb_change_source_must_be_a_v2_paper_relative_arms_policy(source):
    from copy import deepcopy
    from services.l4_policy_activation import next_opb_policy
    from test_strategy_nav_runtime_approval import V1_POLICY
    _, merged, _ = _v2_world()
    policy = deepcopy(merged['l4Distribution'])
    if source == 'v1': policy = deepcopy(V1_POLICY)
    elif source == 'live_scope': policy['scope'] = 'live'
    elif source == 'no_opb': del policy['opb']
    with pytest.raises(ValueError, match='opb_change_source_not_v2'):
        next_opb_policy(policy, _v3_opb())


@pytest.mark.parametrize('field, value, reason', [
    ('return_history_lookback_sessions', 10, 'l4_policy_v2_lookback_invalid'),
    ('risk_aversion', -1., 'l4_policy_v2_risk_aversion_invalid'),
    ('cost_objective', 'none', 'l4_policy_v2_cost_objective_invalid')])
def test_opb_change_revalidates_the_source_constraints(field, value, reason):
    """The OPB link keeps every constraint as it is, so it must not carry an invalid one forward."""
    from copy import deepcopy
    from services.l4_policy_activation import next_opb_policy
    _, merged, _ = _v2_world()
    from services.l4_distribution_runtime import distribution_policy_identity
    policy = deepcopy(merged['l4Distribution'])
    policy['constraints'][field] = value
    policy['opb']['approved_policy_identity'] = distribution_policy_identity(policy, policy['artifact']['l3_identity'])
    with pytest.raises(ValueError, match=reason):
        next_opb_policy(policy, _v3_opb())


def test_a_v3_source_link_may_only_set_the_d1b_reference_exposure():
    """D1b (12/08): a v3 -> v3 OPB link adds arm_reference_exposure_cap; nothing else moves."""
    from copy import deepcopy
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_policy_activation import next_opb_policy
    from services.l4_release_packet import prepare_policy_opb_packet
    raw, merged, risk = _v2_world()
    first = prepare_policy_opb_packet(raw_config=raw, merged_config=merged, risk_config=risk, opb=_v3_opb(),
                                      engineering_receipt={'r': 1}, source_reference='test')
    source = first['next_merged_config']['l4Distribution']
    d1b = prepare_policy_opb_packet(raw_config=first['next_config'], merged_config=first['next_merged_config'],
        risk_config=risk, opb=_v3_opb(arm_reference_exposure_cap=.45), engineering_receipt={'r': 2},
        source_reference='test')
    after = d1b['next_merged_config']['l4Distribution']
    assert {k: v for k, v in after.items() if k != 'opb'} == {k: v for k, v in source.items() if k != 'opb'}
    assert {k: v for k, v in after['opb'].items() if k not in ('arm_reference_exposure_cap', 'approved_policy_identity')} \
        == {k: v for k, v in source['opb'].items() if k != 'approved_policy_identity'}       # migration kept whole
    assert after['opb']['arm_reference_exposure_cap'] == .45
    assert after['opb']['approved_policy_identity'] == distribution_policy_identity(after, after['artifact']['l3_identity'])
    assert after['opb']['approved_policy_identity'] != source['opb']['approved_policy_identity']
    assert len(chain_states([first, d1b])) == 3 and d1b['write_order'] == ['trading:config']
    for opb in (_v3_opb(arm_reference_exposure_cap=.45, family_error_rate=.05),   # another knob
                _v3_opb()):                                                        # no change
        with pytest.raises(ValueError, match='opb_change_v3_source_changes_only_optional_fields'):
            next_opb_policy(source, opb)
    stale = deepcopy(source)
    stale['opb']['approved_policy_identity'] = 'b' * 64
    with pytest.raises(ValueError, match='opb_change_source_identity'):
        next_opb_policy(stale, _v3_opb(arm_reference_exposure_cap=.45))
    with pytest.raises(ValueError, match='arm_reference_exposure_cap_invalid'):
        next_opb_policy(source, _v3_opb(arm_reference_exposure_cap=0))


def _v3_d1b_source():
    """v3 + D1b (0.45) 4-arm source policy matching the live pre-Stage-2 roster."""
    from services.l4_release_packet import prepare_policy_opb_packet
    raw, merged, risk = _v2_world()
    four_arms = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
                 {'id': 'ridge', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    opb_4 = _v3_opb(arm_reference_exposure_cap=.45, arms=four_arms)
    packet = prepare_policy_opb_packet(raw_config=raw, merged_config=merged, risk_config=risk, opb=opb_4,
                                       engineering_receipt={'r': 'v3-4arm'}, source_reference='test')
    return packet['next_config'], packet['next_merged_config'], risk, opb_4


def test_a_v3_source_link_allows_arms_updates_and_preserves_migration_and_context_identity():
    """Card #579 Stage 2: v3 -> v3 OPB link may retire/add arms while keeping migration & context_identity."""
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_selection import context_identity
    from services.l4_policy_activation import next_opb_policy
    from services.l4_release_packet import prepare_policy_opb_packet
    raw4, merged4, risk, opb4 = _v3_d1b_source()
    source = merged4['l4Distribution']
    five_arms = [{'id': 'base'}, {'id': 'l2_0p04', 'l2_penalty': .04}, {'id': 'ridge', 'l2_penalty': .02},
                 {'id': 'risk_tilt', 'risk_aversion': 8.}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    packet5 = prepare_policy_opb_packet(raw_config=raw4, merged_config=merged4, risk_config=risk,
        opb={**opb4, 'arms': five_arms}, engineering_receipt={'r': 'stage2'}, source_reference='test-stage2')
    after = packet5['next_merged_config']['l4Distribution']
    assert {k: v for k, v in after.items() if k != 'opb'} == {k: v for k, v in source.items() if k != 'opb'}
    assert {k: v for k, v in after['opb'].items() if k not in ('arms', 'approved_policy_identity')} \
        == {k: v for k, v in source['opb'].items() if k not in ('arms', 'approved_policy_identity')}
    assert after['opb']['arms'] == five_arms
    assert after['opb']['migration'] == source['opb']['migration']
    assert after['opb']['approved_policy_identity'] == distribution_policy_identity(after, after['artifact']['l3_identity'])
    assert after['opb']['approved_policy_identity'] != source['opb']['approved_policy_identity']
    assert context_identity(after, after['artifact']['l3_identity']) == context_identity(
        source, source['artifact']['l3_identity'])
    assert len(chain_states([packet5])) == 2 and packet5['write_order'] == packet5['rollback_order'] == ['trading:config']

    # Pure arm removal (keeping >= 1 challenger) also succeeds and keeps context_identity and migration intact.
    three_arms = [{'id': 'base'}, {'id': 'ridge', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    trimmed = next_opb_policy(source, {**opb4, 'arms': three_arms})
    assert trimmed['opb']['arms'] == three_arms and trimmed['opb']['migration'] == source['opb']['migration']
    assert context_identity(trimmed, trimmed['artifact']['l3_identity']) == context_identity(
        source, source['artifact']['l3_identity'])

    # F1: combining arms and OPB_V3_OPTIONAL_KEYS (e.g. D1b cap) in one link is forbidden.
    for combined in ({**opb4, 'arms': five_arms, 'arm_reference_exposure_cap': .5},
                     {k: v for k, v in {**opb4, 'arms': five_arms}.items() if k != 'arm_reference_exposure_cap'}):
        with pytest.raises(ValueError, match='opb_change_v3_arms_and_optional_combined'):
            next_opb_policy(source, combined)


def test_a_v3_source_arms_link_enforces_context_identity_defense_in_depth(monkeypatch):
    """F1: even if a future change ever shifts context_identity during an arms link, runtime guard fails closed."""
    from services import l4_opb_selection
    from services.l4_policy_activation import next_opb_policy
    _, merged4, _, opb4 = _v3_d1b_source()
    source = merged4['l4Distribution']
    five_arms = [{'id': 'base'}, {'id': 'l2_0p04', 'l2_penalty': .04}, {'id': 'ridge', 'l2_penalty': .02},
                 {'id': 'risk_tilt', 'risk_aversion': 8.}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    real_ctx = l4_opb_selection.context_identity
    calls = {'n': 0}

    def drifting_ctx(policy, l3_id):
        calls['n'] += 1
        return ('f' * 64) if calls['n'] == 1 else real_ctx(policy, l3_id)

    monkeypatch.setattr(l4_opb_selection, 'context_identity', drifting_ctx)
    with pytest.raises(ValueError, match='opb_change_v3_arms_moved_context'):
        next_opb_policy(source, {**opb4, 'arms': five_arms})
    assert calls['n'] == 2


def test_a_v3_source_arms_link_requires_at_least_one_challenger():
    """F2: arms=[base] would disable OPB while `enabled` is locked; v3 -> v3 arms link requires >= 1 challenger."""
    from services.l4_policy_activation import next_opb_policy
    _, merged4, _, opb4 = _v3_d1b_source()
    with pytest.raises(ValueError, match='opb_change_v3_challenger_required'):
        next_opb_policy(merged4['l4Distribution'], {**opb4, 'arms': [{'id': 'base'}]})


def test_a_v3_source_arms_link_enforces_kept_knobs_and_rejects_noop():
    """F4 + F5: exhaustively lock every non-mutable v3 knob (byte-identical digest) and reject canonical no-ops."""
    from copy import deepcopy
    from services.l4_opb_selection import V3_CONFIG_KEYS
    from services.l4_policy_activation import OPB_V3_MUTABLE_KEYS, OPB_V3_OPTIONAL_KEYS, next_opb_policy
    _, merged4, _, opb4 = _v3_d1b_source()
    source = merged4['l4Distribution']
    five_arms = [{'id': 'base'}, {'id': 'l2_0p04', 'l2_penalty': .04}, {'id': 'ridge', 'l2_penalty': .02},
                 {'id': 'risk_tilt', 'risk_aversion': 8.}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    # F4: pin OPB_V3_MUTABLE_KEYS and auto-enumerate every locked v3 knob (including inert_counterfactual & warm_start).
    assert OPB_V3_MUTABLE_KEYS == frozenset({'arms', *OPB_V3_OPTIONAL_KEYS})
    locked_keys = V3_CONFIG_KEYS - {'arms', 'arm_reference_exposure_cap', 'approved_policy_identity', 'migration'}
    perturbations = {
        'schema_version': 'l4-opb-relative-arms-v2',
        'enabled': False,
        'reward_window_observations': 30,
        'reward_half_life_observations': 15.,
        'reward': 'other_reward_v1',
        'family_error_rate': .05,
        'critical_value_simulations': 2000,
        'inert_counterfactual': {'enabled': True, 'reference_exposure_cap': .5, 'reference_name_cap': .2},
        'cutover_warm_start': {'enabled': True, 'max_observations': 10},
        'hac_lag_sessions': 3,
        'min_exposure_ratio': .4,
        'market_proxy': '0056',
    }
    assert set(perturbations) == locked_keys
    for key in sorted(locked_keys):
        expected_err = 'opb_change_target_not_v3' if key == 'schema_version' else 'opb_change_v3_source_changes_only_optional_fields'
        with pytest.raises(ValueError, match=expected_err):
            next_opb_policy(source, {**opb4, 'arms': five_arms, key: perturbations[key]})
    # F5: kept knobs compare canonical digest, so float -> int drift (20.0 -> 20) is rejected.
    assert type(source['opb']['reward_half_life_observations']) is float
    with pytest.raises(ValueError, match='opb_change_v3_source_changes_only_optional_fields'):
        next_opb_policy(source, {**opb4, 'arms': five_arms, 'reward_half_life_observations': 20})
    # F5: no-op (identical, int/float equal, or reorder-only) must fail.
    same_int = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
                {'id': 'ridge', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8}]
    reordered = [{'id': 'base'}, {'id': 'ridge', 'l2_penalty': .02},
                 {'id': 'alpha_tilt', 'risk_aversion': .5}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    for noop in (deepcopy(opb4), {**opb4, 'arms': same_int}, {**opb4, 'arms': reordered}):
        with pytest.raises(ValueError, match='opb_change_v3_source_changes_only_optional_fields'):
            next_opb_policy(source, noop)
    # Combining an optional-key update with arms reordering is also rejected (F1).
    with pytest.raises(ValueError, match='opb_change_v3_arms_and_optional_combined'):
        next_opb_policy(source, {**opb4, 'arms': reordered, 'arm_reference_exposure_cap': .5})
    # Stale source identity fails closed.
    stale = deepcopy(source)
    stale['opb']['approved_policy_identity'] = 'b' * 64
    with pytest.raises(ValueError, match='opb_change_source_identity'):
        next_opb_policy(stale, {**opb4, 'arms': five_arms})


def test_a_v3_source_arms_link_forbids_redefining_or_renaming_an_existing_arm():
    from services.l4_policy_activation import next_opb_policy
    _, merged4, _, opb4 = _v3_d1b_source()
    source = merged4['l4Distribution']
    redefinitions = [
        ('ridge', [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
                   {'id': 'ridge', 'l2_penalty': .04}, {'id': 'risk_tilt', 'risk_aversion': 8.}]),
        ('alpha_tilt', [{'id': 'base'}, {'id': 'alpha_tilt', 'l2_penalty': .04},
                        {'id': 'ridge', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8.}]),
        ('risk_tilt', [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
                       {'id': 'ridge', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8., 'l2_penalty': .01}]),
    ]
    for arm_id, arms in redefinitions:
        with pytest.raises(ValueError, match='opb_change_v3_arm_redefined:' + arm_id):
            next_opb_policy(source, {**opb4, 'arms': arms})
    # F5: renaming a surviving definition_digest to a new id breaks monitoring continuity and must fail.
    renamed = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
               {'id': 'ridge_renamed', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    with pytest.raises(ValueError, match='opb_change_v3_arm_renamed:ridge->ridge_renamed'):
        next_opb_policy(source, {**opb4, 'arms': renamed})
    # Introducing a new id with a genuinely new override succeeds.
    replaced = next_opb_policy(source, {**opb4, 'arms': [{'id': 'base'}, {'id': 'l2_0p04', 'l2_penalty': .04},
                                                         {'id': 'ridge', 'l2_penalty': .02},
                                                         {'id': 'risk_tilt', 'risk_aversion': 8.}]})
    assert [a['id'] for a in replaced['opb']['arms']] == ['base', 'l2_0p04', 'ridge', 'risk_tilt']


@pytest.mark.parametrize('bad_arms,reason', [
    ([{'id': 'ridge', 'l2_penalty': .02}, {'id': 'base'}], 'l4_distribution_opb_base_arm_required'),
    ([{'id': 'base', 'l2_penalty': .01}, {'id': 'ridge', 'l2_penalty': .02}], 'l4_distribution_opb_base_arm_required'),
    ([{'id': 'l2_0p04', 'l2_penalty': .04}], 'l4_distribution_opb_base_arm_required'),
    ([{'id': 'base'}, {'id': 'l2_0p04', 'l2_penalty': .04}, {'id': 'l2_0p04', 'l2_penalty': .05}],
     'l4_distribution_opb_duplicate_arm'),
    ([{'id': 'base'}, {'id': 'ridge', 'l2_penalty': .02}, {'id': 'ridge_dup', 'l2_penalty': .02}],
     'l4_distribution_opb_duplicate_arm_definition'),
    ([{'id': 'base'}, {'id': 'half', 'exposure_fraction': .5}], 'l4_distribution_opb_forbidden_override'),
    ('not-a-list', 'opb_change_arms_invalid'),
    ([{'id': 'base'}, 'not-a-dict'], 'opb_change_arms_invalid')])
def test_a_v3_source_arms_link_validates_base_arm_and_arm_schema(bad_arms, reason):
    from services.l4_policy_activation import next_opb_policy
    _, merged4, _, opb4 = _v3_d1b_source()
    with pytest.raises(ValueError, match=reason):
        next_opb_policy(merged4['l4Distribution'], {**opb4, 'arms': bad_arms})


def test_validate_activation_chain_accepts_v3_to_v3_five_arm_roster_transition():
    from copy import deepcopy
    from services.l4_policy_activation import opb_change_document, validate_activation_chain
    _, merged4, risk, opb4 = _v3_d1b_source()
    five_arms = [{'id': 'base'}, {'id': 'l2_0p04', 'l2_penalty': .04}, {'id': 'ridge', 'l2_penalty': .02},
                 {'id': 'risk_tilt', 'risk_aversion': 8.}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    activation, next_merged = opb_change_document(merged4, opb={**opb4, 'arms': five_arms},
        engineering_receipt_checksum='e' * 64, source_reference='card-579-stage2')
    live_vars = {'LIVE_EXECUTION_CLIENT_ENABLED': '0', 'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}
    before = {'trading_config': deepcopy(merged4), 'risk_config': deepcopy(risk),
              'native_execution_policy': {'variables': dict(live_vars)}}
    after = {'trading_config': deepcopy(next_merged), 'risk_config': deepcopy(risk),
             'native_execution_policy': {'variables': dict(live_vars)}}
    validate_activation_chain(before, after, [activation])
    assert after['trading_config'] == before['trading_config']
    assert after['risk_config'] == before['risk_config']

    # Tampered target config fails closed.
    tampered = {'trading_config': deepcopy(next_merged), 'risk_config': deepcopy(risk),
                'native_execution_policy': {'variables': dict(live_vars)}}
    tampered['trading_config']['l4Distribution']['opb']['arms'][-1]['risk_aversion'] = 4.0
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, tampered, [activation])

    # Activation document carrying a redefined arm id fails closed.
    bad_activation = deepcopy(activation)
    bad_activation['opb']['arms'] = [{'id': 'base'}, {'id': 'ridge', 'l2_penalty': .04}]
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, {'trading_config': deepcopy(next_merged), 'risk_config': deepcopy(risk),
            'native_execution_policy': {'variables': dict(live_vars)}}, [bad_activation])

    # F3: 2-step chain delete + re-add of `ridge` with a different definition fails closed.
    drop_ridge = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    readd_ridge = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
                   {'id': 'ridge', 'l2_penalty': .04}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    act1, mid_merged = opb_change_document(merged4, opb={**opb4, 'arms': drop_ridge},
        engineering_receipt_checksum='1' * 64, source_reference='f3-step1')
    act2, end_merged = opb_change_document(mid_merged, opb={**opb4, 'arms': readd_ridge},
        engineering_receipt_checksum='2' * 64, source_reference='f3-step2')
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, {'trading_config': deepcopy(end_merged), 'risk_config': deepcopy(risk),
            'native_execution_policy': {'variables': dict(live_vars)}}, [act1, act2])

    # F3 + F5: 2-step chain delete + re-add of the same definition under a different arm id also fails closed.
    readd_renamed = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5},
                     {'id': 'ridge_alias', 'l2_penalty': .02}, {'id': 'risk_tilt', 'risk_aversion': 8.}]
    act2_rename, end_rename = opb_change_document(mid_merged, opb={**opb4, 'arms': readd_renamed},
        engineering_receipt_checksum='3' * 64, source_reference='f3-rename')
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, {'trading_config': deepcopy(end_rename), 'risk_config': deepcopy(risk),
            'native_execution_policy': {'variables': dict(live_vars)}}, [act1, act2_rename])

    # Two distinct sequential links (D1b optional cap change -> arms change) still compose cleanly.
    act_cap, cap_merged = opb_change_document(merged4, opb={**opb4, 'arm_reference_exposure_cap': .5},
        engineering_receipt_checksum='4' * 64, source_reference='sep-cap')
    act_arms, both_merged = opb_change_document(cap_merged, opb={**opb4, 'arm_reference_exposure_cap': .5, 'arms': five_arms},
        engineering_receipt_checksum='5' * 64, source_reference='sep-arms')
    after_sep = {'trading_config': deepcopy(both_merged), 'risk_config': deepcopy(risk),
                 'native_execution_policy': {'variables': dict(live_vars)}}
    validate_activation_chain(before, after_sep, [act_cap, act_arms])
    assert after_sep['trading_config'] == before['trading_config']


def test_opb_packet_writes_only_trading_config_and_links_into_the_chain():
    from services.l4_release_packet import prepare_policy_change_packet, prepare_policy_opb_packet
    raw, merged, risk = _v2_world()
    packet = prepare_policy_opb_packet(raw_config=raw, merged_config=merged, risk_config=risk, opb=_v3_opb(),
                                       engineering_receipt={'r': 1}, source_reference='test')
    assert packet['schema_version'] == 'l4-policy-opb-packet-v1'
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['rollback_config'] == raw and packet['rollback_risk_config'] == packet['next_risk_config'] == risk
    assert packet['next_config'] == {**raw, 'l4Distribution': packet['next_merged_config']['l4Distribution']}
    assert packet['approved_policy_identity'] == packet['next_merged_config']['l4Distribution']['opb'][
        'approved_policy_identity'] == packet['activation']['next_policy_identity']
    states = chain_states([packet])
    assert states[0] == {T: raw, R: risk} and states[1] == {T: packet['next_config'], R: risk}
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])
    assert step_writes([packet], {T: packet['next_config'], R: risk}, 0) == (1, [(T, packet['next_config'], raw)])
    with pytest.raises(ValueError, match='drift'):
        step_writes([packet], {T: packet['next_config'], R: {'other': 1}}, 0)
    # A constraints change may follow the v3 link; a second OPB schema change may not (source is v3).
    nxt = prepare_policy_change_packet(packet, changes={'risk_aversion': 3.}, engineering_receipt={'r': 2},
                                       source_reference='test')
    assert len(chain_states([packet, nxt])) == 3
    assert nxt['next_merged_config']['l4Distribution']['opb']['schema_version'] == 'l4-opb-selection-arms-v3'
    assert nxt['write_order'] == nxt['rollback_order'] == ['trading:config']
    with pytest.raises(ValueError, match='opb_change_v3_source_changes_only_optional_fields'):
        prepare_policy_opb_packet(raw_config=packet['next_config'], merged_config=packet['next_merged_config'],
            risk_config=risk, opb=_v3_opb(), engineering_receipt={'r': 3}, source_reference='test')
    with pytest.raises(ValueError, match='l4_policy_opb_raw_policy_not_merged_policy'):
        prepare_policy_opb_packet(raw_config={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}},
            merged_config=merged, risk_config=risk, opb=_v3_opb(), engineering_receipt={'r': 1}, source_reference='t')


def test_opb_change_declares_no_risk_field():
    from services.l4_policy_activation import declared_risk_fields, opb_change_document
    _, merged, _ = _v2_world()
    activation, _ = opb_change_document(merged, opb=_v3_opb(), engineering_receipt_checksum='e' * 64,
                                        source_reference='x')
    assert declared_risk_fields(activation) == {}


def test_release_policy_keys_accept_the_opb_schema_change():
    from services.l4_policy_activation import OPB_CHANGE_SCHEMA
    chain = [{'schema_version': OPB_CHANGE_SCHEMA}]
    manifest, behavior = with_policy_activations({}, {'runtime_admission': 'S'}, chain=chain, keys=['P1'])
    assert manifest['policy_activations'] == chain and behavior['policy_runtime_admissions'] == ['P1']


def _opb_activate_world(tmp_path, monkeypatch, *, at):
    """_ActivateWorld with S = the v2 world and P1 = its v3 OPB link (trading:config only)."""
    import json
    from services import active8_nav_adoption, active8_paper_admission
    from services.l4_policy_activation import chain_states
    from services.l4_release_packet import prepare_policy_opb_packet
    from services.paired_nav_journal import digest
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    raw, merged, risk = _v2_world()
    packet = prepare_policy_opb_packet(raw_config=raw, merged_config=merged, risk_config=risk, opb=_v3_opb(),
                                       engineering_receipt={'r': 1}, source_reference='test')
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
    # S and P1 share risk_config: the live grant is the one whose policy KV holds.
    live = lambda: (p1 if world.kv['trading:config'] == packet['next_config'] else source)
    monkeypatch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: live()['configuration'])
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', lambda adm: live())
    return world, packet


def test_activate_dry_run_to_the_opb_link_plans_one_trading_config_write(tmp_path, monkeypatch):
    from services.paired_nav_journal import digest
    world, packet = _opb_activate_world(tmp_path, monkeypatch, at=0)
    before = dict(world.kv)
    world.activate('1', execute=False)
    plan = world.receipt('activation-source-P1-dry-run.json')
    assert plan['mode'] == 'dry_run' and (plan['from'], plan['to']) == ('source', 'P1')
    assert plan['writes'] == [{'key': 'trading:config', 'from_checksum': digest(packet['rollback_config']),
                               'to_checksum': digest(packet['next_config'])}]
    assert plan['grant_checksum'] == 'p' * 64 and world.kv == before


@pytest.mark.parametrize('at,to,receipt', [(0, '1', 'activation-source-P1-receipt.json'),
                                           (1, 'source', 'activation-P1-source-receipt.json')])
def test_activate_moves_the_opb_link_and_the_worker_risk_view_must_not_move(tmp_path, monkeypatch, at, to, receipt):
    world, packet = _opb_activate_world(tmp_path, monkeypatch, at=at)
    world.activate(to)
    assert world.receipt(receipt)['status'] == 'config_written_readback_verified'
    assert world.kv['trading:config'] == (packet['next_config'] if to == '1' else packet['rollback_config'])
    assert world.kv['trading:risk_config'] == packet['rollback_risk_config']
    assert world.expectations == [(at, 1 - at)]


def test_activate_refuses_an_opb_step_that_moved_the_worker_risk_view(tmp_path, monkeypatch):
    world, _ = _opb_activate_world(tmp_path, monkeypatch, at=0)
    moved = {'http_status': 200, 'body': {'source': 'kv', 'effective': {**world.view(), 'portfolio': {'x': 1}}}}
    world.script = ['live'] + [moved] * 40
    with pytest.raises(RuntimeError, match='worker_effective_risk_config_changed'):
        world.activate('1')


def _allocation_world():
    """The v2 world with the pre-v2 allocation copies still in alphaFramework.allocation (prod at 11/30)."""
    raw, merged, risk = _v2_world()
    allocation = {'alphaStrength': 1, 'riskAversion': 2, 'turnoverPenalty': 0, 'l2Penalty': 0,
                  'controller': 'OnlinePortfolioBandit', 'opbArmPrior': {'kept': True}, 'slateSize': 10}
    for config in (raw, merged):
        config['alphaFramework'] = {'allocation': dict(allocation), 'riskOverlay': {'kept': True}}
    return raw, merged, risk


def test_allocation_removal_drops_only_the_v2_owned_copies_and_links_into_the_chain():
    from services.l4_policy_activation import ALLOCATION_REMOVAL_SCHEMA, declared_risk_fields, expected_configuration
    from services.l4_release_packet import prepare_policy_allocation_packet, prepare_policy_change_packet
    raw, merged, risk = _allocation_world()
    packet = prepare_policy_allocation_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                                              engineering_receipt={'r': 1}, source_reference='test')
    activation = packet['activation']
    assert packet['schema_version'] == 'l4-policy-allocation-packet-v1'
    assert activation['schema_version'] == ALLOCATION_REMOVAL_SCHEMA and declared_risk_fields(activation) == {}
    assert activation['removed_allocation_keys'] == ['alphaStrength', 'l2Penalty', 'riskAversion', 'turnoverPenalty']
    # Runtime-owned allocation fields (E-7), other allocation fields and the policy stay as they are.
    kept = {'controller': 'OnlinePortfolioBandit', 'opbArmPrior': {'kept': True}, 'slateSize': 10}
    for config in (packet['next_config'], packet['next_merged_config']):
        assert config['alphaFramework'] == {'allocation': kept, 'riskOverlay': {'kept': True}}
        assert config['l4Distribution'] == raw['l4Distribution']
    assert activation['next_policy_checksum'] == activation['previous_policy_checksum']
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['rollback_config'] == raw and packet['next_risk_config'] == packet['rollback_risk_config'] == risk
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])
    # The runtime approval recomputes exactly this merged view, and nothing else.
    state = {'trading_config': merged, 'risk_config': risk}
    assert expected_configuration(state, activation) == (packet['next_merged_config'], risk)
    with pytest.raises(ValueError, match='allocation_removal'):
        expected_configuration(state, {**activation, 'removed_allocation_keys': ['riskAversion']})
    # A constraints change may follow; a second removal has nothing left to remove.
    nxt = prepare_policy_change_packet(packet, changes={'risk_aversion': 3.}, engineering_receipt={'r': 2},
                                       source_reference='test')
    assert len(chain_states([packet, nxt])) == 3
    with pytest.raises(ValueError, match='allocation_removal_nothing_to_remove'):
        prepare_policy_allocation_packet(raw_config=packet['next_config'], merged_config=packet['next_merged_config'],
            risk_config=risk, engineering_receipt={'r': 3}, source_reference='test')


def test_allocation_removal_requires_a_v2_policy_that_owns_every_knob():
    from copy import deepcopy
    from services.l4_release_packet import prepare_policy_allocation_packet
    raw, merged, risk = _allocation_world()
    for key in ('alpha_strength', 'risk_aversion', 'turnover_penalty', 'l2_penalty'):
        missing = deepcopy(merged)
        del missing['l4Distribution']['constraints'][key]
        with pytest.raises(ValueError):
            prepare_policy_allocation_packet(raw_config={**raw, 'l4Distribution': missing['l4Distribution']},
                merged_config=missing, risk_config=risk, engineering_receipt={'r': 1}, source_reference='t')
    v1 = deepcopy(merged)
    v1['l4Distribution'].pop('policy_schema')
    with pytest.raises(ValueError, match='allocation_removal_source_not_v2'):
        prepare_policy_allocation_packet(raw_config={**raw, 'l4Distribution': v1['l4Distribution']},
            merged_config=v1, risk_config=risk, engineering_receipt={'r': 1}, source_reference='t')
    with pytest.raises(ValueError, match='l4_policy_allocation_raw_policy_not_merged_policy'):
        prepare_policy_allocation_packet(raw_config={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}},
            merged_config=merged, risk_config=risk, engineering_receipt={'r': 1}, source_reference='t')


def test_allocation_removal_drops_every_raw_alias_the_worker_merge_reads():
    # The Worker merge reads camel ?? snake: raw KV holding snake_case copies loses them too.
    from services.l4_release_packet import prepare_policy_allocation_packet
    raw, merged, risk = _allocation_world()
    allocation = raw['alphaFramework']['allocation']
    for camel, snake in (('alphaStrength', 'alpha_strength'), ('riskAversion', 'risk_aversion')):
        allocation[snake] = allocation.pop(camel)
    allocation['l2_penalty'] = 0
    packet = prepare_policy_allocation_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                                              engineering_receipt={'r': 1}, source_reference='t')
    assert packet['next_config']['alphaFramework']['allocation'] == {
        'controller': 'OnlinePortfolioBandit', 'opbArmPrior': {'kept': True}, 'slateSize': 10}
    for key in ('alphaStrength', 'riskAversion', 'turnoverPenalty', 'l2Penalty',
                'alpha_strength', 'risk_aversion', 'turnover_penalty', 'l2_penalty'):
        allocation.pop(key, None)
    with pytest.raises(ValueError, match='l4_policy_allocation_raw_nothing_to_remove'):
        prepare_policy_allocation_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                                         engineering_receipt={'r': 1}, source_reference='t')


def _circuit_scales_world():
    import json
    raw, merged, risk = _v2_world()
    cutover = json.loads((Path(__file__).resolve().parents[2] / 'tools/archive/r33_cutover_config_changes_20261207.json').read_text(encoding='utf-8'))
    loss_guard = cutover['set']['trading:config.circuit.lossGuard']
    scales = {'highVol': 0.5, 'severeHighVol': 0.5, 'momentumZone': {'RED': 0.3, 'YELLOW': 0.7}, 'lossStreak': loss_guard['scale']}
    for config in (raw, merged):
        config['circuit'] = {'lossGuard': dict(loss_guard), 'positionScales': dict(scales)}
    return raw, merged, risk


def test_circuit_scales_link_drops_only_loss_streak_and_validates_in_chain():
    from copy import deepcopy
    from services.l4_policy_activation import (CIRCUIT_SCALES_SCHEMA, declared_risk_fields,
                                               expected_configuration, validate_activation_chain)
    from services.l4_release_packet import prepare_policy_circuit_scales_packet, prepare_policy_change_packet
    raw, merged, risk = _circuit_scales_world()
    packet = prepare_policy_circuit_scales_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                                                  engineering_receipt={'r': 1}, source_reference='test')
    activation = packet['activation']
    assert packet['schema_version'] == 'l4-policy-circuit-scales-packet-v1'
    assert activation['schema_version'] == CIRCUIT_SCALES_SCHEMA and declared_risk_fields(activation) == {}
    assert activation['removed_circuit_paths'] == ['positionScales.lossStreak']
    assert activation['next_policy_checksum'] == activation['previous_policy_checksum']
    expected_scales = {'highVol': 0.5, 'severeHighVol': 0.5, 'momentumZone': {'RED': 0.3, 'YELLOW': 0.7}}
    for config in (packet['next_config'], packet['next_merged_config']):
        assert config['circuit']['positionScales'] == expected_scales
        assert config['circuit']['lossGuard'] == raw['circuit']['lossGuard']
        assert config['l4Distribution'] == raw['l4Distribution']
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['rollback_config'] == raw and packet['next_risk_config'] == packet['rollback_risk_config'] == risk
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(T, raw, packet['next_config'])])

    # Runtime approval recomputes exactly this merged view, and rejects extra drops or mutated fields.
    state = {'trading_config': merged, 'risk_config': risk}
    assert expected_configuration(state, activation) == (packet['next_merged_config'], risk)
    with pytest.raises(ValueError, match='circuit_scales_change'):
        expected_configuration(state, {**activation, 'next_circuit_checksum': 'f' * 64})
    before = {'trading_config': deepcopy(merged), 'risk_config': deepcopy(risk),
              'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': '0',
                                                        'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}
    after = {**deepcopy(before), 'trading_config': deepcopy(packet['next_merged_config'])}
    validate_activation_chain(before, after, [activation])
    assert after['trading_config'] == before['trading_config']

    extra_drop = {**deepcopy(before), 'trading_config': deepcopy(packet['next_merged_config'])}
    del extra_drop['trading_config']['circuit']['positionScales']['highVol']
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, extra_drop, [activation])

    mutated_zone = {**deepcopy(before), 'trading_config': deepcopy(packet['next_merged_config'])}
    mutated_zone['trading_config']['circuit']['positionScales']['momentumZone']['RED'] = 0.2
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, mutated_zone, [activation])

    # A constraints change may follow; a second removal has nothing left to remove.
    nxt = prepare_policy_change_packet(packet, changes={'risk_aversion': 3.}, engineering_receipt={'r': 2},
                                       source_reference='test')
    assert len(chain_states([packet, nxt])) == 3
    with pytest.raises(ValueError, match='circuit_scales_nothing_to_remove'):
        prepare_policy_circuit_scales_packet(raw_config=packet['next_config'],
            merged_config=packet['next_merged_config'], risk_config=risk,
            engineering_receipt={'r': 3}, source_reference='test')


def test_circuit_scales_link_rejects_mismatched_or_missing_owners():
    from copy import deepcopy
    from services.l4_release_packet import prepare_policy_circuit_scales_packet
    raw, merged, risk = _circuit_scales_world()

    # (b) lossStreak != lossGuard.scale -> loss_streak_owner_disagrees
    mismatched_raw, mismatched_merged = deepcopy(raw), deepcopy(merged)
    mismatched_raw['circuit']['positionScales']['lossStreak'] = 0.4
    mismatched_merged['circuit']['positionScales']['lossStreak'] = 0.4
    with pytest.raises(ValueError, match='loss_streak_owner_disagrees'):
        prepare_policy_circuit_scales_packet(raw_config=mismatched_raw, merged_config=mismatched_merged,
            risk_config=risk, engineering_receipt={'r': 1}, source_reference='test')

    # (c) missing lossStreak -> circuit_scales_nothing_to_remove
    absent_raw, absent_merged = deepcopy(raw), deepcopy(merged)
    del absent_raw['circuit']['positionScales']['lossStreak']
    del absent_merged['circuit']['positionScales']['lossStreak']
    with pytest.raises(ValueError, match='circuit_scales_nothing_to_remove'):
        prepare_policy_circuit_scales_packet(raw_config=absent_raw, merged_config=absent_merged,
            risk_config=risk, engineering_receipt={'r': 1}, source_reference='test')

    # (d) missing lossGuard -> fail
    no_guard_raw, no_guard_merged = deepcopy(raw), deepcopy(merged)
    del no_guard_raw['circuit']['lossGuard']
    del no_guard_merged['circuit']['lossGuard']
    with pytest.raises(ValueError, match='circuit_scales_loss_guard_missing'):
        prepare_policy_circuit_scales_packet(raw_config=no_guard_raw, merged_config=no_guard_merged,
            risk_config=risk, engineering_receipt={'r': 1}, source_reference='test')

    # Raw policy must match merged policy, and raw must carry lossStreak.
    with pytest.raises(ValueError, match='l4_policy_circuit_scales_raw_policy_not_merged_policy'):
        prepare_policy_circuit_scales_packet(raw_config={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}},
            merged_config=merged, risk_config=risk, engineering_receipt={'r': 1}, source_reference='test')
    raw_without = deepcopy(raw)
    del raw_without['circuit']['positionScales']['lossStreak']
    with pytest.raises(ValueError, match='l4_policy_circuit_scales_raw_nothing_to_remove'):
        prepare_policy_circuit_scales_packet(raw_config=raw_without, merged_config=merged,
            risk_config=risk, engineering_receipt={'r': 1}, source_reference='test')


def _risk_value_world():
    raw, merged, _ = _v2_world()
    risk = {
        'system': {'killSwitch': False, 'clockSkewTolerance': 30},
        'portfolio': {
            'greenTargetExposure': 0.95,
            'yellowTargetExposure': 0.68,
            'orangeTargetExposure': 0.45,
            'redTargetExposure': 0.20,
            'blackTargetExposure': 0.0,
        },
        'position': {
            'maxPerSector': 2,
            'maxSingleNamePct': 0.25,
            'correlationThreshold': 0.7,
            'correlationWindow': 60,
        },
        'order': {'maxOrderPct': 0.05},
    }
    return raw, merged, risk


def test_risk_value_change_link_updates_orange_exposure_validates_chain_and_rolls_back():
    from copy import deepcopy
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'tools'))
    import activate_l4_policy
    from services.l4_policy_activation import (
        RISK_SCHEMA,
        RISK_VALUE_SCHEMA,
        declared_risk_fields,
        expected_configuration,
        policy_grants,
        validate_activation_chain,
    )
    from services.l4_release_packet import (
        prepare_policy_risk_packet,
        prepare_policy_risk_value_packet,
    )
    from services.paired_nav_journal import digest

    raw, merged, risk = _risk_value_world()
    changes = {'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}}
    packet = prepare_policy_risk_value_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        risk_changes=changes,
        engineering_receipt={'card': 669},
        source_reference='wei-1214-aq-229',
    )
    activation = packet['activation']
    assert packet['schema_version'] == 'l4-policy-risk-value-packet-v1'
    assert activation['schema_version'] == RISK_VALUE_SCHEMA
    assert activation['risk_config_changed_fields'] == changes
    assert activation['previous_policy_checksum'] == activation['next_policy_checksum']
    assert activation['previous_risk_config_checksum'] == digest(risk)
    assert activation['next_risk_config_checksum'] == digest(packet['next_risk_config'])
    assert packet['next_config'] == raw and packet['next_merged_config'] == merged
    assert packet['rollback_config'] == raw and packet['rollback_risk_config'] == risk
    assert packet['next_risk_config']['portfolio']['orangeTargetExposure'] == 0.68
    assert packet['rollback_risk_config']['portfolio']['orangeTargetExposure'] == 0.45
    assert packet['write_order'] == packet['rollback_order'] == ['trading:risk_config']

    # declared_risk_fields & Worker effective risk view expectation (forward & rollback)
    assert declared_risk_fields(activation) == {'portfolio.orangeTargetExposure': 0.68}
    fwd_declared, fwd_free, fwd_dir = activate_l4_policy.risk_view_expectation([packet], 0, 1)
    assert (fwd_declared, fwd_free, fwd_dir) == ({'portfolio.orangeTargetExposure': 0.68}, (), True)
    assert activate_l4_policy.effective_risk_change_allowed(
        risk, packet['next_risk_config'], fwd_declared, forward=True, free=fwd_free,
    )
    wrong_view = deepcopy(packet['next_risk_config'])
    wrong_view['portfolio']['orangeTargetExposure'] = 0.50
    assert not activate_l4_policy.effective_risk_change_allowed(
        risk, wrong_view, fwd_declared, forward=True, free=fwd_free,
    )

    # expected_configuration recomputes identically and rejects tampered checksums
    state = {'trading_config': merged, 'risk_config': risk}
    assert expected_configuration(state, activation) == (merged, packet['next_risk_config'])
    with pytest.raises(ValueError, match='risk_value_change'):
        expected_configuration(state, {**activation, 'next_risk_config_checksum': 'f' * 64})
    with pytest.raises(ValueError, match='risk_value_change'):
        expected_configuration(state, {**activation, 'previous_risk_config_checksum': '0' * 64})

    # Rollback via chain_states / step_writes restores exact original 0.45 risk_config
    assert step_writes([packet], {T: raw, R: risk}, 1) == (0, [(R, risk, packet['next_risk_config'])])
    assert step_writes([packet], {T: raw, R: packet['next_risk_config']}, 0) == (
        1, [(R, packet['next_risk_config'], risk)],
    )
    assert step_writes([packet], {T: raw, R: packet['next_risk_config']}, 0)[1][0][2]['portfolio']['orangeTargetExposure'] == 0.45
    bwd_declared, bwd_free, bwd_dir = activate_l4_policy.risk_view_expectation([packet], 1, 0)
    assert bwd_dir is False
    assert activate_l4_policy.effective_risk_change_allowed(
        packet['next_risk_config'], risk, bwd_declared, forward=False, free=bwd_free,
    )

    # Chain continuation: P1 risk-change (add field) -> P2 risk-value-change (0.45 -> 0.68)
    p1 = prepare_policy_risk_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        risk_fields={'position.minCorrelationOverlap': 20},
        engineering_receipt={'card': 669, 'step': 1},
        source_reference='p1-add',
    )
    p2 = prepare_policy_risk_value_packet(
        raw_config=p1['next_config'],
        merged_config=p1['next_merged_config'],
        risk_config=p1['next_risk_config'],
        risk_changes=changes,
        engineering_receipt={'card': 669, 'step': 2},
        source_reference='p2-val',
    )
    assert p1['activation']['schema_version'] == RISK_SCHEMA
    assert p2['activation']['schema_version'] == RISK_VALUE_SCHEMA
    states = chain_states([p1, p2])
    assert len(states) == 3
    assert states[0][R]['portfolio']['orangeTargetExposure'] == 0.45
    assert 'minCorrelationOverlap' not in states[0][R]['position']
    assert states[1][R]['position']['minCorrelationOverlap'] == 20
    assert states[1][R]['portfolio']['orangeTargetExposure'] == 0.45
    assert states[2][R]['position']['minCorrelationOverlap'] == 20
    assert states[2][R]['portfolio']['orangeTargetExposure'] == 0.68

    # Full validate_activation_chain over P1 -> P2 and tampered rejection
    live_vars = {'LIVE_EXECUTION_CLIENT_ENABLED': '0', 'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}
    before = {'trading_config': deepcopy(merged), 'risk_config': deepcopy(risk),
              'native_execution_policy': {'variables': dict(live_vars)}}
    after = {**deepcopy(before), 'risk_config': deepcopy(p2['next_risk_config'])}
    validate_activation_chain(before, after, [p1['activation'], p2['activation']])
    assert after['risk_config'] == before['risk_config']

    tampered = {**deepcopy(before), 'risk_config': deepcopy(p2['next_risk_config'])}
    tampered['risk_config']['portfolio']['redTargetExposure'] = 0.25
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, tampered, [p1['activation'], p2['activation']])

    # Multi-field simultaneous change (yellow 0.68 -> 0.75, orange 0.45 -> 0.70) remains monotonic
    multi = prepare_policy_risk_value_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        risk_changes={
            'portfolio.yellowTargetExposure': {'from': 0.68, 'to': 0.75},
            'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.70},
        },
        engineering_receipt={'card': 669, 'multi': True},
        source_reference='multi-light',
    )
    assert multi['next_risk_config']['portfolio']['yellowTargetExposure'] == 0.75
    assert multi['next_risk_config']['portfolio']['orangeTargetExposure'] == 0.70

    # policy_grants binds P1 and P2 cleanly
    source_grant = {
        'configuration': {'trading_config': deepcopy(merged), 'risk_config': deepcopy(risk)},
        'approval_checksum': '0' * 64,
    }
    grants = policy_grants(source_grant, [p1, p2])
    assert len(grants) == 2
    assert grants[1]['configuration']['risk_config']['portfolio']['orangeTargetExposure'] == 0.68


def test_risk_value_change_rejects_all_invalid_inputs():
    from copy import deepcopy
    from services.l4_policy_activation import risk_value_change_document
    from services.l4_release_packet import prepare_policy_risk_value_packet

    raw, merged, risk = _risk_value_world()
    call = lambda changes, *, t=merged, r=risk: risk_value_change_document(
        t, r, risk_changes=changes, engineering_receipt_checksum='e' * 64, source_reference='test',
    )

    # 1. from mismatch -> risk_value_from_mismatch
    with pytest.raises(ValueError, match='risk_value_from_mismatch'):
        call({'portfolio.orangeTargetExposure': {'from': 0.40, 'to': 0.68}})

    # 2. missing field -> risk_value_field_missing
    missing_orange = deepcopy(risk)
    del missing_orange['portfolio']['orangeTargetExposure']
    with pytest.raises(ValueError, match='risk_value_field_missing'):
        call({'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}}, r=missing_orange)

    # 3. non-whitelisted fields -> risk_value_field_not_allowed
    for bad_field in ('position.maxSingleNamePct', 'portfolio.drawdownHalt', 'system.killSwitch', 'order.maxOrderPct'):
        with pytest.raises(ValueError, match='risk_value_field_not_allowed'):
            call({bad_field: {'from': 0.25, 'to': 0.30}})

    # 4. out of [0, 1], NaN, Inf, -Inf, bool -> fail closed
    for bad_to in (-0.01, 1.01, float('nan'), float('inf'), float('-inf'), True, False, '0.68'):
        with pytest.raises(ValueError, match='risk_value_range'):
            call({'portfolio.orangeTargetExposure': {'from': 0.45, 'to': bad_to}})
    for bad_from in (float('nan'), float('inf'), True, False, '0.45'):
        with pytest.raises(ValueError, match='risk_value_from_invalid'):
            call({'portfolio.orangeTargetExposure': {'from': bad_from, 'to': 0.68}})

    # 5. monotonicity violations (orange 0.70 > yellow 0.68, red 0.50 > orange 0.45, etc.)
    for bad_changes in (
        {'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.70}},
        {'portfolio.redTargetExposure': {'from': 0.20, 'to': 0.50}},
        {'portfolio.yellowTargetExposure': {'from': 0.68, 'to': 0.96}},
        {'portfolio.blackTargetExposure': {'from': 0.0, 'to': 0.25}},
        {'portfolio.greenTargetExposure': {'from': 0.95, 'to': 0.60}},
    ):
        with pytest.raises(ValueError, match='risk_value_monotonicity'):
            call(bad_changes)

    # 6. to == from -> risk_value_noop
    with pytest.raises(ValueError, match='risk_value_noop'):
        call({'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.45}})

    # 7. non-paper scope -> risk_value_change_source_policy
    live_trading = deepcopy(merged)
    live_trading['l4Distribution']['scope'] = 'live'
    with pytest.raises(ValueError, match='risk_value_change_source_policy'):
        call({'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}}, t=live_trading)

    # 8. empty changes / malformed spec
    for bad_changes in ({}, None, []):
        with pytest.raises(ValueError, match='risk_value_changes'):
            call(bad_changes)
    for bad_spec in ({'to': 0.68}, {'from': 0.45}, {'from': 0.45, 'to': 0.68, 'extra': 1}, 0.68):
        with pytest.raises(ValueError, match='risk_value_spec'):
            call({'portfolio.orangeTargetExposure': bad_spec})

    # 9. raw policy != merged policy in packet builder
    with pytest.raises(ValueError, match='l4_policy_risk_value_raw_policy_not_merged_policy'):
        prepare_policy_risk_value_packet(
            raw_config={**raw, 'l4Distribution': {**raw['l4Distribution'], 'scope': 'live'}},
            merged_config=merged,
            risk_config=risk,
            risk_changes={'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}},
            engineering_receipt={'card': 669},
            source_reference='test',
        )


# --- board#134 PR-A: circuit-dead-fields v2, adaptive-meta v1, GNN lookback removal ---------------

def test_card134_circuit_dead_fields_v2_and_adaptive_meta_v1_chain_and_guards():
    from copy import deepcopy
    from services.adaptive import CANONICAL_IMMUTABLE_RISK_BOUNDARIES
    from services.l4_opb_selection import allocator_return_history_lookback
    from services.l4_policy_activation import (
        ADAPTIVE_META_ALLOWED_PATH,
        ADAPTIVE_META_SCHEMA,
        CIRCUIT_DEAD_FIELDS_SCHEMA,
        SCHEMAS,
        adaptive_meta_change_document,
        circuit_dead_fields_change_document,
        expected_configuration,
        policy_grants,
        validate_activation_chain,
    )
    from services.l4_release_packet import (
        prepare_policy_adaptive_meta_packet,
        prepare_policy_circuit_dead_fields_packet,
        prepare_policy_risk_value_packet,
    )
    from services.paired_nav_journal import digest
    from test_strategy_nav_runtime_approval import V1_POLICY

    assert CIRCUIT_DEAD_FIELDS_SCHEMA in SCHEMAS
    assert ADAPTIVE_META_SCHEMA in SCHEMAS

    # ③ v1 policy raises l4_policy_v1_retired
    with pytest.raises(ValueError, match='l4_policy_v1_retired'):
        allocator_return_history_lookback(V1_POLICY)

    raw, merged, risk = _v2_world()
    raw['circuit']['lossGuard'] = {'scale': 0.5, 'trigger': 3}
    merged['circuit']['lossGuard'] = {'scale': 0.5, 'trigger': 3}
    risk['portfolio'].update({
        'greenTargetExposure': 0.95,
        'yellowTargetExposure': 0.68,
        'orangeTargetExposure': 0.45,
        'redTargetExposure': 0.20,
        'blackTargetExposure': 0.0,
    })
    assert raw['circuit']['highVolReducedPosPct'] == 0.04
    assert raw['circuit']['positionScales']['lossStreak'] == 0.5

    # ② Normal path: remove BOTH highVolReducedPosPct and positionScales.lossStreak
    pkt_both = prepare_policy_circuit_dead_fields_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        engineering_receipt={'card': 134},
        source_reference='board#134-test',
    )
    assert pkt_both['activation']['schema_version'] == CIRCUIT_DEAD_FIELDS_SCHEMA
    assert pkt_both['activation']['removed_circuit_paths'] == ['highVolReducedPosPct', 'positionScales.lossStreak']
    assert 'highVolReducedPosPct' not in pkt_both['next_config']['circuit']
    assert 'lossStreak' not in pkt_both['next_config']['circuit']['positionScales']
    assert 'highVolReducedPosPct' not in pkt_both['next_merged_config']['circuit']
    assert 'lossStreak' not in pkt_both['next_merged_config']['circuit']['positionScales']

    # ② Only highVolReducedPosPct remains (lossStreak already removed) -> removes ['highVolReducedPosPct']
    raw_hv_only, merged_hv_only = deepcopy(raw), deepcopy(merged)
    del raw_hv_only['circuit']['positionScales']['lossStreak']
    del merged_hv_only['circuit']['positionScales']['lossStreak']
    pkt_hv = prepare_policy_circuit_dead_fields_packet(
        raw_config=raw_hv_only,
        merged_config=merged_hv_only,
        risk_config=risk,
        engineering_receipt={'card': 134},
        source_reference='board#134-hv-only',
    )
    assert pkt_hv['activation']['removed_circuit_paths'] == ['highVolReducedPosPct']

    # ② Guards: highVol disagrees (.05 != .08 * .5), lossStreak disagrees (.4 != .5), nothing to remove
    bad_hv = deepcopy(merged)
    bad_hv['circuit']['highVolReducedPosPct'] = 0.05
    with pytest.raises(ValueError, match='high_vol_owner_disagrees'):
        circuit_dead_fields_change_document(bad_hv, engineering_receipt_checksum='a' * 64, source_reference='t')

    bad_ls = deepcopy(merged)
    bad_ls['circuit']['positionScales']['lossStreak'] = 0.4
    with pytest.raises(ValueError, match='loss_streak_owner_disagrees'):
        circuit_dead_fields_change_document(bad_ls, engineering_receipt_checksum='a' * 64, source_reference='t')

    with pytest.raises(ValueError, match='circuit_dead_fields_nothing_to_remove'):
        circuit_dead_fields_change_document(
            pkt_both['next_merged_config'], engineering_receipt_checksum='a' * 64, source_reference='t',
        )

    # Chain continuation: risk-value-change (#634) -> circuit-dead-fields-v2 (②) -> adaptive-meta-v1 (①)
    pkt_rv = prepare_policy_risk_value_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        risk_changes={'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}},
        engineering_receipt={'card': 634},
        source_reference='board#634',
    )
    pkt_dead = prepare_policy_circuit_dead_fields_packet(
        raw_config=pkt_rv['next_config'],
        merged_config=pkt_rv['next_merged_config'],
        risk_config=pkt_rv['next_risk_config'],
        engineering_receipt={'card': 134},
        source_reference='board#134-step2',
    )
    live_adaptive = {
        'version': 9,
        'computed_at': '2026-10-07T07:10:00Z',
        'confidence_delta': 0.0615,
        'threshold_components': {'effective_delta': 0.0615},
        'screener': {'min_score': 60},
        'model_allocator': {'policy': 'fixed'},
        'provenance': {
            'owner': 'ml-controller',
            'schema_version': 'adaptive-params-v2',
            'update_frequency': 'daily_after_verify',
            'source': 'ml-controller',
            'fallback': False,
            'computed_at': '2026-10-07T07:10:00Z',
            'updated_at': '2026-10-07T07:10:05Z',
            'regime': 'bull_market',
        },
        'meta_layer': {
            'alpha_vote_models': ['lgbm'],
            'formal_layer3_slots': ['s1'],
            'state_space_overlays': ['KalmanFilter', 'MarkovSwitching'],
            'immutable_risk_boundaries': [
                'circuit',
                'riskOverlay.hardGates',
                'position.maxPctOfPortfolio',
                'paperExecution.impossibleFillGuard',
            ],
        },
    }
    pkt_meta = prepare_policy_adaptive_meta_packet(
        raw_config=pkt_dead['next_config'],
        merged_config=pkt_dead['next_merged_config'],
        risk_config=pkt_dead['next_risk_config'],
        adaptive_params=live_adaptive,
        engineering_receipt={'card': 134},
        source_reference='board#134-step3',
    )
    assert pkt_meta['activation']['schema_version'] == ADAPTIVE_META_SCHEMA
    assert pkt_meta['next_adaptive_params']['meta_layer']['immutable_risk_boundaries'] == list(CANONICAL_IMMUTABLE_RISK_BOUNDARIES)
    assert pkt_meta['next_adaptive_params']['confidence_delta'] == 0.0615
    assert 'confidence_delta' not in pkt_meta['next_adaptive_identity']
    assert 'computed_at' not in pkt_meta['next_adaptive_identity']
    assert pkt_meta['next_adaptive_identity']['meta_layer']['immutable_risk_boundaries'] == list(CANONICAL_IMMUTABLE_RISK_BOUNDARIES)
    assert pkt_meta['write_order'] == ['ml:adaptive_params']

    # ① Guards: non-whitelisted path, from mismatch, non-canonical to, noop
    with pytest.raises(ValueError, match='adaptive_meta_path_not_allowed'):
        adaptive_meta_change_document(
            pkt_dead['next_merged_config'], live_adaptive,
            adaptive_meta_changes={'confidence_delta': {'from': 0.01, 'to': 0.02}},
            engineering_receipt_checksum='a' * 64, source_reference='t',
        )
    with pytest.raises(ValueError, match='adaptive_meta_from_mismatch'):
        adaptive_meta_change_document(
            pkt_dead['next_merged_config'], live_adaptive,
            adaptive_meta_changes={ADAPTIVE_META_ALLOWED_PATH: {'from': ['wrong'], 'to': list(CANONICAL_IMMUTABLE_RISK_BOUNDARIES)}},
            engineering_receipt_checksum='a' * 64, source_reference='t',
        )
    with pytest.raises(ValueError, match='adaptive_meta_to_not_canonical_code'):
        adaptive_meta_change_document(
            pkt_dead['next_merged_config'], live_adaptive,
            adaptive_meta_changes={ADAPTIVE_META_ALLOWED_PATH: {'from': live_adaptive['meta_layer']['immutable_risk_boundaries'], 'to': ['circuit']}},
            engineering_receipt_checksum='a' * 64, source_reference='t',
        )
    with pytest.raises(ValueError, match='adaptive_meta_noop'):
        prepare_policy_adaptive_meta_packet(
            raw_config=pkt_dead['next_config'],
            merged_config=pkt_dead['next_merged_config'],
            risk_config=pkt_dead['next_risk_config'],
            adaptive_params=pkt_meta['next_adaptive_params'],
            engineering_receipt={'card': 134},
            source_reference='noop',
        )

    # Full 3-link chain: chain_states, step_writes forward & rollback, policy_grants, validate_activation_chain!
    chain = [pkt_rv, pkt_dead, pkt_meta]
    states = chain_states(chain)
    assert len(states) == 4
    assert states[0]['ml:adaptive_params'] == live_adaptive
    assert states[2]['ml:adaptive_params'] == live_adaptive
    assert states[3]['ml:adaptive_params'] == pkt_meta['next_adaptive_params']

    # Forward step 2 -> 3 writes ONLY ml:adaptive_params; rollback 3 -> 2 restores live_adaptive verbatim
    start_f, writes_f = step_writes(chain, states[2], 3)
    assert start_f == 2 and writes_f == [('ml:adaptive_params', live_adaptive, pkt_meta['next_adaptive_params'])]
    start_r, writes_r = step_writes(chain, states[3], 2)
    assert start_r == 3 and writes_r == [('ml:adaptive_params', pkt_meta['next_adaptive_params'], live_adaptive)]
    # Rollback step 2 -> 1 restores both circuit dead fields
    start_r2, writes_r2 = step_writes(chain, states[2], 1)
    assert start_r2 == 2 and writes_r2 == [('trading:config', pkt_dead['next_config'], pkt_rv['next_config'])]
    assert 'highVolReducedPosPct' in pkt_rv['next_config']['circuit']
    assert 'lossStreak' in pkt_rv['next_config']['circuit']['positionScales']

    # validate_activation_chain with real frozen_policy_identity projection + runtime_configuration_identity!
    import json as _json
    from services.active8_paper_admission import runtime_configuration_identity
    from services.l4_policy_activation import LIVE_FLAGS
    from services.paired_nav_execution_environment import frozen_policy_identity

    observed_at = '2026-12-15T08:00:00+00:00'
    def _observe(raw_val):
        return frozen_policy_identity({
            'observed_at': observed_at,
            'frozen_kv': {'ml:adaptive_params': _json.dumps(raw_val)},
        })['ml:adaptive_params']

    source_grant = {
        'configuration': {
            'trading_config': deepcopy(merged),
            'risk_config': deepcopy(risk),
            'native_execution_policy': {
                'variables': {flag: 'false' for flag in LIVE_FLAGS},
                'frozen_kv': {'ml:adaptive_params': _observe(live_adaptive)},
            },
        },
        'approval_checksum': '',
    }
    grants = policy_grants(source_grant, chain)
    assert len(grants) == 3
    grant_adaptive = grants[2]['configuration']['native_execution_policy']['frozen_kv']['ml:adaptive_params']
    observed_after = _observe(pkt_meta['next_adaptive_params'])
    assert digest(grant_adaptive) == digest(observed_after)
    before = runtime_configuration_identity(source_grant['configuration'])
    after = runtime_configuration_identity(grants[2]['configuration'])
    validate_activation_chain(before, after, [p['activation'] for p in chain])
    assert digest(after) == digest(before)

    # Tampering a policy-retained field in adaptive_params MUST fail validate_activation_chain
    tampered_after = runtime_configuration_identity(grants[2]['configuration'])
    tampered_after['native_execution_policy']['frozen_kv']['ml:adaptive_params']['model_allocator']['policy'] = 'tampered'
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before, tampered_after, [p['activation'] for p in chain])


def test_activate_refuses_a_staged_chain_whose_source_and_step_share_an_identity(tmp_path, monkeypatch):
    """A grants file built before (or around) policy_grants' check cannot be activated (board#735)."""
    world = _ActivateWorld(tmp_path, monkeypatch, at=0)
    world.kv['grant:s'] = {**world.kv['grant:s'], 'configuration': world.kv['grant:p1']['configuration']}
    with pytest.raises(ValueError, match='policy_grant_identity_not_distinct'):
        world.activate('1', execute=False)
    assert world.kv['trading:risk_config'] == world.states[0]['trading:risk_config']


def test_require_distinct_grant_identities_compares_source_and_every_step():
    from services.l4_policy_activation import require_distinct_grant_identities
    s, p1, p2 = ({'configuration': {'trading_config': {'k': v}, 'risk_config': {}}} for v in (0, 1, 2))
    require_distinct_grant_identities(s, [p1, p2])
    for grants in ([p1, p1], [p1, s]):
        with pytest.raises(ValueError, match='policy_grant_identity_not_distinct'):
            require_distinct_grant_identities(s, grants)


# --- board#750 B1: nested add-missing & retired-field removal links -------------------------------

def _card750_step1_world():
    """Pre-Step-1 risk_config: has storedRiskV2 (with legacy foreignNet5dTrigger='net_sell', no memberRules),
    lacks regimeFamilyLevels and constructiveVolatile; every other KV-owned field is present."""
    raw, merged, risk = _risk_world()
    risk['position']['minCorrelationOverlap'] = 20
    risk['portfolio']['storedRiskV2'] = {
        'groupCaps': {'volatility': 35, 'trend': 15, 'flow': 20, 'leverage': 0, 'breadth': 8},
        'marginRatioPct': {'elevated': 3.7, 'extreme': 3.8},
        'foreignNet5dTrigger': 'net_sell',
    }
    risk['portfolio'].pop('regimeFamilyLevels', None)
    risk['portfolio'].pop('constructiveVolatile', None)
    step1_fields = {
        'portfolio.storedRiskV2.memberRules': {
            'vix': {'kind': 'bands', 'transform': 'none', 'interp': 'step', 'bands': [{'op': '>=', 'cut': 40, 'severity': 1}], 'otherwise': 0},
            'foreign_net_5d': {'kind': 'bands', 'transform': 'none', 'interp': 'step', 'bands': [{'op': '<', 'cut': 0, 'severity': 1}], 'otherwise': 0},
        },
        'portfolio.regimeFamilyLevels': {'bear': 'red', 'volatile': 'orange', 'volatileConstructive': 'green', 'sideways': 'yellow', 'bull': 'green'},
        'portfolio.constructiveVolatile': {'minBullAlignmentPct': 55, 'minAdvanceRatio': 0.58, 'maxVol10dShockMultiple': 3},
    }
    return raw, merged, risk, step1_fields


def test_pinned_kv_owned_risk_fields_matches_single_source_of_truth():
    """Contract: l4_policy_activation._PINNED_KV_OWNED_RISK_FIELDS equals tools/risk_config_owned_fields.kv_owned_fields()."""
    import sys
    tools = str(Path(__file__).resolve().parents[2] / 'tools')
    if tools not in sys.path:
        sys.path.insert(0, tools)
    from risk_config_owned_fields import kv_owned_fields
    from services.l4_policy_activation import _PINNED_KV_OWNED_RISK_FIELDS, _protected_kv_owned_risk_fields
    live = kv_owned_fields()
    assert _PINNED_KV_OWNED_RISK_FIELDS == live
    assert _protected_kv_owned_risk_fields() == frozenset(live)


def test_nested_add_and_retired_remove_two_step_chain_and_guards(monkeypatch):
    """board#750 B1: Step 1 adds nested memberRules + top-level regimeFamilyLevels/constructiveVolatile
    preserving legacy foreignNet5dTrigger='net_sell'; Step 2 deletes retired foreignNet5dTrigger."""
    from copy import deepcopy
    from services import l4_policy_activation as lpa
    from services.l4_policy_activation import (
        LIVE_FLAGS,
        RISK_NESTED_ADD_SCHEMA,
        RISK_RETIRED_REMOVE_SCHEMA,
        SCHEMAS,
        apply_risk_nested_fields,
        apply_risk_retired_removals,
        declared_removed_risk_fields,
        declared_risk_fields,
        expected_configuration,
        policy_grants,
        risk_nested_add_document,
        risk_retired_remove_document,
        validate_activation_chain,
        verify_risk_nested_add_readback,
        verify_risk_retired_remove_readback,
    )
    from services.l4_release_packet import (
        POLICY_PACKET_SCHEMAS,
        prepare_policy_risk_nested_add_packet,
        prepare_policy_risk_retired_remove_packet,
    )
    from services.paired_nav_journal import digest
    tool = _tools()

    assert RISK_NESTED_ADD_SCHEMA in SCHEMAS
    assert RISK_RETIRED_REMOVE_SCHEMA in SCHEMAS
    assert 'l4-policy-risk-nested-add-packet-v1' in POLICY_PACKET_SCHEMAS
    assert 'l4-policy-risk-retired-remove-packet-v1' in POLICY_PACKET_SCHEMAS

    raw, merged, risk0, step1_fields = _card750_step1_world()

    # --- Step 1: nested add-missing packet ---
    p1 = prepare_policy_risk_nested_add_packet(
        raw_config=raw, merged_config=merged, risk_config=risk0,
        risk_fields=step1_fields, engineering_receipt={'card': 750, 'step': 1}, source_reference='board#750-step1',
    )
    assert p1['activation']['schema_version'] == RISK_NESTED_ADD_SCHEMA
    assert p1['write_order'] == p1['rollback_order'] == ['trading:risk_config']
    assert p1['next_config'] == raw and p1['next_merged_config'] == merged
    risk1 = p1['next_risk_config']
    assert risk1['portfolio']['storedRiskV2']['memberRules'] == step1_fields['portfolio.storedRiskV2.memberRules']
    assert risk1['portfolio']['storedRiskV2']['foreignNet5dTrigger'] == 'net_sell'
    assert risk1['portfolio']['storedRiskV2']['groupCaps'] == risk0['portfolio']['storedRiskV2']['groupCaps']
    assert risk1['portfolio']['regimeFamilyLevels'] == step1_fields['portfolio.regimeFamilyLevels']
    assert risk1['portfolio']['constructiveVolatile'] == step1_fields['portfolio.constructiveVolatile']
    assert declared_risk_fields(p1['activation']) == step1_fields
    assert declared_removed_risk_fields(p1['activation']) == ()
    assert expected_configuration({'trading_config': merged, 'risk_config': risk0}, p1['activation']) == (merged, risk1)

    # Step 1 readback verification: exact match passes; tampered digest/value/sibling fails closed.
    verify_risk_nested_add_readback(risk0, risk1, deepcopy(risk1), step1_fields)
    bad_val = deepcopy(risk1)
    bad_val['portfolio']['storedRiskV2']['memberRules']['vix']['otherwise'] = 0.5
    with pytest.raises(ValueError, match='risk_nested_add_readback_digest_mismatch'):
        verify_risk_nested_add_readback(risk0, risk1, bad_val, step1_fields)
    # Even if expected_risk were mutated to match a tampered sibling, sibling integrity check still catches it.
    bad_sibling = deepcopy(risk1)
    bad_sibling['portfolio']['storedRiskV2']['foreignNet5dTrigger'] = 'mutated'
    with pytest.raises(ValueError, match='risk_nested_add_readback_siblings_changed'):
        verify_risk_nested_add_readback(risk0, bad_sibling, bad_sibling, step1_fields)

    # Step 1 guards: overwrite refused (depth 2 & depth 3, even when existing value is None/False/0).
    with pytest.raises(ValueError, match='risk_nested_field_present'):
        apply_risk_nested_fields(risk0, {'portfolio.storedRiskV2.foreignNet5dTrigger': 'other'})
    with pytest.raises(ValueError, match='risk_nested_field_present'):
        apply_risk_nested_fields(risk1, {'portfolio.storedRiskV2.memberRules': {}})
    with pytest.raises(ValueError, match='risk_nested_field_present'):
        apply_risk_nested_fields(risk1, {'portfolio.regimeFamilyLevels': {}})
    risk_with_none = deepcopy(risk0)
    risk_with_none['portfolio']['storedRiskV2']['memberRules'] = None
    with pytest.raises(ValueError, match='risk_nested_field_present'):
        apply_risk_nested_fields(risk_with_none, {'portfolio.storedRiskV2.memberRules': {}})

    # Step 1 guards: missing parent or non-dict parent refused fail-closed.
    no_v2 = deepcopy(risk0)
    del no_v2['portfolio']['storedRiskV2']
    with pytest.raises(ValueError, match='risk_nested_parent_invalid'):
        apply_risk_nested_fields(no_v2, {'portfolio.storedRiskV2.memberRules': {}})
    for bad_parent in (None, 'str', 123, ['list']):
        non_dict = deepcopy(risk0)
        non_dict['portfolio']['storedRiskV2'] = bad_parent
        with pytest.raises(ValueError, match='risk_nested_parent_invalid'):
            apply_risk_nested_fields(non_dict, {'portfolio.storedRiskV2.memberRules': {}})
    no_section = {k: v for k, v in risk0.items() if k != 'order'}
    with pytest.raises(ValueError, match='risk_nested_parent_invalid'):
        apply_risk_nested_fields(no_section, {'order.newLeaf': 1})

    # Step 1 guards: malformed paths & prefix conflicts refused.
    for bad_path in ('portfolio', 'unknown.a.b', 'portfolio..a', 'portfolio.a.', '.portfolio.a', 'portfolio.a-b', ''):
        with pytest.raises(ValueError, match='risk_nested_path'):
            apply_risk_nested_fields(risk0, {bad_path: 1})
    with pytest.raises(ValueError, match='risk_nested_path_conflict'):
        apply_risk_nested_fields(risk0, {'portfolio.regimeFamilyLevels': {}, 'portfolio.regimeFamilyLevels.bear': 'red'})
    with pytest.raises(ValueError, match='risk_nested_fields'):
        apply_risk_nested_fields(risk0, {})
    with pytest.raises(ValueError, match='risk_position_range'):
        risk_nested_add_document(
            merged, {**deepcopy(risk0), 'position': {k: v for k, v in risk0['position'].items() if k != 'minCorrelationOverlap'}},
            risk_fields={'position.minCorrelationOverlap': 1},
            engineering_receipt_checksum='e' * 64, source_reference='t',
        )

    # --- Step 2: retired-field removal packet ---
    p2 = prepare_policy_risk_retired_remove_packet(
        raw_config=p1['next_config'], merged_config=p1['next_merged_config'], risk_config=p1['next_risk_config'],
        removed_paths=['portfolio.storedRiskV2.foreignNet5dTrigger'],
        engineering_receipt={'card': 750, 'step': 2}, source_reference='board#750-step2',
    )
    assert p2['activation']['schema_version'] == RISK_RETIRED_REMOVE_SCHEMA
    assert p2['activation']['removed_risk_paths'] == ['portfolio.storedRiskV2.foreignNet5dTrigger']
    risk2 = p2['next_risk_config']
    assert 'foreignNet5dTrigger' not in risk2['portfolio']['storedRiskV2']
    assert risk2['portfolio']['storedRiskV2']['memberRules'] == risk1['portfolio']['storedRiskV2']['memberRules']
    assert risk2['portfolio']['storedRiskV2']['groupCaps'] == risk1['portfolio']['storedRiskV2']['groupCaps']
    assert risk2['portfolio']['storedRiskV2']['marginRatioPct'] == risk1['portfolio']['storedRiskV2']['marginRatioPct']
    assert declared_risk_fields(p2['activation']) == {}
    assert declared_removed_risk_fields(p2['activation']) == ('portfolio.storedRiskV2.foreignNet5dTrigger',)
    assert expected_configuration({'trading_config': merged, 'risk_config': risk1}, p2['activation']) == (merged, risk2)

    # Step 2 readback verification: exact match passes; leaf still present or sibling changed fails closed.
    verify_risk_retired_remove_readback(risk1, risk2, deepcopy(risk2), ['portfolio.storedRiskV2.foreignNet5dTrigger'])
    with pytest.raises(ValueError, match='risk_retired_remove_readback_digest_mismatch'):
        verify_risk_retired_remove_readback(risk1, risk2, deepcopy(risk1), ['portfolio.storedRiskV2.foreignNet5dTrigger'])
    with pytest.raises(ValueError, match='risk_retired_remove_readback_still_present'):
        verify_risk_retired_remove_readback(risk1, deepcopy(risk1), deepcopy(risk1), ['portfolio.storedRiskV2.foreignNet5dTrigger'])
    tampered_sibling = deepcopy(risk2)
    tampered_sibling['portfolio']['storedRiskV2']['groupCaps']['flow'] = 99
    with pytest.raises(ValueError, match='risk_retired_remove_readback_siblings_changed'):
        verify_risk_retired_remove_readback(risk1, tampered_sibling, tampered_sibling, ['portfolio.storedRiskV2.foreignNet5dTrigger'])

    # Step 2 guards: deleting ANY live KV-owned field (or ancestor) is ALWAYS refused with risk_retired_field_is_kv_owned,
    # even if RISK_RETIRED_ALLOWED_FIELDS were widened (defense-in-depth).
    for owned_path in ('portfolio.storedRiskV2.memberRules', 'portfolio.storedRiskV2',
                       'portfolio.regimeFamilyLevels', 'portfolio.constructiveVolatile',
                       'position.maxSingleNamePct', 'position.minCorrelationOverlap'):
        with pytest.raises(ValueError, match='risk_retired_field_is_kv_owned'):
            apply_risk_retired_removals(risk1, [owned_path])
    monkeypatch.setattr(lpa, 'RISK_RETIRED_ALLOWED_FIELDS', lpa.RISK_RETIRED_ALLOWED_FIELDS | {'portfolio.storedRiskV2.memberRules'})
    with pytest.raises(ValueError, match='risk_retired_field_is_kv_owned'):
        apply_risk_retired_removals(risk1, ['portfolio.storedRiskV2.memberRules'])
    monkeypatch.undo()

    # Step 2 guards: non-retired live field, missing parent, non-dict parent, missing leaf, invalid paths.
    for live_field in ('system.killSwitch', 'portfolio.storedRiskV2.groupCaps', 'portfolio.dailyPnlLossLimit'):
        with pytest.raises(ValueError, match='risk_retired_field_not_allowed'):
            apply_risk_retired_removals(risk1, [live_field])
    with pytest.raises(ValueError, match='risk_retired_field_missing'):
        apply_risk_retired_removals(risk2, ['portfolio.storedRiskV2.foreignNet5dTrigger'])
    bad_parent_r = deepcopy(risk1)
    bad_parent_r['portfolio']['storedRiskV2'] = 'not-a-dict'
    with pytest.raises(ValueError, match='risk_retired_parent_invalid'):
        apply_risk_retired_removals(bad_parent_r, ['portfolio.storedRiskV2.foreignNet5dTrigger'])
    for bad_paths in ([], ['portfolio.storedRiskV2.foreignNet5dTrigger', 'portfolio.storedRiskV2.foreignNet5dTrigger']):
        with pytest.raises(ValueError, match='risk_retired_paths'):
            apply_risk_retired_removals(risk1, bad_paths)
    with pytest.raises(ValueError, match='risk_retired_path'):
        apply_risk_retired_removals(risk1, ['portfolio'])

    # --- Full 2-step chain: chain_states, step_writes, policy_grants, validate_activation_chain, write guard ---
    chain = [p1, p2]
    states = chain_states(chain)
    assert len(states) == 3
    assert step_writes(chain, states[0], 1) == (0, [(R, risk0, risk1)])
    assert step_writes(chain, states[1], 2) == (1, [(R, risk1, risk2)])
    assert step_writes(chain, states[2], 1) == (2, [(R, risk2, risk1)])
    # Write guard: Step 1 forward (risk1 complete), Step 2 forward (risk2 complete), Step 2->1 rollback (risk1 complete) ALL pass!
    tool.refuse_incomplete_risk_writes([(R, risk0, risk1)], 'source->P1')
    tool.refuse_incomplete_risk_writes([(R, risk1, risk2)], 'P1->P2')
    tool.refuse_incomplete_risk_writes([(R, risk2, risk1)], 'P2->P1')
    # Step 1->source rollback lacks the new KV-owned fields -> refused fail-closed!
    with pytest.raises(RuntimeError, match='risk_config_write_refused_missing_kv_owned'):
        tool.refuse_incomplete_risk_writes([(R, risk1, risk0)], 'P1->source')

    # Worker effective view expectation (nested add forward + retired remove forward & resumed).
    d1, f1, fwd1 = tool.risk_view_expectation(chain, 0, 1)
    r1 = tool.risk_view_removed_expectation(chain, 0, 1)
    assert d1 == step1_fields and f1 == () and fwd1 is True and r1 == ()
    assert tool.effective_risk_change_allowed(risk0, risk1, d1, forward=fwd1, free=f1, removed=r1)
    assert not tool.effective_risk_change_allowed(risk0, risk0, d1, forward=fwd1, free=f1, removed=r1)
    assert not tool.effective_risk_change_allowed(risk0, bad_sibling, d1, forward=fwd1, free=f1, removed=r1)

    d2, f2, fwd2 = tool.risk_view_expectation(chain, 1, 2)
    r2 = tool.risk_view_removed_expectation(chain, 1, 2)
    assert d2 == {} and f2 == () and fwd2 is True and r2 == ('portfolio.storedRiskV2.foreignNet5dTrigger',)
    assert tool.effective_risk_change_allowed(risk1, risk2, d2, forward=fwd2, free=f2, removed=r2)
    assert not tool.effective_risk_change_allowed(risk1, risk1, d2, forward=fwd2, free=f2, removed=r2)
    assert not tool.effective_risk_change_allowed(risk1, tampered_sibling, d2, forward=fwd2, free=f2, removed=r2)

    # Full validate_activation_chain + policy_grants over [P1, P2].
    live_vars = {flag: 'false' for flag in LIVE_FLAGS}
    before = {'trading_config': deepcopy(merged), 'risk_config': deepcopy(risk0),
              'native_execution_policy': {'variables': dict(live_vars)}}
    source_grant = {'configuration': deepcopy(before), 'approval_checksum': '0' * 64}
    grants = policy_grants(source_grant, chain)
    assert len(grants) == 2
    after = deepcopy(grants[1]['configuration'])
    validate_activation_chain(before, after, [p1['activation'], p2['activation']])
    assert after['risk_config'] == before['risk_config']

    # Tampered activation checksum, out-of-range FormalPosition, non-paper scope, and raw!=merged policy fail closed.
    with pytest.raises(ValueError, match='risk_nested_add'):
        expected_configuration({'trading_config': merged, 'risk_config': risk0},
                               {**p1['activation'], 'next_risk_config_checksum': 'f' * 64})
    with pytest.raises(ValueError, match='risk_retired_remove'):
        expected_configuration({'trading_config': merged, 'risk_config': risk1},
                               {**p2['activation'], 'next_risk_config_checksum': 'f' * 64})
    # M10: expected_configuration enforces FormalPositionRiskParams ranges on added position fields.
    risk_no_mco = {**deepcopy(risk0), 'position': {k: v for k, v in risk0['position'].items() if k != 'minCorrelationOverlap'}}
    bad_next_risk = apply_risk_nested_fields(risk_no_mco, {'position.minCorrelationOverlap': 1})
    forged_range_act = {
        **p1['activation'],
        'risk_config_added_fields': {'position.minCorrelationOverlap': 1},
        'previous_risk_config_checksum': digest(risk_no_mco),
        'next_risk_config_checksum': digest(bad_next_risk),
    }
    with pytest.raises(ValueError, match='risk_position_range'):
        expected_configuration({'trading_config': merged, 'risk_config': risk_no_mco}, forged_range_act)
    # M11: expected_configuration refuses non-paper l4Distribution even when checksums are self-consistent.
    with pytest.raises(ValueError, match='risk_nested_add_source_policy'):
        risk_nested_add_document({'l4Distribution': {'scope': 'live'}}, risk0, risk_fields=step1_fields,
                                 engineering_receipt_checksum='e' * 64, source_reference='t')
    with pytest.raises(ValueError, match='risk_retired_remove_source_policy'):
        risk_retired_remove_document({'l4Distribution': {'scope': 'live'}}, risk1,
                                     removed_paths=['portfolio.storedRiskV2.foreignNet5dTrigger'],
                                     engineering_receipt_checksum='e' * 64, source_reference='t')
    live_l4 = {**deepcopy(merged['l4Distribution']), 'scope': 'live'}
    live_trading = {**deepcopy(merged), 'l4Distribution': live_l4}
    live_act = {
        **p1['activation'],
        'previous_policy_checksum': digest(live_l4),
        'next_policy_checksum': digest(live_l4),
    }
    with pytest.raises(ValueError, match='risk_nested_add_source_policy'):
        expected_configuration({'trading_config': live_trading, 'risk_config': risk0}, live_act)
    # M14: packet preparation refuses raw_config.l4Distribution != merged_config.l4Distribution.
    raw_mismatch = {**deepcopy(raw), 'l4Distribution': {**deepcopy(raw['l4Distribution']), 'scope': 'live'}}
    with pytest.raises(ValueError, match='l4_policy_risk_nested_add_raw_policy_not_merged_policy'):
        prepare_policy_risk_nested_add_packet(
            raw_config=raw_mismatch, merged_config=merged, risk_config=risk0,
            risk_fields=step1_fields, engineering_receipt={'card': 750, 'step': 1}, source_reference='board#750-step1',
        )
    # M23 & M16: resumed step (start==target) expects nested added fields in risk_view_expectation
    # and verify_risk_step_readbacks rejects wrong Worker nested leaf values.
    assert tool.risk_view_expectation([p1], 1, 1) == (step1_fields, (), True)
    assert tool.risk_view_expectation([p1], 0, 0) == ({}, tuple(step1_fields), True)
    assert tool.risk_view_expectation(chain, 1, 1) == (
        {**step1_fields, 'portfolio.storedRiskV2.foreignNet5dTrigger': 'net_sell'}, (), True,
    )
    assert tool.risk_view_removed_expectation(chain, 2, 2) == ('portfolio.storedRiskV2.foreignNet5dTrigger',)
    bad_worker_view = deepcopy(risk1)
    bad_worker_view['portfolio']['storedRiskV2']['memberRules']['vix']['otherwise'] = 0.99
    with pytest.raises(RuntimeError, match='worker_nested_add_readback_mismatch:portfolio.storedRiskV2.memberRules'):
        tool.verify_risk_step_readbacks(chain, 1, 1, raw_after=deepcopy(risk1), worker_after=bad_worker_view)


def test_prepare_risk_nested_add_first_link_toctou_reread(tmp_path, monkeypatch):
    """M19: first-link prepare-risk-nested-add re-reads KV and fails closed on concurrent mutation."""
    import json
    import sys
    from copy import deepcopy
    from services import worker_config_client

    raw, merged, risk0, step1_fields = _card750_step1_world()
    nested_file = tmp_path / 'step1_nested.json'
    nested_file.write_text(json.dumps(step1_fields), encoding='utf-8')

    # 1. Happy path first-link (previous is None): succeeds with 0 cloud writes and records file sha256.
    ok_dir = tmp_path / 'ok'
    ok_dir.mkdir()
    tool, _clock, out_ok, _calls = _prepare(ok_dir, monkeypatch, [{'http_status': 200, 'body': {}}])
    kv_ok = {'trading:config': deepcopy(raw), 'trading:risk_config': deepcopy(risk0)}
    sys.modules['runtime_context'].kv_get = lambda key: {'http_status': 200, 'body': deepcopy(kv_ok[key])}
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: deepcopy(merged))
    base_ok = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-risk-nested-add', *base_ok,
                                      '--risk-nested-file', str(nested_file)])
    tool.main()
    (packet,) = json.loads((out_ok / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['activation']['risk_config_added_fields'] == step1_fields
    assert 'risk_nested_file_sha256' in packet

    # 2. TOCTOU on trading:risk_config or trading:config between first and second read fails closed.
    for mutated_key in ('trading:risk_config', 'trading:config'):
        sub = tmp_path / ('toctou_' + mutated_key.replace(':', '_'))
        sub.mkdir()
        tool, _clock, out_bad, _calls = _prepare(sub, monkeypatch, [{'http_status': 200, 'body': {}}])
        kv_live = {'trading:config': deepcopy(raw), 'trading:risk_config': deepcopy(risk0)}
        reads = {'trading:config': 0, 'trading:risk_config': 0}

        def _kv_get(key, _kv=kv_live, _reads=reads, _target=mutated_key):
            _reads[key] += 1
            body = deepcopy(_kv[key])
            if key == _target and _reads[key] >= 2:
                if key == 'trading:risk_config':
                    body['portfolio']['dailyPnlLossLimitPct'] = -0.04
                else:
                    body['exit'] = {**(body.get('exit') or {}), 'hardStopPct': -0.12}
            return {'http_status': 200, 'body': body}

        sys.modules['runtime_context'].kv_get = _kv_get
        monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: deepcopy(merged))
        base = [a for a in sys.argv[1:] if a not in ('prepare', '--cost-objective', 'single_side_v1')]
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-risk-nested-add', *base,
                                          '--risk-nested-file', str(nested_file)])
        with pytest.raises(RuntimeError, match='configuration_changed_during_prepare'):
            tool.main()
        assert not (out_bad / 'policy-chain.json').exists()


def test_activate_end_to_end_readback_verification_for_nested_add_and_retired_remove(tmp_path, monkeypatch):
    """End-to-end activate_l4_policy.main() verification for both B1 links, including raw KV readback,
    Worker effective view nested/removed readback, and needsRepair=true rejection."""
    import json
    from copy import deepcopy
    from services.l4_release_packet import (
        prepare_policy_risk_nested_add_packet,
        prepare_policy_risk_retired_remove_packet,
    )
    from services.paired_nav_journal import digest

    raw, merged, risk0, step1_fields = _card750_step1_world()
    p1 = prepare_policy_risk_nested_add_packet(
        raw_config=raw, merged_config=merged, risk_config=risk0,
        risk_fields=step1_fields, engineering_receipt={'card': 750, 'step': 1}, source_reference='board#750-step1',
    )
    p2 = prepare_policy_risk_retired_remove_packet(
        raw_config=p1['next_config'], merged_config=p1['next_merged_config'], risk_config=p1['next_risk_config'],
        removed_paths=['portfolio.storedRiskV2.foreignNet5dTrigger'],
        engineering_receipt={'card': 750, 'step': 2}, source_reference='board#750-step2',
    )

    def _run_world(sub_dir, *, at, to, worker_replies=None, tamper_kv_after_put=None):
        with monkeypatch.context() as mp:
            world = _ActivateWorld(tmp_path / sub_dir, mp, at=0)
            chain = [p1, p2]
            states = chain_states(chain)
            source = {'admission': {'a': 1}, 'approval_checksum': 's' * 64,
                      'configuration': {'trading_config': merged, 'risk_config': risk0}}
            g1 = {'admission': {'a': 1}, 'approval_checksum': '1' * 64,
                  'configuration': {'trading_config': merged, 'risk_config': p1['next_risk_config']},
                  'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1['activation'])]}}
            g2 = {'admission': {'a': 1}, 'approval_checksum': '2' * 64,
                  'configuration': {'trading_config': merged, 'risk_config': p2['next_risk_config']},
                  'approved_l4_execution_policy_change': {'activation_checksums': [digest(p1['activation']), digest(p2['activation'])]}}
            world.chain, world.states, world.grants = chain, states, [source, g1, g2]
            world.kv = {'grant:s': source, 'grant:p1': g1, 'grant:p2': g2, **deepcopy(states[at])}
            (world.controller / 'services/native_execution_behavior_release.json').write_text(
                json.dumps({'runtime_admission': 'grant:s', 'policy_runtime_admissions': ['grant:p1', 'grant:p2']}), encoding='utf-8')
            (world.out / 'policy-chain.json').write_text(json.dumps(chain), encoding='utf-8')
            (world.out / 'policy-grants.json').write_text(json.dumps([g1, g2]), encoding='utf-8')
            if worker_replies is not None:
                world.script = list(worker_replies)
            if tamper_kv_after_put is not None:
                orig_readback = world.tool.verify_risk_step_readbacks
                def _wrapped_verify(c, s, t, *, raw_after, worker_after):
                    return orig_readback(c, s, t, raw_after=tamper_kv_after_put(raw_after), worker_after=worker_after)
                mp.setattr(world.tool, 'verify_risk_step_readbacks', _wrapped_verify)
            world.activate(to)
            return world

    # 1. Step 1 (nested add-missing) succeeds with needsRepair=false after stale edge cache lags.
    w1 = _run_world('s1_ok', at=0, to='1', worker_replies=[
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': True, 'effective': deepcopy(risk0)}},
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': True, 'effective': deepcopy(p1['next_risk_config'])}},
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
    ])
    assert w1.kv['trading:risk_config'] == p1['next_risk_config']
    assert w1.receipt('activation-source-P1-receipt.json')['status'] == 'config_written_readback_verified'

    # 2. Step 1 fails closed if raw KV readback mismatches after write (verify_risk_step_readbacks catches it).
    with pytest.raises(ValueError, match='risk_nested_add_readback_digest_mismatch'):
        _run_world('s1_bad_rb', at=0, to='1', tamper_kv_after_put=lambda r: deepcopy(risk0))

    # 3. Step 1 fails closed if Worker keeps reporting needsRepair=True after write.
    with pytest.raises(RuntimeError, match='worker_risk_config_unavailable'):
        _run_world('s1_needs_repair', at=0, to='1', worker_replies=[
            {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': True, 'effective': deepcopy(risk0)}},
        ] + [{'http_status': 200, 'body': {'source': 'kv', 'needsRepair': True, 'effective': deepcopy(p1['next_risk_config'])}}] * 30)

    # 4. E2E resume (at=1, to='1'): succeeds when Worker reports needsRepair=false and matching nested values.
    w_resume = _run_world('s1_resume_ok', at=1, to='1', worker_replies=[
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
    ])
    assert w_resume.receipt('activation-P1-P1-receipt.json')['status'] == 'config_written_readback_verified'

    # 5. M18: E2E resume (at=1, to='1') fails closed when Worker continuously returns needsRepair=true.
    with pytest.raises(RuntimeError, match='worker_risk_config_unavailable'):
        _run_world('s1_resume_needs_repair', at=1, to='1', worker_replies=[
            {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
        ] + [{'http_status': 200, 'body': {'source': 'kv', 'needsRepair': True, 'effective': deepcopy(p1['next_risk_config'])}}] * 30)

    # 6. M23 + M16: E2E resume (at=1, to='1') fails closed when Worker view has wrong memberRules value.
    wrong_worker_risk = deepcopy(p1['next_risk_config'])
    wrong_worker_risk['portfolio']['storedRiskV2']['memberRules']['vix']['otherwise'] = 0.99
    with pytest.raises(RuntimeError, match='worker_effective_risk_config_changed'):
        _run_world('s1_resume_wrong_member_rules', at=1, to='1', worker_replies=[
            {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(wrong_worker_risk)}},
        ] + [{'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(wrong_worker_risk)}}] * 30)

    # 7. Step 2 (retired-field remove) succeeds when FNT disappears from KV and Worker view with needsRepair=false.
    w2 = _run_world('s2_ok', at=1, to='2', worker_replies=[
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
        {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p2['next_risk_config'])}},
    ])
    assert 'foreignNet5dTrigger' not in w2.kv['trading:risk_config']['portfolio']['storedRiskV2']
    assert w2.receipt('activation-P1-P2-receipt.json')['status'] == 'config_written_readback_verified'

    # 8. Step 2 fails closed if raw KV readback still has foreignNet5dTrigger.
    with pytest.raises(ValueError, match='risk_retired_remove_readback_digest_mismatch'):
        _run_world('s2_bad_rb', at=1, to='2', tamper_kv_after_put=lambda r: deepcopy(p1['next_risk_config']))

    # 9. Step 2 fails closed if Worker effective view still carries foreignNet5dTrigger (stale never clears).
    with pytest.raises(RuntimeError, match='worker_effective_risk_config_changed'):
        _run_world('s2_worker_stale', at=1, to='2', worker_replies=[
            {'http_status': 200, 'body': {'source': 'kv', 'needsRepair': False, 'effective': deepcopy(p1['next_risk_config'])}},
        ] * 30)


def test_card939_circuit_dead_fields_removes_bull_alignment_threshold_and_preserves_legacy_replay():
    from copy import deepcopy
    from services.l4_policy_activation import (
        CIRCUIT_DEAD_FIELDS,
        CIRCUIT_DEAD_FIELDS_SCHEMA,
        LIVE_FLAGS,
        circuit_dead_fields_change_document,
        expected_configuration,
        validate_activation_chain,
    )
    from services.l4_release_packet import prepare_policy_circuit_dead_fields_packet
    from services.paired_nav_journal import digest

    assert 'bullAlignmentThreshold' in CIRCUIT_DEAD_FIELDS

    # 1. Production post-board#134 state: highVolReducedPosPct & lossStreak already removed; only bullAlignmentThreshold remains.
    raw, merged, risk = _v2_world()
    raw['circuit']['lossGuard'] = {'scale': 0.5, 'trigger': 3}
    merged['circuit']['lossGuard'] = {'scale': 0.5, 'trigger': 3}
    del raw['circuit']['highVolReducedPosPct']
    del merged['circuit']['highVolReducedPosPct']
    del raw['circuit']['positionScales']['lossStreak']
    del merged['circuit']['positionScales']['lossStreak']
    raw['circuit']['bullAlignmentThreshold'] = 20
    merged['circuit']['bullAlignmentThreshold'] = 20

    pkt_only_bull = prepare_policy_circuit_dead_fields_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        engineering_receipt={'card': 939},
        source_reference='board#939',
    )
    assert pkt_only_bull['activation']['schema_version'] == CIRCUIT_DEAD_FIELDS_SCHEMA
    assert pkt_only_bull['activation']['removed_circuit_paths'] == ['bullAlignmentThreshold']
    assert 'bullAlignmentThreshold' not in pkt_only_bull['next_config']['circuit']
    assert 'bullAlignmentThreshold' not in pkt_only_bull['next_merged_config']['circuit']
    assert pkt_only_bull['write_order'] == ['trading:config']
    assert pkt_only_bull['rollback_config']['circuit']['bullAlignmentThreshold'] == 20

    # Chain validation accepts the removal.
    native = {'variables': {flag: 'false' for flag in LIVE_FLAGS}}
    before = {'trading_config': merged, 'risk_config': risk, 'native_execution_policy': native}
    after = {'trading_config': pkt_only_bull['next_merged_config'], 'risk_config': pkt_only_bull['next_risk_config'],
             'native_execution_policy': native}
    validate_activation_chain(before, after, [pkt_only_bull['activation']])

    # Running again after removal raises circuit_dead_fields_nothing_to_remove.
    with pytest.raises(ValueError, match='circuit_dead_fields_nothing_to_remove'):
        circuit_dead_fields_change_document(
            pkt_only_bull['next_merged_config'],
            engineering_receipt_checksum='a' * 64,
            source_reference='board#939-again',
        )

    # Guard: raw missing bullAlignmentThreshold while merged carries it must fail closed.
    raw_missing = deepcopy(raw)
    del raw_missing['circuit']['bullAlignmentThreshold']
    with pytest.raises(ValueError, match='l4_policy_circuit_dead_fields_raw_missing:bullAlignmentThreshold'):
        prepare_policy_circuit_dead_fields_packet(
            raw_config=raw_missing,
            merged_config=merged,
            risk_config=risk,
            engineering_receipt={'card': 939},
            source_reference='board#939-missing',
        )

    # Guard: tampered activation trying to delete an active circuit field (maxPositionPct) is rejected.
    tampered_act = deepcopy(pkt_only_bull['activation'])
    tampered_act['removed_circuit_paths'] = ['maxPositionPct']
    with pytest.raises(ValueError, match='circuit_dead_fields_change'):
        expected_configuration(before, tampered_act)

    # 2. Historical replay compatibility: a board#134 activation recorded when bullAlignmentThreshold was still in KV
    #    must still validate identically without unexpectedly removing bullAlignmentThreshold at that earlier step.
    hist_raw, hist_merged, hist_risk = _v2_world()
    hist_raw['circuit']['lossGuard'] = {'scale': 0.5, 'trigger': 3}
    hist_merged['circuit']['lossGuard'] = {'scale': 0.5, 'trigger': 3}
    hist_raw['circuit']['bullAlignmentThreshold'] = 20
    hist_merged['circuit']['bullAlignmentThreshold'] = 20
    hist_next = deepcopy(hist_merged)
    del hist_next['circuit']['highVolReducedPosPct']
    del hist_next['circuit']['positionScales']['lossStreak']
    hist_activation = {
        'schema_version': CIRCUIT_DEAD_FIELDS_SCHEMA,
        'scope': 'paper',
        'maturity_transfer': False,
        'account_reset': False,
        'removed_circuit_paths': ['highVolReducedPosPct', 'positionScales.lossStreak'],
        'previous_policy_checksum': digest(hist_merged['l4Distribution']),
        'next_policy_checksum': digest(hist_merged['l4Distribution']),
        'next_policy_identity': hist_merged['l4Distribution']['opb']['approved_policy_identity'],
        'previous_circuit_checksum': digest(hist_merged['circuit']),
        'next_circuit_checksum': digest(hist_next['circuit']),
        'engineering_receipt_checksum': 'b' * 64,
        'source_reference': 'board#134-historical',
    }
    validate_activation_chain(
        {'trading_config': hist_merged, 'risk_config': hist_risk, 'native_execution_policy': native},
        {'trading_config': hist_next, 'risk_config': hist_risk, 'native_execution_policy': native},
        [hist_activation],
    )
    # And the follow-up Card #939 step can chain right after it!
    pkt_step2 = prepare_policy_circuit_dead_fields_packet(
        raw_config={**deepcopy(hist_raw), 'circuit': deepcopy(hist_next['circuit'])},
        merged_config=hist_next,
        risk_config=hist_risk,
        engineering_receipt={'card': 939},
        source_reference='board#939-after-134',
    )
    assert pkt_step2['activation']['removed_circuit_paths'] == ['bullAlignmentThreshold']
    validate_activation_chain(
        {'trading_config': hist_merged, 'risk_config': hist_risk, 'native_execution_policy': native},
        {'trading_config': pkt_step2['next_merged_config'], 'risk_config': hist_risk, 'native_execution_policy': native},
        [hist_activation, pkt_step2['activation']],
    )
