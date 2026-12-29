"""TOOL-PK: a source-only new grant continues from the live L4 policy step (S or Pk).

Runs release_admission.new_grant and activate_l4_policy prepare-change locally; KV, gcloud and the
controller configuration reader are fakes. No cloud call is made.
"""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import types

import pytest

ROOT = Path(__file__).resolve().parents[2]
for entry in (str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import release_admission as admission  # noqa: E402
import runtime_context  # noqa: E402
import services  # noqa: E402
from services import active8_nav_adoption, active8_paper_admission  # noqa: E402
from services.active8_paper_admission import runtime_configuration_identity  # noqa: E402
from services.paired_nav_journal import digest  # noqa: E402

S_KEY = admission.GRANT_PREFIX + 'r31-20261031'
P_KEYS = [S_KEY + '-p1', S_KEY + '-p2']
NEW_KEY = admission.GRANT_PREFIX + 'w-rel-20261101'
ADMISSION = {'approved_at': '2026-10-12T12:00:00Z', 'configuration': {'pinned': 'admission'}}
PIPELINE = ('m1.py', 'm2.py', 'm3.py')
# The live release's reviewed chain (its strategy_nav_source_release.json policy_activations).
LIVE_ACTIVATIONS = [{'schema_version': 'l4-policy-constraints-change-v1', 'scope': 'paper',
                     'next_policy_checksum': str(step) * 64, 'source_reference': 'r31 P' + str(step)} for step in (1, 2)]
OLD_SOURCES = {'allocator_source_identity': {'a.py': '1' * 64}, 'l3_inference_source_identity': {'b.py': '2' * 64}}
NEW_SOURCES = {'allocator_source_identity': {'a.py': '3' * 64}, 'l3_inference_source_identity': {'b.py': '2' * 64}}
FIXED_NOW = datetime(2026, 10, 28, 9, 0, tzinfo=timezone.utc)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def git(repo, *args):
    return subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


def seal(value):
    value['approval_checksum'] = digest({k: v for k, v in value.items() if k != 'approval_checksum'})
    return value


def configuration(policy, sources, owner):
    return {'trading_config': {'l4Distribution': {'policy': policy}, 'fees': {'commission': .001425}},
            'risk_config': {'position': {'maxSingleNamePct': .25}}, **deepcopy(sources),
            'native_execution_policy': {'execution_owner_version': owner,
                'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': '0'}, 'frozen_kv': {}}}


def live_grants(owner):
    """The live release: S and its staged P1, P2 (each the S grant with the next configuration)."""
    source = seal({'schema_version': 'active8-paper-runtime-approval-v1', 'admission': ADMISSION, 'scope': 'paper',
        'approved': True, 'maturity_transfer': False, 'efficacy_status': 'unproven', 'source_reference': 'S',
        'approved_at': '2026-10-27T12:00:00Z', 'configuration': configuration('S', OLD_SOURCES, owner)})
    grants = [source]
    for step in (1, 2):
        grant = deepcopy(source)
        grant['configuration']['trading_config']['l4Distribution'] = {'policy': 'P' + str(step)}
        grant['approved_l4_execution_policy_change'] = {'activation_checksums': [digest(a) for a in LIVE_ACTIVATIONS[:step]]}
        grants.append(seal(grant))
    return grants


class Release:
    """A git source whose live commit pins S (and optionally P1/P2), and HEAD changes one native input."""

    def __init__(self, tmp_path, monkeypatch, *, policy_keys=True, live_activations=LIVE_ACTIVATIONS):
        self.repo, self.monkeypatch = tmp_path / 'repo', monkeypatch
        self.repo.mkdir()
        for args in (('init', '-q'), ('config', 'user.email', 't@t'), ('config', 'user.name', 't'),
                     ('config', 'core.autocrlf', 'false')):
            git(self.repo, *args)
        # The live owner's pipeline list is parsed from the live sandbox source (train-20261219-ng).
        sandbox_src = ('def native_execution_identity(runner=None):\n'
                       "    return digest({'pipeline': {name: h(name) for name in ("
                       + ', '.join(repr(n) for n in PIPELINE) + ",)}, 'rescore': h('routers/legacy_rescore.py')})\n").encode()
        files = {'ml-controller/services/native_paper_sandbox.py': sandbox_src,
                 'ml-controller/routers/legacy_rescore.py': b'rescore = 1\n',
                 **{'ml-controller/services/' + name: b'x = 1\n' for name in PIPELINE}}
        self.prior_bundle, self.bundle = b'old bundle', b'new bundle'
        old_parts = {'bundle': sha(self.prior_bundle),
                     'pipeline': {name: sha(files['ml-controller/services/' + name]) for name in PIPELINE},
                     'private_host': sha(files['ml-controller/services/native_paper_sandbox.py']),
                     'rescore': sha(files['ml-controller/routers/legacy_rescore.py'])}
        self.old_owner = 'native-paper-v1:' + digest(old_parts)
        behavior = {'schema_version': 'native-paper-behavior-release-v1', 'execution_owner_version': self.old_owner,
                    'scope': 'paper', 'runtime_admission': S_KEY}
        if policy_keys:
            behavior['policy_runtime_admissions'] = P_KEYS
        files[admission.MANIFEST_PATHS[0]] = (json.dumps(behavior, indent=2) + '\n').encode()
        files[admission.MANIFEST_PATHS[1]] = (json.dumps({'approved_sources': {}, **(
            {'policy_activations': live_activations} if policy_keys and live_activations else {})}, indent=2) + '\n').encode()
        for path, raw in files.items():
            (self.repo / path).parent.mkdir(parents=True, exist_ok=True)
            (self.repo / path).write_bytes(raw)
        git(self.repo, 'add', '-A')
        git(self.repo, 'commit', '-qm', 'live')
        self.live = git(self.repo, 'rev-parse', 'HEAD')
        (self.repo / 'ml-controller/services/m2.py').write_bytes(b'x = 2\n')
        # HEAD's release manifest differs from the live one: the live chain is read at expected_live.
        (self.repo / admission.MANIFEST_PATHS[1]).write_bytes(b'{"approved_sources": {}}\n')
        git(self.repo, 'commit', '-qam', 'release')
        (tmp_path / 'native-paper.cjs').write_bytes(self.bundle)
        self.bundle_path = tmp_path / 'native-paper.cjs'
        self.parts = {**deepcopy(old_parts), 'bundle': sha(self.bundle)}
        self.parts['pipeline']['m2.py'] = sha(b'x = 2\n')
        self.owner = 'native-paper-v1:' + digest(self.parts)
        self.grants = live_grants(self.old_owner)
        self.kv = {S_KEY: self.grants[0], **({key: g for key, g in zip(P_KEYS, self.grants[1:])} if policy_keys else {})}
        self.reads, self.validated = [], []
        self.current = None
        self.out = tmp_path / 'admission'

    def at(self, policy):
        self.current = configuration(policy, NEW_SOURCES, self.owner)
        return self

    def kv_get(self, key):
        self.reads.append(key)
        if key in self.kv:
            value = self.kv[key]
            return value if isinstance(value, dict) and 'http_status' in value else {'http_status': 200, 'body': deepcopy(value)}
        return {'http_status': 404, 'body': None}

    def run(self, module=admission, policy_chain=None):
        native = types.ModuleType('services.native_paper_sandbox')
        native.digest = digest
        native.native_execution_identity = lambda: 'native-paper-v1:' + native.digest(deepcopy(self.parts))
        patch = self.monkeypatch
        patch.setitem(sys.modules, 'services.native_paper_sandbox', native)
        patch.setattr(services, 'native_paper_sandbox', native, raising=False)
        patch.setattr(sys, 'path', list(sys.path))
        patch.setenv('NATIVE_PAPER_RUNNER', '')
        patch.delenv('GITHUB_ACTIONS', raising=False)
        patch.setattr(runtime_context, 'kv_get', self.kv_get)
        patch.setattr(active8_nav_adoption, 'current_execution_configuration', lambda: deepcopy(self.current))
        patch.setattr(active8_paper_admission, 'validate_runtime_approval',
                      lambda grant, adm, now=None: self.validated.append((grant, adm)))
        baseline = {'source_sha': self.live, 'image': 'img@sha256:' + 'a' * 64, 'service_spec_sha256': 'b' * 64,
                    'jobs': {}, 'paper': {'source_receipt_checksum': 'c' * 64}}
        patch.setattr(module, 'runtime_baseline', lambda source, expected: deepcopy(baseline))
        patch.setattr(module, 'datetime', type('FixedClock', (datetime,), {'now': staticmethod(lambda tz=None: FIXED_NOW)}))
        return module.new_grant(self.repo, self.out, self.live, prior_bundle=self.prior_bundle,
            prior_components={'current': {'bundle': sha(self.prior_bundle)}}, new_bundle=self.bundle_path,
            release_id='w-rel-20261101', authorization='Wei go (test fixture)', review='review.md',
            policy_chain=policy_chain)

    def output(self, name):
        return json.loads((self.out / name).read_text(encoding='utf-8'))

    def manifests(self):
        services_dir = self.repo / 'ml-controller/services'
        return [json.loads((services_dir / name).read_text(encoding='utf-8')) for name in admission.MANIFESTS]


def expected_manifest(prior, current):
    """The release manifest exactly as the pre-TOOL-PK new_grant builds it from `prior`."""
    manifest = dict(schema_version='strategy-nav-source-release-v1', scope='paper', source_equivalence=False,
        maturity_transfer=False, production_baseline_verified=True, production_baseline_source=None,
        production_baseline_receipt_checksum='c' * 64, prior_approval_checksum=prior['approval_checksum'],
        prior_configuration_checksum=digest(runtime_configuration_identity(prior['configuration'])),
        approved_sources={k: current[k] for k in admission.SOURCE_ONLY_SECTIONS}, execution_owner_version=None,
        review='review.md')
    return manifest


@pytest.mark.parametrize('staged_policy_keys', [False, True])
def test_new_grant_in_the_source_state_keeps_s_as_prior(tmp_path, monkeypatch, staged_policy_keys):
    release = Release(tmp_path, monkeypatch, policy_keys=staged_policy_keys).at('S')
    receipt = release.run()
    source = release.grants[0]
    grant, behavior, manifest = release.output('source-grant.json'), *release.manifests()
    assert receipt['prior_key'] == S_KEY and receipt['live_step'] == 0 and receipt['new_key'] == NEW_KEY
    assert receipt['prior_approval_checksum'] == source['approval_checksum']
    assert grant['prior_runtime_approval'] == source and grant['configuration'] == release.current
    assert {k: grant[k] for k in ('schema_version', 'admission', 'scope', 'approved', 'maturity_transfer',
            'efficacy_status', 'source_reference', 'approved_at')} == {
        'schema_version': source['schema_version'], 'admission': ADMISSION, 'scope': 'paper', 'approved': True,
        'maturity_transfer': False, 'efficacy_status': 'unproven', 'source_reference': 'Wei go (test fixture)',
        'approved_at': FIXED_NOW.isoformat()}
    assert grant['approval_checksum'] == digest({k: v for k, v in grant.items() if k != 'approval_checksum'})
    assert grant['approved_strategy_nav_source_change'] == {'release_manifest_checksum': digest(manifest)}
    expected = expected_manifest(source, release.current)
    expected.update(production_baseline_source=release.live, execution_owner_version=release.owner)
    assert manifest == expected
    assert behavior['runtime_admission'] == NEW_KEY and behavior['execution_owner_version'] == release.owner
    assert 'policy_runtime_admissions' not in behavior and 'policy_activations' not in manifest
    delta = release.output('identity-delta.json')
    assert delta['live_step'] == 0 and delta['prior_key'] == S_KEY
    assert delta['allocator_and_l3']['allocator_source_identity'] == {'a.py': {'previous': '1' * 64, 'approved': '3' * 64}}
    assert delta['previous_native_owner'] == release.old_owner and delta['new_native_owner'] == release.owner
    assert release.validated == [(grant, ADMISSION)]
    live = [S_KEY, *P_KEYS] if staged_policy_keys else [S_KEY]
    # Each live grant read once, then the new key; the drift recheck reads them all again.
    assert release.reads == [*live, NEW_KEY, *live, NEW_KEY]


def test_new_grant_continues_from_the_activated_policy_step(tmp_path, monkeypatch):
    release = Release(tmp_path, monkeypatch).at('P2')
    receipt = release.run()
    p2 = release.grants[2]
    grant, behavior, manifest = release.output('source-grant.json'), *release.manifests()
    assert receipt['prior_key'] == P_KEYS[1] and receipt['live_step'] == 2
    assert receipt['prior_approval_checksum'] == p2['approval_checksum']
    assert grant['prior_runtime_approval'] == p2 and grant['admission'] == p2['admission']
    assert grant['configuration']['trading_config']['l4Distribution'] == {'policy': 'P2'}
    assert 'approved_l4_execution_policy_change' not in grant
    assert manifest['prior_approval_checksum'] == p2['approval_checksum']
    assert manifest['prior_configuration_checksum'] == digest(runtime_configuration_identity(p2['configuration']))
    # The r31 P1/P2 grants are bound to the r31 manifest: the new release must not name them.
    assert 'policy_runtime_admissions' not in behavior and behavior['runtime_admission'] == NEW_KEY
    delta = release.output('identity-delta.json')
    assert delta['live_step'] == 2 and delta['prior_key'] == P_KEYS[1]
    assert release.reads == [S_KEY, *P_KEYS, NEW_KEY, S_KEY, *P_KEYS, NEW_KEY]


@pytest.mark.parametrize('case,error', [
    ('drift', 'live_step_unmatched'),            # KV holds a configuration no live grant pins
    ('drift_without_policy_keys', 'live_step_unmatched'),
    ('unstaged', 'live_step_unmatched'),         # KV at P2 but the P2 grant was never staged
    ('ambiguous', 'live_step_ambiguous:1,2'),    # two live grants pin the same configuration
    ('unreadable', 'live_policy_grant_unreadable:' + P_KEYS[0]),
    ('source_missing', 'live_paper_grant_missing'),
    ('source_invalid', 'live_paper_grant_invalid'),
])
def test_new_grant_fails_closed_without_exactly_one_live_step(tmp_path, monkeypatch, case, error):
    release = Release(tmp_path, monkeypatch, policy_keys=case != 'drift_without_policy_keys')
    release.at('X' if case.startswith('drift') else 'S' if case.startswith('source') else 'P2')
    if case == 'unstaged':
        del release.kv[P_KEYS[1]]
    elif case == 'ambiguous':
        p1 = release.kv[P_KEYS[0]]
        p1['configuration']['trading_config']['l4Distribution'] = {'policy': 'P2'}
        seal(p1)
    elif case == 'unreadable':
        release.kv[P_KEYS[0]] = {'http_status': 500, 'body': None}
    elif case == 'source_missing':
        del release.kv[S_KEY]
    elif case == 'source_invalid':
        release.kv[S_KEY]['efficacy_status'] = 'proven'
        seal(release.kv[S_KEY])
    before = [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS]
    with pytest.raises(RuntimeError, match='^' + error + '$'):
        release.run()
    assert not release.out.exists() and NEW_KEY not in release.reads
    assert [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS] == before


@pytest.mark.parametrize('live,continued,policy,ok', [
    ('P2', 2, 'P2', True),     # chain continued from the live step
    ('S', None, 'S', True),    # a chain prepared from S at k=0
    ('P2', 1, 'P2', False),    # --step names another step than the live one
    ('P2', None, 'P2', False),  # a fresh chain while P2 is live
    ('S', 1, 'S', False),      # a continued chain while S is live
    ('P2', 2, 'P1', False),    # first packet does not start from the live policy
])
def test_new_grant_binds_the_release_chain_to_the_live_step(tmp_path, monkeypatch, live, continued, policy, ok):
    release = Release(tmp_path, monkeypatch).at(live)
    packet = {'activation': {'schema_version': 'l4-policy-constraints-change-v1',
                             'previous_policy_checksum': digest({'policy': policy})},
              'rollback_risk_config': deepcopy(release.current['risk_config'])}
    if continued:
        packet['continued_from'] = {'step': continued, 'activation_checksum': digest(LIVE_ACTIVATIONS[continued - 1])}
    (tmp_path / 'policy-chain.json').write_text(json.dumps([packet]), encoding='utf-8')
    if not ok:
        with pytest.raises(RuntimeError, match='^policy_chain_does_not_start_at_live_step$'):
            release.run(policy_chain=tmp_path / 'policy-chain.json')
        assert not release.out.exists()
        return
    receipt = release.run(policy_chain=tmp_path / 'policy-chain.json')
    behavior, manifest = release.manifests()
    assert receipt['policy_keys'] == [NEW_KEY + '-p1'] and receipt['live_step'] == (2 if live == 'P2' else 0)
    assert behavior['policy_runtime_admissions'] == [NEW_KEY + '-p1']
    assert manifest['policy_activations'] == [packet['activation']]


@pytest.mark.parametrize('start', ['live_chain', 'other_chain', 'no_checksum', 'live_chain_short', 'no_live_chain'])
def test_continued_chain_must_start_from_the_live_release_chain(tmp_path, monkeypatch, start):
    live_activations = {'live_chain_short': LIVE_ACTIVATIONS[:1], 'no_live_chain': []}.get(start, LIVE_ACTIVATIONS)
    release = Release(tmp_path, monkeypatch, live_activations=live_activations).at('P2')
    # Another chain whose step 2 reaches the same l4 / risk but through a different reviewed activation.
    other = {**LIVE_ACTIVATIONS[1], 'source_reference': 'another chain, same P2 policy'}
    continued = {'step': 2, 'activation_checksum': digest(LIVE_ACTIVATIONS[1] if start == 'live_chain' else other)}
    if start == 'no_checksum':
        del continued['activation_checksum']
    packet = {'activation': {'schema_version': 'l4-policy-constraints-change-v1',
                             'previous_policy_checksum': digest({'policy': 'P2'})},
              'rollback_risk_config': deepcopy(release.current['risk_config']), 'continued_from': continued}
    (tmp_path / 'policy-chain.json').write_text(json.dumps([packet]), encoding='utf-8')
    before = [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS]
    if start != 'live_chain':
        with pytest.raises(RuntimeError, match='^policy_chain_not_continued_from_live_release_chain$'):
            release.run(policy_chain=tmp_path / 'policy-chain.json')
        assert not release.out.exists()
        assert [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS] == before
        return
    receipt = release.run(policy_chain=tmp_path / 'policy-chain.json')
    assert receipt['live_step'] == 2 and receipt['prior_key'] == P_KEYS[1]
    assert release.manifests()[1]['policy_activations'] == [packet['activation']]


def test_live_step_match_ignores_only_the_source_only_fields():
    owner = 'native-paper-v1:' + '0' * 64
    grants = live_grants(owner)
    reads = {key: {'http_status': 200, 'body': g} for key, g in zip([S_KEY, *P_KEYS], grants)}
    after = runtime_configuration_identity(configuration('P1', NEW_SOURCES, 'native-paper-v1:' + '9' * 64))
    assert admission.match_live_step([S_KEY, *P_KEYS], reads, after, runtime_configuration_identity, digest) == 1
    after['risk_config']['position']['maxSingleNamePct'] = .3
    with pytest.raises(RuntimeError, match='live_step_unmatched'):
        admission.match_live_step([S_KEY, *P_KEYS], reads, after, runtime_configuration_identity, digest)


# --- activate_l4_policy prepare-change --continue-from -------------------------------------------

def old_chain():
    """The live release's chain: P1 = v1 -> v2 owner move, P2 = a constraints change."""
    from services.l4_release_packet import S_ALLOCATOR_RETURN_HISTORY_LOOKBACK, prepare_policy_change_packet, prepare_policy_v2_packet
    from test_strategy_nav_runtime_approval import RISK_DEFAULTS, V1_POLICY
    raw = {'l4Distribution': deepcopy(V1_POLICY), 'position': {'maxPctOfPortfolio': .25, 'maxPositions': 5},
           'circuit': {'maxPositionPct': .08, 'highVolReducedPosPct': .04}, 'fees': {'commission': .001425}}
    risk = {'system': {'killSwitch': False}, 'portfolio': {'dailyPnlLossLimitPct': -.03},
            'position': {'maxSingleNamePct': .25, 'maxPerSector': 2, 'correlationThreshold': .65,
                         'correlationWindow': 60}, 'order': {}}
    first = prepare_policy_v2_packet(raw_config=raw, merged_config=deepcopy(raw), risk_config=risk,
        risk_defaults=RISK_DEFAULTS, lookback=S_ALLOCATOR_RETURN_HISTORY_LOOKBACK, cost_objective='single_side_v1',
        engineering_receipt={'receipt': 'p1'}, source_reference='test-only r31 P1')
    second = prepare_policy_change_packet(first, changes={'cost_objective': 'entry_round_trip_v1'},
        engineering_receipt={'receipt': 'p2'}, source_reference='test-only r31 P2')
    return [first, second]


def activate(monkeypatch, tmp_path, *args):
    import activate_l4_policy
    fake = types.ModuleType('runtime_context')
    fake.load_environment = lambda: {'source_sha': 'e' * 40}
    for name in ('kv_get', 'request', 'worker', 'gc'):
        setattr(fake, name, lambda *a, **kw: pytest.fail('prepare-change must not call ' + name))
    monkeypatch.setitem(sys.modules, 'runtime_context', fake)
    monkeypatch.setattr(sys, 'path', list(sys.path))
    monkeypatch.setenv('CLOUDSDK_PYTHON', sys.executable)
    (tmp_path / 'receipt.json').write_text('{"receipt": "w-rel"}', encoding='utf-8')
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', *args, '--workspace-root', str(tmp_path),
        '--engineering-receipt', str(tmp_path / 'receipt.json'), '--source-reference', 'test-only W-REL'])
    activate_l4_policy.main()


@pytest.mark.parametrize('step,change', [(1, 'entry_round_trip_v1'), (2, 'single_side_v1')])
def test_prepare_change_continues_a_new_chain_from_the_live_step(tmp_path, monkeypatch, step, change):
    from services.l4_policy_activation import chain_states
    chain = old_chain()
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    out = tmp_path / 'w-rel'
    activate(monkeypatch, tmp_path, 'prepare-change', '--out', str(out), '--continue-from',
             str(tmp_path / 'r31-chain.json'), '--step', str(step), '--set', 'cost_objective="' + change + '"')
    new = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    pk = chain[step - 1]
    assert len(new) == 1
    assert new[0]['rollback_config'] == pk['next_config'] and new[0]['rollback_risk_config'] == pk['next_risk_config']
    assert new[0]['activation']['previous_policy_checksum'] == digest(pk['next_merged_config']['l4Distribution'])
    assert new[0]['next_merged_config']['l4Distribution']['constraints']['cost_objective'] == change
    # The new chain's S state is the old chain's state k.
    assert chain_states(new)[0] == chain_states(chain)[step]
    assert new[0]['continued_from'] == {'step': step, 'activation_checksum': digest(pk['activation']),
        'policy_chain_sha256': sha((tmp_path / 'r31-chain.json').read_bytes())}
    assert new[0]['controller_source_sha'] == 'e' * 40
    # A further prepare-change extends the new chain from its own end, still linked.
    activate(monkeypatch, tmp_path, 'prepare-change', '--out', str(out), '--set', 'risk_aversion=3.0')
    extended = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert extended[0] == new[0] and len(chain_states(extended)) == 3


@pytest.mark.parametrize('args,error', [
    (['--step', '1'], '--continue-from and --step go together'),
    (['--continue-from', 'CHAIN'], '--continue-from and --step go together'),
    (['--continue-from', 'CHAIN', '--step', '0'], '--step must name a packet'),
    (['--continue-from', 'CHAIN', '--step', '3'], '--step must name a packet'),
    (['--continue-from', 'CHAIN', '--step', '1', 'EXISTS'], 'policy-chain.json exists'),
])
def test_prepare_change_continue_from_refuses_unbound_input(tmp_path, monkeypatch, args, error):
    (tmp_path / 'chain.json').write_text(json.dumps(old_chain()), encoding='utf-8')
    out = tmp_path / 'w-rel'
    if 'EXISTS' in args:
        out.mkdir()
        (out / 'policy-chain.json').write_text('[]', encoding='utf-8')
    args = [str(tmp_path / 'chain.json') if a == 'CHAIN' else a for a in args if a != 'EXISTS']
    with pytest.raises(SystemExit, match=error):
        activate(monkeypatch, tmp_path, 'prepare-change', '--out', str(out), *args, '--set', 'risk_aversion=3.0')


def test_continue_from_refuses_a_chain_whose_links_do_not_connect(tmp_path, monkeypatch):
    chain = old_chain()
    chain[1]['rollback_config'] = deepcopy(chain[0]['rollback_config'])
    (tmp_path / 'chain.json').write_text(json.dumps(chain), encoding='utf-8')
    with pytest.raises(ValueError, match='chain_not_linked'):
        activate(monkeypatch, tmp_path, 'prepare-change', '--out', str(tmp_path / 'w-rel'), '--continue-from',
                 str(tmp_path / 'chain.json'), '--step', '2', '--set', 'risk_aversion=3.0')


def test_continue_from_is_refused_outside_prepare_change(tmp_path, monkeypatch):
    with pytest.raises(SystemExit, match='with prepare-change / prepare-risk / prepare-risk-nested-add / prepare-risk-retired-remove / prepare-risk-value / prepare-opb / prepare-fees / prepare-position / prepare-swing-entry / prepare-swing-entry-value / prepare-allocation / prepare-circuit-scales / prepare-circuit-dead-fields / prepare-intraday-dead-fields / prepare-adaptive-meta / prepare-drawdown-halt / prepare-covariance-estimator / prepare-delisting-auto-sell only'):
        activate(monkeypatch, tmp_path, 'grant', '--out', str(tmp_path / 'w-rel'), '--continue-from',
                 str(tmp_path / 'chain.json'), '--step', '1')


# --- K20 G0b: prepare-risk (risk-only P1) ---------------------------------------------------------

def test_prepare_risk_continues_a_new_chain_from_the_live_step_and_admission_binds_it(tmp_path, monkeypatch):
    from services.l4_policy_activation import RISK_SCHEMA, chain_states
    chain = old_chain()
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    out = tmp_path / 'slice-a'
    activate(monkeypatch, tmp_path, 'prepare-risk', '--out', str(out), '--continue-from',
             str(tmp_path / 'r31-chain.json'), '--step', '2', '--risk-set', 'position.minCorrelationOverlap=20')
    new = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    p2 = chain[1]
    assert len(new) == 1 and new[0]['activation']['schema_version'] == RISK_SCHEMA
    assert new[0]['write_order'] == new[0]['rollback_order'] == ['trading:risk_config']
    assert new[0]['next_config'] == new[0]['rollback_config'] == p2['next_config']
    assert new[0]['next_risk_config']['position'] == {**p2['next_risk_config']['position'], 'minCorrelationOverlap': 20}
    assert new[0]['activation']['previous_policy_checksum'] == digest(p2['next_merged_config']['l4Distribution'])
    assert chain_states(new)[0] == chain_states(chain)[2]
    assert new[0]['continued_from']['step'] == 2
    with pytest.raises(ValueError, match='risk_field_present'):
        activate(monkeypatch, tmp_path, 'prepare-risk', '--out', str(out), '--risk-set', 'position.maxSingleNamePct=0.3')


def test_admission_binds_a_risk_only_first_packet_to_the_live_step(tmp_path, monkeypatch):
    from services.l4_policy_activation import RISK_SCHEMA
    release = Release(tmp_path, monkeypatch).at('P2')
    packet = {'activation': {'schema_version': RISK_SCHEMA, 'previous_policy_checksum': digest({'policy': 'P2'})},
              'rollback_risk_config': deepcopy(release.current['risk_config']),
              'continued_from': {'step': 2, 'activation_checksum': digest(LIVE_ACTIVATIONS[1])}}
    (tmp_path / 'policy-chain.json').write_text(json.dumps([packet]), encoding='utf-8')
    receipt = release.run(policy_chain=tmp_path / 'policy-chain.json')
    assert receipt['live_step'] == 2 and release.manifests()[1]['policy_activations'] == [packet['activation']]


# --- OPB v2 -> v3: prepare-opb (P1 = the v3 OPB block, S = the live v2 policy) ---------------------

def opb_file(tmp_path, text=None, name='opb-v3.json'):
    from test_strategy_nav_runtime_approval import V3_OPB
    path = tmp_path / name
    path.write_text(json.dumps(V3_OPB, indent=2) if text is None else text, encoding='utf-8')
    return path


def test_prepare_opb_continues_a_new_chain_from_the_live_step(tmp_path, monkeypatch):
    from services.l4_opb_selection import is_v3
    from services.l4_policy_activation import OPB_CHANGE_SCHEMA, chain_states
    from test_strategy_nav_runtime_approval import V3_OPB
    chain = old_chain()
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    out, path = tmp_path / 'opb', opb_file(tmp_path)
    activate(monkeypatch, tmp_path, 'prepare-opb', '--out', str(out), '--continue-from',
             str(tmp_path / 'r31-chain.json'), '--step', '2', '--opb-file', str(path))
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    p2 = chain[1]
    assert packet['activation']['schema_version'] == OPB_CHANGE_SCHEMA and packet['activation']['opb'] == V3_OPB
    assert packet['write_order'] == packet['rollback_order'] == ['trading:config']
    assert packet['rollback_config'] == p2['next_config'] and packet['next_risk_config'] == p2['next_risk_config']
    assert packet['activation']['previous_policy_checksum'] == digest(p2['next_merged_config']['l4Distribution'])
    assert is_v3(packet['next_config']['l4Distribution']) and is_v3(packet['next_merged_config']['l4Distribution'])
    # The v2 -> v3 record is derived from the live step's v2 policy, not taken from the file.
    migration = packet['next_merged_config']['l4Distribution']['opb']['migration']
    assert migration['source_policy_identity'] == p2['next_merged_config']['l4Distribution']['opb']['approved_policy_identity']
    assert migration['replaced_v2_arms'] == p2['next_merged_config']['l4Distribution']['opb']['arms']
    assert 'migration' not in packet['activation']['opb']
    assert chain_states([packet])[0] == chain_states(chain)[2]
    assert packet['continued_from']['step'] == 2 and packet['opb_file_sha256'] == sha(path.read_bytes())
    assert packet['controller_source_sha'] == 'e' * 40


def test_admission_binds_an_opb_schema_change_first_packet_to_the_live_step(tmp_path, monkeypatch):
    from services.l4_policy_activation import OPB_CHANGE_SCHEMA
    release = Release(tmp_path, monkeypatch).at('P2')
    synthetic = {'activation': {'schema_version': OPB_CHANGE_SCHEMA, 'previous_policy_checksum': digest({'policy': 'P2'})},
                 'rollback_risk_config': deepcopy(release.current['risk_config']),
                 'continued_from': {'step': 2, 'activation_checksum': digest(LIVE_ACTIVATIONS[1])}}
    (tmp_path / 'policy-chain.json').write_text(json.dumps([synthetic]), encoding='utf-8')
    receipt = release.run(policy_chain=tmp_path / 'policy-chain.json')
    assert receipt['live_step'] == 2 and receipt['policy_keys'] == [NEW_KEY + '-p1']
    assert release.manifests()[1]['policy_activations'] == [synthetic['activation']]


def test_prepare_opb_first_link_reads_the_live_step_and_writes_nothing(tmp_path, monkeypatch):
    import activate_l4_policy
    from services import worker_config_client
    from services.l4_opb_selection import is_v3
    chain = old_chain()
    raw, merged, risk = chain[1]['next_config'], chain[1]['next_merged_config'], chain[1]['next_risk_config']
    reads = []

    def kv_get(key):
        reads.append(key)
        return {'http_status': 200, 'body': deepcopy({'trading:config': raw, 'trading:risk_config': risk}[key])}
    fake = types.ModuleType('runtime_context')
    fake.load_environment = lambda: {'source_sha': 'e' * 40}
    fake.kv_get = kv_get
    for name in ('request', 'worker', 'gc'):
        setattr(fake, name, lambda *a, **kw: pytest.fail('prepare-opb must not call ' + name))
    monkeypatch.setitem(sys.modules, 'runtime_context', fake)
    monkeypatch.setattr(worker_config_client, 'load_active_trading_config', lambda *a, **kw: deepcopy(merged))
    monkeypatch.setattr(sys, 'path', list(sys.path))
    monkeypatch.setenv('CLOUDSDK_PYTHON', sys.executable)
    (tmp_path / 'receipt.json').write_text('{"receipt": "opb"}', encoding='utf-8')
    out = tmp_path / 'opb'
    monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', 'prepare-opb', '--workspace-root', str(tmp_path),
        '--out', str(out), '--opb-file', str(opb_file(tmp_path)), '--engineering-receipt', str(tmp_path / 'receipt.json'),
        '--source-reference', 'test-only opb'])
    activate_l4_policy.main()
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['rollback_config'] == raw and packet['rollback_risk_config'] == risk and 'continued_from' not in packet
    assert is_v3(packet['next_config']['l4Distribution'])
    assert reads == ['trading:config', 'trading:risk_config', 'trading:config', 'trading:risk_config']


def test_prepare_opb_refuses_a_block_that_writes_its_own_migration(tmp_path, monkeypatch):
    from test_strategy_nav_runtime_approval import V3_OPB
    (tmp_path / 'chain.json').write_text(json.dumps(old_chain()), encoding='utf-8')
    text = json.dumps({**V3_OPB, 'migration': {'source_policy_identity': 'b' * 64}})
    with pytest.raises(ValueError, match='opb_change_unknown_or_derived_field'):
        activate(monkeypatch, tmp_path, 'prepare-opb', '--out', str(tmp_path / 'opb'), '--continue-from',
                 str(tmp_path / 'chain.json'), '--step', '2', '--opb-file', str(opb_file(tmp_path, text)))
    assert not (tmp_path / 'opb' / 'policy-chain.json').exists()


@pytest.mark.parametrize('text,error', [
    (None, None),
    ('{"schema_version": "l4-opb-selection-arms-v3", "schema_version": "l4-opb-selection-arms-v3"}', 'duplicate key'),
    ('{"family_error_rate": NaN}', 'non-finite number NaN'),
    ('{"critical_value_simulations": Infinity}', 'non-finite number Infinity')])
def test_prepare_opb_reads_the_block_strictly(tmp_path, monkeypatch, text, error):
    from test_strategy_nav_runtime_approval import V3_OPB
    chain = old_chain()
    (tmp_path / 'chain.json').write_text(json.dumps(chain), encoding='utf-8')
    if text is None:   # a block missing one knob is refused by the transform, nothing defaulted
        text = json.dumps({k: v for k, v in V3_OPB.items() if k != 'hac_lag_sessions'})
        expected, kind = 'opb_change_field_missing:hac_lag_sessions', ValueError
    else:
        expected, kind = error, SystemExit
    with pytest.raises(kind, match=expected):
        activate(monkeypatch, tmp_path, 'prepare-opb', '--out', str(tmp_path / 'opb'), '--continue-from',
                 str(tmp_path / 'chain.json'), '--step', '2', '--opb-file', str(opb_file(tmp_path, text)))
    assert not (tmp_path / 'opb' / 'policy-chain.json').exists()


@pytest.mark.parametrize('command,with_file', [('prepare-opb', False), ('prepare-change', True), ('grant', True)])
def test_opb_file_goes_with_prepare_opb_only(tmp_path, monkeypatch, command, with_file):
    args = ['--opb-file', str(opb_file(tmp_path))] if with_file else []
    with pytest.raises(SystemExit, match='--opb-file goes with prepare-opb'):
        activate(monkeypatch, tmp_path, command, '--out', str(tmp_path / 'opb'), *args)


# PAPER-EXEC-FILL-GAP (c): the odd-lot quote age moved to KV; the Worker variable is retired.
ODD = 'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS'


def pin_retired_variable(release, live_value):
    """Every live grant pins ODD=10000; the Worker reports `live_value` (None: already deployed without it)."""
    for grant in release.grants:
        grant['configuration']['native_execution_policy']['variables'][ODD] = '10000'
        seal(grant)
    if live_value is not None:
        release.current['native_execution_policy']['variables'][ODD] = live_value
    return release


def validate(release, monkeypatch, grant, manifest):
    from services import paired_nav_collection, paired_nav_recommendation_path, strategy_nav_runtime_approval
    monkeypatch.setattr(strategy_nav_runtime_approval, '_release_manifest', lambda: deepcopy(manifest))
    monkeypatch.setattr(paired_nav_collection, 'allocator_source_identity',
                        lambda: deepcopy(NEW_SOURCES['allocator_source_identity']))
    monkeypatch.setattr(paired_nav_recommendation_path, 'recommendation_source_identity',
                        lambda: deepcopy(NEW_SOURCES['l3_inference_source_identity']))
    return strategy_nav_runtime_approval.validate_source_release(grant, ADMISSION, now=FIXED_NOW)


def resealed(grant, manifest):
    grant['approved_strategy_nav_source_change'] = {'release_manifest_checksum': digest(manifest)}
    return seal(grant)


@pytest.mark.parametrize('live_value', ['10000', None])   # Worker not yet deployed / already deployed
def test_new_grant_retires_the_odd_lot_quote_age_variable(tmp_path, monkeypatch, live_value):
    release = pin_retired_variable(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), live_value)
    receipt = release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    assert receipt['prior_key'] == S_KEY
    # The grant pins the post-deploy Worker: the variable is gone, nothing else moved.
    assert ODD not in grant['configuration']['native_execution_policy']['variables']
    assert grant['configuration']['native_execution_policy']['variables'] == {'LIVE_EXECUTION_CLIENT_ENABLED': '0'}
    assert grant['prior_runtime_approval']['configuration']['native_execution_policy']['variables'][ODD] == '10000'
    assert manifest['retired_execution_variables'] == {ODD: '10000'}
    assert validate(release, monkeypatch, grant, manifest) == grant


def test_new_grant_without_a_pinned_variable_declares_no_retirement(tmp_path, monkeypatch):
    release = Release(tmp_path, monkeypatch, policy_keys=False).at('S')
    release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    assert 'retired_execution_variables' not in manifest
    assert validate(release, monkeypatch, grant, manifest) == grant


def test_new_grant_rejects_a_changed_value_of_the_retired_variable(tmp_path, monkeypatch):
    release = pin_retired_variable(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), '20000')
    with pytest.raises(RuntimeError, match='^live_step_unmatched$'):
        release.run()
    assert not release.out.exists()


@pytest.mark.parametrize('case', ['still_pinned', 'other_variable', 'other_value', 'empty', 'undeclared'])
def test_source_release_accepts_only_the_exact_declared_retirement(tmp_path, monkeypatch, case):
    release = pin_retired_variable(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), '10000')
    release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    variables = grant['configuration']['native_execution_policy']['variables']
    if case == 'still_pinned':        # declared, but the grant still carries the variable
        variables[ODD] = '10000'
    elif case == 'other_variable':    # a declaration outside the reviewed list
        manifest['retired_execution_variables'] = {ODD: '10000', 'LIVE_EXECUTION_CLIENT_ENABLED': '0'}
        del variables['LIVE_EXECUTION_CLIENT_ENABLED']
    elif case == 'other_value':
        manifest['retired_execution_variables'] = {ODD: '20000'}
    elif case == 'empty':
        manifest['retired_execution_variables'] = {}
    elif case == 'undeclared':        # the variable is dropped with no declaration
        del manifest['retired_execution_variables']
    resealed(grant, manifest)
    error = ('strategy_nav_runtime_economic_configuration_changed' if case == 'undeclared'
             else 'strategy_nav_runtime_source_release_invalid')
    with pytest.raises(RuntimeError, match='^' + error + '$'):
        validate(release, monkeypatch, grant, manifest)


@pytest.mark.parametrize('case', ['unlisted_variable', 'empty_list'])
def test_new_grant_blocks_a_dropped_variable_without_a_reviewed_retirement(tmp_path, monkeypatch, case):
    """The retirement is not a general exemption: a Worker variable dropped without an entry in
    RETIRED_EXECUTION_VARIABLES fails the re-pin; only the listed exact value passes (test above)."""
    from services import strategy_nav_runtime_approval
    release = Release(tmp_path, monkeypatch, policy_keys=False).at('S')
    if case == 'unlisted_variable':
        name = 'FINLAB_L5_MAX_SPREAD_PCT'
        for grant in release.grants:
            grant['configuration']['native_execution_policy']['variables'][name] = '0.5'
            seal(grant)
    else:
        pin_retired_variable(release, None)
        monkeypatch.setattr(strategy_nav_runtime_approval, 'RETIRED_EXECUTION_VARIABLES', {})
    before = [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS]
    with pytest.raises(RuntimeError, match='^live_step_unmatched$'):
        release.run()
    assert not release.out.exists() and NEW_KEY not in release.reads
    assert [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS] == before


# train-20261220-ng: #724 retired the native LLM debate runtime; the Worker no longer reads this frozen KV key.
DEBATE = 'ml:config.debate_max_rounds'


def pin_retired_frozen_key(release, live_present):
    """Every live grant pins DEBATE=None; the Worker context still carries it (pre-deploy) or not (post-deploy)."""
    for grant in release.grants:
        grant['configuration']['native_execution_policy']['frozen_kv'][DEBATE] = None
        seal(grant)
    if live_present:
        release.current['native_execution_policy']['frozen_kv'][DEBATE] = None
    return release


@pytest.mark.parametrize('live_present', [True, False])   # Worker not yet deployed / already deployed
def test_new_grant_retires_the_debate_rounds_frozen_key(tmp_path, monkeypatch, live_present):
    release = pin_retired_frozen_key(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), live_present)
    receipt = release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    assert receipt['prior_key'] == S_KEY
    # The grant pins the post-deploy Worker context: the key is gone, nothing else moved.
    assert grant['configuration']['native_execution_policy']['frozen_kv'] == {}
    assert DEBATE in grant['prior_runtime_approval']['configuration']['native_execution_policy']['frozen_kv']
    assert manifest['retired_frozen_kv'] == {DEBATE: None}
    assert 'retired_execution_variables' not in manifest
    assert validate(release, monkeypatch, grant, manifest) == grant


def test_new_grant_without_a_pinned_frozen_key_declares_no_frozen_retirement(tmp_path, monkeypatch):
    release = Release(tmp_path, monkeypatch, policy_keys=False).at('S')
    release.run()
    _, manifest = release.manifests()
    assert 'retired_frozen_kv' not in manifest


def test_new_grant_rejects_a_changed_value_of_the_retired_frozen_key(tmp_path, monkeypatch):
    release = pin_retired_frozen_key(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), False)
    release.current['native_execution_policy']['frozen_kv'][DEBATE] = '3'
    with pytest.raises(RuntimeError, match='^live_step_unmatched$'):
        release.run()
    assert not release.out.exists()


@pytest.mark.parametrize('case', ['still_pinned', 'other_key', 'other_value', 'empty', 'undeclared'])
def test_source_release_accepts_only_the_exact_declared_frozen_retirement(tmp_path, monkeypatch, case):
    release = pin_retired_frozen_key(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), True)
    release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    frozen = grant['configuration']['native_execution_policy']['frozen_kv']
    if case == 'still_pinned':        # declared, but the grant still carries the key
        frozen[DEBATE] = None
    elif case == 'other_key':         # a declaration outside the reviewed list
        manifest['retired_frozen_kv'] = {DEBATE: None, 'ml:config': None}
    elif case == 'other_value':
        manifest['retired_frozen_kv'] = {DEBATE: '3'}
    elif case == 'empty':
        manifest['retired_frozen_kv'] = {}
    elif case == 'undeclared':        # the key is dropped with no declaration
        del manifest['retired_frozen_kv']
    resealed(grant, manifest)
    error = ('strategy_nav_runtime_economic_configuration_changed' if case == 'undeclared'
             else 'strategy_nav_runtime_source_release_invalid')
    with pytest.raises(RuntimeError, match='^' + error + '$'):
        validate(release, monkeypatch, grant, manifest)


def test_new_grant_blocks_a_dropped_frozen_key_without_a_reviewed_retirement(tmp_path, monkeypatch):
    """Not a general exemption: a frozen KV key dropped without an entry in RETIRED_FROZEN_KV fails the re-pin."""
    from services import strategy_nav_runtime_approval
    release = pin_retired_frozen_key(Release(tmp_path, monkeypatch, policy_keys=False).at('S'), False)
    monkeypatch.setattr(strategy_nav_runtime_approval, 'RETIRED_FROZEN_KV', {})
    before = [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS]
    with pytest.raises(RuntimeError, match='^live_step_unmatched$'):
        release.run()
    assert not release.out.exists() and NEW_KEY not in release.reads
    assert [(release.repo / 'ml-controller/services' / name).read_bytes() for name in admission.MANIFESTS] == before


def test_new_grant_continues_from_a_policy_step_with_the_retired_frozen_key(tmp_path, monkeypatch):
    """CR r1 Should 1: with staged policy grants, the live-step match still finds exactly the activated step."""
    release = pin_retired_frozen_key(Release(tmp_path, monkeypatch).at('P2'), False)
    receipt = release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    assert receipt['prior_key'] == P_KEYS[1] and receipt['live_step'] == 2
    assert DEBATE not in grant['configuration']['native_execution_policy']['frozen_kv']
    assert manifest['retired_frozen_kv'] == {DEBATE: None}


def test_live_step_match_restores_only_the_declared_frozen_key():
    owner = 'native-paper-v1:' + '0' * 64
    grants = live_grants(owner)
    for grant in grants:
        grant['configuration']['native_execution_policy']['frozen_kv'][DEBATE] = None
    reads = {key: {'http_status': 200, 'body': g} for key, g in zip([S_KEY, *P_KEYS], grants)}
    after = runtime_configuration_identity(configuration('S', NEW_SOURCES, 'native-paper-v1:' + '9' * 64))
    assert admission.match_live_step([S_KEY, *P_KEYS], reads, after, runtime_configuration_identity, digest) == 0
    for grant in grants:   # any other dropped frozen key is drift
        grant['configuration']['native_execution_policy']['frozen_kv']['ml:config.other'] = None
    with pytest.raises(RuntimeError, match='live_step_unmatched'):
        admission.match_live_step([S_KEY, *P_KEYS], reads, after, runtime_configuration_identity, digest)


def test_new_grant_rejects_a_prior_pin_of_another_value_for_the_retired_frozen_key(tmp_path, monkeypatch):
    """The prior grant pinned DEBATE='3' and the Worker no longer reads it: not the reviewed retirement."""
    release = Release(tmp_path, monkeypatch, policy_keys=False).at('S')
    for grant in release.grants:
        grant['configuration']['native_execution_policy']['frozen_kv'][DEBATE] = '3'
        seal(grant)
    with pytest.raises(RuntimeError, match='^live_step_unmatched$'):
        release.run()
    assert not release.out.exists()


def test_source_release_rejects_another_frozen_key_dropped_next_to_the_declared_one(tmp_path, monkeypatch):
    release = Release(tmp_path, monkeypatch, policy_keys=False).at('S')
    for grant in release.grants:
        grant['configuration']['native_execution_policy']['frozen_kv'].update({DEBATE: None, 'ml:config': '{}'})
        seal(grant)
    release.current['native_execution_policy']['frozen_kv']['ml:config'] = '{}'
    release.run()
    grant, _, manifest = release.output('source-grant.json'), *release.manifests()
    assert manifest['retired_frozen_kv'] == {DEBATE: None}
    assert validate(release, monkeypatch, grant, manifest) == grant
    del grant['configuration']['native_execution_policy']['frozen_kv']['ml:config']
    resealed(grant, manifest)
    with pytest.raises(RuntimeError, match='^strategy_nav_runtime_economic_configuration_changed$'):
        validate(release, monkeypatch, grant, manifest)


def test_prepare_circuit_scales_continues_a_new_chain_from_the_live_step(tmp_path, monkeypatch):
    from services.l4_policy_activation import CIRCUIT_SCALES_SCHEMA, chain_states
    cutover = json.loads((ROOT / 'tools/archive/r33_cutover_config_changes_20261207.json').read_text(encoding='utf-8'))
    loss_guard = cutover['set']['trading:config.circuit.lossGuard']
    chain = old_chain()
    for pkt in chain:
        for cfg_key in ('next_config', 'next_merged_config', 'rollback_config'):
            pkt[cfg_key].setdefault('circuit', {})['lossGuard'] = deepcopy(loss_guard)
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    out = tmp_path / 'circuit-scales'
    activate(monkeypatch, tmp_path, 'prepare-circuit-scales', '--out', str(out), '--continue-from',
             str(tmp_path / 'r31-chain.json'), '--step', '2')
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['schema_version'] == 'l4-policy-circuit-scales-packet-v1'
    assert packet['activation']['schema_version'] == CIRCUIT_SCALES_SCHEMA
    assert packet['activation']['removed_circuit_paths'] == ['positionScales.lossStreak']
    assert 'lossStreak' not in packet['next_config']['circuit']['positionScales']
    assert 'lossStreak' not in packet['next_merged_config']['circuit']['positionScales']
    assert chain_states([packet])[0] == chain_states(chain)[2]


def test_admission_binds_a_circuit_scales_first_packet_to_the_live_step(tmp_path, monkeypatch):
    from services.l4_policy_activation import CIRCUIT_SCALES_SCHEMA
    release = Release(tmp_path, monkeypatch).at('P2')
    synthetic = {'schema_version': 'l4-policy-circuit-scales-packet-v1',
                 'activation': {'schema_version': CIRCUIT_SCALES_SCHEMA, 'previous_policy_checksum': digest({'policy': 'P2'})},
                 'rollback_risk_config': deepcopy(release.current['risk_config']),
                 'continued_from': {'step': 2, 'activation_checksum': digest(LIVE_ACTIVATIONS[1])}}
    (tmp_path / 'policy-chain.json').write_text(json.dumps([synthetic]), encoding='utf-8')
    receipt = release.run(policy_chain=tmp_path / 'policy-chain.json')
    assert receipt['live_step'] == 2 and receipt['policy_keys'] == [NEW_KEY + '-p1']
    assert release.manifests()[1]['policy_activations'] == [synthetic['activation']]


def test_prepare_drawdown_halt_continues_a_new_chain_from_the_live_step(tmp_path, monkeypatch):
    from services.l4_policy_activation import DRAWDOWN_HALT_MOVE_SCHEMA, chain_states
    chain = old_chain()
    for pkt in chain:
        for cfg_key in ('next_config', 'next_merged_config', 'rollback_config'):
            pkt[cfg_key].setdefault('circuit', {})['drawdownHalt'] = 0.15
            pkt[cfg_key]['circuit']['drawdownScaleStart'] = 0.03
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    out = tmp_path / 'drawdown-halt'
    activate(monkeypatch, tmp_path, 'prepare-drawdown-halt', '--out', str(out), '--continue-from',
             str(tmp_path / 'r31-chain.json'), '--step', '2')
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['schema_version'] == 'l4-policy-drawdown-halt-packet-v1'
    assert packet['activation']['schema_version'] == DRAWDOWN_HALT_MOVE_SCHEMA
    assert packet['activation']['moved_value'] == 0.15
    assert packet['write_order'] == ['trading:risk_config', 'trading:config']
    assert packet['rollback_order'] == ['trading:config', 'trading:risk_config']
    assert 'drawdownHalt' not in packet['next_config']['circuit']
    assert 'drawdownHalt' not in packet['next_merged_config']['circuit']
    assert packet['next_risk_config']['portfolio']['drawdownHalt'] == 0.15
    assert chain_states([packet])[0] == chain_states(chain)[2]


def test_admission_binds_a_drawdown_halt_first_packet_to_the_live_step(tmp_path, monkeypatch):
    from services.l4_policy_activation import DRAWDOWN_HALT_MOVE_SCHEMA
    release = Release(tmp_path, monkeypatch).at('P2')
    synthetic = {'schema_version': 'l4-policy-drawdown-halt-packet-v1',
                 'activation': {'schema_version': DRAWDOWN_HALT_MOVE_SCHEMA, 'previous_policy_checksum': digest({'policy': 'P2'})},
                 'rollback_risk_config': deepcopy(release.current['risk_config']),
                 'continued_from': {'step': 2, 'activation_checksum': digest(LIVE_ACTIVATIONS[1])}}
    (tmp_path / 'policy-chain.json').write_text(json.dumps([synthetic]), encoding='utf-8')
    receipt = release.run(policy_chain=tmp_path / 'policy-chain.json')
    assert receipt['live_step'] == 2 and receipt['policy_keys'] == [NEW_KEY + '-p1']
    assert release.manifests()[1]['policy_activations'] == [synthetic['activation']]


def test_prepare_risk_value_cli_continues_and_appends_chains(tmp_path, monkeypatch):
    from services.l4_policy_activation import RISK_VALUE_SCHEMA, chain_states
    lights = {
        'greenTargetExposure': 0.95,
        'yellowTargetExposure': 0.68,
        'orangeTargetExposure': 0.45,
        'redTargetExposure': 0.20,
        'blackTargetExposure': 0.0,
    }
    chain = old_chain()
    for pkt in chain:
        for risk_key in ('next_risk_config', 'rollback_risk_config'):
            pkt[risk_key].setdefault('portfolio', {}).update(lights)
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    out = tmp_path / 'risk-value'
    activate(
        monkeypatch, tmp_path, 'prepare-risk-value',
        '--out', str(out),
        '--continue-from', str(tmp_path / 'r31-chain.json'),
        '--step', '2',
        '--risk-change', 'portfolio.orangeTargetExposure=0.45:0.68',
    )
    (packet,) = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert packet['schema_version'] == 'l4-policy-risk-value-packet-v1'
    assert packet['activation']['schema_version'] == RISK_VALUE_SCHEMA
    assert packet['activation']['risk_config_changed_fields'] == {
        'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68},
    }
    assert packet['write_order'] == packet['rollback_order'] == ['trading:risk_config']
    assert packet['rollback_risk_config']['portfolio']['orangeTargetExposure'] == 0.45
    assert packet['next_risk_config']['portfolio']['orangeTargetExposure'] == 0.68
    assert chain_states([packet])[0] == chain_states(chain)[2]

    # Append a second link (prepare-risk-value on top of existing chain in --out: red 0.20 -> 0.25)
    activate(
        monkeypatch, tmp_path, 'prepare-risk-value',
        '--out', str(out),
        '--risk-change', 'portfolio.redTargetExposure=0.20:0.25',
    )
    two_links = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert len(two_links) == 2
    assert two_links[1]['rollback_risk_config']['portfolio']['orangeTargetExposure'] == 0.68
    assert two_links[1]['next_risk_config']['portfolio']['redTargetExposure'] == 0.25
    assert len(chain_states(two_links)) == 3

    # CLI argument guardrails: --risk-change only with prepare-risk-value, rejects duplicates & NaN
    with pytest.raises(SystemExit, match='--risk-change goes with prepare-risk-value'):
        activate(monkeypatch, tmp_path, 'prepare-risk-value', '--out', str(tmp_path / 'bad1'))
    with pytest.raises(SystemExit, match='--risk-change goes with prepare-risk-value'):
        activate(monkeypatch, tmp_path, 'prepare-change', '--out', str(out),
                 '--risk-change', 'portfolio.orangeTargetExposure=0.45:0.68')
    with pytest.raises(SystemExit, match='non-finite number'):
        activate(monkeypatch, tmp_path, 'prepare-risk-value', '--out', str(out),
                 '--risk-change', 'portfolio.orangeTargetExposure=0.45:NaN')


def test_admission_binds_risk_value_change_first_packet_and_checks_rollback_risk_config(tmp_path, monkeypatch):
    from services.l4_policy_activation import RISK_VALUE_SCHEMA
    lights = {
        'greenTargetExposure': 0.95,
        'yellowTargetExposure': 0.68,
        'orangeTargetExposure': 0.45,
        'redTargetExposure': 0.20,
        'blackTargetExposure': 0.0,
    }
    release = Release(tmp_path, monkeypatch).at('P2')
    for grant in release.grants:
        grant['configuration']['risk_config']['portfolio'] = dict(lights)
        seal(grant)
    release.current['risk_config']['portfolio'] = dict(lights)
    next_risk = deepcopy(release.current['risk_config'])
    next_risk['portfolio']['orangeTargetExposure'] = 0.68
    synthetic = {
        'schema_version': 'l4-policy-risk-value-packet-v1',
        'activation': {
            'schema_version': RISK_VALUE_SCHEMA,
            'previous_policy_checksum': digest({'policy': 'P2'}),
            'next_policy_checksum': digest({'policy': 'P2'}),
            'risk_config_changed_fields': {'portfolio.orangeTargetExposure': {'from': 0.45, 'to': 0.68}},
            'previous_risk_config_checksum': digest(release.current['risk_config']),
            'next_risk_config_checksum': digest(next_risk),
        },
        'rollback_risk_config': deepcopy(release.current['risk_config']),
        'next_risk_config': next_risk,
        'continued_from': {'step': 2, 'activation_checksum': digest(LIVE_ACTIVATIONS[1])},
    }
    chain_path = tmp_path / 'policy-chain.json'
    chain_path.write_text(json.dumps([synthetic]), encoding='utf-8')
    receipt = release.run(policy_chain=chain_path)
    assert receipt['live_step'] == 2 and receipt['policy_keys'] == [NEW_KEY + '-p1']
    assert release.manifests()[1]['policy_activations'] == [synthetic['activation']]

    # Mismatched rollback_risk_config (e.g. stale orange=0.40 instead of live 0.45) must fail closed
    mismatch_dir = tmp_path / 'mismatch'
    mismatch_dir.mkdir()
    release2 = Release(mismatch_dir, monkeypatch).at('P2')
    for grant in release2.grants:
        grant['configuration']['risk_config']['portfolio'] = dict(lights)
        seal(grant)
    release2.current['risk_config']['portfolio'] = dict(lights)
    stale = deepcopy(synthetic)
    stale['rollback_risk_config']['portfolio']['orangeTargetExposure'] = 0.40
    bad_chain = tmp_path / 'bad-policy-chain.json'
    bad_chain.write_text(json.dumps([stale]), encoding='utf-8')
    with pytest.raises(RuntimeError, match='^policy_chain_does_not_start_at_live_step$'):
        release2.run(policy_chain=bad_chain)
    assert not release2.out.exists()


def test_prepare_risk_nested_add_and_retired_remove_cli_chain_and_guardrails(tmp_path, monkeypatch):
    """board#750 B1 CLI: prepare-risk-nested-add (--risk-nested-file / --risk-nested-set) followed by
    prepare-risk-retired-remove (--risk-remove), plus fail-closed CLI flag guardrails."""
    from services.l4_policy_activation import (
        RISK_NESTED_ADD_SCHEMA,
        RISK_RETIRED_REMOVE_SCHEMA,
        chain_states,
    )
    chain = old_chain()
    chain[1]['next_risk_config']['portfolio']['storedRiskV2'] = {
        'groupCaps': {'volatility': 35, 'trend': 15, 'flow': 20, 'leverage': 0, 'breadth': 8},
        'marginRatioPct': {'elevated': 3.7, 'extreme': 3.8},
        'foreignNet5dTrigger': 'net_sell',
    }
    (tmp_path / 'r31-chain.json').write_text(json.dumps(chain), encoding='utf-8')
    nested_payload = {
        'portfolio.storedRiskV2.memberRules': {
            'vix': {'kind': 'bands', 'transform': 'none', 'interp': 'step', 'bands': [{'op': '>=', 'cut': 40, 'severity': 1}], 'otherwise': 0},
        },
        'portfolio.regimeFamilyLevels': {'bear': 'red', 'volatile': 'orange', 'volatileConstructive': 'green', 'sideways': 'yellow', 'bull': 'green'},
    }
    nested_file = tmp_path / 'step1.json'
    nested_file.write_text(json.dumps(nested_payload), encoding='utf-8')
    out = tmp_path / 'card750'

    # Step 1: prepare-risk-nested-add combining --risk-nested-file and --risk-nested-set
    activate(
        monkeypatch, tmp_path, 'prepare-risk-nested-add',
        '--out', str(out), '--continue-from', str(tmp_path / 'r31-chain.json'), '--step', '2',
        '--risk-nested-file', str(nested_file),
        '--risk-nested-set', 'portfolio.constructiveVolatile={"minBullAlignmentPct":55,"minAdvanceRatio":0.58,"maxVol10dShockMultiple":3}',
    )
    # Step 2: append prepare-risk-retired-remove onto the same chain
    activate(
        monkeypatch, tmp_path, 'prepare-risk-retired-remove',
        '--out', str(out),
        '--risk-remove', 'portfolio.storedRiskV2.foreignNet5dTrigger',
    )
    new_chain = json.loads((out / 'policy-chain.json').read_text(encoding='utf-8'))
    assert len(new_chain) == 2
    assert new_chain[0]['activation']['schema_version'] == RISK_NESTED_ADD_SCHEMA
    assert new_chain[1]['activation']['schema_version'] == RISK_RETIRED_REMOVE_SCHEMA
    assert new_chain[0]['next_risk_config']['portfolio']['storedRiskV2']['foreignNet5dTrigger'] == 'net_sell'
    assert 'memberRules' in new_chain[0]['next_risk_config']['portfolio']['storedRiskV2']
    assert 'foreignNet5dTrigger' not in new_chain[1]['next_risk_config']['portfolio']['storedRiskV2']
    assert 'memberRules' in new_chain[1]['next_risk_config']['portfolio']['storedRiskV2']
    assert len(chain_states(new_chain)) == 3

    # CLI guardrails: missing flags, misplaced flags, duplicate keys, empty --risk-nested-file (M25)
    with pytest.raises(SystemExit, match='--risk-nested-set / --risk-nested-file'):
        activate(monkeypatch, tmp_path, 'prepare-risk-nested-add', '--out', str(tmp_path / 'bad1'))
    with pytest.raises(SystemExit, match='--risk-nested-set / --risk-nested-file'):
        activate(monkeypatch, tmp_path, 'prepare-risk', '--out', str(tmp_path / 'bad1b'),
                 '--risk-nested-file', str(nested_file))
    with pytest.raises(SystemExit, match='--risk-nested-set needs distinct SECTION.PATH=JSON'):
        activate(monkeypatch, tmp_path, 'prepare-risk-nested-add', '--out', str(tmp_path / 'bad1c'),
                 '--continue-from', str(tmp_path / 'r31-chain.json'), '--step', '2',
                 '--risk-nested-file', str(nested_file),
                 '--risk-nested-set', 'portfolio.regimeFamilyLevels={}')
    empty_file = tmp_path / 'empty_nested.json'
    empty_file.write_text('{}', encoding='utf-8')
    with pytest.raises(SystemExit, match='--risk-nested-file must be a non-empty JSON object'):
        activate(monkeypatch, tmp_path, 'prepare-risk-nested-add', '--out', str(tmp_path / 'bad4'),
                 '--continue-from', str(tmp_path / 'r31-chain.json'), '--step', '2',
                 '--risk-nested-file', str(empty_file))
    with pytest.raises(SystemExit, match='--risk-remove goes with prepare-risk-retired-remove'):
        activate(monkeypatch, tmp_path, 'prepare-risk-retired-remove', '--out', str(tmp_path / 'bad2'))
    with pytest.raises(SystemExit, match='--risk-remove goes with prepare-risk-retired-remove'):
        activate(monkeypatch, tmp_path, 'prepare-risk', '--out', str(tmp_path / 'bad3'),
                 '--risk-remove', 'portfolio.storedRiskV2.foreignNet5dTrigger')
    with pytest.raises(SystemExit, match='--risk-remove needs distinct SECTION.PATH'):
        activate(monkeypatch, tmp_path, 'prepare-risk-retired-remove', '--out', str(out),
                 '--risk-remove', 'portfolio.storedRiskV2.foreignNet5dTrigger',
                 '--risk-remove', 'portfolio.storedRiskV2.foreignNet5dTrigger')


def test_new_grant_proves_the_live_owner_when_the_release_removes_a_pipeline_member(tmp_path, monkeypatch):
    """train-20261219-ng: #724 deletes pipeline members; the live owner keeps their live bytes."""
    release = Release(tmp_path, monkeypatch).at('S')
    sandbox = release.repo / 'ml-controller/services/native_paper_sandbox.py'
    released = sandbox.read_bytes().replace(b", 'm3.py'", b'')
    assert released != sandbox.read_bytes()
    sandbox.write_bytes(released)  # the release drops m3 from its own pipeline tuple, as #724 does
    (release.repo / 'ml-controller/services/m3.py').unlink()
    git(release.repo, 'commit', '-qam', 'release removes m3')
    del release.parts['pipeline']['m3.py']
    release.parts['private_host'] = sha(released)
    release.owner = 'native-paper-v1:' + digest(release.parts)
    release.at('S')
    receipt = release.run()
    assert receipt['prior_key'] == S_KEY and receipt['live_step'] == 0


def test_new_grant_proves_the_live_owner_when_the_release_removes_rescore_router(tmp_path, monkeypatch):
    """board#821: deleting the legacy rescore router drops 'rescore' from new parts while proving live owner with it."""
    release = Release(tmp_path, monkeypatch).at('S')
    sandbox = release.repo / 'ml-controller/services/native_paper_sandbox.py'
    released = sandbox.read_bytes().replace(b", 'rescore': h('routers/legacy_rescore.py')", b'')
    assert released != sandbox.read_bytes()
    sandbox.write_bytes(released)
    (release.repo / 'ml-controller/routers/legacy_rescore.py').unlink()
    git(release.repo, 'commit', '-qam', 'release removes retired legacy rescore router')
    del release.parts['rescore']
    release.parts['private_host'] = sha(released)
    release.owner = 'native-paper-v1:' + digest(release.parts)
    release.at('S')
    receipt = release.run()
    assert receipt['prior_key'] == S_KEY and receipt['live_step'] == 0
