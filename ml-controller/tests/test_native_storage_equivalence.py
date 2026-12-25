"""Storage changes cannot revoke Paper admission or hide an unknown engine."""
import asyncio
import json
import threading
from copy import deepcopy
from pathlib import Path

from services.native_execution_equivalence import policy_execution_owner
from services.native_paper_sandbox import native_execution_identity
from services.paired_nav_execution_environment import execution_policy
from services.paired_nav_journal import digest
from test_native_paper_sandbox import native_runner
from test_paired_nav_execution_environment import environment_packet


def test_exact_running_behavior_release_retains_separate_identity(native_runner):
    services=Path(__file__).parents[1]/'services'
    release=json.loads((services/'native_execution_behavior_release.json').read_text())
    certificate=json.loads((services/'native_execution_equivalence.json').read_text())
    actual=native_execution_identity(native_runner)
    assert release['schema_version']=='native-paper-behavior-release-v1'
    assert release['scope']=='paper' and release['efficacy_status']=='unproven'
    assert release['source_equivalence'] is False and release['maturity_transfer'] is False
    assert release['authorization'] and release['review']
    assert actual==release['execution_owner_version']
    groups=[certificate,*certificate.get('additional_groups',[])]
    assert actual not in {'native-paper-v1:'+digest(parts) for group in groups for parts in group['runtime_components']}
    assert policy_execution_owner(actual)==actual
    assert policy_execution_owner('native-paper-v1:'+'f'*64)=='native-paper-v1:'+'f'*64


def test_source_mutation_retains_new_identity(native_runner,monkeypatch):
    original=Path.read_bytes
    monkeypatch.setattr(Path,'read_bytes',lambda p:original(p)+(b'#changed' if p.name=='paired_native_session.py' else b''))
    actual=native_execution_identity(native_runner)
    assert policy_execution_owner(actual)==actual


def test_only_certified_owner_changes_are_equivalent():
    c=json.loads(Path(__file__).parents[1].joinpath('services/native_execution_equivalence.json').read_text())
    prior=environment_packet('native-paper-v1:'+digest(c['policy_components']))
    previous=deepcopy(prior);previous['execution_owner_version']='native-paper-v1:'+digest(c['runtime_components'][-2])
    new=deepcopy(prior);new['execution_owner_version']='native-paper-v1:'+digest(c['runtime_components'][-1])
    assert execution_policy(prior)==execution_policy(previous)==execution_policy(new)
    from services.paired_nav_execution_environment import validate_registered_environment
    frozen = execution_policy(previous)
    frozen['execution_owner_version'] = previous['execution_owner_version']
    parent = {'manifest': {'frozen_at': previous['source_context']['observed_at']},
              'payload': {'content': {'native_execution_environment': previous}}}
    validate_registered_environment(parent=parent,
        allocation={'configuration': {'native_execution_policy': frozen}},
        runtime={'execution_owner_version': new['execution_owner_version']}, account_id=1,
        variables=previous['source_context']['variables'], kv_read_policy=previous['kv_read_policy'],
        source_context=previous['source_context'])
    assert set(c['runtime_components'][-4]['pipeline']) == set(c['runtime_components'][-1]['pipeline'])
    assert {name for name in c['runtime_components'][-4]['pipeline']
            if c['runtime_components'][-4]['pipeline'][name] != c['runtime_components'][-3]['pipeline'][name]} == {'paired_nav_journal.py'}
    assert {name for name in c['runtime_components'][-3]['pipeline']
            if c['runtime_components'][-3]['pipeline'][name] != c['runtime_components'][-2]['pipeline'][name]} == {'paired_nav_cold.py', 'paired_nav_execution_environment.py', 'paired_native_registration.py'}
    assert {name for name in c['runtime_components'][-2]['pipeline']
            if c['runtime_components'][-2]['pipeline'][name] != c['runtime_components'][-1]['pipeline'][name]} == {'paired_nav_cold.py'}
    new['source_context']['variables']['SOME_EXECUTION_SETTING']='changed'
    assert execution_policy(prior)!=execution_policy(new)
    assert new['execution_owner_version']!=prior['execution_owner_version']  # raw evidence stays exact


def test_model_pool_read_does_not_block_event_loop(monkeypatch):
    from routers import model_pool
    entered=threading.Event();release=threading.Event()
    def read():
        entered.set()
        if not release.wait(3):raise RuntimeError('read blocked the event loop')
        return {'models':{},'l2_feature_sidecars':{}}
    monkeypatch.setattr(model_pool,'load_d1_champion_pool',read)
    monkeypatch.setattr(model_pool,'build_research_benchmark_manifest',lambda *a:{})
    async def scenario():
        pending=asyncio.create_task(model_pool.lineage())
        try:
            for _ in range(100):
                if entered.is_set():break
                await asyncio.sleep(.01)
            assert entered.is_set()
        finally:release.set()
        assert (await pending)['status']=='ok'
    asyncio.run(scenario())


def test_bootstrap_successor_preserves_current_policy_and_frozen_environment():
    c=json.loads(Path(__file__).parents[1].joinpath('services/native_execution_equivalence.json').read_text())
    group=c['additional_groups'][0]
    prior,new=group['runtime_components'][0],group['runtime_components'][-1]
    assert group['policy_components']==prior
    previous=group['runtime_components'][-2]
    assert {k for k in previous['pipeline'] if previous['pipeline'][k]!=new['pipeline'][k]}=={'native_paper_bootstrap.py'}
    assert all(prior[k]==new[k] for k in ['bundle','private_host','rescore'])
    assert {k for k in prior['pipeline'] if prior['pipeline'][k]!=new['pipeline'][k]}=={'native_paper_bootstrap.py','native_execution_equivalence.py'}
    previous=environment_packet('native-paper-v1:'+digest(prior))
    successor=deepcopy(previous)
    successor['execution_owner_version']='native-paper-v1:'+digest(new)
    assert execution_policy(previous)==execution_policy(successor)
    assert execution_policy(successor)['execution_owner_version']!='native-paper-v1:'+digest(c['policy_components'])
    from services.paired_nav_execution_environment import validate_registered_environment
    validate_registered_environment(
        parent={'manifest':{'frozen_at':previous['source_context']['observed_at']},
                'payload':{'content':{'native_execution_environment':previous}}},
        allocation={'configuration':{'native_execution_policy':execution_policy(previous)}},
        runtime={'execution_owner_version':successor['execution_owner_version']},account_id=1,
        variables=previous['source_context']['variables'],kv_read_policy=previous['kv_read_policy'],
        source_context=previous['source_context'])
    unknown=deepcopy(new)
    unknown['pipeline']['paired_native_session.py']='0'*64
    identity='native-paper-v1:'+digest(unknown)
    assert policy_execution_owner(identity)==identity



def test_parent_reuse_successor_changes_only_reader_scope():
    c=json.loads(Path(__file__).parents[1].joinpath('services/native_execution_equivalence.json').read_text())
    group=c['additional_groups'][1]
    prior,new=group['runtime_components']
    assert {name for name in prior['pipeline'] if prior['pipeline'][name]!=new['pipeline'][name]}=={'paired_native_runtime.py'}
    assert all(prior[k]==new[k] for k in ['bundle','private_host','rescore'])
    assert policy_execution_owner('native-paper-v1:'+digest(prior))==policy_execution_owner('native-paper-v1:'+digest(new))
    unknown=deepcopy(new)
    unknown['pipeline']['paired_native_session.py']='0'*64
    raw='native-paper-v1:'+digest(unknown)
    assert policy_execution_owner(raw)==raw


def test_performance_successor_keeps_exact_policy_and_tracks_cache(native_runner, monkeypatch):
    c=json.loads(Path(__file__).parents[1].joinpath('services/native_execution_equivalence.json').read_text())
    group=c['additional_groups'][-1]
    prior,new=group['runtime_components']
    assert new['bundle']==prior['bundle']
    assert set(new['pipeline'])-set(prior['pipeline'])=={'paired_nav_read_cache.py','paired_nav_comparison.py'}
    assert {name for name in prior['pipeline'] if prior['pipeline'][name]!=new['pipeline'][name]}=={'native_paper_bootstrap.py','paired_nav_cold.py'}
    assert policy_execution_owner('native-paper-v1:'+digest(new))==policy_execution_owner('native-paper-v1:'+digest(prior))
    original=Path.read_bytes
    monkeypatch.setattr(Path,'read_bytes',lambda p:original(p)+(b'#changed' if p.name=='paired_nav_read_cache.py' else b''))
    raw=native_execution_identity(native_runner)
    assert policy_execution_owner(raw)==raw


def test_native_pipeline_tuple_excludes_retired_debate_and_news_llm_modules():
    import ast
    sandbox = Path(__file__).parents[1] / 'services/native_paper_sandbox.py'
    tree = ast.parse(sandbox.read_text(encoding='utf-8'))
    tuples = [
        [elt.value for elt in node.elts]
        for node in ast.walk(tree)
        if isinstance(node, ast.Tuple)
        and len(node.elts) > 5
        and all(isinstance(elt, ast.Constant) and isinstance(elt.value, str) and elt.value.endswith('.py') for elt in node.elts)
    ]
    assert len(tuples) == 1
    members = tuples[0]
    assert len(members) > 5
    assert not any('debate' in name for name in members), [n for n in members if 'debate' in n]
    assert 'llm_debate_client.py' not in members
    assert 'workers_ai_debate_budget.py' not in members


def test_certificate_reuse_is_keyed_by_exact_text_and_never_caches_invalid(monkeypatch):
    import pytest
    from services import native_execution_equivalence as module
    real=Path(module.__file__).with_name('native_execution_equivalence.json').read_text(encoding='utf-8')
    c=json.loads(real)
    identity='native-paper-v1:'+digest(c['runtime_components'][0])
    policy='native-paper-v1:'+digest(c['policy_components'])
    text={'value':real}
    class Source:
        def __init__(self,*_): pass
        def with_name(self,_): return self
        def read_text(self,encoding=None): return text['value']
    monkeypatch.setattr(module,'Path',Source)
    assert policy_execution_owner(identity)==policy
    text['value']=json.dumps({**c,'scope':'changed'})
    for _ in range(2):
        with pytest.raises(ValueError,match='certificate_invalid'):policy_execution_owner(identity)
    text['value']=json.dumps({**c,'runtime_components':[]})
    assert policy_execution_owner(identity)==identity
    text['value']=real
    assert policy_execution_owner(identity)==policy
