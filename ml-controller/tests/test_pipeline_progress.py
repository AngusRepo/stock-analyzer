import asyncio
import pytest
from services import pipeline_progress as progress


def test_phase_keeps_failure_and_real_elapsed_without_raising_telemetry_errors(monkeypatch):
    events=[]
    async def report(name, **kwargs): events.append((name,kwargs))
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    async def run():
        async with progress.phase('node_capture_atomic_inputs'):
            raise ValueError('original failure')
    with pytest.raises(ValueError):
        asyncio.run(run())
    assert events[0][0]=='node_capture_atomic_inputs'
    assert events[-1][1]['status']=='failed'
    assert progress._completed[0]['status']=='failed'
    assert progress._completed[0]['elapsed_ms']>=0


def test_outage_does_not_change_pipeline_result(monkeypatch):
    for key,value in {'PIPELINE_PARENT_RUN_ID':'run','PIPELINE_RUN_DATE':'2026-10-14',
        'STOCKVISION_WORKER_URL':'https://test.invalid','STOCKVISION_AUTH_TOKEN':'fake'}.items():
        monkeypatch.setenv(key,value)
    class Broken:
        def __init__(self,**kwargs): pass
        async def __aenter__(self): raise RuntimeError('unavailable')
        async def __aexit__(self,*args): pass
    monkeypatch.setattr(progress.httpx,'AsyncClient',Broken)
    asyncio.run(progress.report('startup'))


def test_explicit_blocked_result_is_reported_without_failing_node(monkeypatch):
    events=[]
    async def report(name, **kwargs): events.append((name,kwargs))
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    async def run():
        async with progress.phase('node_prepare_sequence_inputs') as outcome:
            outcome['status']=progress.node_result_status('node_prepare_sequence_inputs',{'sequence_input_summary':{'status':'blocked'}})
        return 'continues'
    assert asyncio.run(run()) == 'continues'
    assert events[-1][1]['status']=='blocked'
    assert progress._completed[0]['status']=='blocked'
    assert progress.node_result_status('node_capture_atomic_inputs',{'paired_nav_atomic_inputs':{'status':'failed'}})=='failed'
    assert progress.node_result_status('node_recommend',{'status':'blocked'})=='completed'


def test_expected_dependency_keeps_original_exception_and_waiting_telemetry(monkeypatch):
    class DependencyPending(Exception): pass
    async def report(*args,**kwargs): pass
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    async def run():
        async with progress.phase('prepare_prediction_request',deferred_exception=DependencyPending):
            raise DependencyPending('same dependency')
    with pytest.raises(DependencyPending,match='same dependency'):
        asyncio.run(run())
    assert progress._completed[0]['status']=='waiting'


def _clock(monkeypatch):
    now=[100.0]
    monkeypatch.setattr(progress.time,'monotonic',lambda: now[0])
    return now


def test_feature_batch_build_is_its_own_receipt_and_leaves_assembly(monkeypatch):
    # UI-STAGE-SPLIT-FU2: node_build_payloads 550 s, 450 s of it building feature batches.
    class Deferred(Exception): pass
    events=[]
    async def report(name, **kwargs): events.append(name)
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    now=_clock(monkeypatch)
    async def run():
        async with progress.phase('node_build_payloads',deferred_exception=Deferred):
            now[0]+=100
            async with progress.substage('feature_preparation',deferred_exception=Deferred):
                await progress.begin('feature_preparation')
                now[0]+=450
                raise Deferred('batches dispatched')
    with pytest.raises(Deferred):
        asyncio.run(run())
    rows={r['phase']:r for r in progress._completed}
    assert (rows['feature_preparation']['elapsed_ms'],rows['feature_preparation']['status'])==(450000,'waiting')
    assert (rows['node_build_payloads']['elapsed_ms'],rows['node_build_payloads']['status'])==(100000,'waiting')
    assert events==['node_build_payloads','feature_preparation','node_build_payloads']


def test_completed_build_hands_the_running_phase_back_to_assembly(monkeypatch):
    events=[]
    async def report(name, **kwargs): events.append(name)
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    now=_clock(monkeypatch)
    async def run():
        async with progress.phase('node_build_payloads'):
            async with progress.substage('feature_preparation'):
                await progress.begin('feature_preparation')
                now[0]+=30
            now[0]+=20
    asyncio.run(run())
    assert [(r['phase'],r['elapsed_ms']) for r in progress._completed]==[('feature_preparation',30000),('node_build_payloads',20000)]
    assert events==['node_build_payloads','feature_preparation','node_build_payloads','node_build_payloads']


def test_substage_without_build_records_nothing(monkeypatch):
    # A sealed receipt returns before begin(): the consuming run's assembly keeps all its time.
    async def report(name, **kwargs): pass
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    now=_clock(monkeypatch)
    async def run():
        async with progress.phase('node_build_payloads'):
            async with progress.substage('feature_preparation'):
                now[0]+=5
    asyncio.run(run())
    assert [(r['phase'],r['elapsed_ms']) for r in progress._completed]==[('node_build_payloads',5000)]


def test_substage_exit_ignores_a_global_cleared_by_another_caller(monkeypatch):
    async def report(name, **kwargs): pass
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    now=_clock(monkeypatch)
    async def run():
        async with progress.phase('node_build_payloads'):
            with pytest.raises(ValueError):
                async with progress.substage('feature_preparation'):
                    await progress.begin('feature_preparation')
                    now[0]+=7
                    progress._substage=None
                    raise ValueError('build failed')
    asyncio.run(run())
    assert [(r['phase'],r['elapsed_ms'],r['status']) for r in progress._completed]==[
        ('feature_preparation',7000,'failed'),('node_build_payloads',0,'completed')]
    assert progress._substage is None


def test_begin_outside_a_substage_only_reports(monkeypatch):
    events=[]
    async def report(name, **kwargs): events.append(name)
    monkeypatch.setattr(progress,'report',report)
    monkeypatch.setattr(progress,'_completed',[])
    asyncio.run(progress.begin('feature_preparation'))
    assert events==['feature_preparation'] and progress._completed==[]
