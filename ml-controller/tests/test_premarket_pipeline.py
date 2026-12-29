import asyncio
import json
import io
from datetime import datetime,timezone
from types import SimpleNamespace
import pytest
from google.api_core.exceptions import NotFound,PreconditionFailed
from services import premarket_pipeline as m

class Blob:
    def __init__(self):self.raw=None;self.generation=0;self.downloads=0
    def upload_from_string(self,data,**kw):
        if kw.get('if_generation_match',self.generation)!=self.generation:raise PreconditionFailed('CAS')
        self.raw=data.encode() if isinstance(data,str) else data;self.generation+=1
    def download_as_bytes(self):
        self.downloads+=1
        if self.raw is None:raise NotFound('missing')
        return self.raw
    def reload(self):
        if self.raw is None:raise NotFound('missing')
    def open(self, mode, **kw):
        assert mode=='rb' and kw['if_generation_match']==self.generation
        if self.raw is None:raise NotFound('missing')
        return io.BytesIO(self.raw)
    def exists(self):return self.raw is not None
class Storage:
    name='local-fixture'
    def __init__(self):self.blobs={}
    def bucket(self,name):assert name==self.name;return self
    def blob(self,path):return self.blobs.setdefault(path,Blob())
class Jobs:
    def __init__(self):self.calls=[];self.state='running'
    def run_job(self,**kw):self.calls.append(kw);return SimpleNamespace(execution_name='jobs/fixture-'+str(len(self.calls)))
    def pipeline_execution_status(self,**kw):return {'state':self.state,'execution_name':kw['execution_name']}
@pytest.fixture
def f(monkeypatch):
    monkeypatch.setenv('GCS_BUCKET_NAME','local-fixture')
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):return datetime(2026,10,2,0,0,tzinfo=timezone.utc)
    monkeypatch.setattr(m,'datetime',Clock)
    s=Storage()
    state={'run_date':'2026-10-01','producer_run_id':'root','payloads':[{'symbol':'2330'}],
        'predictions':{'2330':{'score':.5}},'metrics':{},'premarket_baseline':{
          'signal_date':'2026-10-01','available_at':'2026-10-01T14:00:00+00:00','sources':[]}}
    context={'trade_date':'2026-10-02','cutoff':'2026-10-02T00:00:00+00:00',
      'us':{'date':'2026-10-02','fetched_at':'2026-10-01T23:00:00+00:00','source_times':{'sox':'2026-10-01T20:00:00+00:00'},'sox_close':100},
      'news':{'date':'2026-10-02','cutoff':'2026-10-01T23:00:00+00:00','evidence_receipt':{'sha256':'f'*64},
        'evidence':[],'macro_evidence':{'taifex_night':{'date':'20261001','time':'050000','lastPrice':100,'changePct':1,'changePoints':1}}}}
    context['checksum']=m.digest(context)
    return s,state,context
def test_l3_seal_is_immutable_and_checksum_verified(f):
    s,state,c=f;r=m.seal_l3(state,client=s)
    assert m.seal_l3(state,client=s)==r
    assert m.load_state(r,client=s)['predictions']==state['predictions']
    state['predictions']['2330']['score']=.6
    with pytest.raises(ValueError,match='divergent'):m.seal_l3(state,client=s)
    r['checksum']='0'*64
    with pytest.raises(ValueError,match='seal_mismatch'):m.load_state(r,client=s)

@pytest.mark.parametrize('status,expected', [('failed','failed'), ('error','failed'),
    ('pre_l2_inputs_captured','ready'), ('awaiting_paired_l3_l4_release','waiting'), (None,'waiting')])
def test_l3_handoff_preserves_seal_but_reports_input_readiness(f,status,expected):
    s,state,_=f
    if status:state['paired_nav_atomic_inputs']={'status':status}
    receipt=m.seal_l3(state,client=s)
    result=m.l3_handoff_result(state,receipt)
    assert result['input_readiness']['atomic_inputs']==expected
    assert result['l3_receipt']==m.read_seal(state['run_date'],state['producer_run_id'],client=s)
    assert result['status']=='awaiting_premarket'
def test_duplicate_dispatch_and_confirmed_failed_recovery(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    one=m.dispatch(r,c,jobs_client=j,client=s)
    assert m.dispatch(r,c,jobs_client=j,client=s)==one
    assert len(j.calls)==1
    j.state='failed'
    two=m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==2 and two['execution_name']!=one['execution_name']
    assert j.calls[0]['env_overrides']['PIPELINE_MODAL_CONTINUATION_MODE']=='0'
def test_changed_morning_information_cannot_launch_second_plan(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    c['us']['sox_close']=101;c['checksum']=m.digest({k:v for k,v in c.items() if k!='checksum'})
    with pytest.raises(ValueError,match='immutable'):m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==1
@pytest.mark.parametrize('status', ['running', 'ambiguous'])
def test_failed_process_with_unresolved_recommendation_is_parked_before_dispatch(f,status):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    first=m.dispatch(r,c,jobs_client=j,client=s)
    root=m.prefix(r['run_date'],r['run_id'])
    s.blob(root+'/phases/node_compute_personas.json.gz').raw=b'already sealed'
    claim=s.blob(root+'/phases/node_recommend.claim.json')
    claim.upload_from_string(m.json_bytes({'input_checksum':c['checksum'],
        'phase':'node_recommend','status':status}))
    original=claim.raw;generation=claim.generation
    j.state='failed'
    for _ in range(2):
        result=m.dispatch(r,c,jobs_client=j,client=s)
        assert result['status']=='reconciliation_required'
        assert result['reason']=='premarket_phase_outcome_requires_reconciliation:node_recommend'
        assert result['execution_name']==first['execution_name']
    assert len(j.calls)==1 and claim.raw==original and claim.generation==generation

def test_failed_phase_can_retry_but_changed_phase_identity_cannot(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    root=m.prefix(r['run_date'],r['run_id'])
    claim=s.blob(root+'/phases/node_compute_personas.claim.json')
    claim.upload_from_string(m.json_bytes({'input_checksum':'wrong',
        'phase':'node_compute_personas','status':'failed'}))
    j.state='failed'
    with pytest.raises(ValueError,match='premarket_phase_identity_changed'):
        m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==1
    claim.raw=m.json_bytes({'input_checksum':c['checksum'],
        'phase':'node_compute_personas','status':'failed'})
    assert m.dispatch(r,c,jobs_client=j,client=s)['status']=='dispatched'
    assert len(j.calls)==2
def test_downstream_failure_resumes_receipts_without_second_l4(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI'];calls=[];fail=[True]
    async def l4(value):
        calls.append('l4');assert value['predictions']==state['predictions']
        assert value['premarket_information']['scores_modified'] is False
        return {'final_recommendations':[{'symbol':'2330'}]}
    async def publish(value):
        calls.append('publish')
        if fail[0]:fail[0]=False;raise RuntimeError('injected downstream fault')
        return {'published':True}
    def run():return asyncio.run(m.resume(uri,nodes=[l4,publish],merge=lambda st,up:st.update(up),client=s))
    with pytest.raises(RuntimeError):run()
    result=run();assert result['published'] is True
    assert calls==['l4','publish','publish']
    run();assert calls==['l4','publish','publish']

def test_completed_phases_restore_only_latest_full_state(f,monkeypatch):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI'];calls=[]
    async def first(st):calls.append('first');return {'first':True}
    async def last(st):calls.append('last');return {'last':True}
    def run():return asyncio.run(m.resume(uri,nodes=[first,last],merge=lambda st,up:st.update(up),client=s))
    assert run()['last']
    monkeypatch.setattr(m,'build_information_delta',lambda **kwargs:pytest.fail('rebuilding sealed morning delta'))
    for blob in s.blobs.values():blob.downloads=0
    assert run()['first'] and calls==['first','last']
    assert s.blob(r['state_gcs_uri'].split(s.name+'/',1)[1]).downloads==0
    root=m.prefix(r['run_date'],r['run_id'])
    assert s.blob(root+'/phases/first.json.gz').downloads==0
    assert s.blob(root+'/phases/last.json.gz').downloads==1

def test_completed_phase_keeps_original_l3_identity_validation(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    async def first(st):return {'done':True}
    run=lambda:asyncio.run(m.resume(uri,nodes=[first],merge=lambda st,up:st.update(up),client=s))
    run()
    key=m.prefix(r['run_date'],r['run_id'])+'/phases/first.json.gz'
    saved=m.decode_pipeline_state_envelope(s.blob(key).raw)
    saved['state']['predictions']['2330']['score']=.9
    s.blob(key).raw=m.encode_pipeline_state_envelope(saved)
    with pytest.raises(ValueError,match='checkpoint_source_changed'):run()

def test_gap_in_completed_checkpoints_is_rejected(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    async def first(st):return {}
    async def last(st):return {}
    root=m.prefix(r['run_date'],r['run_id'])
    s.blob(root+'/phases/last.json.gz').raw=b'exists-but-no-predecessor'
    with pytest.raises(ValueError,match='checkpoint_gap'):
        asyncio.run(m.resume(uri,nodes=[first,last],merge=lambda st,up:None,client=s))


def test_recommendation_additions_keep_sealed_l3_source_and_full_restored_state(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    additions={key:{'test':key} for key in
               ('alpha_context','core_family_evidence','core_family_vote','alpha_allocation')}
    calls=[]
    async def node_recommend(st):
        calls.append('recommend');st['predictions']['2330'].update(additions);return {}
    run=lambda:asyncio.run(m.resume(uri,nodes=[node_recommend],merge=lambda st,up:st.update(up),client=s))
    run()
    assert run()['predictions']['2330']=={'score':.5,**additions}
    assert calls==['recommend']
    key=m.prefix(r['run_date'],r['run_id'])+'/phases/node_recommend.json.gz'
    saved=m.decode_pipeline_state_envelope(s.blob(key).raw)
    saved['state']['predictions']['2330']['score']=.9
    s.blob(key).raw=m.encode_pipeline_state_envelope(saved)
    with pytest.raises(ValueError,match='checkpoint_source_changed'):run()

def test_frozen_atomic_failure_blocks_expensive_redispatch_without_false_success(f):
    s,state,c=f
    state['paired_nav_atomic_inputs']={'status':'failed','reason':'paired_nav_source_or_capture_failed'}
    r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    state['premarket_context']=c
    result={'status':'error','critical_errors':['paired_nav:atomic_daily:paired_nav_source_or_capture_failed']}
    m.record_nonretryable_inputs(state,result,client=s)
    m.record_nonretryable_inputs(state,result,client=s)
    j.state='failed'
    with pytest.raises(ValueError,match='nonretryable_frozen_atomic_inputs'):
        m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==1 and result['status']=='error'

def test_transient_downstream_failure_does_not_create_permanent_input_block(f):
    s,state,c=f;r=m.seal_l3(state,client=s);state['premarket_context']=c
    m.record_nonretryable_inputs(state,{'status':'error','critical_errors':['temporary callback error']},client=s)
    key=m.prefix(r['run_date'],r['run_id'])+'/nonretryable-inputs.json'
    assert not s.blob(key).exists()
def test_cutoff_and_source_availability_fail_before_compute(f):
    s,state,c=f;r=m.seal_l3(state,client=s)
    m.validate_context(r,c,now=datetime(2026,10,2,0,44,59,tzinfo=timezone.utc))
    with pytest.raises(ValueError,match='cutoff'):m.validate_context(r,c,now=datetime(2026,10,2,0,45,tzinfo=timezone.utc))
    c['cutoff']='2026-10-02T00:01:00+00:00';c['checksum']=m.digest({k:v for k,v in c.items() if k!='checksum'})
    with pytest.raises(ValueError,match='stale'):m.dispatch(r,c,jobs_client=Jobs(),client=s)

def test_unknown_dispatch_never_launches_duplicate_compute(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    class LostResponse(Jobs):
        def run_job(self,**kw):self.calls.append(kw);raise TimeoutError('lost response')
    j=LostResponse()
    with pytest.raises(TimeoutError):m.dispatch(r,c,jobs_client=j,client=s)
    result=m.dispatch(r,c,jobs_client=j,client=s)
    assert result['status']=='reconciliation_required' and len(j.calls)==1

def test_poll_does_not_download_large_l3_state_again(f,monkeypatch):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    monkeypatch.setattr(m,'load_state',lambda *a,**kw:pytest.fail('poll downloaded large artifact'))
    m.dispatch(r,c,jobs_client=j,client=s)
    m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==1

def test_ambiguous_l4_completion_cannot_recompute(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI'];calls=[]
    async def node_recommend(value):calls.append(1);raise RuntimeError('lost allocation response')
    def run():return asyncio.run(m.resume(uri,nodes=[node_recommend],merge=lambda s,u:s.update(u),client=s))
    with pytest.raises(RuntimeError):run()
    with pytest.raises(ValueError,match='requires_reconciliation'):run()
    assert len(calls)==1

TRANSIENT_D1='D1 request failed: HTTP 429: {"errors":[{"message":"D1 DB is overloaded"}]}'
def _recommend_after_personas(f,node_recommend,merge=None):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    async def node_compute_personas(value):return {'persona_opinions':{}}
    def run():return asyncio.run(m.resume(uri,nodes=[node_compute_personas,node_recommend],
        merge=merge or (lambda st,up:st.update(up)),client=s))
    claim=s.blob(m.prefix(r['run_date'],r['run_id'])+'/phases/node_recommend.claim.json')
    return s,r,c,j,run,claim

@pytest.mark.parametrize('wrapped',[False,True])
def test_pre_seal_transient_d1_read_failure_is_redispatched_before_cutoff(f,wrapped):
    calls=[];fail=[True]
    async def node_recommend(value):
        m.recommend_progress('pre_seal');calls.append(1)
        if fail[0]:
            fail[0]=False
            if not wrapped:raise RuntimeError(TRANSIENT_D1)
            try:raise RuntimeError(TRANSIENT_D1)
            except RuntimeError as exc:raise RuntimeError('recommend_source_read_failed') from exc
        m.recommend_progress('seal');return {'final_recommendations':[]}
    s,r,c,j,run,claim=_recommend_after_personas(f,node_recommend)
    with pytest.raises(RuntimeError):run()
    assert json.loads(claim.raw)['status']=='failed'
    j.state='failed'
    assert m.dispatch(r,c,jobs_client=j,client=s)['status']=='dispatched' and len(j.calls)==2
    assert run()['final_recommendations']==[] and len(calls)==2

@pytest.mark.parametrize('stage',['unreported','seal','returned'])
def test_transient_d1_failure_without_pre_seal_report_stays_ambiguous(f,stage):
    async def node_recommend(value):
        if stage!='unreported':m.recommend_progress('pre_seal')
        if stage=='seal':m.recommend_progress('seal')
        if stage!='returned':raise RuntimeError(TRANSIENT_D1)
        return {'final_recommendations':[]}
    def merge(st,up):
        if 'final_recommendations' in up:raise RuntimeError(TRANSIENT_D1)
        st.update(up)
    s,r,c,j,run,claim=_recommend_after_personas(f,node_recommend,merge)
    with pytest.raises(RuntimeError):run()
    assert json.loads(claim.raw)['status']=='ambiguous'
    j.state='failed'
    result=m.dispatch(r,c,jobs_client=j,client=s)
    assert result['status']=='reconciliation_required' and len(j.calls)==1

@pytest.mark.parametrize('error',[RuntimeError('D1 request failed: HTTP 400: near "SELEC": syntax error'),
    RuntimeError('D1 request unsuccessful: [{"code":7500,"message":"SQLITE_CONSTRAINT"}]'),
    RuntimeError('Worker D1 batch failed: HTTP 429: busy'), ValueError(TRANSIENT_D1),
    RuntimeError('paired_nav_formal_baseline_identity_missing_or_mismatched')])
def test_pre_seal_non_transient_failure_stays_ambiguous(f,error):
    async def node_recommend(value):m.recommend_progress('pre_seal');raise error
    s,r,c,j,run,claim=_recommend_after_personas(f,node_recommend)
    with pytest.raises(type(error)):run()
    assert json.loads(claim.raw)['status']=='ambiguous'

def test_premarket_resume_redispatch_limit_and_count_persisted(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    root=m.prefix(r['run_date'],r['run_id'])
    first=m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==1 and first['redispatch_count']==0
    j.state='failed'
    for expected_count in (1,2,3):
        out=m.dispatch(r,c,jobs_client=j,client=s)
        assert out['status']=='dispatched'
        assert out['redispatch_count']==expected_count
        assert len(j.calls)==expected_count+1
        stored=json.loads(s.blob(root+'/dispatch.json').download_as_bytes())
        assert stored['status']=='dispatched'
        assert stored['redispatch_count']==expected_count
    with pytest.raises(ValueError,match='^premarket_redispatch_limit_exhausted:3$'):
        m.dispatch(r,c,jobs_client=j,client=s)
    assert len(j.calls)==4
    decision=m.resume_redispatch_decision(r,c,client=s)
    assert decision=={'redispatchable':False,'reason':'redispatch_limit_exhausted','count':3}

def test_resume_redispatch_decision_matches_dispatch_and_cutoff(f):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    root=m.prefix(r['run_date'],r['run_id'])
    assert m.resume_redispatch_decision(r,c,client=s)=={'redispatchable':False,'reason':'dispatch_claim_missing','count':0}
    m.dispatch(r,c,jobs_client=j,client=s)
    assert m.resume_redispatch_decision(r,c,client=s)=={'redispatchable':True,'reason':'pre_phase','count':0}
    claim=s.blob(root+'/phases/node_compute_personas.claim.json')
    claim.upload_from_string(m.json_bytes({'input_checksum':c['checksum'],'phase':'node_compute_personas','status':'failed'}))
    assert m.resume_redispatch_decision(r,c,client=s)=={'redispatchable':True,'reason':'phase_failed:node_compute_personas','count':0}
    past_cutoff=datetime(2026,10,2,0,45,tzinfo=timezone.utc)
    cutoff_dec=m.resume_redispatch_decision(r,c,client=s,now=past_cutoff)
    assert cutoff_dec['redispatchable'] is False and cutoff_dec['reason']=='cutoff_or_context:premarket_allocation_cutoff'
    claim.raw=m.json_bytes({'input_checksum':c['checksum'],'phase':'node_compute_personas','status':'ambiguous'})
    ambig_dec=m.resume_redispatch_decision(r,c,client=s)
    j.state='failed'
    ambig_disp=m.dispatch(r,c,jobs_client=j,client=s)
    assert ambig_dec=={'redispatchable':False,'reason':'premarket_phase_outcome_requires_reconciliation:node_compute_personas','count':0}
    assert ambig_disp['status']=='reconciliation_required' and ambig_disp['reason']==ambig_dec['reason']
    for name in m.SERVING_PHASES:
        s.blob(root+'/phases/'+name+'.json.gz').raw=b'sealed'
    done_dec=m.resume_redispatch_decision(r,c,client=s)
    done_disp=m.dispatch(r,c,jobs_client=j,client=s)
    assert done_dec=={'redispatchable':False,'reason':'premarket_completed_phases_require_terminal_reconciliation','count':0}
    assert done_disp['status']=='reconciliation_required' and done_disp['reason']==done_dec['reason']
    s.blob(root+'/nonretryable-inputs.json').raw=b'{}'
    assert m.resume_redispatch_decision(r,c,client=s)=={'redispatchable':False,'reason':'nonretryable_inputs','count':0}

def test_transient_d1_classifier_matches_only_exhausted_client_errors():
    from services.d1_client import is_transient_d1_error
    for message in (TRANSIENT_D1,'D1 request failed: HTTP 503: unavailable','D1 raw request failed: network error: reset',
                    'D1 request unsuccessful: [{"message":"Requests queued for too long"}]'):
        assert is_transient_d1_error(RuntimeError(message)),message
    implicit=RuntimeError('paired_nav_source_or_capture_failed');implicit.__context__=RuntimeError(TRANSIENT_D1)
    for error in (None,implicit,RuntimeError('D1 request failed: HTTP 401: denied'),
                  RuntimeError('prefix D1 request failed: HTTP 429: x'),ValueError(TRANSIENT_D1)):
        assert not is_transient_d1_error(error),error

def test_postwrite_requires_serving_receipts_and_can_finish_after_allocation_cutoff(f,monkeypatch):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    async def node_paired_nav_setup(value):return {'nav':'sealed'}
    async def node_export_dataset_snapshot(value):return {'snapshot':'deferred'}
    async def node_compute_sector_flow(value):return {'research':'complete'}
    def run(nodes,postwrite=False):return asyncio.run(m.resume(uri,nodes=nodes,
        merge=lambda st,up:st.update(up),client=s,postwrite_only=postwrite))
    with pytest.raises(ValueError,match='serving_not_sealed'):run([node_compute_sector_flow],True)
    run([node_paired_nav_setup,node_export_dataset_snapshot])
    class Late(datetime):
        @classmethod
        def now(cls,tz=None):return datetime(2026,10,2,0,46,tzinfo=timezone.utc)
    monkeypatch.setattr(m,'datetime',Late)
    assert run([node_compute_sector_flow],True)['research']=='complete'
    with pytest.raises(ValueError,match='allocation_cutoff'):run([node_compute_sector_flow])
    with pytest.raises(ValueError,match='phase_invalid'):run([node_paired_nav_setup],True)


def _research_input(f):
    s,state,c=f;r=m.seal_l3(state,client=s)
    path=m.prefix(r['run_date'],r['run_id'])
    s.blob(path+'/morning-input.json').upload_from_string(m.json_bytes({'receipt':r,'context':c}))
    # Serving receipts are preconditions only; postwrite must not load them.
    for name in ('node_paired_nav_setup','node_export_dataset_snapshot'):
        s.blob(path+'/phases/'+name+'.json.gz').upload_from_string(b'serving sealed')
    return s,state,c,r,path,'gs://'+s.name+'/'+path+'/morning-input.json'


def test_postwrite_keeps_full_history_seal_and_serving_reader(f,monkeypatch):
    import hashlib
    from services.premarket_postwrite_state import POSTWRITE_SCHEMA
    row=f[1]['payloads'][0]
    row.update(prices=[{'date':str(i),'close':i+.25} for i in range(728)],
        indicators=[{str(k):i+k+.5 for k in range(29)} for i in range(709)],
        chips=[{'foreign_net':i-100} for i in range(728)])
    f[1]['payload_source_observations']={'2330':{'history':list(range(728))}}
    s,original,c,r,path,uri=_research_input(f)
    source=s.blob(r['state_gcs_uri'].split('/'+s.name+'/')[1])
    raw=source.raw
    serving=m.load_state(r,client=s)
    monkeypatch.setattr(source,'download_as_bytes',lambda:pytest.fail('full download in postwrite'))
    calls=[]
    async def node_compute_sector_flow(st):
        calls.append('sector')
        assert 'payloads' not in st and 'payload_source_observations' not in st
        assert st['pipeline_payload_identity']['count']==1
        return {'sector_flow_summary':{'status':'complete'}}
    async def node_compute_pit_residual_shadow(st):
        calls.append('pit');assert st['sector_flow_summary']['status']=='complete'
        return {'pit_residual_shadow_summary':{'status':'complete'}}
    def run():return asyncio.run(m.resume(uri,nodes=[node_compute_sector_flow,node_compute_pit_residual_shadow],
        merge=lambda st,up:st.update(up),client=s,postwrite_only=True))
    assert run()['pit_residual_shadow_summary']['status']=='complete'
    assert run()['pit_residual_shadow_summary']['status']=='complete'
    assert calls==['sector','pit']
    import gzip
    checkpoint=json.loads(gzip.decompress(s.blob(path+'/phases/node_compute_sector_flow.json.gz').raw))
    assert checkpoint['schema_version']==POSTWRITE_SCHEMA and checkpoint['source_receipt']==r
    assert len(s.blob(path+'/phases/node_compute_sector_flow.json.gz').raw)<4096
    assert source.raw==raw and hashlib.sha256(raw).hexdigest()==r['checksum']
    assert serving['payloads'][0]==row
    assert len(serving['payloads'][0]['prices'])==728
    assert len(serving['payloads'][0]['indicators'])==709
    assert len(serving['payloads'][0]['indicators'][-1])==29
    assert len(serving['payloads'][0]['chips'])==728
    assert m.decode_pipeline_state_envelope(raw)['state']==serving
    with pytest.raises(ValueError,match='schema_invalid'):
        m.decode_pipeline_state_envelope(s.blob(path+'/phases/node_compute_sector_flow.json.gz').raw)


def test_postwrite_resumes_old_full_checkpoint_then_retries_only_failed_node(f,monkeypatch):
    from services.pipeline_async_state_transport import STATE_SCHEMA_V2
    s,state,c,r,path,uri=_research_input(f)
    sealed=m.load_state(r,client=s)
    sealed.update(premarket_context=c,sector_flow_summary={'status':'old-complete'})
    old=s.blob(path+'/phases/node_compute_sector_flow.json.gz')
    old.upload_from_string(m.encode_pipeline_state_envelope({'schema_version':STATE_SCHEMA_V2,'state':sealed}))
    monkeypatch.setattr(old,'download_as_bytes',lambda:pytest.fail('old checkpoint full download'))
    calls=[]
    async def node_compute_sector_flow(st):pytest.fail('completed sector replayed')
    async def node_compute_pit_residual_shadow(st):
        assert 'payloads' not in st
        assert st['sector_flow_summary']['status']=='old-complete'
        calls.append('pit')
        if len(calls)==1:raise RuntimeError('injected research fault')
        return {'pit_residual_shadow_summary':{'status':'complete'}}
    def run():return asyncio.run(m.resume(uri,nodes=[node_compute_sector_flow,node_compute_pit_residual_shadow],
        merge=lambda st,up:st.update(up),client=s,postwrite_only=True))
    with pytest.raises(RuntimeError,match='injected'):run()
    assert run()['pit_residual_shadow_summary']['status']=='complete'
    run();assert calls==['pit','pit']


@pytest.mark.parametrize('damage',['checksum','gzip','identity','context','phase','source','run','checkpoint_roster'])
def test_postwrite_bad_seal_or_checkpoint_never_computes(f,damage):
    import gzip
    from services.premarket_postwrite_state import encode_postwrite_checkpoint
    s,state,c,r,path,uri=_research_input(f)
    source=s.blob(r['state_gcs_uri'].split('/'+s.name+'/')[1])
    projected=m.load_state(r,client=s,postwrite_only=True)
    projected['premarket_context']=c
    if damage=='checksum':source.raw+=b'\x00'
    elif damage=='gzip':source.raw=source.raw[:-8]
    elif damage=='identity':
        envelope=json.loads(gzip.decompress(source.raw));envelope['state']['payloads'][0]['symbol']='wrong'
        source.raw=m.encode_pipeline_state_envelope(envelope)
        import hashlib
        r['checksum']=hashlib.sha256(source.raw).hexdigest()
        s.blob(path+'/l3-receipt.json').raw=m.json_bytes(r)
        s.blob(path+'/morning-input.json').raw=m.json_bytes({'receipt':r,'context':c})
    else:
        envelope=json.loads(gzip.decompress(encode_postwrite_checkpoint(projected,r,
            phase='node_compute_sector_flow',context_checksum=c['checksum'])))
        if damage=='context':envelope['context_checksum']='wrong'
        if damage=='phase':envelope['phase']='node_compute_pit_residual_shadow'
        if damage=='source':envelope['source_receipt']['checksum']='wrong'
        if damage=='run':envelope['state']['run_date']='2026-01-01'
        if damage=='checkpoint_roster':envelope['state']['pipeline_payload_identity']['count']=999
        s.blob(path+'/phases/node_compute_sector_flow.json.gz').raw=m.encode_pipeline_state_envelope(envelope)
    async def node_compute_sector_flow(st):pytest.fail('corrupt input reached computation')
    with pytest.raises((ValueError,EOFError,gzip.BadGzipFile)):
        asyncio.run(m.resume(uri,nodes=[node_compute_sector_flow],merge=lambda st,up:st.update(up),
            client=s,postwrite_only=True))


def test_postwrite_legacy_v1_and_checkpoint_capacity_fail_closed(f):
    from services.premarket_postwrite_state import encode_postwrite_checkpoint,PROJECTION_LIMIT
    from services.pipeline_async_state_transport import STATE_SCHEMA_V1
    s,state,c,r,path,uri=_research_input(f)
    source=s.blob(r['state_gcs_uri'].split('/'+s.name+'/')[1])
    legacy={**state,'l3_payloads':state['payloads']}
    source.raw=m.encode_pipeline_state_envelope({'state':legacy,'schema_version':STATE_SCHEMA_V1})
    import hashlib
    r['checksum']=hashlib.sha256(source.raw).hexdigest()
    s.blob(path+'/l3-receipt.json').raw=m.json_bytes(r)
    projected=m.load_state(r,client=s,postwrite_only=True)
    assert projected['pipeline_payload_identity']['count']==1 and 'payloads' not in projected
    legacy['l3_payloads']=[{'symbol':'different'}]
    source.raw=m.encode_pipeline_state_envelope({'state':legacy,'schema_version':STATE_SCHEMA_V1})
    r['checksum']=hashlib.sha256(source.raw).hexdigest();s.blob(path+'/l3-receipt.json').raw=m.json_bytes(r)
    with pytest.raises(ValueError,match='legacy_mismatch'):m.load_state(r,client=s,postwrite_only=True)
    with pytest.raises(ValueError,match='history_forbidden'):
        encode_postwrite_checkpoint(state,r,phase='node_compute_sector_flow',context_checksum=c['checksum'])
    with pytest.raises(ValueError,match='bytes_exceeded'):
        encode_postwrite_checkpoint({**projected,'sector_flow_summary':{'large':'x'*(PROJECTION_LIMIT+1)}},
            r,phase='node_compute_sector_flow',context_checksum=c['checksum'])

def test_premarket_serving_callback_does_not_wait_for_next_session_research(monkeypatch,f):
    from graphs import daily_pipeline_v2 as graph
    from services import premarket_publication, premarket_postclose
    from test_premarket_publication import prepared
    _,state,_=prepared(f)
    state['paired_nav_collection']={'status':'failed','reason':'research_not_yet_executed'}
    seen=[]
    async def fake_resume(uri, *, nodes, merge, serving_only):
        assert serving_only is True
        seen.extend(node.__name__ for node in nodes)
        return state
    monkeypatch.setattr(m,'resume',fake_resume)
    monkeypatch.setattr(premarket_publication,'read',lambda *args,**kw:{'checksum':'a'*64})
    monkeypatch.setattr(premarket_postclose,'enqueue',lambda *args,**kw:{'status':'queued_postclose'})
    monkeypatch.setattr(graph,'_pipeline_terminal_result',lambda *a,**kw:pytest.fail('NAV terminal validator in morning'))
    result=asyncio.run(graph.run_pipeline_v2_from_premarket('gs://bucket/input'))
    assert result['status']=='completed' and result['postclose_research']['status']=='queued_postclose'
    assert seen==['node_compute_personas','node_recommend','node_write_d1']
    state['errors']=['d1_write:failed']
    assert asyncio.run(graph.run_pipeline_v2_from_premarket('gs://bucket/input'))['status']=='error'


def test_premarket_snapshot_stays_deferred_even_if_global_mode_is_blocking(monkeypatch):
    from graphs import daily_pipeline_v2 as graph
    monkeypatch.setenv('STOCKVISION_RESEARCH_SNAPSHOT_MODE','blocking')
    monkeypatch.setattr(graph,'_assert_pipeline_canonical_window',lambda state:None)
    result=asyncio.run(graph.node_export_dataset_snapshot({
        'run_date':'2026-10-02','producer_run_id':'parent-1','metrics':{},
        'premarket_context':{'trade_date':'2026-10-05'},
    }))
    assert result['metrics']['dataset_snapshot_export']['status']=='deferred'
    monkeypatch.setenv('STOCKVISION_EXPORT_RESEARCH_SNAPSHOT','0')
    result=asyncio.run(graph.node_export_dataset_snapshot({
        'run_date':'2026-10-02','producer_run_id':'parent-1','metrics':{},
        'premarket_context':{'trade_date':'2026-10-05'},
    }))
    assert result['metrics']['dataset_snapshot_export']['status']=='deferred'
    assert result['metrics']['dataset_snapshot_export']['snapshot_enabled'] is False


def test_resume_reuses_verified_cold_file_between_nodes(f):
    from contextlib import contextmanager
    from services.paired_nav_read_cache import cached_verified_file, _scope
    import tempfile
    from pathlib import Path
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI'];reads=[];directories=[]
    @contextmanager
    def acquire():
        reads.append(1)
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'payload';p.write_bytes(b'verified compressed source');yield str(p)
    async def first(value):
        with cached_verified_file('verified-original',acquire) as p:assert Path(p).read_bytes()
        directories.append(_scope.get().directory)
        return {}
    async def second(value):
        with cached_verified_file('verified-original',acquire) as p:assert Path(p).read_bytes()
        return {}
    asyncio.run(m.resume(uri,nodes=[first,second],merge=lambda st,up:st.update(up),client=s))
    assert reads==[1]
    assert not Path(directories[0]).exists()

@pytest.mark.parametrize('clock,expected',[('150000','2026-10-08T15:00:00+08:00'),('235959','2026-10-08T23:59:59+08:00'),('000000','2026-10-09T00:00:00+08:00'),('045953','2026-10-09T04:59:53+08:00'),('050000','2026-10-09T05:00:00+08:00')])
def test_night_opening_session_converts_to_civil_time(clock,expected):
    news={'evidence_receipt':{'sha256':'a'*64},'macro_evidence':{'taifex_night':{
        'date':'20261008','time':clock,'lastPrice':48705,'changePct':-1.32,'changePoints':-652}}}
    row=m.source_records(None,news,captured_at='2026-10-12T08:40:18+00:00')[-1]
    assert row['observed_at']==expected
    assert row['session']=='2026-10-08'
    assert row['available_at']=='2026-10-12T08:40:18+00:00'


def test_actual_oct12_night_source_passes_original_96h_and_future_still_fails():
    from services.premarket_information import build_information_delta
    news={'evidence_receipt':{'sha256':'a'*64},'macro_evidence':{'taifex_night':{
        'date':'20261008','time':'045953','lastPrice':48705,'changePct':-1.32,'changePoints':-652}}}
    cutoff='2026-10-12T08:40:18+00:00'
    records=m.source_records(None,news,captured_at=cutoff)
    baseline={'signal_date':'2026-10-08','available_at':'2026-10-12T03:00:00+00:00','l3_snapshot_id':'sealed','sources':[]}
    result=build_information_delta(baseline=baseline,current_records=records,cutoff=cutoff,
        trade_date='2026-10-12',required_sources=('taifex-night',),max_age_seconds={'taifex-night':96*3600})
    assert result['source_age_seconds']['taifex-night']==301225
    news['macro_evidence']['taifex_night']['date']='20261012'
    with pytest.raises(ValueError,match='future_information:taifex-night'):
        build_information_delta(baseline=baseline,current_records=m.source_records(None,news,captured_at=cutoff),
            cutoff=cutoff,trade_date='2026-10-12',required_sources=('taifex-night',),max_age_seconds={'taifex-night':96*3600})


def test_long_closure_session_floor_lifts_only_the_night_age_limit(monkeypatch):
    # 10/27 07:45: Oct 23 typhoon, weekend, Oct 26 holiday. The Worker report recorded the
    # last trading day (newsAnalyst taifex_session_floor); the Oct 22 session is ~99h old.
    monkeypatch.setenv('GCS_BUCKET_NAME','local-fixture')
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):return datetime(2026,10,26,23,45,tzinfo=timezone.utc)
    monkeypatch.setattr(m,'datetime',Clock)
    night={'date':'20261022','time':'045959','lastPrice':45654,'changePct':-1.25,'changePoints':-580}
    def run(floor,opened='20261022'):
        s=Storage()
        state={'run_date':'2026-10-22','producer_run_id':'root','payloads':[{'symbol':'2330'}],
            'predictions':{'2330':{'score':.5}},'metrics':{},'premarket_baseline':{
              'signal_date':'2026-10-22','available_at':'2026-10-22T14:00:00+00:00','sources':[]}}
        macro={'taifex_night':{**night,'date':opened}}
        if floor is not None:macro['taifex_session_floor']=floor
        c={'trade_date':'2026-10-27','cutoff':'2026-10-26T23:40:00+00:00',
          'us':{'date':'2026-10-27','fetched_at':'2026-10-26T23:00:00+00:00','source_times':{'sox':'2026-10-26T20:00:00+00:00'},'sox_close':100},
          'news':{'date':'2026-10-27','cutoff':'2026-10-26T23:00:00+00:00','evidence_receipt':{'sha256':'f'*64},
            'evidence':[],'macro_evidence':macro}}
        c['checksum']=m.digest(c)
        r=m.seal_l3(state,client=s);j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
        uri=j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI'];seen=[]
        async def l4(value):
            seen.append(value['premarket_information']);return {}
        asyncio.run(m.resume(uri,nodes=[l4],merge=lambda st,up:st.update(up),client=s))
        return seen[0]
    ok=run('2026-10-22')
    assert ok['source_age_seconds']['taifex-night']>96*3600
    assert 'degraded_sources' not in ok
    # Card #1018 SPEC §G: without a valid session floor, a >96h night session is rejected as stale
    # (never substituted into source_age_seconds/changes) and degrades to missing rather than halting the plan.
    for floor,opened in [(None,'20261022'),('2026-10-12','20261022'),('2026-10-27','20261022'),
                         ('2026-10-23','20261022'),('20261022','20261022')]:
        degraded=run(floor,opened)
        assert 'taifex-night' not in degraded['source_age_seconds']
        assert all(ch['source_key']!='taifex-night' for ch in degraded['changes'])
        assert 'taifex-night' in degraded['missing']
        assert degraded['degraded_sources']=={'taifex-night':'stale'}
    for opened in ('2026/10/22','2026-10-22X'):
        assert m.taifex_night_max_age({'macro_evidence':{'taifex_session_floor':'2026-10-22',
            'taifex_night':{**night,'date':opened}}},'2026-10-27')==96*3600


def test_context_checksum_matches_worker_json_stringify(monkeypatch):
    # 2026-11-16: DXY moved 9.66e-06 over the weekend; Python wrote 9.664...e-06
    # where JSON.stringify writes 0.000009664..., and allocate failed three times.
    # Expected text and hash come from the Worker's stable() under node.
    nums=[9.664932290878164e-06,1e-7,1.5e-7,0.000001,1e21,123456789012345680000,1e16,-0.0,3.0,-2.5e-5,0.1]
    assert m._js_canonical(nums)==('[0.000009664932290878164,1e-7,1.5e-7,0.000001,1e+21,'
        '123456789012345680000,10000000000000000,0,3,-0.000025,0.1]')
    monkeypatch.setenv('PIPELINE_DAILY_PLAN_OWNER',m.OWNER)
    context={'trade_date':'2026-10-12','cutoff':'2026-10-12T00:40:18.152Z',
        'us':{'dxy_return':9.664932290878164e-06,'sector':'半導體','\U0001F600':1,'￿':2}}
    assert m._js_canonical(context)==('{"cutoff":"2026-10-12T00:40:18.152Z","trade_date":"2026-10-12",'
        '"us":{"dxy_return":0.000009664932290878164,"sector":"半導體","\U0001F600":1,"￿":2}}')
    assert m.digest(context)!=m.worker_digest(context)
    context['checksum']='a681af3e1c8c184d87caef55cd021a3032a28860258d9a4b83df803cc72921dc'
    m.validate_context({'run_date':'2026-10-08'},context,now=datetime(2026,10,12,0,44,tzinfo=timezone.utc))


@pytest.mark.parametrize('signal,trade', [('2026-10-15', '2026-10-16'), ('2026-10-16', '2026-10-19')])
def test_former_recovery_dates_follow_normal_cutoff_age_and_calendar_rules(monkeypatch, signal, trade):
    monkeypatch.setenv('PIPELINE_DAILY_PLAN_OWNER', m.OWNER)
    receipt = {'run_date': signal}
    # 08:44 TW passes with a fresh context
    context = {'trade_date': trade, 'cutoff': f'{trade}T06:45:00+08:00'}
    context['checksum'] = m.worker_digest(context)
    m.validate_context(receipt, context, now=datetime.fromisoformat(f'{trade}T08:44:00+08:00'))
    # 08:45 TW fails with premarket_allocation_cutoff (no dated recovery bypass)
    with pytest.raises(ValueError, match='premarket_allocation_cutoff'):
        m.validate_context(receipt, context, now=datetime.fromisoformat(f'{trade}T08:45:00+08:00'))
    # Context older than 120 minutes fails with premarket_context_stale
    stale_ctx = {'trade_date': trade, 'cutoff': f'{trade}T06:43:00+08:00'}
    stale_ctx['checksum'] = m.worker_digest(stale_ctx)
    with pytest.raises(ValueError, match='premarket_context_stale'):
        m.validate_context(receipt, stale_ctx, now=datetime.fromisoformat(f'{trade}T08:44:00+08:00'))
    # Non-previous-trading-day signal date fails with premarket_signal_date_invalid
    with pytest.raises(ValueError, match='premarket_signal_date_invalid'):
        m.validate_context({'run_date': '2026-10-14'}, context, now=datetime.fromisoformat(f'{trade}T08:44:00+08:00'))
    # Non-trading day fails with premarket_non_trading_day
    weekend = {'trade_date': '2026-10-17', 'cutoff': '2026-10-17T08:00:00+08:00'}
    weekend['checksum'] = m.worker_digest(weekend)
    with pytest.raises(ValueError, match='premarket_non_trading_day'):
        m.validate_context({'run_date': '2026-10-16'}, weekend, now=datetime.fromisoformat('2026-10-17T08:30:00+08:00'))


def test_completed_only_rechecks_all_phases_and_never_reruns_nodes(f, monkeypatch):
    from services.pipeline_async_state_transport import encode_pipeline_state_envelope, STATE_SCHEMA_V2
    s, state, c = f
    state['premarket_context'] = c
    state['pipeline_payload_identity'] = m.build_pipeline_payload_identity(state['payloads'])
    r = m.seal_l3(state, client=s)
    p = m.prefix(state['run_date'], state['producer_run_id'])
    m.immutable(s.blob(p + '/morning-input.json'), m.json_bytes({'receipt': r, 'context': c}))
    for name in m.SERVING_PHASES:
        m.immutable(s.blob(p + '/phases/' + name + '.json.gz'),
                    encode_pipeline_state_envelope({'schema_version': STATE_SCHEMA_V2, 'state': state}))
    monkeypatch.setenv('PIPELINE_PREMARKET_COMPLETED_ONLY', '1')
    calls = []
    nodes = []
    for name in m.SERVING_PHASES:
        async def node(st):
            calls.append('node')
            raise AssertionError('must not rerun')
        node.__name__ = name
        nodes.append(node)
    uri = 'gs://' + s.name + '/' + p + '/morning-input.json'
    restored = asyncio.run(m.resume(uri, nodes=nodes, merge=lambda st, up: st.update(up), client=s))
    assert restored['predictions'] == state['predictions'] and calls == []
    s.blob(p + '/phases/node_write_d1.json.gz').raw = None
    with pytest.raises(ValueError, match='incomplete'):
        asyncio.run(m.resume(uri, nodes=nodes, merge=lambda st, up: st.update(up), client=s))

def test_completed_failed_pipeline_is_parked_without_relaunch_or_large_reads(f,monkeypatch):
    s,state,c=f;r=m.seal_l3(state,client=s);j=Jobs()
    first=m.dispatch(r,c,jobs_client=j,client=s)
    root=m.prefix(r['run_date'],r['run_id'])
    for name in m.SERVING_PHASES:
        s.blob(root+'/phases/'+name+'.json.gz').raw=b'sealed'
    monkeypatch.setattr(m,'load_state',lambda *a,**kw:pytest.fail('large state read'))
    j.state='failed'
    for _ in range(2):
        result=m.dispatch(r,c,jobs_client=j,client=s)
        assert result['status']=='reconciliation_required'
        assert result['reason']=='premarket_completed_phases_require_terminal_reconciliation'
        assert result['execution_name']==first['execution_name']
    assert len(j.calls)==1
    assert all(s.blob(root+'/phases/'+name+'.json.gz').downloads==0 for name in m.SERVING_PHASES)


def _premarket_routes():
    # Compile the real route functions without importing the server app.
    import ast
    from pathlib import Path
    from fastapi import HTTPException, Request
    source = Path(__file__).resolve().parents[1] / 'routers/pipeline.py'
    fns = [n for n in ast.parse(source.read_text(encoding='utf-8')).body
           if isinstance(n, ast.AsyncFunctionDef) and n.name in ('premarket_resume', 'premarket_state')]
    for fn in fns:
        fn.decorator_list = []
    ns = {'Request': Request, 'HTTPException': HTTPException, 'asyncio': asyncio,
          '_jobs_client': object(), '_check_service_token': lambda request: None}
    exec(compile(ast.Module(body=fns, type_ignores=[]), 'pipeline.py', 'exec'), ns)
    return ns, HTTPException


class _Body:
    def __init__(self, body): self.body = body
    async def json(self): return self.body


@pytest.mark.parametrize('error', [ValueError('premarket_seal_mismatch'),
    ValueError('premarket_nonretryable_frozen_atomic_inputs_requires_explicit_recovery'), KeyError('receipt')])
def test_resume_contract_refusal_is_409_not_a_retryable_500(monkeypatch, error):
    # The Worker retries 5xx as an unavailable controller until 08:45; a refusal must fail at once.
    ns, HTTPException = _premarket_routes()
    monkeypatch.setattr(m, 'enabled', lambda: True)
    def refuse(*args, **kwargs): raise error
    monkeypatch.setattr(m, 'dispatch', refuse)
    with pytest.raises(HTTPException) as caught:
        asyncio.run(ns['premarket_resume'](_Body({'receipt': {}, 'context': {}})))
    assert caught.value.status_code == 409


def test_resume_unexpected_fault_stays_5xx_and_success_passes_through(monkeypatch):
    ns, HTTPException = _premarket_routes()
    monkeypatch.setattr(m, 'enabled', lambda: True)
    def crash(*args, **kwargs): raise RuntimeError('gcs unavailable')
    monkeypatch.setattr(m, 'dispatch', crash)
    with pytest.raises(RuntimeError):
        asyncio.run(ns['premarket_resume'](_Body({'receipt': {}, 'context': {}})))
    monkeypatch.setattr(m, 'dispatch', lambda receipt, context, jobs_client: {'status': 'dispatched'})
    assert asyncio.run(ns['premarket_resume'](_Body({'receipt': {}, 'context': {}}))) == {'status': 'dispatched'}


def test_state_seal_refusal_is_409(monkeypatch):
    ns, HTTPException = _premarket_routes()
    monkeypatch.setattr(m, 'enabled', lambda: True)
    def mismatch(*args, **kwargs): raise ValueError('premarket_seal_mismatch')
    monkeypatch.setattr(m, 'read_seal', mismatch)
    with pytest.raises(HTTPException) as caught:
        asyncio.run(ns['premarket_state'](object(), date='2026-09-11', run_id='r'))
    assert caught.value.status_code == 409
    monkeypatch.setattr(m, 'read_seal', lambda day, run_id: None)
    assert asyncio.run(ns['premarket_state'](object(), date='2026-09-11', run_id='r'))['status'] == 'waiting'


def _calendar_case(monkeypatch, run_date, trade_date, **extra):
    """A sealed L3 receipt and an 08:00 TW context for trade_date, with the clock at capture."""
    monkeypatch.setenv('GCS_BUCKET_NAME','local-fixture')
    now=datetime.fromisoformat(trade_date+'T00:00:00+00:00')
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):return now
    monkeypatch.setattr(m,'datetime',Clock)
    s=Storage()
    state={'run_date':run_date,'producer_run_id':'root','payloads':[{'symbol':'2330'}],
        'predictions':{'2330':{'score':.5}},'metrics':{},'premarket_baseline':{
          'signal_date':run_date,'available_at':run_date+'T14:00:00+00:00','sources':[]}}
    receipt=m.seal_l3(state,client=s)
    context={'trade_date':trade_date,'cutoff':trade_date+'T00:00:00+00:00',**extra}
    context['checksum']=m.worker_digest(context)
    return s,receipt,context


def _written(storage):
    return {path for path,blob in storage.blobs.items() if blob.raw is not None}


def test_non_trading_day_resume_writes_no_claim(monkeypatch):
    # Sunday 2026-11-29: a direct /premarket-resume call must not freeze the Friday seal.
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-11-29')
    sealed=_written(s);j=Jobs()
    with pytest.raises(ValueError,match='^premarket_non_trading_day$'):m.dispatch(r,c,jobs_client=j,client=s)
    assert _written(s)==sealed and j.calls==[]
    p=m.prefix(r['run_date'],r['run_id'])
    assert not s.blob(p+'/morning-input.json').exists() and not s.blob(p+'/dispatch.json').exists()


def test_weekday_holiday_is_not_a_trading_day(monkeypatch,tw_holiday_calendar):
    tw_holiday_calendar.holidays['2026-12-01']='fixture closure'
    s,r,c=_calendar_case(monkeypatch,'2026-11-30','2026-12-01')
    with pytest.raises(ValueError,match='^premarket_non_trading_day$'):m.dispatch(r,c,jobs_client=Jobs(),client=s)
    assert not s.blob(m.prefix(r['run_date'],r['run_id'])+'/morning-input.json').exists()
    tw_holiday_calendar.holidays['2026-12-01']=''  # an empty value is not a closure (Worker truthiness)
    m.validate_context(r,c)


def test_friday_seal_resumes_on_monday(monkeypatch):
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-11-30')
    j=Jobs();assert m.dispatch(r,c,jobs_client=j,client=s)['status']=='dispatched' and len(j.calls)==1


def test_friday_seal_skips_monday_holiday(monkeypatch,tw_holiday_calendar):
    tw_holiday_calendar.holidays['2026-11-30']='fixture closure'
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-12-01')
    j=Jobs();assert m.dispatch(r,c,jobs_client=j,client=s)['status']=='dispatched'
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-11-30')
    with pytest.raises(ValueError,match='^premarket_non_trading_day$'):m.dispatch(r,c,jobs_client=Jobs(),client=s)


@pytest.mark.parametrize('run_date,trade_date',[('2026-11-26','2026-11-30'),('2026-11-25','2026-11-27')])
def test_seal_older_than_previous_trading_day_is_rejected(monkeypatch,run_date,trade_date):
    s,r,c=_calendar_case(monkeypatch,run_date,trade_date);sealed=_written(s)
    with pytest.raises(ValueError,match='^premarket_signal_date_invalid$'):m.dispatch(r,c,jobs_client=Jobs(),client=s)
    assert _written(s)==sealed


def test_calendar_kv_transport_failure_fails_closed(monkeypatch,tw_holiday_calendar):
    from services import kv_client,tw_trading_calendar
    monkeypatch.setattr(tw_trading_calendar,'strict_kv_holiday',tw_holiday_calendar.real)
    waits=[];monkeypatch.setattr(tw_trading_calendar.time,'sleep',waits.append)
    def remote(key,timeout=30.0,*,strict=False):
        # kv_client's non-strict mode turns a transport error into "missing".
        if strict:raise RuntimeError('kv_read_transport_failed')
        return None
    monkeypatch.setattr(kv_client,'_get_remote',remote)
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-11-30');sealed=_written(s)
    with pytest.raises(RuntimeError,match='^tw_trading_calendar_holiday_read_failed:holiday:.*:kv_read_transport_failed$'):
        m.dispatch(r,c,jobs_client=Jobs(),client=s)
    assert _written(s)==sealed and waits==[0.5,1.0,2.0]  # retried with backoff before failing closed


def test_existing_non_trading_day_input_cannot_resume(monkeypatch):
    # A morning input frozen before this check existed still cannot run L4.
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-11-29')
    p=m.prefix(r['run_date'],r['run_id']);s.blob(p+'/morning-input.json').upload_from_string(m.json_bytes({'receipt':r,'context':c}))
    ran=[]
    async def l4(state):ran.append(state);return {}
    with pytest.raises(ValueError,match='^premarket_non_trading_day$'):
        asyncio.run(m.resume(f'gs://{s.name}/{p}/morning-input.json',nodes=[l4],merge=lambda st,up:st.update(up),client=s))
    assert ran==[] and not s.blob(p+'/phases/l4.claim.json').exists()


def test_resume_reads_each_calendar_key_once(monkeypatch):
    from services import tw_trading_calendar
    s,r,c=_calendar_case(monkeypatch,'2026-11-27','2026-11-30',us={},news={})
    j=Jobs();m.dispatch(r,c,jobs_client=j,client=s)
    # The information delta has its own tests; this one counts calendar reads only.
    monkeypatch.setattr(m,'build_information_delta',lambda **_:{});monkeypatch.setattr(m,'source_records',lambda *a,**k:[])
    monkeypatch.setattr(m,'taifex_night_max_age',lambda *a:0)
    reads=[];fake=tw_trading_calendar.strict_kv_holiday
    monkeypatch.setattr(tw_trading_calendar,'strict_kv_holiday',lambda key:reads.append(key) or fake(key))
    async def a(state):return {}
    async def b(state):return {}
    asyncio.run(m.resume(j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI'],
        nodes=[a,b],merge=lambda st,up:st.update(up),client=s))
    assert sorted(reads)==['holiday:2026-11-27','holiday:2026-11-30']


@pytest.mark.parametrize('drop_mode,expected_degraded', [
    ('us', {'us-leading': 'missing'}),
    ('news', {'news': 'missing'}),
    ('night', {'taifex-night': 'missing'}),
    ('all', {'news': 'missing', 'taifex-night': 'missing', 'us-leading': 'missing'}),
    ('malformed_night', {'taifex-night': 'malformed'}),
])
def test_resume_succeeds_with_missing_or_malformed_optional_sources(f, drop_mode, expected_degraded):
    """SPEC §G.3/G.4/G.9: Controller resume proceeds when 1 or all 3 optional sources are missing or malformed."""
    s, state, c = f
    ctx = {k: v for k, v in c.items() if k != 'checksum'}
    if drop_mode == 'us':
        ctx['us'] = None
        ctx['missing_sources'] = ['us-leading']
    elif drop_mode == 'news':
        ctx['taifex_night'] = ctx['news']['macro_evidence']['taifex_night']
        ctx['news'] = None
        ctx['missing_sources'] = ['news-headlines']
    elif drop_mode == 'night':
        ctx['news'] = {**ctx['news'], 'macro_evidence': {}}
        ctx['missing_sources'] = ['taifex-night']
    elif drop_mode == 'all':
        ctx['us'] = None
        ctx['news'] = None
        ctx['missing_sources'] = ['news-headlines', 'taifex-night', 'us-leading']
    elif drop_mode == 'malformed_night':
        ctx['news'] = {**ctx['news'], 'macro_evidence': {'taifex_night': {'date': 'bad-date', 'time': 'bad'}}}
        ctx['missing_sources'] = ['taifex-night']
    ctx['checksum'] = m.worker_digest(ctx)
    r = m.seal_l3(state, client=s)
    j = Jobs()
    m.dispatch(r, ctx, jobs_client=j, client=s)
    uri = j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    captured = []
    async def l4(value):
        captured.append(value['premarket_information'])
        return {'final_recommendations': [{'symbol': '2330'}]}
    res = asyncio.run(m.resume(uri, nodes=[l4], merge=lambda st, up: st.update(up), client=s))
    assert res['final_recommendations'] == [{'symbol': '2330'}]
    info = captured[0]
    assert info['degraded_sources'] == expected_degraded
    assert sorted(info['missing']) == sorted(expected_degraded.keys())
    assert info['scores_modified'] is False
    # Retry with same context_hash yields identical result without re-running L4 (SPEC §G.6).
    res_retry = asyncio.run(m.resume(uri, nodes=[l4], merge=lambda st, up: st.update(up), client=s))
    assert len(captured) == 1
    assert res_retry['final_recommendations'] == res['final_recommendations']
    # Late arrival after plan emitted cannot dispatch a second plan (SPEC §G.6).
    ctx_late = {**c}
    with pytest.raises(ValueError, match='immutable'):
        m.dispatch(r, ctx_late, jobs_client=j, client=s)


def test_resume_all_optional_sources_present_matches_baseline_without_degraded_key(f):
    """SPEC §G.9: when all 3 optional sources are present, premarket_information omits degraded_sources."""
    s, state, c = f
    r = m.seal_l3(state, client=s)
    j = Jobs()
    m.dispatch(r, c, jobs_client=j, client=s)
    uri = j.calls[0]['env_overrides']['PIPELINE_PREMARKET_INPUT_GCS_URI']
    captured = []
    async def l4(value):
        captured.append(value['premarket_information'])
        return {'ok': True}
    asyncio.run(m.resume(uri, nodes=[l4], merge=lambda st, up: st.update(up), client=s))
    info = captured[0]
    assert 'degraded_sources' not in info
    assert info['missing'] == []
    assert sorted(info['source_age_seconds'].keys()) == ['news', 'taifex-night', 'us-leading']


@pytest.mark.parametrize('exc_msg', [
    'premarket_risk_data_unavailable:P6:P6 risk check unavailable',
    'premarket_risk_data_unavailable:trading_restrictions:trading_restrictions_unavailable:DEGRADED_KV_FALLBACK',
    'l4_distribution_worker_transport_failed',
    'l4_distribution_worker_http_failed:503',
    'l4_distribution_worker_http_failed:429',
    'l4_distribution_worker_http_failed:408',
])
@pytest.mark.parametrize('wrapped', [False, True])
def test_sa2_pre_seal_account_risk_unreadable_is_redispatched_without_sealing_halt(f, exc_msg, wrapped):
    """Card #1018 SA #2: unreadable risk/account read in pre_seal marks failed (retryable), never ambiguous or halted."""
    calls = []
    fail = [True]

    async def node_recommend(value):
        m.recommend_progress('pre_seal')
        calls.append(1)
        if fail[0]:
            fail[0] = False
            if not wrapped:
                raise RuntimeError(exc_msg)
            try:
                raise RuntimeError(exc_msg)
            except RuntimeError as exc:
                raise RuntimeError('account_read_wrapper') from exc
        m.recommend_progress('seal')
        return {'final_recommendations': [{'symbol': '2330'}]}

    s, r, c, j, run, claim = _recommend_after_personas(f, node_recommend)
    with pytest.raises(RuntimeError):
        run()
    claim_doc = json.loads(claim.raw)
    assert claim_doc['status'] == 'failed'
    assert claim_doc['failure_reason'] == exc_msg
    assert not s.blob(m.prefix(r['run_date'], r['run_id']) + '/phases/node_recommend.json.gz').exists()
    assert m.resume_redispatch_decision(r, c, client=s) == {
        'redispatchable': True,
        'reason': 'phase_failed:node_recommend',
        'count': 0,
    }
    j.state = 'failed'
    dispatched = m.dispatch(r, c, jobs_client=j, client=s)
    assert dispatched['status'] == 'dispatched' and len(j.calls) == 2
    res = run()
    assert res['final_recommendations'] == [{'symbol': '2330'}]
    assert len(calls) == 2


@pytest.mark.parametrize('stage', ['unreported', 'seal'])
def test_sa2_account_risk_unreadable_after_seal_or_unreported_stays_ambiguous(f, stage):
    async def node_recommend(value):
        if stage != 'unreported':
            m.recommend_progress('pre_seal')
        if stage == 'seal':
            m.recommend_progress('seal')
        raise RuntimeError('premarket_risk_data_unavailable:P6:late')

    s, r, c, j, run, claim = _recommend_after_personas(f, node_recommend)
    with pytest.raises(RuntimeError):
        run()
    assert json.loads(claim.raw)['status'] == 'ambiguous'
    j.state = 'failed'
    assert m.dispatch(r, c, jobs_client=j, client=s)['status'] == 'reconciliation_required'


def test_sa2_non_retryable_worker_account_http_400_stays_ambiguous(f):
    async def node_recommend(value):
        m.recommend_progress('pre_seal')
        raise RuntimeError('l4_distribution_worker_http_failed:400')

    s, r, c, j, run, claim = _recommend_after_personas(f, node_recommend)
    with pytest.raises(RuntimeError):
        run()
    assert json.loads(claim.raw)['status'] == 'ambiguous'


def test_sa2_redispatch_limit_exhausted_preserves_risk_unavailable_reason(f):
    s, state, c = f
    r = m.seal_l3(state, client=s)
    j = Jobs()
    root = m.prefix(r['run_date'], r['run_id'])
    m.dispatch(r, c, jobs_client=j, client=s)
    j.state = 'failed'
    for _ in range(m.PREMARKET_RESUME_REDISPATCH_LIMIT):
        m.dispatch(r, c, jobs_client=j, client=s)
    s.blob(root + '/phases/node_recommend.claim.json').upload_from_string(
        m.json_bytes({
            'input_checksum': c['checksum'],
            'phase': 'node_recommend',
            'status': 'failed',
            'failure_reason': 'premarket_risk_data_unavailable:P6:missing',
        })
    )
    with pytest.raises(ValueError, match=r'^premarket_redispatch_limit_exhausted:3:premarket_risk_data_unavailable:P6:missing$'):
        m.dispatch(r, c, jobs_client=j, client=s)


def test_sa_1228_trading_restrictions_unreadable_respects_redispatch_cap_and_0845_cutoff(f, monkeypatch):
    """Card #1018 SA 12/28 ruling: trading_restrictions retries have a hard cap (3) and never drag past 08:45 TW."""
    s, state, c = f
    r = m.seal_l3(state, client=s)
    j = Jobs()
    root = m.prefix(r['run_date'], r['run_id'])
    m.dispatch(r, c, jobs_client=j, client=s)
    j.state = 'failed'
    s.blob(root + '/phases/node_recommend.claim.json').upload_from_string(
        m.json_bytes({
            'input_checksum': c['checksum'],
            'phase': 'node_recommend',
            'status': 'failed',
            'failure_reason': 'premarket_risk_data_unavailable:trading_restrictions:trading_restrictions_unavailable:DEGRADED_KV_FALLBACK',
        })
    )
    # At 08:45 TW cutoff, even with 0 prior redispatches, redispatch is forbidden (must never drag past 08:45).
    at_0845_utc = datetime(2026, 10, 2, 0, 45, tzinfo=timezone.utc)
    decision_0845 = m.resume_redispatch_decision(r, c, client=s, now=at_0845_utc)
    assert decision_0845['redispatchable'] is False
    assert decision_0845['reason'] == 'cutoff_or_context:premarket_allocation_cutoff'

    # Also verify dispatch() itself blocks at 08:45 TW without launching a new job:
    orig_clock = m.datetime
    class Clock0845(datetime):
        @classmethod
        def now(cls, tz=None):
            return at_0845_utc
    monkeypatch.setattr(m, 'datetime', Clock0845)
    with pytest.raises(ValueError, match='premarket_allocation_cutoff'):
        m.dispatch(r, c, jobs_client=j, client=s)
    assert len(j.calls) == 1
    monkeypatch.setattr(m, 'datetime', orig_clock)

    # Before 08:45 TW, redispatch is allowed up to PREMARKET_RESUME_REDISPATCH_LIMIT (3), then stops with exact reason.
    for expected_count in range(1, m.PREMARKET_RESUME_REDISPATCH_LIMIT + 1):
        res = m.dispatch(r, c, jobs_client=j, client=s)
        assert res['redispatch_count'] == expected_count
    with pytest.raises(
        ValueError,
        match=r'^premarket_redispatch_limit_exhausted:3:premarket_risk_data_unavailable:trading_restrictions:trading_restrictions_unavailable:DEGRADED_KV_FALLBACK$',
    ):
        m.dispatch(r, c, jobs_client=j, client=s)


