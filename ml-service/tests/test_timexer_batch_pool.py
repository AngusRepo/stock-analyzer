from copy import deepcopy
import pytest
from app.alpha_model_roster import LEGACY_MODELS,TIMEXER_MODELS
from app.prediction_runtime import _require_model_pool_contract,ModelPoolContractError
from app.batch_prediction import _model_pool_status

def pool(order):
    p={'models':{n:{'status':'active'} for n in order},
       'l2_feature_sidecars':{'TimesFM':{'status':'challenger'}}}
    if tuple(order) not in (LEGACY_MODELS,TIMEXER_MODELS):
        p['model_order']=list(order)  # an R33 pool carries its published roster (serving_resolver)
    return p

@pytest.mark.parametrize('order',[LEGACY_MODELS,TIMEXER_MODELS])
def test_exact_eight_model_pool_reaches_native_feature_status_resolution(order):
    p=pool(order);before=deepcopy(p)
    _require_model_pool_contract(p)
    assert tuple(_model_pool_status(p))==order
    assert p==before

@pytest.mark.parametrize('order',[LEGACY_MODELS,TIMEXER_MODELS])
def test_missing_core_or_sequence_is_still_rejected(order):
    for name in order:
        p=pool(order);del p['models'][name]
        with pytest.raises(ModelPoolContractError,match='missing model_pool.models entries'):
            _model_pool_status(p)

def test_both_replacement_models_are_rejected_even_when_one_retired():
    p=pool(TIMEXER_MODELS);p['models']['DLinear']={'status':'retired'}
    with pytest.raises(ModelPoolContractError,match='mixed_replacement'):
        _model_pool_status(p)

def test_timexer_health_and_status_are_not_bypassed():
    p=pool(TIMEXER_MODELS);p['models']['TimeXer']['serving_eligible']=False
    assert _model_pool_status(p)['TimeXer']=='challenger'
    p['models']['TimeXer']['status']='bogus'
    with pytest.raises(ModelPoolContractError,match='invalid model_pool lifecycle status'):
        _model_pool_status(p)


def test_short_history_preserves_native_batch_evidence_without_fabricating_scores():
    from types import SimpleNamespace
    from app import prediction_runtime as runtime
    scores={'XGBoost':0.2,'LightGBM':0.3,'ExtraTrees':0.4,'TabM':0.5}
    req=SimpleNamespace(prices=[{'close':100.0}]*5,stock_id=1,symbol='SHORT',runtime_options={
        runtime._BATCH_FEATURE_RANK_SCORES_KEY:scores,
        runtime._BATCH_MODEL_POOL_KEY:pool(TIMEXER_MODELS),
        runtime._BATCH_FEATURE_CONTEXT_KEY:{'feature_names':['f']},
    })
    result=runtime.predict_stock_v2(req)
    assert result['rank_scores']==scores and result['signal']=='HOLD'
    assert result['production_effect'] is False
    del req.runtime_options[runtime._BATCH_FEATURE_RANK_SCORES_KEY]
    with pytest.raises(ValueError,match='controller_batch_evidence_required'):
        runtime.predict_stock_v2(req)
    req.prices=[]
    with pytest.raises(ValueError,match='current_price_missing'):
        runtime.predict_stock_v2(req)


def test_r33_roster_pool_is_complete_and_keeps_its_order():
    from app.alpha_model_roster import R33_MODELS
    p=pool(R33_MODELS)
    _require_model_pool_contract(p)
    assert tuple(_model_pool_status(p))==R33_MODELS
    for name in R33_MODELS:
        p=pool(R33_MODELS);del p['models'][name]
        with pytest.raises(ModelPoolContractError,match='missing model_pool.models entries'):
            _model_pool_status(p)


def test_r33_roster_preload_skips_models_outside_the_roster(monkeypatch):
    # 11/20: the R33 pool made preload ask for XGBoost status and every chunk became an error row.
    from app import batch_prediction, model_store
    from app.alpha_model_roster import R33_MODELS
    loaded=[]
    monkeypatch.setattr(batch_prediction,'_active_model_artifact_identity',lambda name,pool:{
        'artifact_path':name,'metadata_path':name,'version':'v1','artifact_id':name,'checksum':'c'})
    monkeypatch.setattr(model_store,'load_model',lambda _id,name,**_:(loaded.append(name) or object(),{}))
    import app.tabm_batch_runtime as tabm
    monkeypatch.setattr(tabm,'load_tabm_artifact',lambda pool:None)
    out=batch_prediction.preload_batch_artifacts([{'symbol':'X'}],pool_snapshot=pool(R33_MODELS))
    assert loaded==['LightGBM','ExtraTrees']
    assert out['errors']==[] and out['active_attempted']==3 and out['active_loaded']==3


CORE4=('LightGBM','ExtraTrees','TabM','GNN')
SUBSETS=[CORE4,('LightGBM','TabM','GNN'),('LightGBM','ExtraTrees','TabM','GNN','TimeXer'),('TabM','GNN'),
         ('LightGBM','ExtraTrees','TabM','GNN','TimeXer','PatchTST','iTransformer')]

@pytest.mark.parametrize('order',SUBSETS)
def test_published_r33_roster_pool_keeps_its_order_whatever_r33_models_says(order,monkeypatch):
    # The served roster is the published one (pool model_order), never the training constant.
    from app import alpha_model_roster
    monkeypatch.setattr(alpha_model_roster,'R33_MODELS',SUBSETS[-1])
    p=pool(order)
    _require_model_pool_contract(p)
    assert tuple(_model_pool_status(p))==order
    for name in order:
        q=pool(order);del q['models'][name]
        with pytest.raises(ModelPoolContractError,match='missing model_pool.models entries: '+name):
            _model_pool_status(q)

@pytest.mark.parametrize('order',SUBSETS)
def test_r33_pool_without_its_published_order_fails_closed(order):
    # A three-model pool that lost TabM must not pass as a smaller roster.
    p=pool(order);del p['model_order']
    with pytest.raises(ModelPoolContractError,match='missing model_pool.models entries'):
        _model_pool_status(p)

def test_r33_pool_order_must_be_a_valid_roster():
    p=pool(CORE4);p['model_order']=['GNN','LightGBM','ExtraTrees','TabM']
    with pytest.raises(ModelPoolContractError,match='model_order invalid'):
        _model_pool_status(p)
    p['model_order']=['LightGBM','XGBoost']
    with pytest.raises(ModelPoolContractError,match='model_order invalid'):
        _model_pool_status(p)
