import pytest

from graphs import daily_pipeline_v2 as graph
from services.alpha_model_roster import LEGACY_MODELS, R33_MODELS, TIMEXER_MODELS


def pool(order):
    p = {'models': {name: {'status': 'active', 'version': 'v1'} for name in order},
         'l2_feature_sidecars': {'TimesFM': {'status': 'active', 'version': 'v1'}}}
    if tuple(order) not in (LEGACY_MODELS, TIMEXER_MODELS):
        p['model_order'] = list(order)  # the resolver stamps the published R33 roster
    return p


@pytest.mark.parametrize('order', [LEGACY_MODELS, TIMEXER_MODELS, R33_MODELS])
def test_published_roster_pool_passes_the_serving_contract(order, monkeypatch):
    # 11/19 cutover: the core4 R33 pool failed here as "missing XGBoost, DLinear, PatchTST, iTransformer".
    monkeypatch.setattr('services.model_serving_resolver.resolve_serving_pool', lambda **_: pool(order))
    status, _ = graph._load_active8_serving_pool()
    assert tuple(name for name in status if name != 'TimesFM') == order
    versions = graph._load_model_pool_versions()
    assert set(versions[0]) == {*order, 'TimesFM'}


@pytest.mark.parametrize('order', [LEGACY_MODELS, TIMEXER_MODELS, R33_MODELS])
def test_pool_missing_a_roster_model_is_still_rejected(order):
    for name in order:
        p = pool(order)
        del p['models'][name]
        with pytest.raises(RuntimeError, match='missing required model entries'):
            graph._require_model_pool_required_contract(p, 'test')


def test_r33_pool_with_an_invalid_status_is_rejected():
    p = pool(R33_MODELS)
    p['models']['TabM']['status'] = 'bogus'
    with pytest.raises(RuntimeError, match='invalid lifecycle status: TabM=bogus'):
        graph._require_model_pool_required_contract(p, 'test')


CORE4 = ('LightGBM', 'ExtraTrees', 'TabM', 'GNN')
CANDIDATES = ('LightGBM', 'ExtraTrees', 'TabM', 'GNN', 'TimeXer', 'PatchTST', 'iTransformer')
SUBSETS = [CORE4, ('LightGBM', 'TabM', 'GNN'), (*CORE4, 'TimeXer'), ('TabM', 'GNN'), CANDIDATES]


@pytest.mark.parametrize('order', SUBSETS)
def test_any_published_r33_roster_passes_whatever_the_training_constant(order, monkeypatch):
    # ROSTER-MANIFEST: R33_MODELS becomes the training candidates; serving reads the published order.
    monkeypatch.setattr('services.alpha_model_roster.R33_MODELS', CANDIDATES)
    monkeypatch.setattr('services.model_serving_resolver.resolve_serving_pool', lambda **_: pool(order))
    status, _ = graph._load_active8_serving_pool()
    assert tuple(name for name in status if name != 'TimesFM') == order
    for name in order:
        p = pool(order)
        del p['models'][name]
        with pytest.raises(RuntimeError, match='missing required model entries: ' + name):
            graph._require_model_pool_required_contract(p, 'test')


@pytest.mark.parametrize('order', SUBSETS)
def test_r33_pool_without_published_order_fails_closed(order):
    p = pool(order)
    del p['model_order']
    with pytest.raises(RuntimeError, match='missing required model entries'):
        graph._require_model_pool_required_contract(p, 'test')


@pytest.mark.parametrize('order', SUBSETS)
def test_registry_identity_rows_follow_the_published_roster(order, monkeypatch):
    p = pool(order)
    for name in order:
        p['models'][name]['serving_artifact_id'] = name + ':a1'
    seen = {}
    monkeypatch.setattr(graph.LEARNING_D1_CLIENT, 'query', lambda sql, params: seen.update(params=params) or [])
    graph._pipeline_modal_registry_identity_rows(p)
    assert seen['params'] == [name + ':a1' for name in order]
    p['model_order'] = list(order[:-1]) if len(order) > 1 else ['LightGBM']
    with pytest.raises(ValueError, match='alpha_roster_serving_order_not_published'):
        graph._pipeline_modal_registry_identity_rows(p)
