"""Daily L3 ensemble adoption retirement and active daily-job gate tests.

Daily L3 ensemble adoption was retired under board#555
(L3 roster switches happen via monthly training). Passing a ready `ensemble`
candidate into `run_daily_ev_adoption` must fail fast without calling any
promotion API.
"""
import asyncio
import json

import pytest

from test_nav_l3_adoption import ready, prepared, environment, SESSIONS
from services.paired_nav_daily_adoption import candidate_comparison_wait, run_daily_ev_adoption


def candidate_entry(ready, *, state='candidate', decision='PASS'):
    _, row, nav, *_ = ready
    return {'owner': 'ensemble', 'registry_state': state, 'payload': {
        'artifact_id': row['artifact_id'], 'artifact_checksum': row['payload_checksum'],
        'artifact': json.loads(row['payload_json']), 'training_run_id': row['training_run_id'],
        'source_run_date': '2026-09-07', 'evaluation_business_date': SESSIONS[-1],
        'prospective_validation': {'decision': decision, 'nav_validation': nav}}}


def run(ready, monkeypatch, **kwargs):
    from routers import model_pool
    monkeypatch.setattr(model_pool, 'LEARNING_D1_CLIENT', ready[0])
    return asyncio.run(run_daily_ev_adoption(candidates=[candidate_entry(ready, **kwargs)],
                                            business_date=SESSIONS[-1]))


@pytest.mark.parametrize('state,decision', [('candidate', 'PASS'), ('production', 'HOLD')])
def test_l3_daily_adoption_is_retired_and_never_calls_promotion_api(ready, monkeypatch, state, decision):
    from routers import model_pool
    from services import worker_config_client

    promo_calls = []
    worker_calls = []

    async def forbidden_promotion(request):
        promo_calls.append(request)
        pytest.fail('retired L3 daily adoption must never call bundle promotion API')

    async def forbidden_worker_fetch(path, **kwargs):
        worker_calls.append((path, kwargs))
        pytest.fail(f'retired L3 daily adoption must never call worker API: {path}')

    monkeypatch.setattr(model_pool, 'artifact_registry_active8_bundle_promotion_controller', forbidden_promotion)
    monkeypatch.setattr(worker_config_client, 'worker_fetch', forbidden_worker_fetch)

    with pytest.raises(ValueError, match='^nav_ensemble_daily_adoption_retired$'):
        run(ready, monkeypatch, state=state, decision=decision)

    assert promo_calls == []
    assert worker_calls == []
    assert ready[0].batches == 0


@pytest.mark.parametrize('status', ['waiting', 'completed'])
def test_candidate_comparison_wait_rejects_retired_l3_owner(ready, status):
    payload = candidate_entry(ready)['payload']
    with pytest.raises(ValueError, match='^nav_comparison_owner_invalid$'):
        candidate_comparison_wait(payload, {'status': status}, business_date=SESSIONS[-1], owner='ensemble')


@pytest.mark.parametrize('decision', ['HOLD', 'PENDING'])
def test_daily_nonpass_does_not_publish(ready, monkeypatch, decision):
    result = run(ready, monkeypatch, decision=decision)
    assert result['status'] == 'no_adoption_due'
    assert ready[0].batches == 0


@pytest.mark.parametrize('ready', [False], indirect=['ready'])
def test_original_daily_job_blocks_adoption_on_unresolved_population(ready, prepared, monkeypatch):
    from types import SimpleNamespace
    import oof_materialize_job_main as job
    from routers import model_pool
    from services import d1_domain_client, walk_forward_retrain
    from test_nav_l3_mature_evidence import stamp

    client = ready[0]
    db, bucket, *_ = prepared
    monkeypatch.setattr(model_pool, 'LEARNING_D1_CLIENT', client)
    monkeypatch.setattr(d1_domain_client, 'client_for_domain',
                        lambda domain: SimpleNamespace(query=client.query, batch_execute=db.writer, atomic_batch_execute=db.writer))
    monkeypatch.setattr(walk_forward_retrain, '_get_bucket', lambda: bucket)
    original_daily = job._execute_daily_nav
    monkeypatch.setattr(job, '_execute_daily_nav',
                        lambda **kw: original_daily(**kw, now=stamp(SESSIONS[-1])))
    async def offline_branch(**kwargs):
        assert kwargs['promote'] is False and kwargs['dispatch_full_fit'] is False
        return {'status': 'idempotent_complete'}
    monkeypatch.setattr(job, '_execute_oof_lifecycle', offline_branch)
    result = asyncio.run(job._execute_lifecycle(cadence='daily', end_date=SESSIONS[-1],
        promote=True, dispatch_full_fit=False, expected_cohort_id=None,
        continuation_attempt=0, continuation_only=False))
    for component in ('atomic_candidate_decisions', 'route_candidate_decisions'):
        assert component in result['paired_nav_maturity'], 'daily NAV silently omitted a policy owner'
        assert result['paired_nav_maturity'][component]['candidate_count'] == 0
        assert result['paired_nav_maturity'][component]['failures'] == []
    nav = result['paired_nav_maturity']
    assert result['nav_retry_required'] is True and result['status'] == 'pending'
    assert nav['adoption']['status'] == 'blocked_by_nav_failure'
    assert nav['family_reviews']['failures'] == [
        {'reason': 'nav_daily_population_unresolved', 'counts': {'unmaterialized_selections': 20}}]
    assert client.batches == 0
