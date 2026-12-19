import asyncio
import json

import httpx
import pytest

from services import llm_debate_client as llm
from services import workers_ai_debate_budget as budget


@pytest.fixture(autouse=True)
def isolate_budget_meter(monkeypatch):
    async def reserve(**kwargs):
        return {'conservative_neurons': 100}
    monkeypatch.setattr(budget, 'reserve_call', reserve)
    monkeypatch.delenv('CF_WORKERS_AI_API_TOKEN', raising=False)


@pytest.mark.parametrize('role,model', [(role, llm.model_for_role(role)) for role in ('bull', 'bear', 'judge')])
def test_cloudflare_role_request_and_usage(monkeypatch, role, model):
    monkeypatch.setenv('CF_ACCOUNT_ID', 'a' * 32)
    monkeypatch.setenv('CF_API_TOKEN', 'private-fixture')
    captured, usage = [], []
    def respond(request):
        if request.method == 'GET':
            return httpx.Response(200, json={'success': True, 'result': []})
        captured.append(request)
        return httpx.Response(200, json={'choices': [{'message': {'content': 'Evidence'}, 'finish_reason': 'stop'}],
            'usage': {'prompt_tokens': 120, 'completion_tokens': 30}})
    async def sink(*values):
        usage.append(values)
    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            value = await llm.call_llm('system', 'input', client=client, role=role, cost_sink=sink)
            assert value == ('Evidence', 'cloudflare_workers_ai:' + model)
            assert not client.is_closed
    asyncio.run(scenario())
    assert len(captured) == 1
    assert str(captured[0].url) == 'https://api.cloudflare.com/client/v4/accounts/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/ai/v1/chat/completions'
    payload = json.loads(captured[0].content)
    assert payload['model'] == model
    assert payload['messages'] == [{'role': 'system', 'content': 'system'}, {'role': 'user', 'content': 'input'}]
    assert usage[0] == ('llm_debate', 'cloudflare_workers_ai', model, 120, 30)


@pytest.mark.parametrize('status,payload,error,attempts', [
    (429, {}, 'rate_or_capacity_limited', 1),
    (401, {}, 'http_401', 1),
    (503, {}, 'http_503', 2),
    (200, {}, 'empty_response', 1),
    (200, [], 'invalid_response', 1),
    (200, {'choices': [{'message': {'content': 'VERDICT: APPROVE CONVICTION: 80'}, 'finish_reason': 'length'}]}, 'incomplete_response', 1),
    (200, {'choices': [{'message': {'content': ''}, 'finish_reason': 'stop'}]}, 'incomplete_response', 1),
])
def test_provider_failure_never_falls_back(monkeypatch, status, payload, error, attempts):
    monkeypatch.setenv('CF_ACCOUNT_ID', 'a' * 32)
    monkeypatch.setenv('CF_API_TOKEN', 'private-fixture')
    requests = []
    def respond(request):
        if request.method == 'GET':
            return httpx.Response(200, json={'success': True, 'result': []})
        requests.append(request)
        return httpx.Response(status, json=payload)
    async def sink(*args):
        pass
    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with pytest.raises(RuntimeError, match=error):
                await llm.call_llm('s', 'u', client=client, cost_sink=sink)
    asyncio.run(scenario())
    assert len(requests) == attempts
    assert all(json.loads(r.content)['model'] == llm.JUDGE_MODEL for r in requests)


def test_legacy_model_assignment_cannot_redirect_provider():
    with pytest.raises(ValueError, match='policy_mismatch'):
        asyncio.run(llm.call_llm('s', 'u', ab_force='anthropic'))


def test_daily_quota_stops_both_models_until_utc_reset(monkeypatch):
    account = 'c' * 32
    monkeypatch.setenv('CF_ACCOUNT_ID', account)
    monkeypatch.setenv('CF_API_TOKEN', 'fixture')
    monkeypatch.setattr(llm, '_EXHAUSTED_ACCOUNTS', {})
    calls = []
    def respond(request):
        calls.append(request.method)
        return httpx.Response(200, json={'success': True, 'result': []}) if request.method == 'GET' else httpx.Response(
            429, json={'errors': [{'code': 3036}]})
    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            for role in ('bull', 'bear'):
                with pytest.raises(RuntimeError, match='daily_free_quota_exhausted'):
                    await llm.call_llm('s', 'u', role=role, client=client)
            assert calls == ['POST']
            # A prior UTC date no longer blocks the next day's provider request.
            llm._EXHAUSTED_ACCOUNTS[account] = '2020-01-01'
            with pytest.raises(RuntimeError, match='daily_free_quota_exhausted'):
                await llm.call_llm('s', 'u', client=client)
            assert calls == ['POST', 'POST']
    asyncio.run(scenario())
