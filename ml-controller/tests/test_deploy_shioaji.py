"""tools/deploy_shioaji.py and the shioaji jobs of deploy-controller.yml (board#661).
Pure logic: gcloud, git and /health are mocked; no cloud calls."""
from __future__ import annotations

from datetime import datetime, timezone
import importlib.util
import io
import json
import re
import subprocess
import urllib.error

import pytest
import yaml

import tools.deploy_shioaji as ds

du = ds.deploy_units
ROOT = ds.ROOT
HEAD, LIVE, QUIET, SIDE = 'e' * 40, '1' * 40, '2' * 40, '3' * 40
DIGEST = 'sha256:' + 'd' * 64
APP_TOKEN = 'super-secret-proxy-service-token-987654321'
ID_TOKEN = 'super-secret-gcp-id-token-123456789'

PROXY = ds.SERVICES['proxy']
RESEARCH = ds.SERVICES['research']
PROXY_DOCKERFILE = (ROOT / PROXY.dockerfile).read_text(encoding='utf-8')
RESEARCH_DOCKERFILE = (ROOT / RESEARCH.dockerfile).read_text(encoding='utf-8')


def tw(text: str) -> datetime:
    return datetime.fromisoformat(text + '+08:00')


AFTER_CLOSE = datetime(2026, 12, 4, 7, 2, 3, tzinfo=timezone.utc)  # Friday 15:02 TW


# --- unit inputs & declared secrets subset ---------------------------------------------------------------

@pytest.mark.parametrize('path, proxy_deploys, research_deploys', [
    ('shioaji-proxy/Dockerfile', True, False),
    ('cloudbuild.shioaji-proxy.yaml', True, False),
    ('shioaji-proxy/main.py', True, False),
    ('shioaji-proxy/requirements.txt', True, False),
    ('shioaji-proxy/tests/x.py', False, False),
    ('shioaji-proxy/tests/test_proxy_security_hardening.py', False, False),
    ('shioaji-research/Dockerfile', False, True),
    ('cloudbuild.shioaji-research.yaml', False, True),
    ('shioaji-research/main.py', False, True),
    ('shioaji-research/requirements.txt', False, True),
    ('shioaji-research/tests/test_research_service.py', False, False),
    ('tools/deploy_shioaji.py', False, False),
    ('worker/src/index.ts', False, False),
])
def test_unit_inputs_isolate_proxy_and_research_and_ignore_tests(path, proxy_deploys, research_deploys):
    assert ds.touched([path], ds.inputs(PROXY, PROXY_DOCKERFILE)) is proxy_deploys
    assert ds.touched([path], ds.inputs(RESEARCH, RESEARCH_DOCKERFILE)) is research_deploys


def test_declared_secrets_are_subsets_of_runtime_identities():
    identities = json.loads((ROOT / 'infra/gcp-runtime-identities.json').read_text(encoding='utf-8'))
    for spec in ds.SERVICES.values():
        allowed = set(identities['secret_access'][spec.identity_key])
        declared = {secret_name for secret_name, _ in spec.declared_secrets.values()}
        assert declared, spec.key
        assert declared.issubset(allowed), (spec.key, declared - allowed)
        assert all(ver == 'latest' for _, ver in spec.declared_secrets.values())


# --- trading-hours submit window guard (both services, 08:30-13:31 TW) -----------------------------------

@pytest.mark.parametrize('at, blocked', [
    ('2026-12-07T08:29:00', False),  # Monday 08:29 -> allowed
    ('2026-12-07T08:29:59', False),
    ('2026-12-07T08:30:00', True),   # Monday 08:30 -> blocked
    ('2026-12-07T13:30:00', True),   # Monday 13:30 -> blocked (aligned with 13:31 close)
    ('2026-12-07T13:30:59', True),
    ('2026-12-07T13:31:00', False),  # Monday 13:31 -> allowed
    ('2026-12-05T10:00:00', False),  # Saturday 10:00 -> allowed
])
@pytest.mark.parametrize('service_key', ['proxy', 'research'])
def test_trading_hours_guard_blocks_both_services_0830_to_1331(at, blocked, service_key, monkeypatch):
    monkeypatch.delenv(ds.OVERRIDE_ENV, raising=False)
    spec = ds.SERVICES[service_key]
    assert ds.in_trading_hours(tw(at)) is blocked
    if blocked:
        with pytest.raises(RuntimeError, match=f'{spec.service}_trading_hours_guard:twse_trading_hours'):
            ds.guard_window(spec, tw(at))
    else:
        ds.guard_window(spec, tw(at))


@pytest.mark.parametrize('at_utc, blocked', [
    (datetime(2026, 12, 7, 0, 29, 59, tzinfo=timezone.utc), False),  # Mon 08:29:59 TW
    (datetime(2026, 12, 7, 0, 30, 0, tzinfo=timezone.utc), True),    # Mon 08:30:00 TW
    (datetime(2026, 12, 7, 5, 30, 59, tzinfo=timezone.utc), True),   # Mon 13:30:59 TW
    (datetime(2026, 12, 7, 5, 31, 0, tzinfo=timezone.utc), False),   # Mon 13:31:00 TW
    (datetime(2026, 12, 7, 9, 0, 0, tzinfo=timezone.utc), False),    # Mon 17:00:00 TW
    (datetime(2026, 12, 6, 16, 30, 0, tzinfo=timezone.utc), False),  # Sun UTC -> Mon 00:30 TW (cross-day)
    (datetime(2026, 12, 5, 1, 0, 0, tzinfo=timezone.utc), False),    # Sat 09:00:00 TW
])
@pytest.mark.parametrize('service_key', ['proxy', 'research'])
def test_trading_hours_guard_converts_utc_to_taiwan(at_utc, blocked, service_key, monkeypatch):
    """#661 CR r2 必修 1 (kills MT): prod passes UTC timestamps; guard MUST convert to TW before comparing."""
    monkeypatch.delenv(ds.OVERRIDE_ENV, raising=False)
    spec = ds.SERVICES[service_key]
    assert ds.in_trading_hours(at_utc) is blocked
    if blocked:
        with pytest.raises(RuntimeError, match=f'{spec.service}_trading_hours_guard:twse_trading_hours'):
            ds.guard_window(spec, at_utc)
    else:
        ds.guard_window(spec, at_utc)


@pytest.mark.parametrize('bad', [
    'wei-go-20261203-shioaji-fix',  # yesterday TW
    'wei-go-20261205-shioaji-fix',  # tomorrow TW
    'go',
    'wei-go-20261204-',
    'wei-go-20261204-Bad Slug',
])
def test_override_rejects_wrong_date_or_format(bad):
    with pytest.raises(RuntimeError, match='shioaji_submit_window_override_invalid'):
        ds.override(bad, AFTER_CLOSE)
    assert ds.override('', AFTER_CLOSE) == ''
    assert ds.override('wei-go-20261204-shioaji-hotfix', AFTER_CLOSE) == 'wei-go-20261204-shioaji-hotfix'


@pytest.mark.parametrize('service_key', ['proxy', 'research'])
def test_valid_override_allows_trading_hours_deploy(service_key, monkeypatch):
    monkeypatch.setenv(ds.OVERRIDE_ENV, 'wei-go-20261207-shioaji-hotfix')
    ds.guard_window(ds.SERVICES[service_key], tw('2026-12-07T10:00:00'))


# --- plan & confirmed_sha --------------------------------------------------------------------------------

@pytest.fixture
def plan_repo(monkeypatch):
    state = {
        'remote': HEAD,
        'change': {'proxy': LIVE, 'research': LIVE},
        'confirmed': {'proxy': 'm1', 'research': 'm1'},
    }
    order = ['old', LIVE, 'pr1', 'm1', HEAD]

    def fake_git(*args):
        if args[0] == 'rev-parse':
            return HEAD
        if args[0] == 'ls-remote':
            return state['remote'] + '\trefs/heads/main'
        if args[:3] == ('rev-list', '--first-parent', HEAD):
            return '\n'.join([HEAD, 'm1', LIVE, 'old'])
        raise AssertionError(args)

    monkeypatch.setattr(ds, 'git', fake_git)
    monkeypatch.setattr(du, 'is_ancestor', lambda old, new: old in order and new in order and order.index(old) <= order.index(new))
    monkeypatch.setattr(ds, 'last_input_change', lambda spec, head: state['change'][spec.key])
    monkeypatch.setattr(ds, 'confirmed_sha', lambda spec: state['confirmed'][spec.key])
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'push')
    return state


def test_plan_all_selects_only_unconfirmed_services_and_respects_trading_hours(plan_repo, tmp_path, monkeypatch):
    summary = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    # Both confirmed -> neither planned
    assert ds.plan('all', 'changed', now=AFTER_CLOSE) == {
        'proxy': 'false', 'research': 'false', 'any': 'false', 'services': '[]'
    }
    # Only proxy unconfirmed -> only proxy planned
    plan_repo['confirmed']['proxy'] = 'old'
    assert ds.plan('all', 'changed', now=AFTER_CLOSE) == {
        'proxy': 'true', 'research': 'false', 'any': 'true', 'services': '["proxy"]'
    }
    # Push during trading hours (13:30) -> neither planned, summary written
    assert ds.plan('all', 'changed', now=tw('2026-12-07T13:30:00')) == {
        'proxy': 'false', 'research': 'false', 'any': 'false', 'services': '[]'
    }
    assert 'shioaji-proxy change' in summary.read_text(encoding='utf-8')
    # Push at 13:31 -> allowed again
    assert ds.plan('proxy', 'changed', now=tw('2026-12-07T13:31:00')) == {'proxy': 'true'}
    # Dispatch in trading hours still plans (meets decide/deploy guard)
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'workflow_dispatch')
    assert ds.plan('all', 'shioaji', now=tw('2026-12-07T10:00:00')) == {
        'proxy': 'true', 'research': 'true', 'any': 'true', 'services': '["proxy","research"]'
    }
    # Remote moved -> false
    plan_repo['remote'] = 'f' * 40
    assert ds.plan('all', 'shioaji', now=AFTER_CLOSE) == {
        'proxy': 'false', 'research': 'false', 'any': 'false', 'services': '[]'
    }


TRUSTED_RUN = {
    'path': '.github/workflows/deploy-controller.yml',
    'head_branch': 'main',
    'event': 'push',
    'repository': {'id': 1, 'full_name': 'o/r'},
    'head_repository': {'id': 1},
}


def test_confirmed_sha_validates_run_trust_and_matrix_job_name(monkeypatch):
    monkeypatch.setenv('GITHUB_REPOSITORY', 'o/r')
    runs = {
        1: {**TRUSTED_RUN, 'head_sha': LIVE},
        2: {**TRUSTED_RUN, 'head_sha': HEAD, 'head_branch': 'feature'},  # untrusted branch
        3: {**TRUSTED_RUN, 'head_sha': HEAD},  # only research passed, not proxy
    }

    def fake_gh(path):
        if path.startswith('repos/o/r/actions/artifacts?'):
            assert f'name={PROXY.confirmed_artifact}' in path
            return {'artifacts': [
                {'name': PROXY.confirmed_artifact, 'created_at': '2026-12-03T00:00:00Z', 'expired': False, 'workflow_run': {'id': 2}},
                {'name': PROXY.confirmed_artifact, 'created_at': '2026-12-02T00:00:00Z', 'expired': False, 'workflow_run': {'id': 3}},
                {'name': PROXY.confirmed_artifact, 'created_at': '2026-12-01T00:00:00Z', 'expired': False, 'workflow_run': {'id': 1}},
            ]}
        run_id = int(path.split('/actions/runs/')[1].split('/')[0].split('?')[0])
        if path.endswith(str(run_id)):
            return runs[run_id]
        if run_id == 3:
            return {'jobs': [{'name': RESEARCH.sync_job, 'steps': [{'name': ds.SYNC_STEP, 'conclusion': 'success'}]}]}
        return {'jobs': [{'name': PROXY.sync_job, 'steps': [{'name': ds.SYNC_STEP, 'conclusion': 'success'}]}]}

    monkeypatch.setattr(du, 'gh', fake_gh)
    assert ds.confirmed_sha(PROXY) == LIVE


# --- /health readback (dual headers, minimal payload fail-closed, token never leaked) --------------------

class Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def make_opener(answers, seen):
    def open_(request, timeout):
        seen.append(request)
        answer = answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return Response(json.dumps(answer).encode())
    return open_


def http_error(url, code, msg='err'):
    return urllib.error.HTTPError(url + '/health', code, msg, {}, None)


@pytest.mark.parametrize('spec, auth_payload, minimal_payload', [
    (PROXY, {'status': 'ok', 'session_epoch': 1, 'provenance': {'sourceSha': HEAD, 'schema': 'v1'}},
     {'status': 'ok', 'service': 'shioaji-proxy', 'ok': True}),
    (RESEARCH, {'status': 'ok', 'connected': True, 'usage': {'connections': 1}, 'provenance': {'sourceSha': HEAD, 'schema': 'v1'}},
     {'status': 'ok', 'service': 'shioaji-research', 'connected': True}),
])
def test_read_health_sends_both_headers_and_fails_closed_on_minimal_payload(spec, auth_payload, minimal_payload):
    seen = []
    answers = [TimeoutError(), http_error(spec.url, 503), auth_payload]
    body = ds.read_health(spec, APP_TOKEN, ID_TOKEN, opener=make_opener(answers, seen), sleep=lambda s: None)
    assert ds.source_sha(body) == HEAD
    assert len(seen) == 3
    req = seen[0]
    assert req.full_url == spec.url + '/health'
    assert req.get_header('Authorization') == f'Bearer {APP_TOKEN}'
    assert req.get_header('X-serverless-authorization') == f'Bearer {ID_TOKEN}'

    # 200 minimal payload MUST fail closed immediately as health_not_authenticated (no retry, not "no commit").
    seen_min = []
    with pytest.raises(RuntimeError, match='health_not_authenticated'):
        ds.read_health(spec, APP_TOKEN, ID_TOKEN, opener=make_opener([minimal_payload], seen_min), sleep=lambda s: None)
    assert len(seen_min) == 1


@pytest.mark.parametrize('code', [401, 403, 404])
def test_read_health_refused_does_not_retry_and_never_leaks_tokens(code):
    seen = []
    err = http_error(PROXY.url, code, f'refused {APP_TOKEN} {ID_TOKEN}')
    with pytest.raises(RuntimeError) as exc_info:
        ds.read_health(PROXY, APP_TOKEN, ID_TOKEN, opener=make_opener([err], seen), sleep=lambda s: None)
    assert str(exc_info.value) == f'health_refused:{code}'
    assert len(seen) == 1
    assert APP_TOKEN not in str(exc_info.value) and ID_TOKEN not in str(exc_info.value)


def test_read_health_unreadable_exception_never_contains_tokens():
    leaking = ConnectionResetError(f'failed with {APP_TOKEN} and {ID_TOKEN}')
    answers = [leaking] * ds.HEALTH_TRIES
    with pytest.raises(RuntimeError) as exc_info:
        ds.read_health(PROXY, APP_TOKEN, ID_TOKEN, opener=make_opener(answers, []), sleep=lambda s: None)
    assert str(exc_info.value) == 'shioaji-proxy_health_unreadable:ConnectionResetError'
    assert APP_TOKEN not in str(exc_info.value) and ID_TOKEN not in str(exc_info.value)

    with pytest.raises(RuntimeError, match='shioaji-proxy_app_token_missing'):
        ds.read_health(PROXY, '', ID_TOKEN, opener=make_opener([], []))
    with pytest.raises(RuntimeError, match='shioaji-proxy_id_token_missing'):
        ds.read_health(PROXY, APP_TOKEN, '', opener=make_opener([], []))


# --- secret reconciliation & Cloud Run deploy/verify/rollback fakes --------------------------------------

def secret_env_entry(env_name: str, secret_name: str, version: str = 'latest') -> dict:
    return {'name': env_name, 'valueFrom': {'secretKeyRef': {'name': secret_name, 'key': version}}}


def make_service_doc(
    spec: ds.ServiceSpec,
    serving: str,
    *,
    secrets: dict[str, tuple[str, str]] | None = None,
    extra_plain_envs: list[dict] | None = None,
    volumes: list[dict] | None = None,
    volume_mounts: list[dict] | None = None,
    tags: dict[str, tuple[str, str]] | None = None,
    urls: list[str] | None = None,
) -> dict:
    sec_map = spec.declared_secrets if secrets is None else secrets
    env_list = [secret_env_entry(k, s, v) for k, (s, v) in sec_map.items()]
    if extra_plain_envs:
        env_list.extend(extra_plain_envs)
    container = {'image': 'x', 'env': env_list}
    if volume_mounts:
        container['volumeMounts'] = volume_mounts
    template_spec = {'containers': [container]}
    if volumes:
        template_spec['volumes'] = volumes
    traffic = [{'revisionName': serving, 'percent': 100}]
    for tag_name, (rev_name, url) in (tags or {}).items():
        traffic.append({'revisionName': rev_name, 'tag': tag_name, 'url': url})
    return {
        'metadata': {'annotations': {'run.googleapis.com/urls': json.dumps(urls if urls is not None else [spec.url])}},
        'spec': {'template': {'spec': template_spec}},
        'status': {'traffic': traffic},
    }


def make_revision_doc(image: str, ready: str = 'True') -> dict:
    return {
        'spec': {'containers': [{'image': image}]},
        'status': {'imageDigest': image, 'conditions': [{'type': 'Ready', 'status': ready}]},
    }


def test_reconcile_secrets_exact_extra_missing_and_wrong_version():
    # Exact match -> empty remove list
    exact = make_service_doc(PROXY, 'shioaji-proxy-old')
    assert ds.reconcile_secrets(PROXY, exact) == []

    # Extra secret -> returns only the extra env name
    with_extra = make_service_doc(
        PROXY, 'shioaji-proxy-old',
        secrets={**PROXY.declared_secrets, 'STALE_BROKER_CERT': ('stockvision-old-cert', 'latest')},
    )
    assert ds.reconcile_secrets(PROXY, with_extra) == ['STALE_BROKER_CERT']

    # Missing declared secret -> fail closed
    missing_map = {k: v for k, v in PROXY.declared_secrets.items() if k != 'SHIOAJI_PERSON_ID'}
    with pytest.raises(RuntimeError, match='secret_binding_missing:SHIOAJI_PERSON_ID'):
        ds.reconcile_secrets(PROXY, make_service_doc(PROXY, 'shioaji-proxy-old', secrets=missing_map))

    # Version != latest -> fail closed
    pinned_ver = {**RESEARCH.declared_secrets, 'PROXY_SERVICE_TOKEN': ('stockvision-shioaji-proxy-service-token', '3')}
    with pytest.raises(RuntimeError, match='secret_binding_mismatch:PROXY_SERVICE_TOKEN'):
        ds.reconcile_secrets(RESEARCH, make_service_doc(RESEARCH, 'shioaji-research-old', secrets=pinned_ver))

    # Wrong secret name -> fail closed
    wrong_name = {**RESEARCH.declared_secrets, 'SHIOAJI_API_KEY': ('wrong-secret', 'latest')}
    with pytest.raises(RuntimeError, match='secret_binding_mismatch:SHIOAJI_API_KEY'):
        ds.reconcile_secrets(RESEARCH, make_service_doc(RESEARCH, 'shioaji-research-old', secrets=wrong_name))


def test_check_service_rejects_volumes_and_source_sha_env():
    with pytest.raises(RuntimeError, match='shioaji-proxy_volumes_not_allowed'):
        ds.check_service(PROXY, make_service_doc(PROXY, 'r1', volumes=[{'name': 'cert'}]))
    with pytest.raises(RuntimeError, match='shioaji-proxy_volumes_not_allowed'):
        ds.check_service(PROXY, make_service_doc(PROXY, 'r1', volume_mounts=[{'name': 'cert', 'mountPath': '/x'}]))
    with pytest.raises(RuntimeError, match='shioaji-proxy_service_env_overrides_the_image_source_sha'):
        ds.check_service(PROXY, make_service_doc(PROXY, 'r1', extra_plain_envs=[{'name': 'STOCKVISION_SOURCE_SHA', 'value': LIVE}]))


def to_revisions(args) -> str:
    return next(a for a in args if a.startswith('--to-revisions=')).split('=', 1)[1]


class FakeCloud:
    def __init__(self, spec: ds.ServiceSpec, serving: str, **service_kwargs):
        self.spec = spec
        self.serving = serving
        self.service_kwargs = service_kwargs
        self.revisions: dict[str, dict] = {}
        self.tags: dict[str, tuple[str, str]] = {}
        self.writes: list[tuple[str, ...]] = []
        self.traffic_fails: set[str] = set()

    def gc(self, *args, timeout=120):
        if args[:3] == ('run', 'services', 'describe'):
            return json.dumps(make_service_doc(self.spec, self.serving, tags=self.tags, **self.service_kwargs))
        if args[:3] == ('run', 'revisions', 'describe'):
            return json.dumps(self.revisions[args[3]])
        self.writes.append(args)
        if args[:3] == ('run', 'services', 'update'):
            suffix = next(a for a in args if a.startswith('--revision-suffix=')).split('=', 1)[1]
            image = next(a for a in args if a.startswith('--image=')).split('=', 1)[1]
            self.revisions.setdefault(f'{self.spec.service}-{suffix}', make_revision_doc(image))
            # Reflect --remove-secrets in live state for subsequent verify calls
            rem = [a.split('=', 1)[1] for a in args if a.startswith('--remove-secrets=')]
            if rem and 'secrets' in self.service_kwargs:
                to_drop = set(rem[0].split(','))
                self.service_kwargs['secrets'] = {
                    k: v for k, v in self.service_kwargs['secrets'].items() if k not in to_drop
                }
            return ''
        if args[:3] == ('run', 'services', 'update-traffic'):
            tag_flags = [a for a in args if a.startswith('--update-tags=')]
            if tag_flags:
                tag_name, rev_name = tag_flags[0].split('=', 1)[1].split('=', 1)
                self.tags[tag_name] = (rev_name, f'https://{tag_name}---{self.spec.service}.asia-east1.run.app')
                return ''
            target = to_revisions(args).rsplit('=', 1)[0]
            if target not in self.traffic_fails:
                self.serving = target
            return ''
        raise AssertionError(args)


HEALTHY_PROXY = {
    'status': 'ok',
    'service': 'shioaji-proxy',
    'ok': True,
    'session_epoch': 2,
    'process_poisoned': False,
    'auth_configured': True,
    'bar_store': {'enabled': True, 'writes': 0},
    'provenance': {'sourceSha': HEAD, 'schema': 'v1'},
}
HEALTHY_RESEARCH = {
    'status': 'ok',
    'service': 'shioaji-research',
    'connected': True,
    'usage': {'connections': 1},
    'provenance': {'sourceSha': HEAD, 'schema': 'v1'},
}


def setup_cloud(monkeypatch, spec: ds.ServiceSpec, serving: str, health_by_url: dict[str | None, dict], **service_kwargs):
    fake = FakeCloud(spec, serving, **service_kwargs)
    health_calls: list[tuple[str | None, str, str]] = []

    def fake_read_health(s, app_tok, id_tok, *, url=None, **_k):
        assert s is spec
        health_calls.append((url, app_tok, id_tok))
        if url in health_by_url:
            val = health_by_url[url]
        else:
            val = health_by_url[None]
        if isinstance(val, BaseException):
            raise val
        return val

    monkeypatch.setattr(ds, 'gc', fake.gc)
    monkeypatch.setattr(ds, 'git', lambda *a: HEAD if a[0] == 'rev-parse' else (_ for _ in ()).throw(AssertionError(a)))
    monkeypatch.setattr(ds, 'read_health', fake_read_health)
    monkeypatch.setenv(ds.APP_TOKEN_ENV, APP_TOKEN)
    monkeypatch.setenv(ds.ID_TOKEN_ENV, ID_TOKEN)
    monkeypatch.delenv(ds.OVERRIDE_ENV, raising=False)
    return fake, health_calls


@pytest.mark.parametrize('spec, health_doc', [
    (PROXY, HEALTHY_PROXY),
    (RESEARCH, HEALTHY_RESEARCH),
])
def test_deploy_stages_no_traffic_reads_tag_url_then_cuts_traffic(spec, health_doc, monkeypatch, tmp_path):
    summary = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    old_rev = f'{spec.service}-sv-old'
    image = f'{spec.repo}@{DIGEST}'
    expected_new = f'{spec.service}-cd-{HEAD[:12]}-1204070203'
    fake, health_calls = setup_cloud(monkeypatch, spec, old_rev, {None: health_doc})

    result = ds.deploy(spec.key, image, old_rev, now=AFTER_CLOSE)
    assert result == {'revision': expected_new}
    assert len(expected_new) <= 63

    update_call, tag_call, traffic_call = fake.writes
    assert update_call[:4] == ('run', 'services', 'update', spec.service)
    assert '--no-traffic' in update_call
    for bad in ds.FORBIDDEN_UPDATE_FLAGS:
        assert not any(a.startswith(bad) for a in update_call), (bad, update_call)
    assert not any(a.startswith('--remove-secrets') for a in update_call)

    assert tag_call[:4] == ('run', 'services', 'update-traffic', spec.service)
    assert f'--update-tags={ds.VERIFY_TAG}={expected_new}' in tag_call

    assert len(health_calls) == 1
    assert health_calls[0][0] == f'https://{ds.VERIFY_TAG}---{spec.service}.asia-east1.run.app'
    assert health_calls[0][1] == APP_TOKEN and health_calls[0][2] == ID_TOKEN

    assert to_revisions(traffic_call) == f'{expected_new}=100'
    assert fake.serving == expected_new
    # Manual rollback command printed to summary with revision name only (zero tokens)
    summary_text = summary.read_text(encoding='utf-8')
    assert f'gcloud run services update-traffic {spec.service} --region=asia-east1 --to-revisions={old_rev}=100' in summary_text
    assert APP_TOKEN not in summary_text and ID_TOKEN not in summary_text


def test_deploy_strips_extra_secret_with_remove_secrets_only(monkeypatch):
    old_rev = 'shioaji-proxy-sv-old'
    image = f'{PROXY.repo}@{DIGEST}'
    extra_secrets = {**PROXY.declared_secrets, 'EXTRA_SECRET_ENV': ('unused-secret', 'latest')}
    fake, _ = setup_cloud(monkeypatch, PROXY, old_rev, {None: HEALTHY_PROXY}, secrets=extra_secrets)

    res = ds.deploy('proxy', image, old_rev, now=AFTER_CLOSE)
    update_call = fake.writes[0]
    assert '--remove-secrets=EXTRA_SECRET_ENV' in update_call
    assert '--no-traffic' in update_call
    for bad in ds.FORBIDDEN_UPDATE_FLAGS:
        assert not any(a.startswith(bad) for a in update_call)
    # Post-deploy verify passes cleanly because extra secret was stripped
    ds.verify('proxy', HEAD, res['revision'])


@pytest.mark.parametrize('tag_sha, expected_label', [
    (LIVE, LIVE),
    ('', 'none'),
])
def test_deploy_does_not_move_traffic_when_tag_url_source_sha_mismatches(tag_sha, expected_label, monkeypatch):
    old_rev = 'shioaji-proxy-sv-old'
    image = f'{PROXY.repo}@{DIGEST}'
    bad_sha_health = {**HEALTHY_PROXY, 'provenance': {'sourceSha': tag_sha, 'schema': 'v1'}}
    fake, _ = setup_cloud(monkeypatch, PROXY, old_rev, {None: bad_sha_health})

    with pytest.raises(RuntimeError, match=f'shioaji-proxy_tag_health_source_sha:{expected_label}!={HEAD}'):
        ds.deploy('proxy', image, old_rev, now=AFTER_CLOSE)
    # Traffic was NEVER moved away from old_rev
    assert fake.serving == old_rev
    assert not any('--to-revisions=' in ' '.join(w) for w in fake.writes)


@pytest.mark.parametrize('spec, health_doc', [
    (PROXY, HEALTHY_PROXY),
    (RESEARCH, HEALTHY_RESEARCH),
])
def test_deploy_entry_guard_blocks_trading_hours_with_zero_writes_unless_overridden(spec, health_doc, monkeypatch):
    old_rev = f'{spec.service}-sv-old'
    image = f'{spec.repo}@{DIGEST}'
    mon_open = tw('2026-12-07T10:00:00')
    fake, _ = setup_cloud(monkeypatch, spec, old_rev, {None: health_doc})

    with pytest.raises(RuntimeError, match=f'{spec.service}_trading_hours_guard:twse_trading_hours'):
        ds.deploy(spec.key, image, old_rev, now=mon_open)
    assert fake.writes == [] and fake.serving == old_rev

    # Valid same-day TW override allows deploy.
    monkeypatch.setenv(ds.OVERRIDE_ENV, 'wei-go-20261207-shioaji-hotfix')
    res = ds.deploy(spec.key, image, old_rev, now=mon_open)
    assert fake.serving == res['revision']


@pytest.mark.parametrize('spec, health_doc', [
    (PROXY, HEALTHY_PROXY),
    (RESEARCH, HEALTHY_RESEARCH),
])
@pytest.mark.parametrize('tick_pair', [
    (tw('2026-12-07T08:29:00'), tw('2026-12-07T08:30:00')),
    (datetime(2026, 12, 7, 0, 29, 0, tzinfo=timezone.utc), datetime(2026, 12, 7, 0, 30, 0, tzinfo=timezone.utc)),
], ids=['tw', 'utc'])
def test_deploy_pre_cutover_guard_leaves_new_revision_at_zero_traffic_when_window_opens(
    spec, health_doc, tick_pair, monkeypatch
):
    old_rev = f'{spec.service}-sv-old'
    image = f'{spec.repo}@{DIGEST}'
    fake, _ = setup_cloud(monkeypatch, spec, old_rev, {None: health_doc})
    # Starts at 08:29 TW (00:29Z, passes entry guard), crosses into 08:30 TW (00:30Z) before move_traffic.
    ticks = iter(tick_pair)

    with pytest.raises(RuntimeError, match=f'{spec.service}_trading_hours_guard:twse_trading_hours'):
        ds.deploy(spec.key, image, old_rev, now_fn=ticks.__next__)
    assert fake.serving == old_rev
    assert not any('--to-revisions=' in ' '.join(w) for w in fake.writes)


@pytest.mark.parametrize('spec, health_doc', [
    (PROXY, HEALTHY_PROXY),
    (RESEARCH, HEALTHY_RESEARCH),
])
def test_decide_guards_trading_hours_only_when_deploy_is_true(spec, health_doc, monkeypatch):
    old_rev = f'{spec.service}-sv-old'
    mon_open = tw('2026-12-07T10:00:00')
    # When live == HEAD -> deploy=false -> read-only no-op does not raise during trading hours.
    setup_cloud(monkeypatch, spec, old_rev, {None: health_doc})
    assert ds.decide(spec.key, 'changed', now=mon_open) == {
        'deploy': 'false', 'gate_base': '', 'live_sha': HEAD, 'revision': old_rev,
    }
    # When live has no commit -> deploy=true -> blocked during trading hours.
    no_sha_health = {**health_doc, 'provenance': {'sourceSha': '', 'schema': 'v1'}}
    setup_cloud(monkeypatch, spec, old_rev, {None: no_sha_health})
    with pytest.raises(RuntimeError, match=f'{spec.service}_trading_hours_guard:twse_trading_hours'):
        ds.decide(spec.key, 'changed', now=mon_open)


def test_deploy_refuses_unready_revision_and_traffic_drift_before_tag_readback(monkeypatch):
    old_rev = 'shioaji-proxy-sv-old'
    image = f'{PROXY.repo}@{DIGEST}'
    expected_new = f'shioaji-proxy-cd-{HEAD[:12]}-1204070203'

    # MK: staged revision Ready != True -> fails closed before tagging or traffic cutover.
    fake_unready, _ = setup_cloud(monkeypatch, PROXY, old_rev, {None: HEALTHY_PROXY})
    fake_unready.revisions[expected_new] = make_revision_doc(image, ready='False')
    with pytest.raises(RuntimeError, match='shioaji-proxy_revision_not_ready'):
        ds.deploy('proxy', image, old_rev, now=AFTER_CLOSE)
    assert [w[2] for w in fake_unready.writes] == ['update'] and fake_unready.serving == old_rev

    # MA: traffic moved by an external actor while attaching cd-verify tag -> fails closed before cutover.
    fake_drift, _ = setup_cloud(monkeypatch, PROXY, old_rev, {None: HEALTHY_PROXY})
    orig_gc = fake_drift.gc

    def gc_with_drift(*args, timeout=120):
        out = orig_gc(*args, timeout=timeout)
        if args[:3] == ('run', 'services', 'update-traffic') and any(a.startswith('--update-tags=') for a in args):
            fake_drift.serving = 'shioaji-proxy-external-move'
        return out

    monkeypatch.setattr(ds, 'gc', gc_with_drift)
    with pytest.raises(RuntimeError, match='shioaji-proxy_traffic_changed_before_tag_readback'):
        ds.deploy('proxy', image, old_rev, now=AFTER_CLOSE)
    assert not any('--to-revisions=' in ' '.join(w) for w in fake_drift.writes)


def test_deploy_rolls_back_when_traffic_switch_fails(monkeypatch, tmp_path):
    summary = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    old_rev = 'shioaji-proxy-sv-old'
    image = f'{PROXY.repo}@{DIGEST}'
    expected_new = f'shioaji-proxy-cd-{HEAD[:12]}-1204070203'
    fake, _ = setup_cloud(monkeypatch, PROXY, old_rev, {None: HEALTHY_PROXY})
    fake.traffic_fails.add(expected_new)

    with pytest.raises(RuntimeError, match=f'shioaji-proxy_traffic_not_moved:{old_rev}'):
        ds.deploy('proxy', image, old_rev, now=AFTER_CLOSE)
    to_rev_writes = [to_revisions(w) for w in fake.writes if any(a.startswith('--to-revisions=') for a in w)]
    assert to_rev_writes == [f'{expected_new}=100', f'{old_rev}=100']
    assert fake.serving == old_rev
    # Manual rollback command is already written BEFORE move_traffic so it survives cutover failure.
    summary_text = summary.read_text(encoding='utf-8')
    assert f'gcloud run services update-traffic shioaji-proxy --region=asia-east1 --to-revisions={old_rev}=100' in summary_text
    assert APP_TOKEN not in summary_text and ID_TOKEN not in summary_text


def test_verify_enforces_service_specific_health_invariants(monkeypatch):
    rev_p = f'shioaji-proxy-cd-{HEAD[:12]}-1204070203'
    fake_p, _ = setup_cloud(monkeypatch, PROXY, rev_p, {None: HEALTHY_PROXY})
    ds.verify('proxy', HEAD, rev_p)

    for mutated, pattern in [
        ({**HEALTHY_PROXY, 'process_poisoned': True}, 'shioaji-proxy_health_process_poisoned'),
        ({**HEALTHY_PROXY, 'auth_configured': False}, 'shioaji-proxy_health_auth_not_configured'),
        ({**HEALTHY_PROXY, 'bar_store': {'enabled': False}}, 'shioaji-proxy_health_bar_store_disabled'),
        ({**HEALTHY_PROXY, 'provenance': {'sourceSha': LIVE}}, f'shioaji-proxy_health_source_sha:{LIVE}!={HEAD}'),
    ]:
        setup_cloud(monkeypatch, PROXY, rev_p, {None: mutated})
        with pytest.raises(RuntimeError, match=pattern):
            ds.verify('proxy', HEAD, rev_p)

    # ME: extra undeclared secret still present after deploy -> verify fails closed.
    setup_cloud(
        monkeypatch, PROXY, rev_p, {None: HEALTHY_PROXY},
        secrets={**PROXY.declared_secrets, 'LEFTOVER_SECRET': ('unused-secret', 'latest')},
    )
    with pytest.raises(RuntimeError, match='shioaji-proxy_undeclared_secrets_present:LEFTOVER_SECRET'):
        ds.verify('proxy', HEAD, rev_p)

    rev_r = f'shioaji-research-cd-{HEAD[:12]}-1204070203'
    setup_cloud(monkeypatch, RESEARCH, rev_r, {None: HEALTHY_RESEARCH})
    ds.verify('research', HEAD, rev_r)

    setup_cloud(monkeypatch, RESEARCH, rev_r, {None: {**HEALTHY_RESEARCH, 'connected': False}})
    with pytest.raises(RuntimeError, match='shioaji-research_health_disconnected'):
        ds.verify('research', HEAD, rev_r)


def test_rollback_refuses_foreign_revision_and_moves_only_this_commits_cd_revision(monkeypatch):
    old_rev = 'shioaji-proxy-sv-old'
    ours = f'shioaji-proxy-cd-{HEAD[:12]}-1204070203'
    fake, _ = setup_cloud(monkeypatch, PROXY, old_rev, {None: HEALTHY_PROXY})
    assert ds.rollback('proxy', old_rev) == 'unchanged' and fake.writes == []

    fake.serving = ours
    assert ds.main(['rollback', '--service', 'proxy', '--to', old_rev]) == 0
    assert fake.serving == old_rev

    # Traffic on a manual hotfix revision -> refused, untouched
    fake.serving = 'shioaji-proxy-manual-hotfix'
    with pytest.raises(RuntimeError, match='shioaji-proxy_rollback_refused_traffic_on:shioaji-proxy-manual-hotfix'):
        ds.rollback('proxy', old_rev)
    assert fake.serving == 'shioaji-proxy-manual-hotfix'

    # Traffic on another commit's CD revision -> refused, untouched
    other_cd = f'shioaji-proxy-cd-{LIVE[:12]}-1201000000'
    fake.serving = other_cd
    with pytest.raises(RuntimeError, match='shioaji-proxy_rollback_refused'):
        ds.rollback('proxy', old_rev)
    assert fake.serving == other_cd


# --- build recipes & Dockerfiles -------------------------------------------------------------------------

@pytest.mark.parametrize('spec', [PROXY, RESEARCH])
def test_cloudbuild_recipes_and_dockerfiles_bake_commit(spec):
    config = yaml.safe_load((ROOT / spec.recipe).read_text(encoding='utf-8'))
    assert config['serviceAccount'] == f'projects/{ds.PROJECT}/serviceAccounts/{ds.BUILDER}'
    assert config['options']['logging'] == 'CLOUD_LOGGING_ONLY'
    assert config['substitutions'] == {'_SOURCE_SHA': ''}
    tag = f'{spec.repo}:${{_SOURCE_SHA}}'
    assert config['images'] == [tag]
    require, build_step = config['steps']
    assert re.fullmatch(r'gcr\.io/cloud-builders/docker@sha256:[0-9a-f]{64}', require['name'])
    assert build_step['name'] == require['name']
    assert require['id'] == 'require-commit' and '^[0-9a-f]{40}$$' in require['args'][1]
    args = build_step['args']
    assert args[args.index('--tag') + 1] == tag
    assert args[args.index('--file') + 1] == spec.dockerfile
    assert args[args.index('--build-arg') + 1] == 'STOCKVISION_SOURCE_SHA=${_SOURCE_SHA}'
    assert args[-1] == spec.context_dir

    # Exercise require-commit shell guard
    script = require['args'][1]
    for value, code in [(HEAD, 0), ('', 1), ('manual', 1), (HEAD[:39], 1), (HEAD.upper(), 1)]:
        text = script.replace('${_SOURCE_SHA}', value).replace('$$', '$')
        assert subprocess.run(['bash', '-c', text], capture_output=True).returncode == code, value

    df_lines = [line.strip() for line in (ROOT / spec.dockerfile).read_text(encoding='utf-8').splitlines()]
    assert 'ARG STOCKVISION_SOURCE_SHA=' in df_lines
    assert 'ENV STOCKVISION_SOURCE_SHA=${STOCKVISION_SOURCE_SHA}' in df_lines


@pytest.mark.parametrize('spec', [PROXY, RESEARCH])
def test_build_context_is_the_committed_recipe_dockerfile_and_copy_sources(spec, tmp_path):
    head = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()
    committed_files = set(subprocess.run(
        ['git', 'ls-tree', '-r', '--name-only', '--full-tree', head],
        cwd=ROOT, check=True, capture_output=True, text=True,
    ).stdout.splitlines())
    if spec.recipe not in committed_files:
        pytest.skip(f'{spec.recipe} not yet committed at HEAD')
    context = ds.build_context(spec, head, tmp_path)
    files = sorted(p.relative_to(context).as_posix() for p in context.rglob('*') if p.is_file())
    committed_df = subprocess.run(['git', 'show', f'{head}:{spec.dockerfile}'], cwd=ROOT, check=True, capture_output=True, text=True).stdout
    expected = sorted({'.gcloudignore', *ds.inputs(spec, committed_df)})
    assert files == expected
    assert not any('/tests/' in f or f.startswith(('worker/', 'frontend/', 'ml-controller/')) for f in files)


@pytest.mark.parametrize('spec', [PROXY, RESEARCH])
def test_build_submit_args_and_built_image(spec, tmp_path):
    args = ds.submit_args(spec, tmp_path / 'context', HEAD)
    assert '--config=' + str(tmp_path / 'context' / spec.recipe) in args
    assert '--substitutions=_SOURCE_SHA=' + HEAD in args
    assert '--region=' + ds.BUILD_REGION in args and '--async' in args

    good_build = {
        'status': 'SUCCESS',
        'serviceAccount': f'projects/{ds.PROJECT}/serviceAccounts/{ds.BUILDER}',
        'substitutions': {'_SOURCE_SHA': HEAD},
        'results': {'images': [{'name': f'{spec.repo}:{HEAD}', 'digest': DIGEST}]},
    }
    assert ds.built_image(spec, good_build, HEAD) == f'{spec.repo}@{DIGEST}'
    with pytest.raises(RuntimeError, match=f'{spec.service}_build_source_mismatch'):
        ds.built_image(spec, {**good_build, 'substitutions': {'_SOURCE_SHA': LIVE}}, HEAD)


# --- deploy-controller.yml & mark_live.py contracts ------------------------------------------------------

def test_deploy_controller_workflow_shioaji_contract():
    text = (ROOT / '.github/workflows' / ds.WORKFLOW).read_text(encoding='utf-8')
    wf = yaml.safe_load(text)
    jobs = wf['jobs']

    plan = jobs['shioaji-plan']
    job = jobs['shioaji']
    assert plan['if'].startswith("vars.CD_SHIOAJI_ENABLED == 'true' && github.ref == 'refs/heads/main'")
    assert 'id-token' not in plan['permissions'] and plan['permissions']['actions'] == 'read'

    assert job['needs'] == 'shioaji-plan'
    assert job['if'] == "needs.shioaji-plan.outputs.any == 'true'"
    assert job['name'] == 'shioaji (${{ matrix.service }})'
    assert job['environment'] == 'production'
    assert job['strategy']['fail-fast'] is False
    assert job['strategy']['max-parallel'] == 1
    assert job['permissions']['id-token'] == 'write'
    assert "inputs.units == 'shioaji'" in jobs['plan']['if']
    assert "inputs.units == 'shioaji'" in jobs['gateway-plan']['if']
    assert "inputs.units == 'controller'" in plan['if'] and "inputs.units == 'gateway'" in plan['if']

    # No pip/npm installs or GitHub secrets.* in shioaji jobs
    for name in ('shioaji-plan', 'shioaji'):
        dumped = yaml.safe_dump(jobs[name])
        assert 'pip install' not in dumped and 'npm' not in dumped and 'secrets.' not in dumped
        assert 'setup-python' not in dumped

    steps = {s.get('name') or s.get('id') or s['uses']: s for s in job['steps']}
    chain = [
        'Still the main tip', 'auth', 'proxy-token', 'Decide shioaji',
        'Require ci gate on every pushed commit since live', 'Build shioaji',
        'readback', 'Deploy shioaji', 'verify-token', ds.SYNC_STEP,
        'Record shioaji confirmation', 'confirmed', 'board', 'Move board cards to Live',
        'Roll back shioaji traffic',
    ]
    assert [n for n in steps if n in chain] == chain

    # Secret Manager read for PROXY_SERVICE_TOKEN
    assert 'stockvision-shioaji-proxy-service-token' in steps['proxy-token']['with']['secrets']
    for step_name in ('Decide shioaji', 'Deploy shioaji', ds.SYNC_STEP):
        assert steps[step_name]['env']['PROXY_SERVICE_TOKEN'] == '${{ steps.proxy-token.outputs.proxy_service_token }}'
        assert 'SHIOAJI_ID_TOKEN' in steps[step_name]['env']

    # ID token audiences match service URLs
    for auth_id in ('auth', 'readback', 'verify-token'):
        auth_with = steps[auth_id]['with']
        assert auth_with['token_format'] == 'id_token'
        assert auth_with['id_token_audience'] == f'https://shioaji-${{{{ matrix.service }}}}-{ds.PROJECT_NUMBER}.{ds.REGION}.run.app'

    # Rollback spares verified deploys; step timeouts fit inside job timeout
    rb_cond = steps['Roll back shioaji traffic']['if']
    assert "steps.verify.outcome != 'success'" in rb_cond
    assert steps['Move board cards to Live']['continue-on-error'] is True
    assert steps['board']['continue-on-error'] is True
    limits = [s.get('timeout-minutes', 0) for s in job['steps']]
    assert sum(limits) + 15 <= job['timeout-minutes']


def test_mark_live_supports_shioaji_units():
    spec = importlib.util.spec_from_file_location('ci_board_mark_live_test', ROOT / 'ci/board/mark_live.py')
    assert spec and spec.loader
    ml = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ml)
    assert 'shioaji-proxy' in ml.UNITS and 'shioaji-research' in ml.UNITS
    assert ml.units_touched(['shioaji-proxy/main.py']) == {'shioaji-proxy'}
    assert ml.units_touched(['shioaji-research/main.py']) == {'shioaji-research'}
    assert ml.units_touched(['shioaji-proxy/tests/test_chips_auth.py']) == set()
    assert ml.units_touched(['shioaji-research/tests/test_research_service.py']) == set()
