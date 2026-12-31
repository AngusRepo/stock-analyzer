"""tools/deploy_gateway.py and the gateway jobs of deploy-controller.yml (CD-GATEWAY-COVERAGE-1130).
Pure logic: gcloud, git and the gateway /health are mocked; no cloud calls."""
from datetime import datetime, timezone
import io
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse

import pytest
import yaml  # PyYAML: present in the controller suite

import tools.deploy_gateway as dg

du = dg.deploy_units  # the module deploy_gateway itself calls (imported from tools/ on its sys.path)

ROOT = dg.ROOT
HEAD, LIVE, QUIET, SIDE = 'e' * 40, '1' * 40, '2' * 40, '3' * 40
DIGEST = 'sha256:' + 'd' * 64
IMAGE = f'{dg.REPO}@{DIGEST}'
DOCKERFILE = (ROOT / dg.DOCKERFILE).read_text(encoding='utf-8')


# --- unit inputs, plan, decision -------------------------------------------------------------------------

@pytest.mark.parametrize('path, deploys', [
    ('Dockerfile.execution-gateway', True),
    ('cloudbuild.execution-gateway.yaml', True),
    ('ml-controller/execution_gateway_app.py', True),
    ('ml-controller/requirements-execution-gateway.txt', True),
    ('ml-controller/services/finlab_execution_gateway.py', True),
    ('ml-controller/services/d1_client.py', True),
    ('ml-controller/services/native_paper_sandbox.py', False),     # controller image only
    ('ml-controller/tests/test_finlab_execution_gateway.py', False),
    ('ml-controller/EXECUTION_GATEWAY_RUNTIME.md', False),
    ('Dockerfile', False),
    ('tools/deploy_gateway.py', False),
    ('worker/src/lib/liveExecutionGatewayClient.ts', False),
])
def test_gateway_unit_is_its_recipe_and_every_copy_source(path, deploys):
    assert dg.touched([path], dg.inputs(DOCKERFILE)) is deploys


def test_last_input_change_follows_main_first_parent(monkeypatch):
    # Without --first-parent git log names the PR branch commit (a8f1b97d), not the main merge (5e10a08f) that
    # main runs are at; confirmations of the merge must count.
    calls = []
    monkeypatch.setattr(dg, 'git', lambda *a: calls.append(a) or (DOCKERFILE if a[0] == 'show' else LIVE))
    assert dg.last_input_change(HEAD) == LIVE
    log = calls[-1]
    assert log[:5] == ('log', '-1', '--first-parent', '--format=%H', HEAD) and log[5] == '--'
    assert list(log[6:]) == dg.inputs(DOCKERFILE)


AFTER_CLOSE = datetime(2026, 12, 4, 7, 2, 3, tzinfo=timezone.utc)  # Friday 15:02 Taiwan time


@pytest.fixture
def plan_repo(monkeypatch):
    """HEAD on main; first-parent history 'old' <- LIVE (last input change) <- 'm1' <- HEAD, plus 'pr1', a PR branch
    commit after LIVE that the merge 'm1' brought in (an ancestor of HEAD, not a main commit)."""
    state = {'remote': HEAD, 'change': LIVE, 'confirmed': 'm1'}
    order = ['old', LIVE, 'pr1', 'm1', HEAD]
    def git(*args):
        if args[0] == 'rev-parse':
            return HEAD
        if args[0] == 'ls-remote':
            return state['remote'] + '\trefs/heads/main'
        if args[:3] == ('rev-list', '--first-parent', HEAD):
            return '\n'.join([HEAD, 'm1', LIVE, 'old'])
        raise AssertionError(args)
    monkeypatch.setattr(dg, 'git', git)
    monkeypatch.setattr(du, 'is_ancestor', lambda old, new: old in order and new in order and order.index(old) <= order.index(new))
    monkeypatch.setattr(dg, 'last_input_change', lambda head: state['change'])
    monkeypatch.setattr(dg, 'confirmed_sha', lambda: state['confirmed'])
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'push')
    return state


def test_plan_asks_for_approval_only_when_the_confirmation_predates_the_last_input_change(plan_repo):
    for confirmed in ('m1', LIVE, HEAD):
        plan_repo.update(confirmed=confirmed)
        assert dg.plan('changed', now=AFTER_CLOSE) == {'gateway': 'false'}, confirmed
    # Before the change, none (first enable, expired after 90 days), off main, or a PR branch commit (an ancestor,
    # not a main commit: no main run was confirmed there): one approval records a new one.
    for confirmed in ('old', '', SIDE, 'pr1'):
        plan_repo.update(confirmed=confirmed)
        assert dg.plan('changed', now=AFTER_CLOSE) == {'gateway': 'true'}, confirmed
    plan_repo.update(confirmed='m1')
    assert dg.plan('gateway', now=AFTER_CLOSE) == {'gateway': 'true'}, 'units=gateway forces it'
    plan_repo.update(remote='f' * 40)
    assert dg.plan('gateway', now=AFTER_CLOSE) == {'gateway': 'false'}, 'a newer run owns main'


@pytest.mark.parametrize('at, planned', [('2026-12-04T08:29:59', True), ('2026-12-04T08:30:00', False),
                                         ('2026-12-04T13:29:59', False), ('2026-12-04T13:30:00', True),
                                         ('2026-12-05T10:00:00', True)])
def test_a_push_in_trading_hours_plans_no_gateway_candidate_and_says_it_waits(plan_repo, at, planned, tmp_path,
                                                                             monkeypatch, capsys):
    summary = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    plan_repo.update(confirmed='old')  # a real change waiting
    now = datetime.fromisoformat(at + '+08:00')
    assert dg.plan('changed', now=now) == {'gateway': str(planned).lower()}
    err = capsys.readouterr().err
    if planned:
        assert not summary.exists() and '::warning::' not in err
    else:
        assert f'::warning::gateway change {LIVE[:12]} waits for deployment' in err
        assert summary.read_text(encoding='utf-8').startswith(f'gateway change {LIVE[:12]} waits for deployment')


def test_a_push_in_trading_hours_with_nothing_pending_is_silent(plan_repo, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(tmp_path / 'summary.md'))
    assert dg.plan('changed', now=datetime.fromisoformat('2026-12-04T10:00:00+08:00')) == {'gateway': 'false'}
    assert '::warning::' not in capsys.readouterr().err and not (tmp_path / 'summary.md').exists()


def test_a_dispatch_in_trading_hours_still_plans_and_meets_the_session_guard(plan_repo, monkeypatch):
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'workflow_dispatch')
    plan_repo.update(confirmed='old')
    assert dg.plan('changed', now=datetime.fromisoformat('2026-12-04T10:00:00+08:00')) == {'gateway': 'true'}
    assert dg.plan('gateway', now=datetime.fromisoformat('2026-12-04T10:00:00+08:00')) == {'gateway': 'true'}


TRUSTED_RUN = {'path': '.github/workflows/deploy-controller.yml', 'head_branch': 'main', 'event': 'push',
               'repository': {'id': 1, 'full_name': 'o/r'}, 'head_repository': {'id': 1}}


def artifacts_api(monkeypatch, artifacts, runs, jobs):
    """artifacts: [(created_at, run id, expired)]; runs: {id: overrides of TRUSTED_RUN + head_sha};
    jobs: {id: Verify gateway conclusion or None}. Returns the gh api paths called."""
    monkeypatch.setenv('GITHUB_REPOSITORY', 'o/r')
    calls = []
    def gh(path):
        calls.append(path)
        if path.startswith('repos/o/r/actions/artifacts?'):
            assert path == f'repos/o/r/actions/artifacts?name={dg.CONFIRMED_ARTIFACT}&per_page=100'
            return {'artifacts': [{'name': dg.CONFIRMED_ARTIFACT, 'created_at': c, 'expired': e, 'workflow_run': {'id': r}}
                                  for c, r, e in artifacts]}
        run_id = int(path.split('/actions/runs/')[1].split('/')[0].split('?')[0])
        if path.endswith(str(run_id)):
            return {**TRUSTED_RUN, **runs[run_id]}
        conclusion = jobs.get(run_id)
        listed = [{'name': 'controller', 'steps': [{'name': dg.SYNC_STEP, 'conclusion': 'success'}]}]  # never counts
        if conclusion is not None:
            listed.append({'name': dg.SYNC_JOB, 'steps': [{'name': dg.SYNC_STEP, 'conclusion': conclusion}]})
        return {'jobs': listed}
    monkeypatch.setattr(du, 'gh', gh)
    return calls


def test_confirmed_sha_is_the_newest_trusted_artifact_in_three_reads(monkeypatch):
    calls = artifacts_api(monkeypatch, [('2026-11-01T00:00:00Z', 1, False), ('2026-12-01T00:00:00Z', 2, False)],
                          {1: {'head_sha': LIVE}, 2: {'head_sha': HEAD}}, {1: 'success', 2: 'success'})
    assert dg.confirmed_sha() == HEAD
    assert len(calls) == 3, 'list, run, jobs: independent of how many runs since the change'


@pytest.mark.parametrize('override', [
    {'path': '.github/workflows/ci.yml'},                       # another workflow uploading the same name
    {'head_branch': 'feature'},                                 # a branch run
    {'event': 'pull_request'},                                  # a PR run (a fork's runs list in this repo too)
    {'head_repository': {'id': 2}},                             # a fork's head
    {'repository': {'id': 1, 'full_name': 'other/r'}},
    {'head_sha': 'not-a-sha'},
])
def test_confirmed_sha_ignores_artifacts_from_untrusted_runs(monkeypatch, override):
    artifacts_api(monkeypatch, [('2026-12-02T00:00:00Z', 9, False), ('2026-12-01T00:00:00Z', 2, False)],
                  {9: {'head_sha': HEAD, **override}, 2: {'head_sha': LIVE}}, {9: 'success', 2: 'success'})
    assert dg.confirmed_sha() == LIVE


def test_confirmed_sha_needs_the_gateway_verify_step_and_an_unexpired_artifact(monkeypatch):
    artifacts_api(monkeypatch, [('2026-12-03T00:00:00Z', 7, False), ('2026-12-02T00:00:00Z', 8, True)],
                  {7: {'head_sha': HEAD}, 8: {'head_sha': LIVE}}, {7: None, 8: 'success'})
    assert dg.confirmed_sha() == '', 'only the controller job passed a step of that name; the other expired'


@pytest.fixture
def live_repo(monkeypatch):
    diffs = {LIVE: 'ml-controller/services/finlab_execution_gateway.py', QUIET: 'frontend/src/a.tsx\nworker/src/b.ts'}
    monkeypatch.setattr(dg, 'git', lambda *a: diffs[a[2]] if a[0] == 'diff' and a[3] == HEAD
                        else DOCKERFILE if a[0] == 'show' else (_ for _ in ()).throw(AssertionError(a)))
    monkeypatch.setattr(du, 'is_ancestor', lambda old, new: new == HEAD and old in diffs)


def test_decision_deploys_only_what_live_lacks(live_repo):
    skip = {'deploy': 'false', 'gate_base': ''}
    assert dg.decision('changed', HEAD, HEAD) == skip, 'already live'
    assert dg.decision('gateway', HEAD, HEAD) == skip, 'never a new revision for a live commit'
    assert dg.decision('changed', HEAD, QUIET) == skip, 'live..HEAD changes no gateway input'
    assert dg.decision('changed', HEAD, LIVE) == {'deploy': 'true', 'gate_base': LIVE}
    assert dg.decision('gateway', HEAD, QUIET) == {'deploy': 'true', 'gate_base': QUIET}
    # The 11/30 manual image reports no commit: deploy HEAD, gated from HEAD only.
    assert dg.decision('changed', HEAD, '') == {'deploy': 'true', 'gate_base': ''}


@pytest.mark.parametrize('choice', ['changed', 'gateway'])
def test_decision_refuses_a_live_version_main_never_merged(live_repo, choice):
    with pytest.raises(SystemExit, match=f'gateway live version {SIDE} is not in main history'):
        dg.decision(choice, HEAD, SIDE)


# --- /health readback --------------------------------------------------------------------------------------

class Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def opener(answers, seen):
    def open_(request, timeout):
        seen.append(request)
        answer = answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return Response(json.dumps(answer).encode())
    return open_


def http_error(code):
    return urllib.error.HTTPError(dg.URL + '/health', code, 'x', {}, None)


def test_health_readback_sends_the_id_token_and_waits_out_a_cold_start():
    seen = []
    answers = [TimeoutError(), http_error(503), {'status': 'disabled_or_not_started', 'provenance': {'sourceSha': HEAD}}]
    assert dg.source_sha(dg.read_health('tok', opener=opener(answers, seen), sleep=lambda s: None)) == HEAD
    assert len(seen) == 3 and seen[0].full_url == dg.URL + '/health'
    assert seen[0].get_header('Authorization') == 'Bearer tok'


@pytest.mark.parametrize('body', [{'status': 'ready'}, {'provenance': {'sourceSha': ''}}, {'provenance': {'sourceSha': 'manual'}}])
def test_health_without_a_commit_reads_as_unattested(body):
    assert dg.source_sha(dg.read_health('tok', opener=opener([body], []), sleep=lambda s: None)) == ''


@pytest.mark.parametrize('code', [401, 403, 404])
def test_health_refused_fails_closed_at_once(code):
    seen = []
    with pytest.raises(RuntimeError, match=f'gateway_health_refused:{code}'):
        dg.read_health('tok', opener=opener([http_error(code)], seen), sleep=lambda s: None)
    assert len(seen) == 1


def test_health_unreadable_fails_closed_after_its_retries():
    answers = [ConnectionResetError()] * dg.HEALTH_TRIES
    with pytest.raises(RuntimeError, match='gateway_health_unreadable:ConnectionResetError'):
        dg.read_health('tok', opener=opener(answers, []), sleep=lambda s: None)
    with pytest.raises(RuntimeError, match='gateway_id_token_missing'):
        dg.read_health('', opener=opener([], []))


# --- Cloud Run fakes -----------------------------------------------------------------------------------------

def service(serving, env=(), urls=(dg.URL,)):
    return {'metadata': {'annotations': {'run.googleapis.com/urls': json.dumps(list(urls))}},
            'spec': {'template': {'spec': {'containers': [{'image': 'x', 'env': list(env)}]}}},
            'status': {'traffic': [{'revisionName': serving, 'percent': 100}, {'revisionName': 'tagged', 'tag': 't'}]}}


def revision(image=IMAGE, ready='True'):
    return {'spec': {'containers': [{'image': image}]},
            'status': {'imageDigest': image, 'conditions': [{'type': 'Ready', 'status': ready}]}}


def to_revisions(args):
    return next(a for a in args if a.startswith('--to-revisions=')).split('=', 1)[1]


class Cloud:
    """gcloud stand-in: serving revision, revisions by name, and the write calls made."""

    def __init__(self, serving='gw-old', **service_kwargs):
        self.serving, self.revisions, self.writes = serving, {}, []
        self.service_kwargs, self.traffic_fails = service_kwargs, set()

    def gc(self, *args, timeout=120):
        if args[:3] == ('run', 'services', 'describe'):
            return json.dumps(service(self.serving, **self.service_kwargs))
        if args[:3] == ('run', 'revisions', 'describe'):
            return json.dumps(self.revisions[args[3]])
        self.writes.append(args)
        if args[:3] == ('run', 'services', 'update'):
            suffix = next(a for a in args if a.startswith('--revision-suffix=')).split('=', 1)[1]
            image = next(a for a in args if a.startswith('--image=')).split('=', 1)[1]
            self.revisions.setdefault(f'{dg.SERVICE}-{suffix}', revision(image))
            return ''
        if args[:3] == ('run', 'services', 'update-traffic'):
            target = to_revisions(args).rsplit('=', 1)[0]
            if target not in self.traffic_fails:
                self.serving = target
            return ''
        raise AssertionError(args)


NOW = datetime(2026, 12, 4, 7, 2, 3, tzinfo=timezone.utc)  # Friday 15:02 Taiwan time, after the close
NEW = f'{dg.SERVICE}-cd-{HEAD[:12]}-1204070203'
QUIET_HEALTH = {'status': 'disabled_or_not_started', 'live_submit_enabled': False, 'shadow_broker_read_enabled': False,
                'gateway': {'started': False, 'connected': False}, 'provenance': {'sourceSha': ''}}


@pytest.fixture
def cloud(monkeypatch):
    fake = Cloud()
    monkeypatch.setattr(dg, 'gc', fake.gc)
    monkeypatch.setattr(dg, 'git', lambda *a: HEAD if a[0] == 'rev-parse' else (_ for _ in ()).throw(AssertionError(a)))
    monkeypatch.setattr(dg, 'read_health', lambda token: fake.health)
    monkeypatch.delenv('GATEWAY_SESSION_OVERRIDE', raising=False)
    fake.health = dict(QUIET_HEALTH)
    return fake


def test_deploy_stages_the_digest_without_traffic_then_moves_all_traffic(cloud):
    assert dg.deploy(IMAGE, 'gw-old', now=NOW) == {'revision': NEW}
    update, traffic = cloud.writes
    assert update[:4] == ('run', 'services', 'update', dg.SERVICE)
    assert set(update[4:]) == {'--region=asia-east1', '--image=' + IMAGE, '--revision-suffix=cd-' + HEAD[:12] + '-1204070203',
                               '--no-traffic', f'--update-labels=stockvision-source-sha={HEAD},stockvision-provenance-schema=v1',
                               '--quiet'}, 'image and source labels only'
    assert to_revisions(traffic) == f'{NEW}=100' and cloud.serving == NEW
    assert len(NEW) <= 63, 'Cloud Run revision name limit'


@pytest.mark.parametrize('image', [f'{dg.REPO}:{HEAD}', f'other-repo@{DIGEST}', f'{dg.REPO}@sha256:short'])
def test_deploy_takes_only_a_digest_of_the_gateway_repo(cloud, image):
    with pytest.raises(RuntimeError, match='gateway_image_not_digest_pinned'):
        dg.deploy(image, 'gw-old', now=NOW)
    assert cloud.writes == []


def test_deploy_refuses_a_serving_revision_that_moved_since_the_decision(cloud):
    with pytest.raises(RuntimeError, match='gateway_serving_revision_changed_since_decide:gw-old'):
        dg.deploy(IMAGE, 'gw-other', now=NOW)
    assert cloud.writes == []


def test_deploy_refuses_a_service_env_that_would_override_the_baked_commit(cloud):
    cloud.service_kwargs = {'env': [{'name': 'STOCKVISION_SOURCE_SHA', 'value': LIVE}]}
    with pytest.raises(RuntimeError, match='gateway_service_env_overrides_the_image_source_sha'):
        dg.deploy(IMAGE, 'gw-old', now=NOW)
    cloud.service_kwargs = {'urls': ['https://stockvision-execution-gateway-abc-de.a.run.app']}
    with pytest.raises(RuntimeError, match='gateway_url_not_a_service_url'):
        dg.deploy(IMAGE, 'gw-old', now=NOW)
    assert cloud.writes == []


def test_a_revision_that_is_not_ready_never_gets_traffic(cloud):
    cloud.revisions[NEW] = revision(ready='False')
    with pytest.raises(RuntimeError, match='gateway_revision_not_ready'):
        dg.deploy(IMAGE, 'gw-old', now=NOW)
    assert [w[2] for w in cloud.writes] == ['update'] and cloud.serving == 'gw-old'


def test_a_traffic_switch_that_does_not_verify_goes_back_to_the_previous_revision(cloud):
    cloud.traffic_fails.add(NEW)
    with pytest.raises(RuntimeError, match='gateway_traffic_not_moved:gw-old'):
        dg.deploy(IMAGE, 'gw-old', now=NOW)
    assert [to_revisions(w) for w in cloud.writes if w[2] == 'update-traffic'] == [f'{NEW}=100', 'gw-old=100']
    assert cloud.serving == 'gw-old'


def test_verify_compares_health_with_the_expected_commit_and_revision(cloud, monkeypatch):
    cloud.serving = NEW
    cloud.health = {**QUIET_HEALTH, 'provenance': {'sourceSha': HEAD}}
    dg.verify(HEAD, NEW)
    dg.verify(HEAD)
    with pytest.raises(RuntimeError, match=f'gateway_serving_revision_unexpected:{NEW}'):
        dg.verify(HEAD, 'gw-old')
    cloud.health = dict(QUIET_HEALTH)
    with pytest.raises(RuntimeError, match=f'gateway_health_source_sha:none!={HEAD}'):
        dg.verify(HEAD, NEW)
    with pytest.raises(SystemExit):
        dg.main(['verify', '--expect', ''])


def test_rollback_moves_traffic_back_only_off_this_commits_cd_revisions(cloud):
    assert dg.rollback('gw-old') == 'unchanged' and cloud.writes == [], 'cancelled before traffic moved'
    cloud.serving = NEW
    assert dg.main(['rollback', '--to', 'gw-old']) == 0 and cloud.serving == 'gw-old'
    cloud.serving = 'gw-manual-hotfix'  # someone moved traffic: never overridden by a failure step
    with pytest.raises(RuntimeError, match='gateway_rollback_refused_traffic_on:gw-manual-hotfix'):
        dg.rollback('gw-old')
    cloud.serving = f'{dg.SERVICE}-cd-{LIVE[:12]}-1201000000'  # another commit's CD revision
    with pytest.raises(RuntimeError, match='gateway_rollback_refused'):
        dg.rollback('gw-old')


# --- singleton session guard ---------------------------------------------------------------------------------

def tw(text):
    return datetime.fromisoformat(text + '+08:00')


@pytest.mark.parametrize('at, refused', [
    ('2026-12-04T08:29:59', False), ('2026-12-04T08:30:00', True), ('2026-12-04T13:29:59', True),
    ('2026-12-04T13:30:00', False), ('2026-12-05T10:00:00', False),  # Saturday
    ('2026-12-07T09:30:00', True),                                   # Monday
])
def test_trading_hours_are_weekdays_0830_to_1330_taiwan_time(at, refused):
    assert ('twse_trading_hours' in dg.session_risks(QUIET_HEALTH, tw(at))) is refused


@pytest.mark.parametrize('health, risk', [
    ({'gateway': {'started': True}}, 'broker_session_started'),
    ({'gateway': {'connected': True}}, 'broker_session_connected'),
    ({'live_submit_enabled': True}, 'live_submit_enabled'),
    ({'shadow_broker_read_enabled': True}, 'shadow_broker_read_enabled'),
])
def test_a_live_broker_session_is_a_risk(health, risk):
    assert dg.session_risks({**QUIET_HEALTH, **health}, tw('2026-12-04T20:00:00')) == [risk]


def test_deploy_refuses_during_trading_hours_or_a_live_session_before_any_write(cloud, monkeypatch):
    with pytest.raises(RuntimeError, match='gateway_session_guard:twse_trading_hours'):
        dg.deploy(IMAGE, 'gw-old', now=tw('2026-12-04T10:00:00'))
    cloud.health = {**QUIET_HEALTH, 'gateway': {'started': True, 'connected': True}}
    with pytest.raises(RuntimeError, match='gateway_session_guard:broker_session_started,broker_session_connected'):
        dg.deploy(IMAGE, 'gw-old', now=NOW)
    assert cloud.writes == []
    monkeypatch.setenv('GATEWAY_SESSION_OVERRIDE', 'wei-go-20261204-gateway-hotfix')
    assert dg.deploy(IMAGE, 'gw-old', now=NOW) == {'revision': NEW}


@pytest.mark.parametrize('value', ['wei-go-20261203-gateway-hotfix', 'go', 'wei-go-20261204-', 'wei-go-20261204-Bad Slug'])
def test_override_is_wei_go_for_today_only(value):
    with pytest.raises(RuntimeError, match='gateway_session_override_invalid'):
        dg.override(value, NOW)
    assert dg.override('', NOW) == ''
    assert dg.override('wei-go-20261204-gateway-hotfix', NOW) == 'wei-go-20261204-gateway-hotfix'


def test_decide_guards_the_session_only_when_it_would_deploy(cloud, monkeypatch):
    monkeypatch.setattr(dg, 'decision', lambda choice, head, live: {'deploy': 'false', 'gate_base': ''})
    busy = {**QUIET_HEALTH, 'gateway': {'started': True}, 'provenance': {'sourceSha': HEAD}}
    cloud.health = busy
    assert dg.decide('changed', now=tw('2026-12-04T10:00:00')) == {'deploy': 'false', 'gate_base': '', 'live_sha': HEAD, 'revision': 'gw-old'}
    monkeypatch.setattr(dg, 'decision', lambda choice, head, live: {'deploy': 'true', 'gate_base': ''})
    with pytest.raises(RuntimeError, match='gateway_session_guard:twse_trading_hours,broker_session_started'):
        dg.decide('changed', now=tw('2026-12-04T10:00:00'))


def test_gcloud_errors_drop_links_and_bucket_paths(monkeypatch):
    class Result:
        returncode, stdout = 1, ''
        stderr = 'ERROR: see https://console.cloud.google.com/x?y and gs://some-bucket/source/abc.tgz denied'
    monkeypatch.setattr(dg.subprocess, 'run', lambda *a, **k: Result())
    with pytest.raises(RuntimeError) as error:
        dg.gc('builds', 'submit', 'x')
    assert 'gs://' not in str(error.value) and 'https://' not in str(error.value) and 'denied' in str(error.value)


def test_serving_revision_refuses_split_traffic():
    split = {'status': {'traffic': [{'revisionName': 'a', 'percent': 90}, {'revisionName': 'b', 'percent': 10}]}}
    with pytest.raises(RuntimeError, match='gateway_traffic_not_on_one_revision:a=90,b=10'):
        dg.serving_revision(split)


# --- build ---------------------------------------------------------------------------------------------------

def test_build_context_is_the_committed_recipe_dockerfile_and_copy_sources(tmp_path):
    head = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()
    context = dg.build_context(head, tmp_path)
    files = sorted(p.relative_to(context).as_posix() for p in context.rglob('*') if p.is_file())
    committed = subprocess.run(['git', 'show', f'{head}:{dg.DOCKERFILE}'], cwd=ROOT, check=True, capture_output=True, text=True).stdout
    expected = sorted({dg.DOCKERFILE, dg.RECIPE, '.gcloudignore',
                       *(s for sources, _ in dg.dockerfile_copies(committed) for s in sources)})
    assert files == expected
    assert not any(f.startswith(('worker/', 'frontend/', 'ml-controller/tests/')) for f in files)


def test_build_submits_the_commit_only_as_a_substitution(tmp_path):
    args = dg.submit_args(tmp_path / 'context', HEAD)
    assert args[:3] == ['builds', 'submit', str(tmp_path / 'context')]
    assert '--config=' + str(tmp_path / 'context' / dg.RECIPE) in args
    assert [a for a in args if a.startswith('--substitutions')] == ['--substitutions=_SOURCE_SHA=' + HEAD]
    assert '--region=asia-east1' in args and '--async' in args and f'--gcs-source-staging-dir={dg.STAGING}' in args
    assert not any(a.startswith('--service-account') for a in args), 'the recipe names the builder'


@pytest.mark.parametrize('started, expected_region', [
    ({'id': 'gw-hk', 'name': 'projects/test-proj/locations/asia-east2/builds/gw-hk'}, 'asia-east2'),
    ({'id': 'gw-tw', 'name': 'projects/test-proj/locations/asia-east1/builds/gw-tw'}, 'asia-east1'),
    ({'id': 'gw-fb', 'name': 'unexpected-format'}, 'asia-east1'),
    ({'id': 'gw-min'}, 'asia-east1'),
])
def test_build_describes_in_region_from_build_start_name_and_falls_back_to_build_region(tmp_path, monkeypatch, started, expected_region):
    assert dg.BUILD_REGION == 'asia-east1'
    out = tmp_path / started['id']
    ctx = tmp_path / ('ctx-' + started['id'])
    ctx.mkdir()
    describe_calls = []

    def fake_gc_json(*args, timeout=120):
        if args[:2] == ('builds', 'submit'):
            return started
        if args[:2] == ('builds', 'describe'):
            describe_calls.append(args)
            return _build()
        raise AssertionError(f'unexpected gcloud call: {args}')

    monkeypatch.setattr(dg, 'git', lambda *a: HEAD)
    monkeypatch.setattr(dg, 'build_context', lambda head, dest: (dest.mkdir(parents=True, exist_ok=True), ctx)[1])
    monkeypatch.setattr(dg, 'gc_json', fake_gc_json)
    assert dg.build(out) == {'image': IMAGE}
    assert describe_calls == [('builds', 'describe', started['id'], '--region=' + expected_region)]


def _build(**overrides):
    value = {'status': 'SUCCESS', 'serviceAccount': f'projects/{dg.PROJECT}/serviceAccounts/{dg.BUILDER}',
             'substitutions': {'_SOURCE_SHA': HEAD},
             'results': {'images': [{'name': f'{dg.REPO}:{HEAD}', 'digest': DIGEST}]}}
    value.update(overrides)
    return value


def test_built_image_is_the_digest_of_the_commit_tag_built_by_the_builder():
    assert dg.built_image(_build(), HEAD) == IMAGE
    for overrides, error in [
        ({'status': 'FAILURE'}, 'gateway_build_not_successful:FAILURE'),
        ({'serviceAccount': 'projects/p/serviceAccounts/530028717113-compute@developer.gserviceaccount.com'},
         'gateway_build_service_account_unexpected'),
        ({'substitutions': {'_SOURCE_SHA': LIVE}}, 'gateway_build_source_mismatch'),
        ({'results': {'images': [{'name': f'{dg.REPO}:manual', 'digest': DIGEST}]}}, 'gateway_build_image_unexpected'),
    ]:
        with pytest.raises(RuntimeError, match=error):
            dg.built_image(_build(**overrides), HEAD)


def test_build_config_tags_the_commit_runs_as_the_builder_and_bakes_the_commit():
    config = yaml.safe_load((ROOT / dg.RECIPE).read_text(encoding='utf-8'))
    assert config['serviceAccount'] == f'projects/{dg.PROJECT}/serviceAccounts/{dg.BUILDER}'
    assert config['options']['logging'] == 'CLOUD_LOGGING_ONLY', 'required with a user-specified service account'
    assert config['substitutions'] == {'_SOURCE_SHA': ''}
    tag = f'{dg.REPO}:${{_SOURCE_SHA}}'
    assert config['images'] == [tag]
    require, build = config['steps']
    assert re.fullmatch(r'gcr\.io/cloud-builders/docker@sha256:[0-9a-f]{64}', require['name'])
    assert build['name'] == require['name']
    assert require['id'] == 'require-commit' and '^[0-9a-f]{40}$$' in require['args'][1]
    args = build['args']
    assert args[args.index('--tag') + 1] == tag and args[args.index('--file') + 1] == dg.DOCKERFILE
    assert args[args.index('--build-arg') + 1] == 'STOCKVISION_SOURCE_SHA=${_SOURCE_SHA}'
    assert ':manual' not in (ROOT / dg.RECIPE).read_text(encoding='utf-8')


def test_require_commit_step_rejects_anything_but_a_commit(tmp_path):
    script = yaml.safe_load((ROOT / dg.RECIPE).read_text(encoding='utf-8'))['steps'][0]['args'][1]
    for value, code in [(HEAD, 0), ('', 1), ('manual', 1), (HEAD[:39], 1), (HEAD.upper(), 1)]:
        # Cloud Build substitutes ${_SOURCE_SHA} and turns $$ into $ before bash runs.
        text = script.replace('${_SOURCE_SHA}', value).replace('$$', '$')
        assert subprocess.run(['bash', '-c', text], capture_output=True).returncode == code, value


def test_dockerfile_bakes_the_commit_the_build_passes():
    lines = [line.strip() for line in DOCKERFILE.splitlines()]
    assert 'ARG STOCKVISION_SOURCE_SHA=' in lines
    assert 'ENV STOCKVISION_SOURCE_SHA=${STOCKVISION_SOURCE_SHA}' in lines
    assert lines.index('ENV STOCKVISION_SOURCE_SHA=${STOCKVISION_SOURCE_SHA}') < lines.index('USER stockvision')


def test_gateway_health_reports_the_baked_commit():
    script = ('import execution_gateway_app as app, json; '
              'print(json.dumps(app.health()["provenance"]))')
    for value in (HEAD, None):
        env = {'PATH': os.environ.get('PATH', '')}
        if value:
            env['STOCKVISION_SOURCE_SHA'] = value
        result = subprocess.run([sys.executable, '-c', script], cwd=ROOT / 'ml-controller', env=env,
                                capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stderr[-2000:]
        assert json.loads(result.stdout.strip().splitlines()[-1]) == {'sourceSha': value or ''}


# --- deploy-controller.yml contract ----------------------------------------------------------------------------

def workflow():
    text = (ROOT / '.github/workflows' / dg.WORKFLOW).read_text(encoding='utf-8')
    jobs = yaml.safe_load(text)['jobs']
    return text, jobs, {job: {step.get('name') or step.get('id') or step['uses']: step for step in body.get('steps', [])}
                        for job, body in jobs.items()}


def test_gateway_jobs_live_in_the_wif_bound_workflow_behind_production_approval():
    # The WIF provider admits only deploy-controller.yml / deploy-cloudflare.yml: a new workflow file would need an IAM change.
    text, jobs, _ = workflow()
    plan, job = jobs['gateway-plan'], jobs[dg.SYNC_JOB]
    assert plan['if'].startswith("vars.CD_GATEWAY_ENABLED == 'true' && github.ref == 'refs/heads/main'")
    assert "inputs.mode == 'verify' || inputs.mode == 'reconcile'" in plan['if']
    assert 'id-token' not in plan['permissions'] and plan['permissions']['actions'] == 'read'
    assert job['needs'] == 'gateway-plan' and job['if'] == "needs.gateway-plan.outputs.gateway == 'true'"
    assert job['environment'] == 'production' and job['permissions']['id-token'] == 'write'
    assert 'name' not in job, 'the confirmed-point lookup matches the job id'
    assert 'options: [changed, controller, gateway, shioaji]' in text
    # units=gateway deploys only the gateway: the controller plan does not run.
    assert "inputs.units == 'gateway'" in jobs['plan']['if']


def test_gateway_job_installs_nothing_and_reads_no_secret():
    _, jobs, _ = workflow()
    for name in ('gateway-plan', dg.SYNC_JOB):
        body = yaml.safe_dump(jobs[name])
        assert 'pip install' not in body and 'npm' not in body and 'secrets' not in body, name
        assert 'setup-python' not in body, 'stdlib python3 of the runner only'


def test_gateway_steps_decide_gate_build_deploy_and_verify_in_order():
    _, jobs, steps = workflow()
    plan = steps['gateway-plan']['Select gateway']
    assert plan['run'] == 'python3 tools/deploy_gateway.py plan --choice "$CHOICE" | tee -a "$GITHUB_OUTPUT"'
    assert plan['env']['GH_TOKEN'] == '${{ github.token }}'
    gw = steps[dg.SYNC_JOB]
    chain = ['Still the main tip', 'auth', 'Decide gateway', 'Require ci gate on every pushed commit since live', 'Build gateway',
             'readback', 'Deploy gateway', 'verify-token', dg.SYNC_STEP, 'Record gateway confirmation', 'confirmed',
             'Roll back gateway traffic']
    assert [name for name in gw if name in chain] == chain
    decided = "steps.decide.outputs.deploy == 'true' && env.MODE == 'deploy'"
    for name in ('Require ci gate on every pushed commit since live', 'Build gateway', 'Deploy gateway'):
        assert gw[name]['if'] == f"steps.tip.outputs.current == 'true' && {decided}", name
    assert gw['Require ci gate on every pushed commit since live']['env']['BASE'] == '${{ steps.decide.outputs.gate_base }}'
    assert gw['Deploy gateway']['env'] == {'IMAGE': '${{ steps.build.outputs.image }}', 'REVISION': '${{ steps.decide.outputs.revision }}',
                                           'GATEWAY_ID_TOKEN': '${{ steps.readback.outputs.id_token }}'}
    assert jobs[dg.SYNC_JOB]['env']['GATEWAY_SESSION_OVERRIDE'] == "${{ github.event_name == 'workflow_dispatch' && inputs.gateway_override || '' }}"
    assert 'ls-remote origin refs/heads/main' in gw['Deploy gateway']['run']
    assert gw['Decide gateway']['env']['GATEWAY_ID_TOKEN'] == '${{ steps.auth.outputs.id_token }}'
    verify = gw[dg.SYNC_STEP]
    assert verify['env']['GATEWAY_ID_TOKEN'] == '${{ steps.verify-token.outputs.id_token }}'
    # The confirmed-point marker follows a passed Verify gateway only (implicit success()), under the same condition.
    record, upload = gw['Record gateway confirmation'], gw['confirmed']
    assert record['if'] == upload['if'] == verify['if'] == gw['verify-token']['if']
    assert '"$GITHUB_SHA" > "$RUNNER_TEMP/gateway-confirmed/sha.txt"' in record['run']
    assert re.fullmatch(r'actions/upload-artifact@[0-9a-f]{40}', upload['uses'])
    # Exactly one file: google-github-actions/auth writes gha-creds-*.json into the workspace.
    assert upload['with'] == {'name': dg.CONFIRMED_ARTIFACT, 'path': '${{ runner.temp }}/gateway-confirmed/sha.txt',
                              'retention-days': 90, 'if-no-files-found': 'error'}
    uploads = [job for job, body in jobs.items() for step in body.get('steps', []) if 'upload-artifact' in str(step.get('uses', ''))]
    assert uploads == [dg.SYNC_JOB, 'shioaji'], 'only gateway and shioaji upload confirmed-point markers'
    # A missing marker costs one approval later; it must neither fail the run nor roll back a verified deploy.
    assert verify['id'] == 'verify' and 'continue-on-error' not in verify
    assert record['continue-on-error'] is True and upload['continue-on-error'] is True
    assert 'verify --expect "$GITHUB_SHA" --revision "$DEPLOYED"' in verify['run'] and 'verify --expect "$LIVE"' in verify['run']
    # Cancelled or failed once an image exists (even mid-switch), back to the revision decide saw serving.
    rollback = gw['Roll back gateway traffic']
    assert rollback['if'] == ("(failure() || cancelled()) && steps.build.outputs.image != '' && steps.decide.outputs.revision != ''"
                              " && steps.verify.outcome != 'success'")
    assert rollback['env'] == {'PREVIOUS': '${{ steps.decide.outputs.revision }}'}
    # Count the raw list: the by-name dict would hide a duplicate of the confirmed-point step.
    assert [s.get('name') for s in jobs[dg.SYNC_JOB]['steps']].count(dg.SYNC_STEP) == 1
    for name, step in gw.items():
        if name != 'Roll back gateway traffic':
            assert not any(f in str(step.get('if', '')) for f in ('always()', 'cancelled()', 'failure()')), name


def test_gateway_id_tokens_are_for_the_url_the_tool_reads():
    _, _, steps = workflow()
    gw = steps[dg.SYNC_JOB]
    for name in ('auth', 'readback', 'verify-token'):
        auth = gw[name]['with']
        assert auth['service_account'] == 'stockvision-cd-deployer@gen-lang-client-0602998820.iam.gserviceaccount.com'
        assert auth['token_format'] == 'id_token' and auth['id_token_audience'] == dg.URL
        assert auth['id_token_include_email'] is True


@pytest.mark.parametrize('deploy, deployed, code, says', [
    ('false', '', 0, f'verify --expect {LIVE}'),
    ('true', 'rev', 0, f'verify --expect {HEAD} --revision rev'),
    ('true', '', 1, 'no gateway revision deployed'),
    ('', '', 1, 'no gateway decision'),
])
def test_verify_step_checks_what_the_decision_says(tmp_path, deploy, deployed, code, says):
    _, _, steps = workflow()
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    (bin_dir / 'python3').write_text('#!/bin/sh\nshift\necho "$*"\n', encoding='utf-8')
    (bin_dir / 'python3').chmod(0o755)
    script = tmp_path / 'verify.sh'
    script.write_text(steps[dg.SYNC_JOB][dg.SYNC_STEP]['run'], encoding='utf-8')
    result = subprocess.run(['bash', '-eo', 'pipefail', str(script)], capture_output=True, text=True, cwd=tmp_path,
                            env={'PATH': os.pathsep.join([str(bin_dir), '/usr/bin', '/bin']), 'DEPLOY': deploy, 'DEPLOYED': deployed,
                                 'LIVE': LIVE, 'GITHUB_SHA': HEAD})
    assert result.returncode == code and says in result.stdout


def test_step_limits_fit_inside_the_job_limit():
    # A job timeout cancels; a step limit fails the step and leaves the rollback step its own budget.
    _, jobs, _ = workflow()
    job = jobs[dg.SYNC_JOB]
    limits = [step.get('timeout-minutes', 0) for step in job['steps']]
    long_steps = [step.get('name') or step.get('id') for step in job['steps'] if 'run' in step or 'uses' in step and 'checkout' not in step['uses'] and 'setup-gcloud' not in step['uses']]
    assert all(step.get('timeout-minutes') for step in job['steps'] if (step.get('name') or step.get('id')) in long_steps
               and step.get('name') != 'Still the main tip'), long_steps
    assert sum(limits) + 15 <= job['timeout-minutes']


def test_dispatch_units_controller_plans_no_gateway():
    _, jobs, _ = workflow()
    assert "inputs.units == 'controller'" in jobs['gateway-plan']['if']


@pytest.mark.parametrize('failed, verify, image, rolls_back', [
    ('Verify gateway', 'failure', 'img', True),              # readback failed: traffic back
    ('Deploy gateway', 'skipped', 'img', True),              # deploy failed / killed mid-switch
    ('cancelled in Verify', 'cancelled', 'img', True),
    ('Record gateway confirmation', 'success', 'img', False),  # verified deploy stays: marker loss costs one approval
    ('confirmed', 'success', 'img', False),
    ('Build gateway', 'skipped', '', False),                 # nothing deployed
])
def test_rollback_condition_spares_a_verified_deploy(failed, verify, image, rolls_back):
    # Evaluate the step's `if` for the job state after `failed` went wrong (failure() / cancelled() true).
    _, _, steps = workflow()
    condition = steps[dg.SYNC_JOB]['Roll back gateway traffic']['if']
    expr = (condition.replace('(failure() || cancelled())', 'True').replace('&&', 'and')
            .replace("steps.build.outputs.image", repr(image)).replace("steps.decide.outputs.revision", repr('gw-old'))
            .replace("steps.verify.outcome", repr(verify)))
    assert eval(expr) is rolls_back, (failed, expr)  # noqa: S307 (a fixed expression from the workflow, values quoted)
