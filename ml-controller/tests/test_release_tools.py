"""tools/release (E-2) and deploy-controller.yml (E-4b): pure logic, no cloud calls (gcloud mocked)."""
from argparse import Namespace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
for entry in (str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import production_turn  # noqa: E402
import release  # noqa: E402
import release_admission as admission  # noqa: E402
import release_build as build  # noqa: E402
import release_receipts as receipts  # noqa: E402
import release_rollout as rollout  # noqa: E402
import runtime_context  # noqa: E402
from verify_prebuilt_release import controller_image_prefix  # noqa: E402

TW = timezone(timedelta(hours=8))
DOCKERFILE = (ROOT / 'Dockerfile').read_text(encoding='utf-8')
MODAL = release.modal_inputs(ROOT)
SHA = 'a' * 40
PINNED_CLOUD_BUILD_DOCKER_BUILDER = (
    'gcr.io/cloud-builders/docker@sha256:4af50b51722e82fc3455448de14935a8d9086d4df84260c51cc9ff98f3b4f72d'
)


def tw(text):
    return datetime.fromisoformat(text).replace(tzinfo=TW)


def test_dockerfile_copy_parsing_fails_closed_on_unreviewed_forms():
    copies = build.dockerfile_copies('FROM x\n# c\nCOPY a b \\\n  /app/\nCOPY --chown=1 c /app/c\n')
    assert copies == [(['a', 'b'], '/app/'), (['c'], '/app/c')]
    for text, error in (('ADD a /b', 'dockerfile_add_requires_review'),
                        ('COPY ["a","b"]', 'dockerfile_copy_json_form_requires_review'),
                        ('COPY --from=x a /b', 'dockerfile_copy_from_stage_requires_review'),
                        ('FROM x', 'dockerfile_has_no_copy')):
        with pytest.raises(RuntimeError, match=error):
            build.dockerfile_copies(text)
    assert build.copy_matches('worker/', 'worker/src/a.ts')
    assert build.copy_matches('data/feature_registry/*.json', 'data/feature_registry/x.json')
    assert not build.copy_matches('data/feature_registry/*.json', 'data/x.json')
    with pytest.raises(RuntimeError, match='requires_review'):
        build.copy_matches('.', 'anything')


def test_modal_inputs_are_every_add_local_source_of_modal_app():
    assert {'tools', 'schemas', 'data/feature_registry', 'data/finlab_source_contract.json',
            'ml-controller/strategy_mining_job_main.py', 'ml-controller/services', 'ml-service/app',
            'ml-service/scripts', 'ml-service/vendor/tabpack',
            'output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv'} <= MODAL


@pytest.mark.parametrize('text,error', [
    ('img.add_local_dir(some_call(), remote_path="/x")\n', 'modal_local_input_unrecognized'),
    ('_LOCAL_X = Path("/abs")\nimg.add_local_dir(str(_LOCAL_X))\n', 'modal_local_input_unrecognized'),
    ('img.add_local_python_source("pkg")\n', 'modal_local_input_unrecognized'),
    ('img.add_local_dir(remote_path="/x")\n', 'modal_local_input_unrecognized'),
    ('x = 1\n', 'modal_local_inputs_not_found'),
    ('_LOCAL_R = _resolve_local_repo_root()\nimg.add_local_dir(str(_LOCAL_R))\n', 'modal_local_input_is_repo_root'),
    ('_LOCAL_R = _resolve_local_repo_root()\nimg.add_local_dir(str(_LOCAL_R / "schemas"))\nfrom tools.x import y\n',
     'modal_import_not_shipped:tools.x'),
])
def test_modal_input_parse_fails_closed(text, error):
    with pytest.raises(RuntimeError, match=error):
        release.modal_local_inputs(text, root_dirs={'tools', 'schemas'})


@pytest.mark.parametrize('path,deploys', [
    ('ml-controller/services/l4_distribution.py', True),
    ('ml-controller/requirements.txt', True),
    ('worker/src/lib/marketScreener.ts', True),          # screener job runs worker-dist
    ('worker/package-lock.json', True),
    ('ml-service/modal_app.py', True),                   # Modal ships at the controller SHA
    ('ml-service/vendor/tabpack/pyproject.toml', True),
    ('infra/gcp-scheduler-jobs.json', True),             # provenance hashes the manifest
    ('tools/finlab_v4_remote_backfill.py', True),
    ('tools/finlab_gcs_upload.py', True),                # Modal add_local_dir(tools) + import
    ('tools/finlab_stage_progress.py', True),
    ('tools/deploy_units.py', True),                     # all of tools/ is in the Modal image
    ('schemas/new_contract.json', True),
    ('data/feature_registry/unified.json', True),
    ('data/finlab_source_contract.json', True),
    ('ml-controller/strategy_mining_job_main.py', True),
    ('output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv', True),
    ('Dockerfile', True),
    ('.dockerignore', True),
    ('worker/src/lib/marketScreener.test.ts', False),
    ('ml-controller/tests/test_x.py', False),
    ('ml-service/tests/test_x.py', False),
    ('tools/release/README.md', False),
    ('frontend/src/main.tsx', False),
    ('output/other/report.csv', False),
    ('.github/workflows/deploy-controller.yml', False),
    ('scripts/deploy_worker_with_provenance.mjs', False),
    ('scripts/deploy_pages_with_provenance.mjs', False),
    ('scripts/deploy_monitoring_worker_with_provenance.mjs', False),
    ('scripts/worker_deploy_preflight.mjs', False),
    ('scripts/d1/migrations.py', False),
    ('scripts/d1/overrides.json', False),
])
def test_controller_unit_follows_the_dockerfile_and_modal_inputs(path, deploys):
    assert release.controller_inputs_changed([path], DOCKERFILE, MODAL) is deploys


def test_monitoring_worker_paths_are_not_controller_inputs_while_nothing_imports_them():
    assert release.monitoring_isolated(ROOT)
    for path in ('worker/src/monitoring/cicd.ts', 'worker/src/monitoring/index.ts', 'worker/wrangler.monitoring.toml'):
        assert release.controller_inputs_changed([path], DOCKERFILE, MODAL) is True      # COPY worker/ still matches
        assert release.controller_inputs_changed([path], DOCKERFILE, MODAL, True) is False
    for path in ('worker/src/lib/marketScreener.ts', 'worker/wrangler.toml', 'worker/package.json', 'worker/tsconfig.json'):
        assert release.controller_inputs_changed(['worker/src/monitoring/cicd.ts', path], DOCKERFILE, MODAL, True) is True


def test_monitoring_isolated_turns_false_once_worker_source_imports_it(tmp_path):
    def write(rel, text):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(text, encoding='utf-8')
    write('worker/src/monitoring/m.ts', 'export const m = 1\n')
    write('worker/src/monitoring/n.ts', "import { x } from '../lib/b'\n")      # monitoring -> lib is fine
    write('worker/src/lib/a.ts', "import { x } from './b'\n")
    write('worker/src/lib/b.ts', 'export const x = 1\n')
    write('worker/src/lib/a.test.ts', "import { m } from '../monitoring/m'\n")  # tests are not in the image's reach
    assert release.monitoring_isolated(tmp_path)
    for text in ("export { m } from '../monitoring/m'\n",                        # re-export
                 "const m = await import('../monitoring/m')\n",                  # dynamic
                 "import '../monitoring/m'\n",                                   # side effect
                 "import { m } from '../monitoring/m.js'\n",                     # .js specifier
                 "import { h } from './h.testSupport'\n"):                       # through test support
        write('worker/src/lib/h.testSupport.ts', "export { m as h } from '../monitoring/m'\n")
        write('worker/src/lib/b.ts', text)
        assert not release.monitoring_isolated(tmp_path), text
    write('worker/src/lib/b.ts', 'export const x = 1\n')
    assert release.monitoring_isolated(tmp_path)                                 # unreached test support


def test_plan_diffs_against_live_and_fails_closed_off_main(monkeypatch):
    head, live = 'b' * 40, SHA
    calls = {'rev-parse': head, 'ls-remote': head + '\trefs/heads/main', 'diff': 'ml-controller/services/x.py'}
    seen = []
    monkeypatch.setattr(release, 'repo_git', lambda *a: seen.append(a) or calls[a[0]])
    monkeypatch.setattr(release, 'is_ancestor', lambda old, new: True)
    assert release.plan('changed', live) == {'controller': 'true', 'live_sha': live, 'gate_base': live}
    assert ('diff', '--name-only', '--no-renames', live, head) in seen         # a move out counts by its old path
    calls['diff'] = 'schemas/x.json'                                           # Modal-only input
    assert release.plan('changed', live)['controller'] == 'true'
    calls['diff'] = 'worker/src/monitoring/cicd.ts\nworker/wrangler.monitoring.toml'  # #445: monitoring Worker only
    assert release.plan('changed', live)['controller'] == 'false'
    calls['diff'] = 'frontend/src/main.tsx'
    assert release.plan('changed', live)['controller'] == 'false'
    assert release.plan('controller', live)['controller'] == 'true'
    assert release.plan('controller', head)['controller'] == 'false'          # already live
    monkeypatch.setattr(release, 'is_ancestor', lambda old, new: False)
    with pytest.raises(SystemExit, match='not an ancestor'):
        release.plan('changed', live)
    calls['ls-remote'] = 'c' * 40 + '\trefs/heads/main'                       # a newer run owns main
    assert release.plan('changed', live)['controller'] == 'false'


def test_live_controller_sha_retries_once_past_a_cold_start(monkeypatch):
    calls = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return json.dumps({'provenance': {'sourceSha': SHA}}).encode()

    def urlopen(request, timeout):
        calls.append(timeout)
        if len(calls) == 1:
            raise TimeoutError('The read operation timed out')
        return Response()

    monkeypatch.setattr(release.urllib.request, 'urlopen', urlopen)
    assert release.live_controller_sha() == SHA
    assert calls == [30, 30]
    calls.clear()
    monkeypatch.setattr(release.urllib.request, 'urlopen', lambda request, timeout: (_ for _ in ()).throw(TimeoutError('down')))
    with pytest.raises(TimeoutError):
        release.live_controller_sha()


def test_import_list_is_generated_from_source():
    native = (ROOT / 'ml-controller/services/native_paper_sandbox.py').read_text(encoding='utf-8')
    members = build.native_pipeline_members(native)
    assert 'paired_native_session.py' in members and len(members) > 20
    changed = ['ml-controller/services/l4_new.py', 'ml-controller/routers/pipeline.py',
               'ml-controller/oof_materialize_job_main.py', 'ml-controller/main.py',
               'ml-controller/scripts/x.py', 'ml-controller/tests/test_x.py', 'ml-controller/services/x.json',
               'ml-controller/services/sub/__init__.py']
    modules = build.import_modules(native, changed)
    assert {'services.l4_new', 'routers.pipeline', 'oof_materialize_job_main', 'services.sub',
            'services.paired_native_session', 'graphs.daily_pipeline_v2'} <= set(modules)
    assert not {'main', 'scripts.x', 'tests.test_x'} & set(modules)
    with pytest.raises(RuntimeError, match='native_pipeline_members_not_found'):
        build.native_pipeline_members('def native_execution_identity():\n    return 1\n')


def test_build_config_has_build_and_probe_only_and_submit_is_async_with_staging(tmp_path):
    prefix = controller_image_prefix(runtime_context.PROJECT)
    repo_ref = prefix.split('@', 1)[0]
    cache_from = prefix + 'd' * 64
    image = f'{repo_ref}:{SHA}'
    config = build.cloudbuild_config(image, SHA, 'b' * 40, 'c' * 64, cache_from)
    assert len(config['steps']) == 2 and config['timeout'] == '2400s'
    assert config['images'] == [image]
    assert config['steps'][0] == {
        'name': PINNED_CLOUD_BUILD_DOCKER_BUILDER,
        'env': ['DOCKER_BUILDKIT=1'],
        'args': [
            'build', '--pull', '--cache-from', cache_from, '--build-arg', 'BUILDKIT_INLINE_CACHE=1',
            '--label', 'stockvision.source=$_SOURCE_SHA',
            '--label', 'stockvision.tree=$_SOURCE_TREE_SHA',
            '--label', 'stockvision.context=$_SOURCE_CONTEXT_SHA256',
            '-t', image, 'context',
        ],
    }
    assert config['steps'][1] == {
        'name': PINNED_CLOUD_BUILD_DOCKER_BUILDER,
        'args': [
            'run', '--rm', '--network', 'none', '--read-only',
            '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', '4', '--memory', '4g',
            '--tmpfs', '/tmp:rw,size=512m', '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'HOME=/tmp',
            '-v', '/workspace:/audit:ro', '--entrypoint', 'python', image, '/audit/probe.py',
        ],
    }
    assert config['serviceAccount'].endswith('/stockvision-cloudrun-builder@gen-lang-client-0602998820.iam.gserviceaccount.com')
    args = build.submit_args()
    assert '--async' in args and f'--gcs-source-staging-dir=gs://{runtime_context.PROJECT}-cb-staging-ae1/source' in args
    assert '--region=asia-east1' in args


def test_cloud_build_docker_builder_is_pinned_by_exact_digest():
    """Both controller Cloud Build steps pin the exact verified builder digest (board#737)."""
    digest_pattern = re.compile(r'^gcr\.io/cloud-builders/docker@sha256:[0-9a-f]{64}$')
    assert digest_pattern.fullmatch(build.CLOUD_BUILD_DOCKER_BUILDER)
    assert build.CLOUD_BUILD_DOCKER_BUILDER == PINNED_CLOUD_BUILD_DOCKER_BUILDER

    prefix = controller_image_prefix(runtime_context.PROJECT)
    cache_from = prefix + 'd' * 64
    image = f"{prefix.split('@', 1)[0]}:{SHA}"
    config = build.cloudbuild_config(image, SHA, 'b' * 40, 'c' * 64, cache_from)
    assert len(config['steps']) == 2
    for step in config['steps']:
        assert digest_pattern.fullmatch(step['name'])
        assert step['name'] == PINNED_CLOUD_BUILD_DOCKER_BUILDER
        assert step['name'] == build.CLOUD_BUILD_DOCKER_BUILDER

    # No non-comment code line in release_build.py may reference an unpinned builder tag.
    code_lines = [
        line for line in (ROOT / 'tools/release/release_build.py').read_text(encoding='utf-8').splitlines()
        if not line.lstrip().startswith('#')
    ]
    refs = re.findall(r'gcr\.io/cloud-builders/docker[^\s\'"]*', '\n'.join(code_lines))
    assert refs == [PINNED_CLOUD_BUILD_DOCKER_BUILDER]

    # #612 step 0 BuildKit args remain intact.
    assert config['steps'][0]['env'] == ['DOCKER_BUILDKIT=1']
    assert config['steps'][0]['args'][:6] == [
        'build', '--pull', '--cache-from', cache_from, '--build-arg', 'BUILDKIT_INLINE_CACHE=1',
    ]


def test_build_submit_shape_guard_validates_cloudbuild_config(tmp_path, monkeypatch):
    prefix = controller_image_prefix(runtime_context.PROJECT)
    cache_from = prefix + 'd' * 64
    image = f"{prefix.split('@', 1)[0]}:{SHA}"
    config = build.cloudbuild_config(image, SHA, 'b' * 40, 'c' * 64, cache_from)

    ok_dir = tmp_path / 'ok_submit'
    ok_dir.mkdir()
    (ok_dir / 'cloudbuild.json').write_text(json.dumps(config), encoding='utf-8')
    (ok_dir / 'deployment-build-packet.json').write_text(json.dumps({'build_mode': 'full'}), encoding='utf-8')
    (ok_dir / 'upload-coverage.json').write_text(json.dumps({'status': 'PASS'}), encoding='utf-8')
    monkeypatch.setattr(
        build.subprocess,
        'run',
        lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, stdout=json.dumps({'id': 'b-1', 'status': 'QUEUED'}), stderr=''),
    )
    res = build.submit(ok_dir)
    assert res == {'status': 'QUEUED', 'id': 'b-1', 'source': SHA}

    # Adding a 3rd step (e.g. legacy docker pull) must fail submit()'s shape guard before gcloud runs.
    bad_dir = tmp_path / 'bad_submit'
    bad_dir.mkdir()
    bad_cfg = {**config, 'steps': [{'name': PINNED_CLOUD_BUILD_DOCKER_BUILDER, 'args': ['pull', cache_from]}, *config['steps']]}
    (bad_dir / 'cloudbuild.json').write_text(json.dumps(bad_cfg), encoding='utf-8')
    (bad_dir / 'deployment-build-packet.json').write_text(json.dumps({'build_mode': 'full'}), encoding='utf-8')
    (bad_dir / 'upload-coverage.json').write_text(json.dumps({'status': 'PASS'}), encoding='utf-8')
    with pytest.raises(RuntimeError, match='build_packet_shape_unexpected'):
        build.submit(bad_dir)


def test_build_config_pins_machine_spec_and_probe_resources():
    prefix = controller_image_prefix(runtime_context.PROJECT)
    cache_from = prefix + 'e' * 64
    image = f"{prefix.split('@', 1)[0]}:{SHA}"
    config = build.cloudbuild_config(image, SHA, 'b' * 40, 'c' * 64, cache_from)
    assert config['options'] == {'logging': 'CLOUD_LOGGING_ONLY', 'machineType': 'E2_HIGHCPU_8', 'diskSizeGb': 100}
    assert config['timeout'] == '2400s'
    assert build.TIMEOUT == '2400s'
    probe_args = config['steps'][1]['args']
    assert probe_args[probe_args.index('--cpus') + 1] == '4'
    assert probe_args[probe_args.index('--memory') + 1] == '4g'
    assert probe_args[probe_args.index('--network') + 1] == 'none'
    assert '--read-only' in probe_args


def test_live_cache_source_accepts_only_live_controller_digest():
    prefix = controller_image_prefix(runtime_context.PROJECT)
    assert prefix == f'asia-east1-docker.pkg.dev/{runtime_context.PROJECT}/cloud-run-source-deploy/ml-controller@sha256:'
    repo_ref = prefix.split('@', 1)[0]
    valid = prefix + 'a' * 64
    image = f'{repo_ref}:{SHA}'
    assert build.live_cache_source(valid, image) == valid

    gateway_repo = f'asia-east1-docker.pkg.dev/{runtime_context.PROJECT}/cloud-run-source-deploy/execution-gateway'
    other_project_repo = 'asia-east1-docker.pkg.dev/other-project/cloud-run-source-deploy/ml-controller'
    bad_sources = [
        f'{repo_ref}:latest',
        prefix + 'a' * 63,
        prefix + 'A' * 64,
        f'{gateway_repo}@sha256:' + 'a' * 64,
        f'{other_project_repo}@sha256:' + 'a' * 64,
        'docker.io/library/python@sha256:' + 'a' * 64,
        f'{repo_ref}:latest@sha256:' + 'a' * 64,
        '',
    ]
    for bad in bad_sources:
        with pytest.raises(RuntimeError, match='cache_source_not_live_digest'):
            build.live_cache_source(bad, image)
    with pytest.raises(RuntimeError, match='cache_source_not_live_digest'):
        build.live_cache_source(valid, f'{gateway_repo}:{SHA}')


def test_production_build_keeps_the_native_identity_assertion():
    # image.yml turns the assertion off with a build arg; Cloud Build passes only BUILDKIT_INLINE_CACHE=1.
    assert re.search(r'^ARG NATIVE_IDENTITY_ASSERT=1$', DOCKERFILE, re.M)
    run = next(line for line in DOCKERFILE.splitlines() if 'native_release_owner_mismatch' in line)
    assert run.startswith('RUN if [ "$NATIVE_IDENTITY_ASSERT" = 0 ]; then ') and 'assert actual ==' in run
    prefix = controller_image_prefix(runtime_context.PROJECT)
    cache_from = prefix + 'f' * 64
    image = f"{prefix.split('@', 1)[0]}:{SHA}"
    config = build.cloudbuild_config(image, SHA, 'b' * 40, 'c' * 64, cache_from)
    assert not any('NATIVE_IDENTITY_ASSERT' in arg for step in config['steps'] for arg in step['args'])
    step0_args = config['steps'][0]['args']
    build_arg_positions = [i for i, arg in enumerate(step0_args) if 'build-arg' in arg]
    assert len(build_arg_positions) == 1
    idx = build_arg_positions[0]
    assert step0_args[idx] == '--build-arg' and step0_args[idx + 1] == 'BUILDKIT_INLINE_CACHE=1'
    assert not any('build-arg' in arg for arg in config['steps'][1]['args'])


def test_build_wait_polls_describe_until_a_terminal_status(tmp_path):
    (tmp_path / 'build-start.json').write_text(json.dumps({'id': 'x'}))
    states = iter(['QUEUED', 'WORKING', 'SUCCESS'])
    value = build.wait(tmp_path, describe=lambda: {'status': next(states)}, sleep=lambda s: None)
    assert value['status'] == 'SUCCESS' and (tmp_path / 'build-result.json').exists()
    (tmp_path / 'build-result.json').unlink()
    with pytest.raises(RuntimeError, match='pinned_build_not_successful:FAILURE'):
        build.wait(tmp_path, describe=lambda: {'status': 'FAILURE'}, sleep=lambda s: None)
    with pytest.raises(RuntimeError, match='build_wait_limit'):
        build.wait(tmp_path, describe=lambda: {'status': 'WORKING'}, sleep=lambda s: None)


def test_build_region_parses_resource_name_and_falls_back_to_build_region(tmp_path, monkeypatch):
    """In-flight builds started in another region still describe after BUILD_REGION changes."""
    assert build.BUILD_REGION == 'asia-east1'
    assert build.build_region({'id': 'b1', 'name': 'projects/test-proj/locations/asia-east2/builds/b1'}) == 'asia-east2'
    assert build.build_region({'id': 'b2', 'name': 'projects/test-proj/locations/asia-east1/builds/b2'}) == 'asia-east1'
    for fallback in ({'id': 'b3'}, {'id': 'b4', 'name': ''}, {'id': 'b5', 'name': 'projects/p/builds/b5'}, {'id': 'b6', 'name': None}):
        assert build.build_region(fallback) == 'asia-east1'

    calls = []

    def fake_gc(*argv):
        calls.append(argv)
        return json.dumps({'status': 'SUCCESS'})

    monkeypatch.setattr(runtime_context, 'gc', fake_gc)
    hk_start = tmp_path / 'build-start.json'
    hk_start.write_text(json.dumps({'id': 'hk-1', 'name': 'projects/test-proj/locations/asia-east2/builds/hk-1'}), encoding='utf-8')
    assert rollout.describe_pinned_build(fake_gc, hk_start) == {'status': 'SUCCESS'}
    assert calls[-1] == ('builds', 'describe', 'hk-1', '--region=asia-east2', '--format=json')
    assert build.wait(tmp_path, sleep=lambda s: None)['status'] == 'SUCCESS'
    assert calls[-1] == ('builds', 'describe', 'hk-1', '--region=asia-east2', '--format=json')

    fallback_start = tmp_path / 'build-start-fallback.json'
    fallback_start.write_text(json.dumps({'id': 'tw-1', 'name': 'unparseable'}), encoding='utf-8')
    assert rollout.describe_pinned_build(fake_gc, fallback_start) == {'status': 'SUCCESS'}
    assert calls[-1] == ('builds', 'describe', 'tw-1', '--region=asia-east1', '--format=json')
    hk_start.write_text(json.dumps({'id': 'tw-2'}), encoding='utf-8')
    (tmp_path / 'build-result.json').unlink()
    assert build.wait(tmp_path, sleep=lambda s: None)['status'] == 'SUCCESS'
    assert calls[-1] == ('builds', 'describe', 'tw-2', '--region=asia-east1', '--format=json')

    import inspect
    rollout_src = inspect.getsource(rollout.rollout)
    assert 'describe_pinned_build(gc, build_start)' in rollout_src
    assert "'builds', 'describe'" not in rollout_src


def test_build_region_and_staging_have_a_single_owner():
    """BUILD_REGION and STAGING are owned solely by tools/release/release_build.py."""
    import deploy_gateway as dg
    assert build.BUILD_REGION == 'asia-east1'
    assert build.STAGING == f'gs://{runtime_context.PROJECT}-cb-staging-ae1/source'
    assert dg.BUILD_REGION == build.BUILD_REGION and dg.STAGING == build.STAGING

    scoped = sorted((ROOT / 'tools' / 'release').glob('*.py')) + [ROOT / 'tools' / 'deploy_gateway.py']
    region_defs, staging_defs, staging_uses = [], [], []
    for path in scoped:
        rel = path.relative_to(ROOT).as_posix()
        text = path.read_text(encoding='utf-8')
        assert 'asia-east2' not in text, f'stale build region literal in {rel}'
        for lineno, line in enumerate(text.splitlines(), 1):
            if re.match(r'^\s*BUILD_REGION\s*=', line):
                region_defs.append((rel, lineno, line.strip()))
            if re.match(r'^\s*STAGING\s*=', line):
                staging_defs.append((rel, lineno, line.strip()))
            if 'builds' in line and re.search(r'--region=asia-east\d', line):
                raise AssertionError(f'hardcoded Cloud Build region in {rel}:{lineno}: {line.strip()}')
            if 'STAGING' in line:
                staging_uses.append((rel, lineno))
    assert [(rel, src) for rel, _, src in region_defs] == [('tools/release/release_build.py', "BUILD_REGION = 'asia-east1'")]
    assert len(staging_defs) == 1 and staging_defs[0][0] == 'tools/release/release_build.py'
    assert {rel for rel, _ in staging_uses} == {'tools/release/release_build.py', 'tools/deploy_gateway.py'}


def git(repo, *args):
    return subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


SYNTHETIC_RESCORE = 'ml-controller/routers/legacy_rescore.py'

NATIVE_HOST_SOURCE = '''
def native_execution_identity():
    pipeline = ('m1.py', 'm2.py', 'm3.py', 'm4.py', 'm5.py', 'm6.py')
    return {'pipeline': pipeline, 'rescore': 'routers/legacy_rescore.py'}
'''


def write(repo, path, text):
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    (repo / path).write_text(text, encoding='utf-8')


@pytest.fixture
def manifest_repo(tmp_path):
    repo = tmp_path / 'repo'
    repo.mkdir()
    git(repo, 'init', '-q')
    git(repo, 'config', 'user.email', 't@t')
    git(repo, 'config', 'user.name', 't')
    git(repo, 'config', 'core.autocrlf', 'false')
    identities = {'allocator_source_identity': {'a.py': '1' * 64}, 'l3_inference_source_identity': {'b.py': '2' * 64}}
    write(repo, 'ml-controller/services/native_execution_behavior_release.json', json.dumps(
        {'execution_owner_version': 'native-paper-v1:' + 'f' * 64, 'runtime_admission': admission.GRANT_PREFIX + 'r-g-20261024'}))
    write(repo, 'ml-controller/services/strategy_nav_source_release.json', json.dumps({'approved_sources': identities}))
    write(repo, admission.NATIVE_HOST, NATIVE_HOST_SOURCE)
    write(repo, SYNTHETIC_RESCORE, 'x = 1\n')
    for name in ('m1', 'm2', 'm3', 'm4', 'm5', 'm6', 'other'):
        write(repo, f'ml-controller/services/{name}.py', 'x = 1\n')
    write(repo, admission.NATIVE_ENTRY, "import { plan } from '../lib/plan';\n// import '../lib/commented';\n")
    write(repo, 'worker/src/lib/plan.ts', "import type { T } from './types';\nexport * from './rules.js';\nexport const plan = 1;\n")
    write(repo, 'worker/src/lib/rules.ts', 'export const r = 1;\n')
    write(repo, 'worker/src/lib/types.ts', 'export type T = number;\n')
    write(repo, 'worker/src/lib/routes.ts', 'export const unrelated = 1;\n')
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'live')
    return repo, git(repo, 'rev-parse', 'HEAD'), identities


def commit(repo, path, text):
    write(repo, path, text)
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'change ' + path)
    return git(repo, 'rev-parse', 'HEAD')


def test_classify_reuses_the_live_grant_only_without_identity_change(manifest_repo):
    repo, live, identities = manifest_repo
    head = commit(repo, 'ml-controller/services/other.py', 'x = 2\n')
    decision = admission.classify(repo, live, head, identities=identities)
    assert decision['mode'] == 'reuse' and decision['grant_key'].endswith('r-g-20261024')
    assert admission.classify(repo, live, head, identities='checked')['mode'] == 'reuse'
    drifted = {**identities, 'l3_inference_source_identity': {'b.py': '3' * 64}}
    decision = admission.classify(repo, live, head, identities=drifted)
    assert decision['mode'] == 'new-grant'
    assert decision['reasons'] == ['l3_inference_source_identity_differs_from_manifest:b.py']
    head = commit(repo, 'ml-controller/services/native_execution_behavior_release.json', json.dumps(
        {'execution_owner_version': 'native-paper-v1:' + 'e' * 64, 'runtime_admission': admission.GRANT_PREFIX + 'r-next'}))
    decision = admission.classify(repo, live, head, identities=identities)
    assert decision['mode'] == 'new-grant'
    assert decision['reasons'] == ['release_manifest_repinned:native_execution_behavior_release.json']


@pytest.mark.parametrize('path,native', [
    ('ml-controller/services/m3.py', True),               # pipeline member
    (admission.NATIVE_HOST, True),                        # private host
    (SYNTHETIC_RESCORE, True),                            # rescore router
    ('worker/src/node-runner/atomicPopulationJobMain.ts', True),
    ('worker/src/lib/plan.ts', True),                     # in the bundle graph
    ('worker/src/lib/rules.ts', True),                    # re-exported, `.js` specifier
    ('worker/src/lib/types.ts', False),                   # type-only import is erased
    ('worker/src/lib/routes.ts', False),                  # not reachable from the entry
    ('ml-controller/services/other.py', False),
])
def test_classify_treats_native_identity_inputs_as_new_grant(manifest_repo, path, native):
    repo, live, identities = manifest_repo
    text = ('// changed\nexport const changed = 2;\n' if path.endswith('.ts')
            else NATIVE_HOST_SOURCE + '# changed\n' if path == admission.NATIVE_HOST else 'x = 3\n')
    head = commit(repo, path, text)
    decision = admission.classify(repo, live, head, identities=identities)
    assert (decision['mode'] == 'new-grant') is native
    if native:
        assert decision['reasons'] == ['native_identity_inputs_changed:' + path]


def test_native_bundle_import_that_resolves_nowhere_fails_closed(manifest_repo):
    repo, live, identities = manifest_repo
    head = commit(repo, 'worker/src/lib/plan.ts', "import { gone } from './gone';\n")
    with pytest.raises(RuntimeError, match='native_bundle_import_unresolved:worker/src/lib/plan.ts:./gone'):
        admission.classify(repo, live, head, identities=identities)


def test_ts_relative_imports_follow_what_the_bundler_follows():
    text = ("import type { A } from './a';\nimport { type B, c } from './c';\nimport './side';\n"
            "export { d } from '../d';\nconst e = await import('./e');\nconst f = require('./f');\n"
            "/* import { g } from './g'; */\nimport fs from 'node:fs';\nconst url = 'https://x//y';\n")
    assert sorted(admission.ts_relative_imports(text)) == ['../d', './c', './e', './f', './side']


def test_main_manifest_matches_its_own_source_identities():
    """The reuse rule depends on approved_sources tracking the committed allocator / L3 sources."""
    pytest.importorskip('ijson')
    approved = json.loads((ROOT / 'ml-controller/services/strategy_nav_source_release.json').read_text())['approved_sources']
    assert admission.source_identities(ROOT) == approved


@pytest.mark.parametrize('at,blocked', [
    ('2026-10-27T07:44', None), ('2026-10-27T07:46', '2026-10-27T08:50'), ('2026-10-27T08:49', '2026-10-27T08:50'),
    ('2026-10-27T08:50', None), ('2026-10-27T12:00', None), ('2026-10-27T12:44', None),
    ('2026-10-27T13:20', '2026-10-27T13:50'), ('2026-10-27T23:45', '2026-10-28T00:10'),
    ('2026-10-28T00:05', '2026-10-28T00:10'), ('2026-10-28T00:10', None),
])
def test_mutation_budget_never_overlaps_a_scaler_window(at, blocked):
    until = rollout.blocked_until(tw(at))
    assert (until.astimezone(TW).strftime('%Y-%m-%dT%H:%M') if until else None) == blocked


def test_scaler_window_wait_covers_idle_wait_and_mutation_budget():
    clock = [tw('2026-10-27T07:30')]                    # 70 min before 08:40: START_BUDGET blocks it
    slept = []

    def sleep(seconds):
        slept.append(seconds)
        clock[0] += timedelta(seconds=seconds)
    rollout.wait_outside_scaler_windows(clock=lambda: clock[0], sleep=sleep)
    assert slept == [80 * 60] and clock[0] == tw('2026-10-27T08:50')
    with pytest.raises(RuntimeError, match='scaler_window_wait_exceeds_limit_or_job_time'):
        rollout.wait_outside_scaler_windows(clock=lambda: tw('2026-10-27T08:30'), sleep=lambda s: None,
                                            limit=timedelta(minutes=5))
    with pytest.raises(RuntimeError, match='scaler_window_wait_exceeds_limit_or_job_time'):
        rollout.wait_outside_scaler_windows(clock=lambda: tw('2026-10-27T08:30'), sleep=lambda s: None,
                                            deadline=tw('2026-10-27T09:30'))
    assert rollout.same_tw_day('2026-10-27T15:59:00+00:00', datetime(2026, 10, 27, 15, 0, tzinfo=timezone.utc))
    assert not rollout.same_tw_day('2026-10-27T15:59:00+00:00', datetime(2026, 10, 27, 16, 1, tzinfo=timezone.utc))


def test_grant_readback_waits_out_a_stale_404_and_nothing_else():
    grant = {'approval_checksum': 'a' * 64}
    start = datetime(2026, 11, 30, 9, 5, tzinfo=timezone.utc)

    def run(replies):
        clock, reads, slept = [start], [], []

        def read(key):
            reads.append(key)
            return replies[min(len(reads), len(replies)) - 1]

        def sleep(seconds):
            slept.append(seconds)
            clock[0] += timedelta(seconds=seconds)
        return rollout.kv_readback_matches(read, 'k', grant, clock=lambda: clock[0], sleep=sleep), len(reads), slept
    found = {'http_status': 200, 'body': grant}
    missing = {'http_status': 404, 'body': {}}
    # 2026-11-30: the key read 404 just before the write, and again 20 s after it.
    assert run([missing, missing, missing, missing, found]) == (True, 5, [5.0] * 4)
    assert run([found]) == (True, 1, [])
    matched, reads, slept = run([missing])
    assert not matched and sum(slept) >= rollout.KV_READBACK_WINDOW.total_seconds() and reads == len(slept) + 1
    assert run([{'http_status': 200, 'body': {'approval_checksum': 'b' * 64}}]) == (False, 1, [])
    assert run([{'http_status': 500, 'body': {}}, found]) == (False, 1, [])


def gate(at, **overrides):
    values = dict(observed_at=tw('2026-10-27T10:00').isoformat(), deadline=None, remote_sha=SHA, release_sha=SHA)
    values.update(overrides)
    rollout.mutation_gate(tw(at), **values)


def test_mutation_gate_rechecks_head_day_window_and_job_time_after_every_wait():
    gate('2026-10-27T10:30')
    with pytest.raises(RuntimeError, match='source_remote_branch_moved_before_first_mutation'):
        gate('2026-10-27T10:30', remote_sha='c' * 40)
    # An idle wait that started outside the window can end inside the mutation budget of one.
    with pytest.raises(RuntimeError, match='scaler_window_inside_mutation_budget'):
        gate('2026-10-27T13:00')
    with pytest.raises(RuntimeError, match='admission_baseline_crossed_tw_midnight_readmit'):
        gate('2026-10-28T00:20')
    with pytest.raises(RuntimeError, match='job_time_left_below_mutation_budget'):
        gate('2026-10-27T10:30', deadline=tw('2026-10-27T11:00'))
    gate('2026-10-27T10:30', deadline=tw('2026-10-27T11:20'))


@pytest.mark.parametrize('submit,ok', [
    ('2026-10-27T21:00', True),       # rollout reaches its first mutation by ~22:26
    ('2026-10-27T22:00', False),      # the build ends inside the 00:00 window: mutation after midnight
    ('2026-10-27T23:00', False),
    ('2026-10-28T00:20', True),
])
def test_build_submit_refuses_a_rollout_that_would_cross_tw_midnight(submit, ok):
    at = tw(submit)
    observed = (at - timedelta(minutes=5)).isoformat()
    if ok:
        rollout.require_submit_window(observed, at)
    else:
        with pytest.raises(RuntimeError, match='admission_day_ends_before_rollout'):
            rollout.require_submit_window(observed, at)
    with pytest.raises(RuntimeError, match='job_time_left_below_build_and_rollout_budget'):
        rollout.require_submit_window(tw('2026-10-27T10:00').isoformat(), tw('2026-10-27T10:00'),
                                      deadline=tw('2026-10-27T11:30'))


def test_job_deadline_is_required_in_cd(monkeypatch):
    monkeypatch.delenv('RELEASE_DEADLINE', raising=False)
    monkeypatch.delenv('GITHUB_ACTIONS', raising=False)
    assert rollout.job_deadline() is None
    monkeypatch.setenv('GITHUB_ACTIONS', 'true')
    with pytest.raises(RuntimeError, match='release_deadline_missing_in_cd'):
        rollout.job_deadline()
    monkeypatch.setenv('RELEASE_DEADLINE', '1793000000')
    assert rollout.job_deadline() == datetime.fromtimestamp(1793000000, timezone.utc)


def test_durable_saves_reach_the_store_at_once_and_never_block_the_rollback(tmp_path, monkeypatch):
    copied = []
    monkeypatch.setattr(rollout, 'OUT', tmp_path)
    monkeypatch.setattr(rollout, 'PUBLISH', lambda path: copied.append(path.name))
    rollout.save('rollback.json', {'service_revision': 'r1'}, durable=True)
    rollout.save('activity-initial.json', {})
    assert copied == ['rollback.json']

    def broken(path):
        raise OSError('gcs down')
    monkeypatch.setattr(rollout, 'PUBLISH', broken)
    with pytest.raises(OSError):                       # before any mutation: fail closed
        rollout.save('controller-release.json', {'status': 'staging'}, durable=True)
    rollout.save('controller-release.json', {'status': 'failed'}, durable=True, strict=False)   # rollback path
    assert json.loads((tmp_path / 'controller-release.json').read_text())['status'] == 'failed'


def test_rollout_progress_copies_are_numbered_and_never_clobbered(tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(receipts, '_gcloud', lambda *args, check=True: sent.append(args))
    (tmp_path / 'rollback.json').write_text('{}')
    first = receipts.publish_progress(SHA, 'gh-1-1', tmp_path / 'rollback.json', 'rollout')
    second = receipts.publish_progress(SHA, 'gh-1-1', tmp_path / 'rollback.json', 'rollout')
    assert first != second and first.startswith(receipts.prefix(SHA, 'gh-1-1') + '/rollout/progress/')
    assert all(args[:3] == ('storage', 'cp', '--no-clobber') for args in sent)


class Store:
    """In-memory receipt bucket behind receipts.read / listing."""

    def __init__(self, files):
        self.files = {receipts.BUCKET + '/' + k: (v if isinstance(v, bytes) else json.dumps(v).encode()) for k, v in files.items()}

    def read(self, url):
        return self.files.get(url)

    def listing(self, url):
        base = url[:-2] if url.endswith('**') else url
        if url.endswith('**'):
            return sorted(k for k in self.files if k.startswith(base))
        if '*' in url:                                  # gcloud wildcards: '*' stays inside one segment
            pattern = re.escape(url).replace(r'\*', '[^/]*')
            return sorted(k for k in self.files if re.fullmatch(pattern, k))
        children = {base + k[len(base):].split('/')[0] + ('/' if '/' in k[len(base):] else '') for k in self.files if k.startswith(base)}
        return sorted(children)


def use_store(monkeypatch, files):
    store = Store(files)
    monkeypatch.setattr(receipts, 'read', store.read)
    monkeypatch.setattr(receipts, 'listing', store.listing)
    return store


def test_killed_or_unrolled_back_attempts_block_a_rerun(monkeypatch):
    use_store(monkeypatch, {
        f'{SHA}/gh-1-1/rollout/progress/001-rollback.json': {},
        f'{SHA}/gh-1-1/rollout/progress/002-controller-release.json': {'status': 'staging'},
        f'{SHA}/gh-2-1/rollout/controller-release.json': {'status': 'failed', 'rollback_status': 'verified'},
        f'{SHA}/gh-3-1/rollout/controller-release.json': {'status': 'failed', 'rollback_status': 'requires_reconciliation'},
        f'{SHA}/gh-4-1/rollout/progress/001-controller-release.json': {'status': 'staging'},
        f'{SHA}/gh-4-1/rollout/progress/002-controller-release.json': {'status': 'verified'},
        f'{SHA}/gh-4-1/rollout/controller-release.json': {'status': 'verified'},
        f'{SHA}/gh-5-1/build/deployment-build-packet.json': {},
    })
    assert receipts.attempts(SHA) == ['gh-1-1', 'gh-2-1', 'gh-3-1', 'gh-4-1', 'gh-5-1']
    assert receipts.rollout_state(SHA, 'gh-4-1') == {'status': 'verified'}       # the stage copy wins
    assert receipts.unreconciled_anywhere() == [f'{SHA}/gh-1-1', f'{SHA}/gh-3-1']
    assert receipts.unreconciled_anywhere(skip=(SHA, 'gh-1-1')) == [f'{SHA}/gh-3-1']
    args = Namespace(publish=True, out=Path('unused'), source=ROOT, python=sys.executable, resume_staged=False,
                     from_receipts=False)
    monkeypatch.setattr(release, 'attempt_id', lambda out: 'gh-6-1')
    monkeypatch.setattr(release, 'release_sha', lambda a: SHA)
    monkeypatch.setattr(release, 'release_base', lambda a: 'b' * 40)
    with pytest.raises(RuntimeError, match=f'previous_rollout_attempt_unreconciled:{SHA}/gh-1-1,{SHA}/gh-3-1 '):
        release.cmd_rollout(args)()


def test_verify_from_receipts_rebuilds_a_killed_runs_stage_files(tmp_path, monkeypatch):
    base = f'{SHA}/gh-7-1'
    use_store(monkeypatch, {
        f'{base}/admission/admission-receipt.json': {'mode': 'reuse'},
        f'{base}/build/deployment-build-packet.json': {'source_sha': SHA},
        f'{base}/rollout/progress/001-bootstrap-verification.json': {'status': 'PASS'},
        f'{base}/rollout/progress/002-rollback.json': {'service_revision': 'r1'},
        f'{base}/rollout/progress/003-controller-release.json': {'status': 'staging'},
        f'{base}/rollout/progress/004-modal-release.json': {'status': 'verified'},
    })
    attempt, state = release.fetch_attempt(SHA, None, tmp_path / 'out')
    out = tmp_path / 'out'
    assert attempt == 'gh-7-1' and state == {'status': 'staging'}
    for name in release.ROLLOUT_DURABLE:
        assert (out / 'rollout' / name).exists(), name
    assert json.loads((out / 'attempt.json').read_text()) == {'attempt': 'gh-7-1'}
    with pytest.raises(RuntimeError, match='verify_out_not_empty'):
        release.fetch_attempt(SHA, 'gh-7-1', out)


def test_verify_refuses_a_rolled_back_or_incomplete_rollout(tmp_path):
    for name, value in (('admission/admission-receipt.json', {'mode': 'reuse'}),
                        ('build/deployment-build-packet.json', {'source_sha': SHA}),
                        ('rollout/controller-release.json', {'status': 'failed', 'source_sha': SHA})):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(json.dumps(value))
    pytest.importorskip('modal')
    with pytest.raises(RuntimeError, match='rollout_not_verified_or_rolled_back:failed'):
        release.verify_release(tmp_path, publish=False)
    (tmp_path / 'rollout/controller-release.json').write_text(json.dumps({'status': 'staging', 'source_sha': SHA}))
    with pytest.raises(RuntimeError, match='rollout_receipt_missing:rollout/modal-release.json'):
        release.verify_release(tmp_path, publish=False)
    with pytest.raises(RuntimeError, match='receipt_sha_mismatch'):
        release.verify_release(tmp_path, publish=False, sha='b' * 40)


def test_verify_release_stops_at_a_risk_config_that_needs_repair(tmp_path, monkeypatch):
    """board#736 ③a (review F2): verify_release raises at the risk-config gate and goes no further: no Modal
    provenance read, no verify.json. The ok control shows the same stubs reach the step after the gate."""
    import types
    import runtime_context
    import verify_cloud_run_release as vcr
    release_sha = 'c' * 40
    for name, value in (('admission/admission-receipt.json', {'mode': 'reuse'}),
                        ('build/deployment-build-packet.json', {'source_sha': release_sha, 'tree': 't', 'scheduler_sha256': 's'}),
                        ('rollout/controller-release.json', {'status': 'verified', 'source_sha': release_sha, 'revision': 'r', 'image': 'i'}),
                        ('rollout/modal-release.json', {'provenance': {'source_sha': release_sha}}),
                        ('rollout/bootstrap-verification.json', {'status': 'PASS'})):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(json.dumps(value))
    service = {'spec': {'template': {'spec': {'containers': [{'image': 'i'}]}}}, 'status': {'url': 'https://ctl'}}
    steps = []
    monkeypatch.setenv('ML_CONTROLLER_SECRET', 'x')
    monkeypatch.setattr(runtime_context, 'load_environment', lambda: {'url': 'https://ctl'})
    monkeypatch.setattr(runtime_context, 'gc', lambda *args: json.dumps(service))
    monkeypatch.setattr(runtime_context, 'request', lambda url, **_: {'http_status': 200, 'body': {}})
    for name in ('verify_traffic', 'verify_health', 'verify_paper_runtime'):
        monkeypatch.setattr(vcr, name, lambda *args, _n=name: steps.append(_n))
    risk_config = {}
    def worker(path, **_):
        steps.append(path)
        return {'http_status': 200, 'body': risk_config}
    monkeypatch.setattr(runtime_context, 'worker', worker)
    def remote():
        steps.append('modal_provenance')
        return {'source_sha': 'other'}
    fake_modal = types.SimpleNamespace(Function=types.SimpleNamespace(
        from_name=lambda *args: types.SimpleNamespace(remote=remote)))
    monkeypatch.setitem(sys.modules, 'modal', fake_modal)
    ok = {'key': 'trading:risk_config', 'exists': True, 'source': 'kv', 'complete': True, 'needsRepair': False, 'repairReasons': []}
    for payload in ({**ok, 'needsRepair': True, 'repairReasons': ['missing_portfolio.factorPacketPolicy']},
                    {**ok, 'source': 'error', 'exists': False}):
        risk_config.clear(); risk_config.update(payload); steps.clear()
        with pytest.raises(ValueError, match='risk_config_needs_repair'):
            release.verify_release(tmp_path, publish=False)
        assert steps == ['verify_traffic', 'verify_health', 'verify_paper_runtime', '/api/admin/risk-config'], steps
        assert not (tmp_path / 'verify/verify.json').exists()
    # Control: a clean risk config continues to the Modal provenance read (and fails there on the stub).
    risk_config.clear(); risk_config.update(ok); steps.clear()
    with pytest.raises(RuntimeError, match='modal_source_mismatch'):
        release.verify_release(tmp_path, publish=False)
    assert steps[-2:] == ['/api/admin/risk-config', 'modal_provenance']


def test_receipts_are_rehashed_against_the_current_json_digests(monkeypatch):
    modal_release = json.dumps({'status': 'verified'}).encode()
    files = {'rollout/modal-release.json': hashlib.sha256(modal_release).hexdigest()}
    store = use_store(monkeypatch, {
        f'{SHA}/current.json': {'status': 'verified', 'attempt': 'gh-1-1', 'files': files},
        f'{SHA}/gh-1-1/rollout/modal-release.json': modal_release,
    })
    assert receipts.read_current(SHA, 'rollout/modal-release.json') == modal_release
    with pytest.raises(RuntimeError, match='receipt_not_in_digest_manifest'):
        receipts.read_current(SHA, 'rollout/bootstrap-verification.json')
    store.files[f'{receipts.BUCKET}/{SHA}/gh-1-1/rollout/modal-release.json'] = b'{"status": "forged"}'
    with pytest.raises(RuntimeError, match='receipt_digest_mismatch:rollout/modal-release.json'):
        receipts.read_current(SHA, 'rollout/modal-release.json')
    store.files[f'{receipts.BUCKET}/{SHA}/current.json'] = json.dumps({'status': 'verified', 'attempt': 'gh-1-1'}).encode()
    with pytest.raises(RuntimeError, match='current_receipt_without_digest_manifest'):
        receipts.read_current(SHA, 'rollout/modal-release.json')
    assert receipts.read_current('b' * 40, 'rollout/modal-release.json') is None
    with pytest.raises(RuntimeError, match='current_receipt_needs_file_digests'):
        receipts.write_current(SHA, {'status': 'verified'}, Path('unused'))


def test_bootstrap_reference_must_match_the_git_anchor(tmp_path):
    reference = {'path': 'finlab/v4/bootstrap.parquet', 'sha256': '1' * 64}
    anchors = tmp_path / 'tools/release/trust_anchors.json'
    anchors.parent.mkdir(parents=True)
    anchors.write_text(json.dumps({rollout.BOOTSTRAP_ANCHOR: None}))
    with pytest.raises(RuntimeError, match='bootstrap_trust_anchor_not_committed'):
        rollout.require_bootstrap_anchor(tmp_path, reference, required=True)
    assert rollout.require_bootstrap_anchor(tmp_path, reference, required=False) is None   # fresh live env
    anchors.write_text(json.dumps({rollout.BOOTSTRAP_ANCHOR: rollout.bootstrap_anchor_digest(reference)}))
    assert rollout.require_bootstrap_anchor(tmp_path, reference, required=True)
    forged = {**reference, 'path': 'attacker/bootstrap.parquet'}
    with pytest.raises(RuntimeError, match='bootstrap_reference_differs_from_git_anchor'):
        rollout.require_bootstrap_anchor(tmp_path, forged, required=True)
    committed = json.loads((ROOT / 'tools/release/trust_anchors.json').read_text())
    value = committed[rollout.BOOTSTRAP_ANCHOR]
    assert value is None or re.fullmatch('[a-f0-9]{64}', value)
    # No generation shortcut: the rollout re-hashes the object on every release.
    assert 'reuse prior SHA256 proof' not in (ROOT / 'tools/release/release_rollout.py').read_text(encoding='utf-8')


def prior_receipts():
    provenance = {'schema_version': 'stockvision-modal-deployment-provenance-v1', 'source_sha': SHA}
    raw = json.dumps({'path': 'finlab/v4/x.json', 'sha256': '1' * 64})
    prior = {'modal_release': {'status': 'verified', 'bootstrap_preserved': True, 'provenance': provenance,
                               'completed_at': '2026-10-28T12:00:30+00:00'},
             'bootstrap': {'status': 'PASS', 'raw_ref': raw, 'reference': json.loads(raw), 'generation': '7'}}
    history = {'Tag': SHA, 'Time deployed': '2026-10-28T12:00:00+00:00', 'Version': 'v400'}
    return prior, provenance, history, raw


def test_prior_bootstrap_must_be_bound_to_the_live_modal_release():
    prior, provenance, history, raw = prior_receipts()
    assert rollout.prior_bootstrap(prior, provenance, history)[0] == raw
    with pytest.raises(RuntimeError, match='seed_receipt_store'):
        rollout.prior_bootstrap({}, provenance, history)
    with pytest.raises(RuntimeError, match='not_bound'):
        rollout.prior_bootstrap(prior, provenance, {**history, 'Tag': 'b' * 40})
    with pytest.raises(RuntimeError, match='not_bound'):
        rollout.prior_bootstrap(prior, {**provenance, 'source_sha': 'b' * 40}, history)
    with pytest.raises(RuntimeError, match='deployment_time_mismatch'):
        rollout.prior_bootstrap(prior, provenance, {**history, 'Time deployed': '2026-10-28T11:00:00+00:00'})
    prior['bootstrap']['reference'] = {'path': 'other', 'sha256': '1' * 64}
    with pytest.raises(RuntimeError, match='previous_bootstrap_receipt_invalid'):
        rollout.prior_bootstrap(prior, provenance, history)


def test_receipts_publish_without_clobbering_and_skip_the_docker_context(tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(receipts, '_gcloud', lambda *args, check=True: sent.append(args))
    for name in ('build/cloudbuild.json', 'build/context/worker/src/a.ts', 'build/probe-plan.json'):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text('{}')
    assert receipts.publish_stage(SHA, 'gh-1-1', tmp_path, 'build') == 2
    assert all(args[:3] == ('storage', 'cp', '--no-clobber') for args in sent)
    assert sorted(args[4] for args in sent) == [
        'gs://stockvision-models/release-receipts/' + SHA + '/gh-1-1/build/cloudbuild.json',
        'gs://stockvision-models/release-receipts/' + SHA + '/gh-1-1/build/probe-plan.json']
    assert set(receipts.digests(tmp_path, ('build',))) == {'build/cloudbuild.json', 'build/probe-plan.json'}
    with pytest.raises(ValueError):
        receipts.prefix('main')
    with pytest.raises(ValueError):
        receipts.prefix(SHA, '../x')


def test_receipts_treat_every_gcloud_missing_wording_as_absent(monkeypatch):
    def fake(stderr):
        return lambda *args, check=True: subprocess.CompletedProcess(args, 1, b'', stderr)
    url = 'gs://stockvision-models/release-receipts/' + SHA + '/current.json'
    for stderr in (b'ERROR: (gcloud.storage.cat) The following URLs matched no objects or files:\n' + url.encode(),
                   b'ERROR: (gcloud.storage.ls) One or more URLs matched no objects.',
                   b'NotFound: 404 No such object'):
        monkeypatch.setattr(receipts, '_gcloud', fake(stderr))
        assert receipts.read(url) is None
        assert receipts.listing(url) == []
    monkeypatch.setattr(receipts, '_gcloud', fake(b'ERROR: (gcloud.storage.cat) 403 Permission denied'))
    with pytest.raises(RuntimeError, match='receipt_read_failed'):
        receipts.read(url)
    with pytest.raises(RuntimeError, match='receipt_list_failed'):
        receipts.listing(url)


def test_controller_cd_reads_only_its_named_secrets_and_never_kv(monkeypatch):
    assert set(runtime_context.CD_SECRETS.values()) == {
        'stockvision-ml-controller-secret', 'stockvision-stockvision-auth-token',
        'stockvision-cd-modal-token-id', 'stockvision-cd-modal-token-secret'}
    monkeypatch.setenv('GITHUB_ACTIONS', 'true')
    monkeypatch.setenv('CF_API_TOKEN', 'x')
    with pytest.raises(RuntimeError, match='kv_unavailable'):
        runtime_context.kv_get('trading:config')


def test_new_grant_admission_is_refused_in_cd(monkeypatch, tmp_path):
    monkeypatch.setenv('GITHUB_ACTIONS', 'true')
    with pytest.raises(RuntimeError, match='manual_only'):
        admission.new_grant(tmp_path, tmp_path / 'out', SHA, prior_bundle=b'', prior_components={},
                            new_bundle=tmp_path / 'x', release_id='r-x-20261028', authorization='Wei go', review='r')


def test_local_prior_files_load_credentials_before_rollout_decides_kv(monkeypatch, tmp_path):
    monkeypatch.delenv('GITHUB_ACTIONS', raising=False)
    monkeypatch.delenv('CF_API_TOKEN', raising=False)
    monkeypatch.setattr(runtime_context, 'load_environment', lambda: monkeypatch.setenv('CF_API_TOKEN', 'x'))
    modal_release, bootstrap = tmp_path / 'modal-release.json', tmp_path / 'bootstrap-verification.json'
    modal_release.write_text('{"tag": "v1"}')
    bootstrap.write_text('{"ok": true}')
    prior = release.rollout_prior(Namespace(prior_modal_release=modal_release, prior_bootstrap=bootstrap))
    assert prior == {'modal_release': {'tag': 'v1'}, 'bootstrap': {'ok': True}, 'attempt': 'local-files'}
    assert runtime_context.kv_available()


def turn_api(runs):
    """runs: {(workflow, run id): jobs}"""
    def fetch(path):
        if '/workflows/' in path:
            workflow = path.split('/workflows/')[1].split('/')[0]
            return {'workflow_runs': [{'id': run} for (w, run) in runs if w == workflow]}
        run = int(path.split('/runs/')[1].split('/')[0])
        return {'jobs': next(jobs for (w, r), jobs in runs.items() if r == run)}
    return fetch


def controller_jobs(step_start, status='in_progress'):
    return [{'name': 'controller', 'status': 'in_progress', 'started_at': '2026-10-27T01:00:00Z',
             'steps': [{'name': 'Build', 'status': 'completed', 'started_at': '2026-10-27T01:05:00Z'},
                       {'name': 'Rollout (controller no-traffic -> ...)', 'status': status, 'started_at': step_start}]}]


def cloudflare_jobs(start):
    return [{'name': 'plan', 'status': 'completed', 'started_at': '2026-10-27T00:00:00Z'},
            {'name': 'cloudflare', 'status': 'in_progress', 'started_at': start}]


def test_production_turn_orders_the_two_workflows_without_deadlock():
    runs = {('deploy-controller.yml', 10): controller_jobs('2026-10-27T02:00:00Z'),
            ('deploy-cloudflare.yml', 20): cloudflare_jobs('2026-10-27T01:30:00Z')}
    fetch = turn_api(runs)
    # The Cloudflare job started before the controller's rollout: the controller waits, not vice versa.
    assert production_turn.blockers('o/r', 'controller', 10, fetch) == [('2026-10-27T01:30:00Z', 20)]
    assert production_turn.blockers('o/r', 'cloudflare', 20, fetch) == []
    runs[('deploy-cloudflare.yml', 20)] = cloudflare_jobs('2026-10-27T02:10:00Z')
    assert production_turn.blockers('o/r', 'controller', 10, fetch) == []
    assert production_turn.blockers('o/r', 'cloudflare', 20, fetch) == [('2026-10-27T02:00:00Z', 10)]
    # A controller run still building (no Rollout step in progress) holds nothing.
    runs[('deploy-controller.yml', 10)] = controller_jobs('2026-10-27T02:00:00Z', status='queued')
    assert production_turn.blockers('o/r', 'cloudflare', 20, fetch) == []
    with pytest.raises(RuntimeError, match='own_controller_section_not_in_progress'):
        production_turn.blockers('o/r', 'controller', 10, fetch)


def test_production_turn_wait_gives_up_after_its_limit(monkeypatch):
    monkeypatch.setenv('GITHUB_REPOSITORY', 'o/r')
    monkeypatch.setenv('GITHUB_RUN_ID', '20')
    fetch = turn_api({('deploy-controller.yml', 10): controller_jobs('2026-10-27T02:00:00Z'),
                      ('deploy-cloudflare.yml', 20): cloudflare_jobs('2026-10-27T02:10:00Z')})
    clock = [0.0]

    def sleep(seconds):
        clock[0] += seconds
    with pytest.raises(RuntimeError, match='production_turn_wait_limit:10'):
        production_turn.wait('cloudflare', 1, fetch=fetch, sleep=sleep, clock=lambda: clock[0])


def workflow(name):
    return (ROOT / '.github/workflows' / name).read_text(encoding='utf-8')


def job_block(text, job):
    return text.split('\n  ' + job + ':\n', 1)[1].split('\n  reverify:\n')[0]


def test_deploy_controller_workflow_is_inert_and_pinned():
    text = workflow('deploy-controller.yml')
    assert "if: vars.CD_CONTROLLER_ENABLED == 'true' && github.ref == 'refs/heads/main'" in text
    assert 'environment: production' in text and 'cancel-in-progress: false' in text
    assert 'stockvision-cd-deployer@gen-lang-client-0602998820.iam.gserviceaccount.com' in text
    assert 'tools/deploy_units.py gate --base' in text and "grep -qx 'identity=reuse'" in text
    assert "needs.plan.outputs.identity == 'reuse'" in text
    assert 'secrets.' not in text      # receipts only go to GCS (public repo)
    # The only artifacts are the gateway and shioaji confirmed-point markers, each exactly one file:
    # google-github-actions/auth writes gha-creds-*.json into the workspace, so a widened path would publish credentials.
    import yaml
    jobs = yaml.safe_load(text)['jobs']
    uploads = [(job, step) for job, body in jobs.items() for step in body['steps']
               if 'upload-artifact' in str(step.get('uses', ''))]
    assert [job for job, _ in uploads] == ['gateway', 'shioaji'] and text.count('upload-artifact') == 2
    expected_uploads = {
        'gateway': {'name': 'gateway-confirmed', 'path': '${{ runner.temp }}/gateway-confirmed/sha.txt',
                    'retention-days': 90, 'if-no-files-found': 'error'},
        'shioaji': {'name': 'shioaji-${{ matrix.service }}-confirmed',
                    'path': '${{ runner.temp }}/shioaji-${{ matrix.service }}-confirmed/sha.txt',
                    'retention-days': 90, 'if-no-files-found': 'error'},
    }
    for job, step in uploads:
        assert re.fullmatch(r'actions/upload-artifact@[0-9a-f]{40}', step['uses'])
        assert step['with'] == expected_uploads[job]
    for line in text.splitlines():
        if 'uses:' in line:
            ref = line.split('@', 1)[1].split()[0]
            assert len(ref) == 40 and all(c in '0123456789abcdef' for c in ref), line


def test_the_two_deploy_workflows_never_share_a_concurrency_group():
    groups = {name: re.findall(r'^\s+group: (\S+)$', workflow(name), re.M)
              for name in ('deploy-controller.yml', 'deploy-cloudflare.yml')}
    assert groups == {'deploy-controller.yml': ['production-controller'], 'deploy-cloudflare.yml': ['production-cloudflare']}
    assert 'production_turn.py wait --role cloudflare' in workflow('deploy-cloudflare.yml')
    controller = job_block(workflow('deploy-controller.yml'), 'controller')
    rollout_step = controller.split('- name: Rollout', 1)[1].split('- name: Verify')[0]
    assert rollout_step.index('production_turn.py wait --role controller') < rollout_step.index('release.py rollout')


def test_oidc_jobs_install_only_hash_pinned_wheels():
    text = workflow('deploy-controller.yml')
    for job in ('controller', 'reverify'):
        block = job_block(text, job) if job == 'controller' else text.split('\n  reverify:\n', 1)[1]
        assert 'id-token: write' in block
        installs = [line for line in block.splitlines() if 'pip install' in line]
        assert installs == ['          python -m pip install --require-hashes --only-binary=:all: --no-deps -r tools/release/requirements-cd.txt']
        assert 'cache: pip' not in block
    plan = text.split('\n  plan:\n', 1)[1].split('\n  controller:\n')[0]
    assert 'id-token' not in plan and 'release.py classify' in plan
    assert '--identities-checked-by-plan' in job_block(text, 'controller')
    assert 'RELEASE_DEADLINE=' in job_block(text, 'controller')
    pins = (ROOT / 'tools/release/requirements-cd.txt').read_text(encoding='utf-8')
    entries = re.split(r'\n(?=[a-z])', pins.split('\n', 7)[-1].strip())
    assert entries and all('--hash=sha256:' in entry for entry in entries)
    required = (ROOT / 'ml-controller/requirements.txt').read_text(encoding='utf-8')
    for name in ('modal', 'httpx'):
        version = re.search(rf'^{name}==(\S+)', required, re.M).group(1)
        assert re.search(rf'^{name}=={re.escape(version)} ', pins, re.M), name


def test_verify_can_be_rerun_from_receipts_by_dispatch():
    text = workflow('deploy-controller.yml')
    assert 'options: [dry-run, deploy, verify, reconcile]' in text
    block = text.split('\n  reverify:\n', 1)[1]
    assert "inputs.mode == 'verify'" in block and 'environment: production' in block
    assert 'release.py verify --from-receipts --sha' in block
    with pytest.raises(SystemExit):
        release.main(['verify', '--from-receipts', '--out', 'x'])


def _job_resource(image, source_sha, modifier):
    return {
        'metadata': {
            'annotations': {'run.googleapis.com/lastModifier': modifier, 'run.googleapis.com/client-version': '590.0.1'},
            'labels': {'stockvision-source-sha': source_sha, 'stockvision-provenance-schema': 'v1',
                       'run.googleapis.com/lastUpdatedTime': '2026-11-12T13:11:04Z'},
        },
        'spec': {'template': {'metadata': {'labels': {'stockvision-source-sha': source_sha}},
                              'spec': {'taskCount': 1, 'template': {'spec': {'containers': [{
                                  'image': image,
                                  'env': [{'name': 'STOCKVISION_SOURCE_SHA', 'value': source_sha}],
                              }]}}}}},
    }


def test_job_update_by_another_principal_is_source_only():
    # 2026-11-13: the first CD job update after a local deploy changed run.googleapis.com/lastModifier
    # and failed the rollout (and its rollback) as non_source_resource_configuration_changed:job.
    before = _job_resource('img@sha256:old', 'a' * 40, 'wayne@example.com')
    after = _job_resource('img@sha256:new', 'b' * 40, 'stockvision-cd-deployer@example.iam.gserviceaccount.com')
    after['metadata']['annotations']['run.googleapis.com/client-version'] = '591.0.0'
    after['metadata']['labels']['run.googleapis.com/lastUpdatedTime'] = '2026-11-13T01:36:21Z'
    rollout.assert_source_only(before, after, 'job', 'img@sha256:new', {'STOCKVISION_SOURCE_SHA': 'b' * 40})
    after['metadata']['annotations']['run.googleapis.com/vpc-access-egress'] = 'all-traffic'
    with pytest.raises(RuntimeError, match='non_source_resource_configuration_changed:job'):
        rollout.assert_source_only(before, after, 'job', 'img@sha256:new', {'STOCKVISION_SOURCE_SHA': 'b' * 40})


def test_prior_falls_back_to_the_attempt_that_left_modal_live(monkeypatch):
    # 2026-11-13: 033ab655's rollout deployed Modal, failed on the jobs and could not revert Modal,
    # so the live Modal tag had no current.json and every later CD rollout stopped at
    # previous_modal_and_bootstrap_receipts_required_seed_receipt_store.
    def modal(at, sha=SHA):
        return {'status': 'verified', 'completed_at': at, 'provenance': {'source_sha': sha}}
    use_store(monkeypatch, {
        f'{SHA}/gh-1-1/rollout/modal-release.json': modal('2026-11-13T01:00:00+00:00'),
        f'{SHA}/gh-1-1/rollout/bootstrap-verification.json': {'status': 'PASS', 'n': 1},
        f'{SHA}/gh-2-1/rollout/progress/004-modal-release.json': modal('2026-11-13T02:00:00+00:00'),
        f'{SHA}/gh-2-1/rollout/progress/001-bootstrap-verification.json': {'status': 'PASS', 'n': 2},
        f'{SHA}/gh-3-1/rollout/modal-release.json': modal('2026-11-13T03:00:00+00:00', 'b' * 40),
        f'{SHA}/gh-3-1/rollout/bootstrap-verification.json': {'status': 'PASS', 'n': 3},
        f'{SHA}/gh-4-1/rollout/modal-release.json': {**modal('2026-11-13T04:00:00+00:00'), 'status': 'failed'},
        f'{SHA}/gh-4-1/rollout/bootstrap-verification.json': {'status': 'PASS', 'n': 4},
        f'{SHA}/gh-5-1/rollout/modal-release.json': modal('2026-11-13T05:00:00+00:00'),
    })
    found = receipts.unreleased_modal(SHA)
    assert found['attempt'] == 'gh-2-1' and found['bootstrap'] == {'status': 'PASS', 'n': 2} and found['unreleased']
    assert receipts.unreleased_modal('c' * 40) == {}
    monkeypatch.setattr(runtime_context, 'load_environment', lambda: None)
    monkeypatch.setattr(release.subprocess, 'check_output', lambda *a, **k: json.dumps([{'Tag': SHA}]))
    monkeypatch.setattr(receipts, 'current', lambda sha: None)
    prior = release.rollout_prior(Namespace(prior_modal_release=None, prior_bootstrap=None, python=sys.executable))
    assert prior['modal_tag'] == SHA and prior['attempt'] == 'gh-2-1'
    assert prior['modal_release']['completed_at'] == '2026-11-13T02:00:00+00:00'


OLD, NEW = 'c' * 40, 'd' * 40


def live_rollback(sha=OLD):
    return {'service_revision': 'ml-controller-old', 'service_source': {'STOCKVISION_SOURCE_SHA': sha},
            'jobs': {name: {'source': {'STOCKVISION_SOURCE_SHA': sha}} for name in rollout.JOBS}}


def live_gc(controller=OLD, serving=OLD, jobs=None, broken=(), latest_ready='ml-controller-old'):
    """Fake gcloud describes of the live controller, its serving revision and every Job."""
    jobs = jobs or {}
    described = []

    def env(sha):
        return [{'name': 'STOCKVISION_SOURCE_SHA', 'value': sha}]

    def gc(*argv):
        kind, name = argv[1], argv[3]
        described.append(name)
        if name in broken:
            raise subprocess.CalledProcessError(1, ['gcloud', kind, 'describe', name])
        if kind == 'services':
            return json.dumps({'spec': {'template': {'spec': {'containers': [{'image': 'img', 'env': env(controller)}]}}},
                               'status': {'latestReadyRevisionName': latest_ready,
                                          'traffic': [{'revisionName': 'ml-controller-old', 'percent': 100},
                                                      {'revisionName': 'ml-controller-new', 'tag': 'perf-x'}]}})
        if kind == 'revisions':
            return json.dumps({'spec': {'containers': [{'image': 'img', 'env': env(serving)}]}})
        if name not in rollout.JOBS and name not in jobs:   # e.g. a *-min-* scaler job
            raise AssertionError('not an application job: ' + name)
        return json.dumps(_job_resource('img', jobs.get(name, OLD), 'cd@example.com'))
    gc.described = described
    return gc


def failed_receipt():
    return {'status': 'failed', 'source_sha': NEW, 'error_type': 'RuntimeError', 'error': 'concurrent_job_change:x'}


def test_post_rollback_read_records_jobs_left_on_the_release_sha(tmp_path, monkeypatch):
    # 2026-11-13: every job rollback failed, the controller was reverted, nothing alerted.
    monkeypatch.setattr(rollout, 'OUT', tmp_path)
    monkeypatch.setattr(rollout, 'PUBLISH', None)
    gc = live_gc(jobs={name: NEW for name in rollout.JOBS})
    post = rollout.live_source_state(gc, live_rollback())
    assert post['status'] == 'mismatch' and post['controller_sha'] == OLD and post['serving'] == {'ml-controller-old': OLD}
    assert [row['component'] for row in post['mismatches']] == sorted('jobs/' + name for name in rollout.JOBS)
    assert all(row == {'component': row['component'], 'expected': OLD, 'actual': NEW} for row in post['mismatches'])
    assert sorted(set(gc.described) - {'ml-controller', 'ml-controller-old'}) == sorted(rollout.JOBS)  # no scaler jobs
    receipt = failed_receipt()
    errors = [{'component': 'jobs/pipeline-v2', 'error_type': 'RuntimeError', 'reason': 'x'}]
    error = rollout.close_failed_rollout(receipt, errors=errors, reverted=['service-template'], post=post, grant_staged=False)
    assert str(error) == 'controller_modal_release_failed_see_receipt:post_rollback_controller_job_sha_mismatch'
    saved = json.loads((tmp_path / 'controller-release.json').read_text())
    assert saved['rollback_status'] == 'requires_reconciliation' and saved['post_rollback_state'] == post
    assert saved['error'] == 'concurrent_job_change:x' and saved['error_type'] == 'RuntimeError'   # the original error stays
    assert receipts.unreconciled(saved)


def test_post_rollback_read_of_a_fully_reverted_release_is_aligned(tmp_path, monkeypatch):
    monkeypatch.setattr(rollout, 'OUT', tmp_path)
    monkeypatch.setattr(rollout, 'PUBLISH', None)
    post = rollout.live_source_state(live_gc(), live_rollback())
    assert post['status'] == 'aligned' and post['mismatches'] == [] and post['read_errors'] == []
    receipt = failed_receipt()
    error = rollout.close_failed_rollout(receipt, errors=[], reverted=['service-template'], post=post, grant_staged=False)
    assert str(error) == 'controller_modal_release_failed_see_receipt'
    assert receipt['rollback_status'] == 'verified' and not receipts.unreconciled(receipt)
    # The controller template, or the revision that serves, on the release sha is a mismatch too.
    for gc in (live_gc(controller=NEW), live_gc(serving=NEW)):
        assert rollout.live_source_state(gc, live_rollback())['status'] == 'mismatch'


def test_post_rollback_read_failure_is_recorded_and_never_aligned(tmp_path, monkeypatch):
    monkeypatch.setattr(rollout, 'OUT', tmp_path)
    monkeypatch.setattr(rollout, 'PUBLISH', None)
    for broken in (('pipeline-v2',), ('ml-controller',), ('ml-controller-old',)):
        post = rollout.live_source_state(live_gc(broken=broken), live_rollback())
        assert post['status'] == 'unknown' and post['mismatches'] == []
        assert [row['error_type'] for row in post['read_errors']] == ['CalledProcessError']
        receipt = failed_receipt()
        error = rollout.close_failed_rollout(receipt, errors=[], reverted=[], post=post, grant_staged=False)
        assert str(error) == 'controller_modal_release_failed_see_receipt:post_rollback_state_unknown'
        assert receipt['rollback_status'] == 'requires_reconciliation'
    # A mismatch beside an unreadable job reports both.
    post = rollout.live_source_state(live_gc(jobs={'screener-v2': NEW}, broken=('verify-v2',)), live_rollback())
    assert post['status'] == 'mismatch'
    assert str(rollout.close_failed_rollout(failed_receipt(), errors=[], reverted=[], post=post, grant_staged=False)) == (
        'controller_modal_release_failed_see_receipt:post_rollback_controller_job_sha_mismatch:post_rollback_state_unknown')
    # The read itself crashing (rollout catches it into this shape), or the receipt save failing,
    # still ends in the release error, never in aligned.
    crashed = {'status': 'unknown', 'mismatches': [], 'read_errors': [{'component': 'post-rollback-state'}]}

    def broken_save(*args, **kwargs):
        raise OSError('disk')
    monkeypatch.setattr(rollout, 'save', broken_save)
    receipt = failed_receipt()
    error = rollout.close_failed_rollout(receipt, errors=[], reverted=[], post=crashed, grant_staged=False)
    assert str(error).endswith(':post_rollback_state_unknown') and receipt['rollback_status'] == 'requires_reconciliation'
    source = (ROOT / 'tools/release/release_rollout.py').read_text(encoding='utf-8')
    assert source.count('raise close_failed_rollout(') == 1 and 'post = live_source_state(' in source
    # The rollback detail is durable before the live read starts.
    assert source.index("receipt.update(rollback_status='requires_reconciliation', reverted=reverted") < source.index('post = live_source_state(')


def test_post_rollback_read_flags_a_latest_ready_revision_that_does_not_serve(tmp_path, monkeypatch):
    # 2026-11-29: every SHA was restored, but the untagged -rb revision was Retired and latestReady
    # stayed on the failed release revision; the rollback read 'verified' and the next admission refused.
    monkeypatch.setattr(rollout, 'OUT', tmp_path)
    monkeypatch.setattr(rollout, 'PUBLISH', None)
    post = rollout.live_source_state(live_gc(latest_ready='ml-controller-new'), live_rollback())
    assert post['status'] == 'mismatch' and post['latest_ready'] == 'ml-controller-new'
    assert post['mismatches'] == [{'component': 'services/ml-controller/latest_ready',
                                   'expected': 'ml-controller-old', 'actual': 'ml-controller-new'}]
    receipt = failed_receipt()
    error = rollout.close_failed_rollout(receipt, errors=[], reverted=['service-template'], post=post, grant_staged=False)
    assert str(error) == 'controller_modal_release_failed_see_receipt:post_rollback_controller_job_sha_mismatch'
    assert receipt['rollback_status'] == 'requires_reconciliation' and receipts.unreconciled(receipt)
    # Reconcile refuses it even when every SHA is on a verified release.
    monkeypatch.setattr(receipts, 'current', lambda sha: {'status': 'verified'})
    with pytest.raises(RuntimeError, match='reconcile_live_state_not_coherent:services/ml-controller/latest_ready'):
        release.reconcile_attempt(reconcile_out(tmp_path), NEW, publish=False, gc=live_gc(latest_ready='ml-controller-new'))
    assert release.reconcile_attempt(reconcile_out(tmp_path / 'b'), NEW, publish=False, gc=live_gc())['basis'] == (
        'rollback_restored_every_component')


def rb_service(routed, latest_ready):
    return {'status': {'latestReadyRevisionName': latest_ready, 'url': 'https://ml-controller.example',
                       'traffic': [{'revisionName': routed, 'percent': 100},
                                   {'revisionName': 'ml-controller-perf-x', 'tag': 'perf-x'}]}}


def test_rollback_serves_the_restored_template_revision():
    calls, state = [], {'now': rb_service('ml-controller-old', 'ml-controller-perf-x')}

    def gc(*argv):
        calls.append(argv)
        state['now'] = state['after']
    state['after'] = rb_service('ml-controller-perf-x-rb', 'ml-controller-perf-x-rb')
    restored = rollout.serve_restored_revision(gc, lambda: state['now'], 'ml-controller-perf-x-rb')
    assert restored['status']['latestReadyRevisionName'] == 'ml-controller-perf-x-rb'
    assert calls == [('run', 'services', 'update-traffic', 'ml-controller', '--region=asia-east1',
                      '--to-revisions=ml-controller-perf-x-rb=100', '--quiet')]
    # Traffic moved but Cloud Run still reports another latest ready revision, or traffic did not move.
    for after, reason in ((rb_service('ml-controller-perf-x-rb', 'ml-controller-perf-x'), 'service_rollback_latest_ready_not_routed'),
                          (rb_service('ml-controller-old', 'ml-controller-perf-x'), 'production_traffic_not_on_exact_release_revision')):
        state['after'] = after
        with pytest.raises((RuntimeError, ValueError), match=reason):
            rollout.serve_restored_revision(gc, lambda: state['now'], 'ml-controller-perf-x-rb')
    # The rollback routes the -rb revision it creates and checks the end state against it.
    source = (ROOT / 'tools/release/release_rollout.py').read_text(encoding='utf-8')
    branch = source.split("'--revision-suffix=' + suffix + '-rb', '--no-traffic', '--quiet')", 1)[1].split('# Remove only', 1)[0]
    assert "serving_revision = 'ml-controller-' + suffix + '-rb'" in branch
    assert 'serve_restored_revision(gc, service, serving_revision)' in branch
    assert 'verify_traffic(restored, serving_revision)' in source.split('# Remove only', 1)[1]


def routed_template_fixture():
    template = {'metadata': {'name': 'ml-controller-perf-x-rb', 'annotations': {
                    'autoscaling.knative.dev/maxScale': '4', 'run.googleapis.com/client-version': '550.0.0'}},
                'spec': {'containerConcurrency': 8, 'serviceAccountName': 'sa@example.com', 'timeoutSeconds': 900,
                         'containers': [{'image': 'img@sha256:' + 'a' * 64,
                                         'env': [{'name': 'STOCKVISION_SOURCE_SHA', 'value': OLD}]}]}}
    revision = {'metadata': {'name': 'ml-controller-old', 'annotations': {
                    'autoscaling.knative.dev/maxScale': '4', 'run.googleapis.com/client-version': '549.0.0',
                    'run.googleapis.com/operation-id': 'op', 'serving.knative.dev/creator': 'cd@example.com'}},
                'spec': {**json.loads(json.dumps(template['spec'])),
                         'containers': [{**template['spec']['containers'][0], 'name': 'ml-controller-1'}]}}
    service = {'spec': {'template': template}}
    live = {'traffic': [{'revisionName': 'ml-controller-old', 'percent': 100}],
            'latest_ready_revision': 'ml-controller-perf-x'}
    return live, service, revision


def test_admission_accepts_a_routed_revision_that_runs_the_template_whatever_latest_ready_says():
    live, service, revision = routed_template_fixture()
    described = []

    def describe(name):
        described.append(name)
        return revision
    # The 11-29 state: -rb template restored, latestReady on the failed release revision, old revision serves.
    assert admission.routed_template_revision(live, service, describe) == 'ml-controller-old'
    assert described == ['ml-controller-old']
    # The usual state needs no revision read.
    assert admission.routed_template_revision({**live, 'latest_ready_revision': 'ml-controller-old'}, service,
                                              lambda name: pytest.fail('read')) == 'ml-controller-old'
    drifts = []
    for path in (('spec', 'containers', 0, 'image'), ('spec', 'timeoutSeconds'), ('metadata', 'annotations', 'autoscaling.knative.dev/maxScale')):
        changed = json.loads(json.dumps(revision))
        target = changed
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = 'other'
        drifts.append(changed)
    env = json.loads(json.dumps(revision))
    env['spec']['containers'][0]['env'][0]['value'] = NEW
    for changed in (*drifts, env):
        with pytest.raises(RuntimeError, match='live_revision_not_single_verified_template'):
            admission.routed_template_revision(live, service, lambda name: changed)
    for traffic in ([{'revisionName': 'ml-controller-old', 'percent': 50}, {'revisionName': 'ml-controller-perf-x', 'percent': 50}],
                    [{'revisionName': 'ml-controller-old', 'percent': 99}]):
        with pytest.raises(RuntimeError, match='live_revision_not_single_verified_template'):
            admission.routed_template_revision({**live, 'traffic': traffic}, service, describe)
    source = (ROOT / 'tools/release/release_admission.py').read_text(encoding='utf-8')
    baseline = source.split('def runtime_baseline(', 1)[1].split('\ndef ', 1)[0]
    assert 'routed = routed_template_revision(live, service,' in baseline and "'revision': routed," in baseline
    assert "live['latest_ready_revision']" not in baseline


def test_unreconciled_attempt_of_another_commit_refuses_the_rollout(monkeypatch):
    other = 'b' * 40
    failed = {'status': 'failed', 'rollback_status': 'requires_reconciliation', 'failed_at': '2026-11-13T05:00:00+00:00'}
    store = use_store(monkeypatch, {
        # the attempt rollout_prior reads the live Modal receipts from (PR #175)
        f'{other}/gh-9-1/rollout/controller-release.json': failed,
        f'{other}/gh-9-1/rollout/modal-release.json': {'status': 'verified', 'completed_at': '2026-11-13T04:50:00+00:00',
                                                       'provenance': {'source_sha': other}},
        f'{other}/gh-9-1/rollout/bootstrap-verification.json': {'status': 'PASS'},
        f'{other}/gh-8-1/rollout/progress/003-controller-release.json': {**failed, 'failed_at': '2026-11-12T05:00:00+00:00'},
        f'{SHA}/gh-1-1/rollout/controller-release.json': {'status': 'failed', 'rollback_status': 'verified'},
    })
    assert receipts.unreleased_modal(other)['attempt'] == 'gh-9-1'
    assert receipts.unreconciled_anywhere() == [f'{other}/gh-8-1', f'{other}/gh-9-1']
    # A verified release of the live sha after an attempt proved everything coherent since.
    assert receipts.unreconciled_anywhere(superseded_after='2026-11-12T23:00:00+00:00') == [f'{other}/gh-9-1']
    args = Namespace(publish=True, out=Path('unused'), source=ROOT, python=sys.executable, resume_staged=False,
                     from_receipts=False)
    monkeypatch.setattr(release, 'attempt_id', lambda out: 'gh-10-1')
    monkeypatch.setattr(release, 'release_sha', lambda a: SHA)
    monkeypatch.setattr(release, 'release_base', lambda a: other)
    store.files[f'{receipts.BUCKET}/{other}/current.json'] = json.dumps(
        {'status': 'verified', 'verified_at': '2026-11-14T00:00:00+00:00', 'seeded': True}).encode()
    with pytest.raises(RuntimeError, match=f'unreconciled:{other}/gh-8-1,{other}/gh-9-1 '):   # a seed supersedes nothing
        release.cmd_rollout(args)()
    store.files[f'{receipts.BUCKET}/{other}/current.json'] = json.dumps(
        {'status': 'verified', 'verified_at': '2026-11-12T23:00:00+00:00'}).encode()
    with pytest.raises(RuntimeError, match=f'unreconciled:{other}/gh-9-1 -- .*mode=reconcile sha=<sha> attempt=<attempt>'):
        release.cmd_rollout(args)()
    # A reconciliation receipt that is not 'reconciled' does not count.
    store.files[f'{receipts.BUCKET}/{other}/gh-9-1/{receipts.RECONCILIATION}'] = json.dumps({'status': 'failed'}).encode()
    assert receipts.unreconciled_anywhere(superseded_after='2026-11-12T23:00:00+00:00') == [f'{other}/gh-9-1']
    store.files[f'{receipts.BUCKET}/{other}/gh-9-1/{receipts.RECONCILIATION}'] = json.dumps({'status': 'reconciled'}).encode()
    assert receipts.unreconciled_anywhere(superseded_after='2026-11-12T23:00:00+00:00') == []
    assert receipts.unreleased_modal(other)['attempt'] == 'gh-9-1'          # reconciling keeps PRIOR readable
    # A store that cannot be listed refuses too (fail closed), never "nothing unreconciled".
    monkeypatch.setattr(receipts, 'listing', lambda url: (_ for _ in ()).throw(RuntimeError('receipt_list_failed:' + url)))
    with pytest.raises(RuntimeError, match='receipt_list_failed'):
        release.cmd_rollout(args)()


def reconcile_out(tmp_path, state=None):
    out = tmp_path / 'out'
    for name, value in (('rollout/controller-release.json', state or {**failed_receipt(), 'rollback_status': 'requires_reconciliation'}),
                        ('rollout/rollback.json', live_rollback()), ('attempt.json', {'attempt': 'gh-9-1'})):
        (out / name).parent.mkdir(parents=True, exist_ok=True)
        (out / name).write_text(json.dumps(value))
    return out


def test_post_rollback_read_follows_the_attempts_jobs_when_the_inventory_changed():
    # Reconcile runs on today's checkout: a job the attempt did not touch is a mismatch (never a
    # read error that blocks every basis), and a job only the attempt held is still read.
    grown = live_rollback()
    del grown['jobs']['pipeline-v2']
    post = rollout.live_source_state(live_gc(), grown)
    assert post['read_errors'] == [] and post['mismatches'] == [
        {'component': 'jobs/pipeline-v2', 'expected': 'not_in_rollback', 'actual': OLD}]
    shrunk = live_rollback()
    shrunk['jobs']['retired-job'] = {'source': {'STOCKVISION_SOURCE_SHA': OLD}}
    post = rollout.live_source_state(live_gc(jobs={'retired-job': NEW}), shrunk)
    assert post['mismatches'] == [{'component': 'jobs/retired-job', 'expected': OLD, 'actual': NEW}]


def test_reconcile_records_an_attempt_only_once_live_agrees_again(tmp_path, monkeypatch):
    store = use_store(monkeypatch, {f'{NEW}/gh-9-1/rollout/controller-release.json':
                                    {**failed_receipt(), 'rollback_status': 'requires_reconciliation'}})

    def publish_stage(sha, attempt, out, stage):
        for path in receipts.published_files(out / stage):
            store.files[receipts.prefix(sha, attempt) + '/' + path.relative_to(out).as_posix()] = path.read_bytes()
    monkeypatch.setattr(receipts, 'publish_stage', publish_stage)
    out = reconcile_out(tmp_path)
    with pytest.raises(RuntimeError, match='reconcile_live_state_not_coherent:jobs/'):
        release.reconcile_attempt(out, NEW, publish=True, gc=live_gc(jobs={'pipeline-v2': NEW}))
    with pytest.raises(RuntimeError, match='reconcile_live_state_unreadable:jobs/verify-v2'):
        release.reconcile_attempt(out, NEW, publish=True, gc=live_gc(broken=('verify-v2',)))
    assert receipts.unreconciled_anywhere() == [f'{NEW}/gh-9-1']
    result = release.reconcile_attempt(out, NEW, publish=True, gc=live_gc())
    assert result == {'status': 'reconciled', 'sha': NEW, 'attempt': 'gh-9-1', 'basis': 'rollback_restored_every_component'}
    assert receipts.unreconciled_anywhere() == []
    # Everything on one later verified release reconciles too; one on an unverified sha does not.
    out = reconcile_out(tmp_path / 'b')
    every = {name: 'e' * 40 for name in rollout.JOBS}
    with pytest.raises(RuntimeError, match='reconcile_live_state_not_coherent'):
        release.reconcile_attempt(out, NEW, publish=False, gc=live_gc('e' * 40, 'e' * 40, every))
    store.files[f'{receipts.BUCKET}/{"e" * 40}/current.json'] = json.dumps({'status': 'verified', 'seeded': True}).encode()
    with pytest.raises(RuntimeError, match='reconcile_live_state_not_coherent'):     # seeded: Modal only
        release.reconcile_attempt(out, NEW, publish=False, gc=live_gc('e' * 40, 'e' * 40, every))
    store.files[f'{receipts.BUCKET}/{"e" * 40}/current.json'] = json.dumps({'status': 'verified'}).encode()
    assert release.reconcile_attempt(out, NEW, publish=False, gc=live_gc('e' * 40, 'e' * 40, every))['basis'] == (
        'all_on_verified_release:' + 'e' * 40)
    verified = reconcile_out(tmp_path / 'c', {'status': 'verified'})
    assert release.reconcile_attempt(verified, NEW, publish=False, gc=live_gc())['status'] == 'nothing_to_reconcile'
    with pytest.raises(SystemExit):
        release.main(['verify', '--reconcile', '--out', str(tmp_path / 'x')])


def test_failed_cd_job_annotates_an_unreconciled_rollout(tmp_path, monkeypatch):
    out = tmp_path / 'release'
    assert release.rollout_alert(out) == []                              # no rollout in this run
    post = rollout.live_source_state(live_gc(jobs={'screener-v2': NEW}, broken=('verify-v2',)), live_rollback())
    state = {**failed_receipt(), 'error': 'private detail', 'rollback_status': 'requires_reconciliation',
             'rollback_errors': [{'component': 'jobs/screener-v2', 'error_type': 'RuntimeError', 'reason': 'private'}],
             'post_rollback_state': post}
    out = reconcile_out(tmp_path, state)
    summary = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    lines = release.rollout_alert(out)
    assert all(line.startswith('::error::') for line in lines) and 'private' not in '\n'.join(lines)
    assert f'mode=reconcile sha={NEW} attempt=gh-9-1' in lines[0]
    assert any(f'live jobs/screener-v2 on {NEW}, rollback restores {OLD}' in line for line in lines)
    assert any('jobs/verify-v2 unread after rollback' in line for line in lines)
    assert release.cmd_alert(Namespace(out=out)) == 1 and 'needs reconciliation' in summary.read_text()
    clean = reconcile_out(tmp_path / 'clean', {**failed_receipt(), 'rollback_status': 'verified',
                                               'post_rollback_state': {'status': 'aligned'}})
    assert release.rollout_alert(clean) == [] and release.cmd_alert(Namespace(out=clean)) == 0
    killed = reconcile_out(tmp_path / 'killed', {'status': 'staging', 'source_sha': NEW})
    assert 'status=staging' in release.rollout_alert(killed)[0]


def test_deploy_controller_alerts_on_failure_and_reconciles_by_dispatch():
    text = workflow('deploy-controller.yml')
    controller = job_block(text, 'controller')
    step = controller.split('- name: Alert on an unreconciled rollout', 1)[1]
    assert controller.index('- name: Rollout') < controller.index('- name: Alert on an unreconciled rollout')
    assert "if: (failure() || cancelled()) && steps.tip.outputs.current == 'true' && env.MODE == 'deploy'" in step
    assert 'release.py alert --out "$RUNNER_TEMP/release"' in step and 'env:' not in step and 'secrets' not in step
    plan = text.split('\n  plan:\n', 1)[1].split('\n  controller:\n')[0]
    assert "inputs.mode == 'reconcile'" in plan.splitlines()[0]          # no build / deploy for reconcile
    block = text.split('\n  reverify:\n', 1)[1]
    assert "(inputs.mode == 'verify' || inputs.mode == 'reconcile')" in block
    assert 'reconcile=(--reconcile)' in block and '"${reconcile[@]}"' in block


# CD-NEW-09: grant size warning, threshold from STOCKVISION_GRANT_SIZE_WARN_BYTES (default 20 MiB).
def test_grant_size_warns_above_the_configured_threshold(monkeypatch, capsys):
    inner = {'payload': 'x' * 1000, 'approval_checksum': 'a'}
    grant = {'payload': 'y' * 1000, 'prior_runtime_approval': {'payload': 'z', 'prior_runtime_approval': inner}}
    monkeypatch.delenv(admission.GRANT_SIZE_WARN_ENV, raising=False)
    quiet = admission.grant_size(grant, 'k')
    assert quiet['warn_bytes'] == 20 * 1024 * 1024 and quiet['over_warn'] is False and quiet['prior_depth'] == 2
    assert quiet['bytes'] == len(json.dumps(grant, separators=(',', ':')).encode())
    assert capsys.readouterr().err == ''
    monkeypatch.setenv(admission.GRANT_SIZE_WARN_ENV, '1500')
    loud = admission.grant_size(grant, 'ml:active8:paper_runtime_approval:v1:r')
    assert loud['over_warn'] is True and loud['warn_bytes'] == 1500
    assert '::warning::grant ml:active8:paper_runtime_approval:v1:r is' in capsys.readouterr().err
    for bad in ('20MiB', '0', '²', str(26 * 1024 * 1024)):
        monkeypatch.setenv(admission.GRANT_SIZE_WARN_ENV, bad)
        with pytest.raises(SystemExit, match=admission.GRANT_SIZE_WARN_ENV):
            admission.grant_size(grant, 'k')


def test_grant_size_is_recorded_by_admission_and_checked_before_staging():
    source = (ROOT / 'tools/release/release_admission.py').read_text(encoding='utf-8')
    assert 'size = grant_size(grant, key)' in source and 'grant_size=size,' in source
    staged = (ROOT / 'tools/release/release_rollout.py').read_text(encoding='utf-8')
    assert "grant_size(grant, admission['new_key'], warn_bytes)" in staged and 'grant_size(policy_grant, key, warn_bytes)' in staged
    # the threshold is read once at the start of rollout, before any wait, inventory or mutation
    body = staged[staged.index('def rollout('):]
    assert body.index('warn_bytes = grant_size_warn_bytes()') < body.index('out.mkdir(')


def test_live_paper_authority_override_is_narrow():
    receipt = 'a' * 64
    assert admission.live_paper_authority({'http_status': 200, 'body': {'status': 'PASS',
                                           'source_receipt_checksum': receipt}}) is None
    fail = {'http_status': 200, 'body': {'status': 'FAIL', 'reason': 'canonical_serving_authority_unverified'}}
    with pytest.raises(RuntimeError, match='live_paper_authority_not_verified'):
        admission.live_paper_authority(fail)
    assert admission.live_paper_authority(fail, 'wei-go-20261120-r33-view') == {
        'authorization': 'wei-go-20261120-r33-view', 'live_status': 'FAIL',
        'live_reason': 'canonical_serving_authority_unverified'}
    for paper, override in (
            (fail, 'yes'),
            ({'http_status': 200, 'body': {'status': 'FAIL', 'reason': 'drift'}}, 'wei-go-20261120-r33-view'),
            ({'http_status': 200, 'body': {'status': 'INSUFFICIENT', 'reason': 'canonical_serving_authority_unverified'}},
             'wei-go-20261120-r33-view'),
            ({'http_status': 500, 'body': {}}, 'wei-go-20261120-r33-view')):
        with pytest.raises(RuntimeError, match='live_paper_authority_not_verified'):
            admission.live_paper_authority(paper, override)
    with pytest.raises(RuntimeError, match='live_paper_source_receipt_missing'):
        admission.live_paper_authority({'http_status': 200, 'body': {'status': 'PASS'}}, 'wei-go-20261120-r33-view')


def test_rollout_paper_checks_go_through_the_retrying_read_and_keep_every_cause():
    """CD-PAPER-TRANSIENT-1130: every Paper read of the rollout (candidate, the boundaries' live view, the
    override branch and the post-traffic live view) uses read_paper_runtime; non-PASS reads are saved."""
    import inspect
    body = inspect.getsource(rollout.rollout)
    assert body.count("+ '/research_validation/production_bundle'") == 1
    assert 'read_paper_runtime(lambda: request(' in body and "save('paper-reads.json', paper_reads)" in body
    assert "read_paper(serving['url'], label, retry_unread=False)" in body and "paper(serving['url'], label)" in body
    assert "paper(candidate, 'candidate', 'candidate-paper.json')" in body
    assert "paper(live_after['status']['url'], 'live', 'live-paper.json')" in body
    assert "unchanged_policies(full_grants=label in ('initial', 'before-traffic', 'final'), label=label)" in body
    # The error names the answer the checks ran on, not the last recorded non-PASS read.
    assert 'json.dumps(paper_final_summary(result, attempts)' in body and 'attempts[-1]' not in body
    # paper-reads.json is written in a finally, so three transport errors in a row still leave their reads.
    import ast
    import textwrap
    tree = ast.parse(textwrap.dedent(body))
    read_paper = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == 'read_paper')
    guarded = [node for node in ast.walk(read_paper) if isinstance(node, ast.Try) and node.finalbody]
    assert len(guarded) == 1
    assert "save('paper-reads.json', paper_reads)" in ast.unparse(ast.Module(body=guarded[0].finalbody, type_ignores=[]))
    assert 'read_paper_runtime(' in ast.unparse(ast.Module(body=guarded[0].body, type_ignores=[]))


def _scripted_client(answers):
    """httpx client whose GETs answer from `answers` in order: an int status (JSON {'n': i}) or an exception."""
    import httpx
    calls = []

    def handler(request):
        calls.append(str(request.url))
        answer = answers[len(calls) - 1]
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer, json={'n': len(calls)}, request=request)
    return httpx.Client(transport=httpx.MockTransport(handler)), calls


def test_release_read_retries_a_transient_cloud_run_answer_then_returns_it():
    """11/29 46258415853: one 503 on the idle check's executions GET stopped the rollout. A 429/5xx or a
    transport error on these read-only GETs is retried (twice, with backoff); the answer that follows is used."""
    import httpx
    import release_guard as guard
    for first in (503, 500, 502, 504, 429, httpx.ConnectError('reset')):
        client, calls = _scripted_client([first, 200])
        slept = []
        assert guard.read_json(client, 'https://run.example/x', {'pageSize': 1}, sleep=slept.append) == {'n': 2}
        assert len(calls) == 2 and slept == [guard.READ_BACKOFF_S[0]]
    client, calls = _scripted_client([503, 503, 200])
    slept = []
    assert guard.read_json(client, 'https://run.example/x', sleep=slept.append) == {'n': 3}
    assert slept == list(guard.READ_BACKOFF_S)


def test_release_read_still_stops_on_a_persistent_or_non_transient_answer():
    import httpx
    import release_guard as guard
    client, calls = _scripted_client([503, 503, 503, 200])
    with pytest.raises(httpx.HTTPStatusError, match='503'):
        guard.read_json(client, 'https://run.example/x', sleep=lambda s: None)
    assert len(calls) == guard.READ_ATTEMPTS == 3
    client, calls = _scripted_client([httpx.ReadTimeout('t')] * 3)
    with pytest.raises(httpx.ReadTimeout):
        guard.read_json(client, 'https://run.example/x', sleep=lambda s: None)
    for status in (400, 401, 403, 404):
        client, calls = _scripted_client([status, 200])
        with pytest.raises(httpx.HTTPStatusError, match=str(status)):
            guard.read_json(client, 'https://run.example/x', sleep=lambda s: (_ for _ in ()).throw(AssertionError('no retry')))
        assert len(calls) == 1


def test_release_idle_executions_and_inventory_reads_go_through_the_retrying_read():
    """Both Cloud Run reads of the rollout's idle/drift checks use read_json, so neither stops on one 503."""
    import inspect
    import release_guard as guard
    import release_idle as idle
    assert 'raise_for_status' not in inspect.getsource(idle.running_executions)
    assert 'read_json(client, BASE' in inspect.getsource(idle.running_executions)
    inventory = inspect.getsource(guard.inventory)
    assert 'raise_for_status' not in inventory and inventory.count('read_json(client, BASE') == 2


# E9-e: bounded retry for transient read-only /health reads within the 22:25 TW start deadline.
def test_health_read_retries_only_transient_answers():
    import httpx
    replies = iter([
        {'http_status': 503, 'body': 'unavailable'},
        httpx.ConnectError('reset'),
        {'http_status': 200, 'body': {'status': 'ok', 's': 1}},
    ])
    pauses, timeouts = [], []

    def fetch(timeout):
        timeouts.append(timeout)
        value = next(replies)
        if isinstance(value, Exception):
            raise value
        return value

    reads = runtime_context.HealthReads(runtime_context.HEALTH_RETRY_LIMIT, sleep=pauses.append)
    assert reads.require_200(fetch, 'worker_health_unavailable') == {'status': 'ok', 's': 1}
    assert pauses == [5.0, 10.0]
    assert runtime_context.HEALTH_READ_TIMEOUT_S == 40.0
    assert timeouts == [runtime_context.HEALTH_READ_TIMEOUT_S] * 3
    assert reads.records == [
        {'label': 'worker_health_unavailable', 'attempt': 1, 'http_status': 503},
        {'label': 'worker_health_unavailable', 'attempt': 2, 'error_type': 'ConnectError'},
    ]
    for first in (429, 500, 502, 504, httpx.ReadTimeout('slow')):
        seq = iter([first if isinstance(first, Exception) else {'http_status': first, 'body': ''},
                    {'http_status': 200, 'body': {'ok': str(first)}}])
        slept = []

        def read_once(timeout, seq=seq):
            assert timeout == runtime_context.HEALTH_READ_TIMEOUT_S
            item = next(seq)
            if isinstance(item, Exception):
                raise item
            return item

        per = runtime_context.HealthReads(runtime_context.HEALTH_RETRY_LIMIT, sleep=slept.append)
        assert per.require_200(read_once, 'controller_health_unavailable:live') == {'ok': str(first)}
        assert slept == [5.0] and len(per.records) == 1


def test_health_read_never_retries_a_200_or_a_non_transient_status():
    calls = []
    other = {'status': 'ok', 'provenance': {'sourceSha': 'b' * 40}}
    no_sleep = lambda s: pytest.fail(f'unexpected sleep({s})')
    reads = runtime_context.HealthReads(runtime_context.HEALTH_RETRY_LIMIT, sleep=no_sleep)
    assert reads.require_200(lambda timeout: calls.append(timeout) or {'http_status': 200, 'body': other},
                             'worker_health_unavailable') == other
    assert calls == [runtime_context.HEALTH_READ_TIMEOUT_S] and reads.records == []
    for status in (401, 403, 404):
        seen = []
        r = runtime_context.HealthReads(runtime_context.HEALTH_RETRY_LIMIT, sleep=no_sleep)
        with pytest.raises(RuntimeError, match=f'^controller_health_unavailable:candidate;reads=1;last={status}$'):
            r.require_200(lambda timeout, s=status, seen=seen: seen.append(timeout) or {'http_status': s, 'body': ''},
                          'controller_health_unavailable:candidate')
        assert len(seen) == 1 and len(r.records) == 1


def test_health_read_stops_after_three_reads_with_a_readable_code():
    import httpx
    pauses, count = [], 0

    def always_503(timeout):
        nonlocal count
        count += 1
        return {'http_status': 503, 'body': 'down'}

    reads = runtime_context.HealthReads(runtime_context.HEALTH_RETRY_LIMIT, sleep=pauses.append)
    with pytest.raises(RuntimeError) as exc_503:
        reads.require_200(always_503, 'worker_health_unavailable')
    assert str(exc_503.value) == 'worker_health_unavailable;reads=3;last=503'
    assert count == 3 and pauses == [5.0, 10.0] and len(reads.records) == 3

    pauses.clear()
    timeout_reads = runtime_context.HealthReads(runtime_context.HEALTH_RETRY_LIMIT, sleep=pauses.append)
    with pytest.raises(RuntimeError) as exc_timeout:
        timeout_reads.require_200(lambda timeout: (_ for _ in ()).throw(httpx.ReadTimeout('timed out')),
                                  'controller_health_unavailable:verify')
    assert type(exc_timeout.value) is RuntimeError
    assert str(exc_timeout.value) == 'controller_health_unavailable:verify;reads=3;last=ReadTimeout'
    assert pauses == [5.0, 10.0] and len(timeout_reads.records) == 3


def test_health_retry_limit_is_shared_across_one_rollout():
    pauses = []
    reads = runtime_context.HealthReads(2, sleep=pauses.append)
    first = iter([{'http_status': 503, 'body': ''}, {'http_status': 503, 'body': ''},
                  {'http_status': 200, 'body': {'ok': 1}}])
    assert reads.require_200(lambda timeout: next(first), 'worker_health_unavailable') == {'ok': 1}
    assert pauses == [5.0, 10.0] and reads.left == 0

    pauses.clear()
    second = iter([{'http_status': 503, 'body': ''}, {'http_status': 200, 'body': {'ok': 2}}])
    with pytest.raises(RuntimeError) as exc_info:
        reads.require_200(lambda timeout: next(second), 'controller_health_unavailable:live')
    assert str(exc_info.value) == 'controller_health_unavailable:live;reads=1;last=503;retry_limit'
    assert pauses == []


def test_every_release_health_read_goes_through_the_bounded_retry():
    import ast
    import inspect
    import textwrap

    def check_health_calls(fn, wrapper_names):
        src = inspect.getsource(fn)
        assert "worker('/api/health')" not in src
        tree = ast.parse(textwrap.dedent(src))
        parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
        wrapped = 0
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = node.func.id if isinstance(node.func, ast.Name) else (
                node.func.attr if isinstance(node.func, ast.Attribute) else None)
            if name in wrapper_names:
                wrapped += 1
            if name not in ('worker', 'request') or not node.args:
                continue
            first_arg = ast.unparse(node.args[0])
            is_health = (name == 'worker' and "'/api/health'" in first_arg) or (
                name == 'request' and "'/health'" in first_arg)
            if not is_health:
                continue
            parent = parents.get(node)
            grand = parents.get(parent)
            assert isinstance(parent, ast.Lambda) and isinstance(grand, ast.Call), (
                f'direct unretried health read in {fn.__name__}: {ast.unparse(node)}')
            grand_name = grand.func.id if isinstance(grand.func, ast.Name) else (
                grand.func.attr if isinstance(grand.func, ast.Attribute) else None)
            assert grand_name in wrapper_names, f'unexpected wrapper {grand_name} in {fn.__name__}'
            assert any(kw.arg == 'timeout' for kw in node.keywords), f'missing timeout= in {ast.unparse(node)}'
        return tree, parents, wrapped

    rollout_tree, rollout_parents, rollout_calls = check_health_calls(rollout.rollout, {'read_health'})
    assert rollout_calls == 5
    _, _, verify_calls = check_health_calls(release.verify_release, {'require_200'})
    assert verify_calls == 2    # controller /health + Worker /api/admin/risk-config (board#736)

    # read_health saves health-reads.json in a finally block so transport errors still leave records.
    read_health_fn = next(n for n in ast.walk(rollout_tree) if isinstance(n, ast.FunctionDef) and n.name == 'read_health')
    guarded = [n for n in ast.walk(read_health_fn) if isinstance(n, ast.Try) and n.finalbody]
    assert len(guarded) == 1
    assert "save('health-reads.json', health_reads.records)" in ast.unparse(
        ast.Module(body=guarded[0].finalbody, type_ignores=[]))

    # HEALTH_ROLLBACK_RETRY_LIMIT appears only inside the rollback except handler.
    def in_except_handler(node):
        cur = rollout_parents.get(node)
        while cur is not None:
            if isinstance(cur, ast.ExceptHandler):
                return True
            cur = rollout_parents.get(cur)
        return False

    rb_refs = [n for n in ast.walk(rollout_tree)
               if (isinstance(n, ast.Name) and n.id == 'HEALTH_ROLLBACK_RETRY_LIMIT')
               or (isinstance(n, ast.alias) and n.name == 'HEALTH_ROLLBACK_RETRY_LIMIT')]
    assert len(rb_refs) >= 2 and all(in_except_handler(n) for n in rb_refs)


def test_health_retry_worst_case_fits_the_22_25_start_deadline():
    per_retry = runtime_context.HEALTH_READ_TIMEOUT_S + max(runtime_context.HEALTH_RETRY_PAUSE_S)
    assert runtime_context.HEALTH_RETRY_LIMIT * per_retry <= 250
    assert runtime_context.HEALTH_ROLLBACK_RETRY_LIMIT * per_retry <= 100
    assert rollout.MUTATION_BUDGET == timedelta(minutes=45)
    assert rollout.START_BUDGET == timedelta(minutes=85)
    assert rollout.blocked_until(tw('2026-12-11T22:25'), rollout.START_BUDGET) is None
    assert rollout.blocked_until(tw('2026-12-11T22:26'), rollout.START_BUDGET) == tw('2026-12-12T00:10')
    observed = tw('2026-12-11T12:00').isoformat()
    rollout.require_submit_window(observed, tw('2026-12-11T21:39'))
    with pytest.raises(RuntimeError, match='admission_day_ends_before_rollout'):
        rollout.require_submit_window(observed, tw('2026-12-11T21:40'))


# E9-d: the Worker goes first or with the release.
def test_rollout_refuses_a_release_ahead_of_the_live_worker(manifest_repo):
    repo, worker_live, _ = manifest_repo
    controller_only = commit(repo, 'ml-controller/services/other.py', 'x = 3\n')
    rollout.require_worker_not_behind(repo, worker_live, controller_only)      # no Worker input in between
    rollout.require_worker_not_behind(repo, controller_only, controller_only)
    worker_change = commit(repo, 'worker/src/lib/routes.ts', 'export const unrelated = 2;\n')
    with pytest.raises(RuntimeError, match='worker_behind_release_deploy_worker_first:.*worker/src/lib/routes.ts'):
        rollout.require_worker_not_behind(repo, worker_live, worker_change)
    later = commit(repo, 'ml-controller/services/other.py', 'x = 4\n')
    rollout.require_worker_not_behind(repo, later, worker_change)              # Worker already ahead
    shared_change = commit(repo, 'infra/gcp-scheduler-jobs.json', '{"jobs": []}\n')
    with pytest.raises(RuntimeError, match='worker_behind_release_deploy_worker_first:.*infra/gcp-scheduler-jobs.json'):
        rollout.require_worker_not_behind(repo, later, shared_change)
    (repo / 'worker/src/lib/routes.ts').unlink()
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'delete worker/src/lib/routes.ts')
    deleted_worker = git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(RuntimeError, match='worker_behind_release_deploy_worker_first:.*worker/src/lib/routes.ts'):
        rollout.require_worker_not_behind(repo, shared_change, deleted_worker)
    git(repo, 'checkout', '-q', '-b', 'side', worker_live)
    side = commit(repo, 'ml-controller/services/m1.py', 'x = 9\n')
    with pytest.raises(RuntimeError, match='worker_live_source_not_on_release_history:' + side[:12]):
        rollout.require_worker_not_behind(repo, side, worker_change)
    with pytest.raises(RuntimeError, match='worker_live_source_not_in_clone:' + '0' * 12):
        rollout.require_worker_not_behind(repo, '0' * 40, worker_change)
    for unknown in (None, '', 'not-a-sha'):
        with pytest.raises(RuntimeError, match='worker_live_source_unknown'):
            rollout.require_worker_not_behind(repo, unknown, worker_change)


def test_worker_order_is_checked_before_any_mutation():
    import inspect
    src = inspect.getsource(rollout.rollout)
    worker_read = src.index("worker('/api/health'")
    order_check = src.index('require_worker_not_behind(')
    first_boundary = src.index("boundary('initial'")
    gate = src.index('mutation_gate(')
    assert worker_read < order_check < first_boundary < gate
    call_line = src[order_check:].splitlines()[0]
    assert "packet['source_sha']" in call_line


# --- Card #222 PR-1: dependency_release_check matrix & prepare() integration ---

def _dep_manifest(live_req: bytes, live_con: bytes, commit_req: bytes, commit_con: bytes, **overrides) -> bytes:
    payload = {
        'schema_version': build.DEPENDENCY_MANIFEST_SCHEMA,
        'authorization': 'wei-go-20261213-controller-deps-222',
        'base': {
            'requirements_sha256': admission.sha(live_req),
            'constraints_sha256': admission.sha(live_con),
        },
        'target': {
            'requirements_sha256': admission.sha(commit_req),
            'constraints_sha256': admission.sha(commit_con),
        },
        'changes': build.compute_constraints_changes(live_con, commit_con),
        'advisories': ['GHSA-82w8-qh3p-5jfq'],
    }
    payload.update(overrides)
    return json.dumps(payload, indent=2).encode('utf-8')


def test_committed_dependency_release_manifest_is_valid_and_inert_without_changes():
    manifest_path = ROOT / build.DEPENDENCY_MANIFEST_PATH
    raw = manifest_path.read_bytes()
    data = json.loads(raw.decode('utf-8'))
    assert data.get('schema_version') == build.DEPENDENCY_MANIFEST_SCHEMA
    assert isinstance(data.get('base'), dict) and set(data['base']) == {'requirements_sha256', 'constraints_sha256'}
    assert isinstance(data.get('target'), dict) and set(data['target']) == {'requirements_sha256', 'constraints_sha256'}
    assert isinstance(data.get('changes'), dict)
    assert isinstance(data.get('advisories'), list)

    commit_req = (ROOT / 'ml-controller/requirements.txt').read_bytes()
    commit_con = (ROOT / 'ml-controller/constraints.txt').read_bytes()
    digest = 'sha256:' + '9' * 64
    auth = data.get('authorization')
    auth_match = build.DEPENDENCY_AUTH_RE.fullmatch(auth) if isinstance(auth, str) else None
    today = (
        f'{auth_match.group(1)[:4]}-{auth_match.group(1)[4:6]}-{auth_match.group(1)[6:8]}'
        if auth_match
        else '2026-12-14'
    )
    # Rule 2: regardless of authorization state, unchanged live==commit stays inert (returns None).
    assert build.dependency_release_check(commit_req, commit_con, commit_req, commit_con, raw, digest, today) is None

    if auth is not None:
        assert isinstance(auth, str) and build.DEPENDENCY_AUTH_RE.fullmatch(auth)
        assert data['target'] == {
            'requirements_sha256': build.sha(commit_req),
            'constraints_sha256': build.sha(commit_con),
        }
        req_pins = build.parse_pinned_packages(commit_req, strict=False)
        con_pins = build.parse_pinned_packages(commit_con, strict=True)
        for pkg, ver in req_pins.items():
            assert con_pins.get(pkg) == ver
        # An authorized manifest bound to a specific base rejects any different live base.
        with pytest.raises(RuntimeError, match='dependency_release_base_is_not_live'):
            build.dependency_release_check(b'fastapi==0.0.1\n', b'fastapi==0.0.1\n', commit_req, commit_con, raw, digest, today)


def test_dependency_release_check_matrix():
    live_req = b'fastapi==0.121.0\nuvicorn[standard]==0.32.1\nMako==1.3.11  # note\nscipy>=1.10.0\n'
    live_con = b'# live\nfastapi==0.121.0\nMako==1.3.11\nscipy==1.15.0\nuvicorn==0.32.1\n'
    commit_req = b'fastapi==0.137.2\nuvicorn[standard]==0.32.1\nMako==1.4.2  # note\nscipy>=1.10.0\n'
    commit_con = b'# head\nfastapi==0.137.2\nMako==1.4.2\nscipy==1.15.0\ntyping_inspection==0.4.5\nuvicorn==0.32.1\n'
    digest = 'sha256:' + '9' * 64
    today = '2026-12-13'
    valid_manifest = _dep_manifest(live_req, live_con, commit_req, commit_con)

    # Case 1: unchanged, no manifest -> None
    assert build.dependency_release_check(live_req, live_con, live_req, live_con, None, digest, today) is None

    # Case 2: unchanged, with manifest (even inert or stale) -> None
    assert build.dependency_release_check(live_req, live_con, live_req, live_con, valid_manifest, digest, today) is None

    # Valid authorized manifest passes and returns receipt summary (with PEP 503 normalized keys)
    res = build.dependency_release_check(live_req, live_con, commit_req, commit_con, valid_manifest, digest, today)
    assert res == {
        'authorization': 'wei-go-20261213-controller-deps-222',
        'manifest_sha256': admission.sha(valid_manifest),
        'changes': {
            'fastapi': ['0.121.0', '0.137.2'],
            'mako': ['1.3.11', '1.4.2'],
            'typing-inspection': [None, '0.4.5'],
        },
    }

    # Case 3: changed, no manifest -> legacy error code
    with pytest.raises(RuntimeError, match='dependency_release_not_authorized_by_source_release'):
        build.dependency_release_check(live_req, live_con, commit_req, commit_con, None, digest, today)

    # Case 4: authorization is null -> legacy error code
    null_auth = _dep_manifest(live_req, live_con, commit_req, commit_con, authorization=None)
    with pytest.raises(RuntimeError, match='dependency_release_not_authorized_by_source_release'):
        build.dependency_release_check(live_req, live_con, commit_req, commit_con, null_auth, digest, today)

    # Case 5: authorization format invalid (and invalid JSON / schema_version)
    for bad_manifest in (
        _dep_manifest(live_req, live_con, commit_req, commit_con, authorization='Wei go'),
        _dep_manifest(live_req, live_con, commit_req, commit_con, authorization='wei-go-20261213-UPPER'),
        _dep_manifest(live_req, live_con, commit_req, commit_con, authorization='wei-go-20269999-bad-date'),
        _dep_manifest(live_req, live_con, commit_req, commit_con, schema_version='wrong-v0'),
        b'{not json',
    ):
        with pytest.raises(RuntimeError, match='dependency_release_authorization_invalid'):
            build.dependency_release_check(live_req, live_con, commit_req, commit_con, bad_manifest, digest, today)

    # Case 6: authorization date in the future (> today_tw)
    future_auth = _dep_manifest(live_req, live_con, commit_req, commit_con, authorization='wei-go-20261214-future-deps')
    with pytest.raises(RuntimeError, match='dependency_release_authorization_invalid'):
        build.dependency_release_check(live_req, live_con, commit_req, commit_con, future_auth, digest, today)

    # Case 7: base sha256 does not match live (prevents replay of old manifest)
    bad_base_req = _dep_manifest(b'other==1.0\n', live_con, commit_req, commit_con)
    bad_base_con = _dep_manifest(live_req, b'other==1.0\n', commit_req, commit_con)
    for bad_base in (bad_base_req, bad_base_con):
        with pytest.raises(RuntimeError, match='dependency_release_base_is_not_live'):
            build.dependency_release_check(live_req, live_con, commit_req, commit_con, bad_base, digest, today)

    # Case 8: target sha256 does not match commit (including target mistakenly set to live)
    bad_target_req = _dep_manifest(live_req, live_con, b'other==2.0\n', commit_con)
    bad_target_con = _dep_manifest(live_req, live_con, commit_req, b'other==2.0\n')
    bad_target_live = _dep_manifest(live_req, live_con, live_req, live_con,
                                    changes=build.compute_constraints_changes(live_con, commit_con))
    for bad_target in (bad_target_req, bad_target_con, bad_target_live):
        with pytest.raises(RuntimeError, match='dependency_release_target_mismatch'):
            build.dependency_release_check(live_req, live_con, commit_req, commit_con, bad_target, digest, today)

    # Case 9: changes mismatch (a: extra entry, b: missing entry, c: wrong version)
    good_changes = build.compute_constraints_changes(live_con, commit_con)
    extra_changes = {**good_changes, 'extra-pkg': ['1.0', '2.0']}
    missing_changes = {k: v for k, v in good_changes.items() if k != 'mako'}
    wrong_ver_changes = {**good_changes, 'fastapi': ['0.121.0', '0.137.1']}
    for bad_changes in (extra_changes, missing_changes, wrong_ver_changes):
        m = _dep_manifest(live_req, live_con, commit_req, commit_con, changes=bad_changes)
        with pytest.raises(RuntimeError, match='dependency_release_changes_mismatch'):
            build.dependency_release_check(live_req, live_con, commit_req, commit_con, m, digest, today)

    # Case 10: requirements == pin disagrees with commit constraints
    mismatched_req = b'fastapi==0.137.0\nuvicorn[standard]==0.32.1\nMako==1.4.2\nscipy>=1.10.0\n'
    m_disagree = _dep_manifest(live_req, live_con, mismatched_req, commit_con)
    with pytest.raises(RuntimeError, match='dependency_release_requirements_constraints_disagree'):
        build.dependency_release_check(live_req, live_con, mismatched_req, commit_con, m_disagree, digest, today)

    # live_con is None (E-3 first full build): follows legacy image-digest check, unaffected by manifest
    con_with_digest = f'# from {digest}\nfastapi==0.121.0\n'.encode('utf-8')
    con_without_digest = b'# no digest\nfastapi==0.121.0\n'
    assert build.dependency_release_check(live_req, None, live_req, con_with_digest, None, digest, today) is None
    with pytest.raises(RuntimeError, match='dependency_constraints_not_read_from_live_image'):
        build.dependency_release_check(live_req, None, live_req, con_without_digest, valid_manifest, digest, today)
    with pytest.raises(RuntimeError, match='dependency_release_not_authorized_by_source_release'):
        build.dependency_release_check(live_req, None, commit_req, con_with_digest, valid_manifest, digest, today)


def test_prepare_dependency_release_integration(tmp_path, monkeypatch):
    remote = tmp_path / 'origin.git'
    git(tmp_path, 'init', '-q', '--bare', str(remote))
    repo = tmp_path / 'repo'
    repo.mkdir()
    git(repo, 'init', '-q', '-b', 'main')
    git(repo, 'config', 'user.email', 't@t')
    git(repo, 'config', 'user.name', 't')
    git(repo, 'config', 'core.autocrlf', 'false')
    git(repo, 'remote', 'add', 'origin', str(remote))

    live_req = 'fastapi==0.121.0\nMako==1.3.11\n'
    live_con = 'fastapi==0.121.0\nMako==1.3.11\n'
    native_manifest = {'execution_owner_version': 'native-paper-v1:' + 'f' * 64,
                       'runtime_admission': admission.GRANT_PREFIX + 'r-g-20261024'}
    nav_manifest = {'approved_sources': {'allocator_source_identity': {}, 'l3_inference_source_identity': {}}}
    tsconfig = {'include': ['src/**/*.ts', 'src/**/*.d.ts'], 'exclude': ['src/**/*.test.ts', 'src/**/*.testSupport.ts']}

    write(repo, 'Dockerfile', 'FROM python:3.11-slim\nCOPY ml-controller/ /app/\nCOPY worker/ /worker/\n')
    write(repo, '.dockerignore', '.git\n')
    write(repo, 'ml-controller/requirements.txt', live_req)
    write(repo, 'ml-controller/constraints.txt', live_con)
    write(repo, 'ml-controller/services/native_paper_sandbox.py', NATIVE_HOST_SOURCE)
    write(repo, 'ml-controller/services/native_execution_behavior_release.json', json.dumps(native_manifest))
    write(repo, 'ml-controller/services/strategy_nav_source_release.json', json.dumps(nav_manifest))
    write(repo, 'worker/tsconfig.json', json.dumps(tsconfig))
    write(repo, 'worker/src/index.ts', 'export const ok = 1\n')
    write(repo, 'infra/gcp-scheduler-jobs.json', '{"jobs": []}\n')
    write(repo, build.DEPENDENCY_MANIFEST_PATH, json.dumps({
        'schema_version': build.DEPENDENCY_MANIFEST_SCHEMA,
        'authorization': None,
        'base': {'requirements_sha256': None, 'constraints_sha256': None},
        'target': {'requirements_sha256': None, 'constraints_sha256': None},
        'changes': {},
        'advisories': [],
    }))
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'live')
    live_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')

    image_ref = controller_image_prefix(runtime_context.PROJECT) + '1' * 64
    baseline = {'source_sha': live_sha, 'image': image_ref, 'service_spec_sha256': 's' * 64, 'jobs': {'j': 'v'}}

    def make_admission(ad_dir: Path, head_sha: str):
        ad_dir.mkdir(parents=True, exist_ok=True)
        (ad_dir / 'baseline.json').write_text(json.dumps(baseline), encoding='utf-8')
        manifest_shas = {
            name: admission.sha(git(repo, 'show', f'{head_sha}:ml-controller/services/{name}').encode('utf-8'))
            for name in admission.MANIFESTS
        }
        (ad_dir / 'admission-receipt.json').write_text(json.dumps({
            'mode': 'reuse',
            'preparation_source_sha': head_sha,
            'manifest_sha256': manifest_shas,
            'native_owner': native_manifest['execution_owner_version'],
            'native_bundle_sha256': None,
            'new_key': native_manifest['runtime_admission'],
        }), encoding='utf-8')

    monkeypatch.setattr(build, 'runtime_baseline', lambda src, exp, live_authority_override=None: baseline)
    monkeypatch.setattr(build, 'upload_coverage', lambda out, req: {'status': 'PASS', 'files': len(req), 'missing': []})

    # 1) Dependency changed with inert (authorization=null) manifest -> fails closed
    head_req = 'fastapi==0.137.2\nMako==1.4.2\n'
    head_con = 'fastapi==0.137.2\nMako==1.4.2\ntyping_inspection==0.4.5\n'
    write(repo, 'ml-controller/requirements.txt', head_req)
    write(repo, 'ml-controller/constraints.txt', head_con)
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'unauth deps')
    unauth_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')
    make_admission(tmp_path / 'adm_unauth', unauth_sha)
    with pytest.raises(RuntimeError, match='dependency_release_not_authorized_by_source_release'):
        build.prepare(repo, tmp_path / 'adm_unauth', tmp_path / 'out_unauth', live_sha)

    # 2) Add valid digest-bound Wei-authorized manifest -> prepare() succeeds & records dependency_release in packet + receipt
    auth_str = f"wei-go-{datetime.now(build.TW).strftime('%Y%m%d')}-controller-deps-222"
    manifest_bytes = _dep_manifest(
        live_req.encode(), live_con.encode(), head_req.encode(), head_con.encode(), authorization=auth_str,
    )
    (repo / build.DEPENDENCY_MANIFEST_PATH).write_bytes(manifest_bytes)
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'auth deps')
    auth_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')
    make_admission(tmp_path / 'adm_auth', auth_sha)
    out_auth = tmp_path / 'out_auth'
    receipt = build.prepare(repo, tmp_path / 'adm_auth', out_auth, live_sha)
    packet = json.loads((out_auth / 'deployment-build-packet.json').read_bytes())

    expected_dep = {
        'authorization': auth_str,
        'manifest_sha256': admission.sha(manifest_bytes),
        'changes': {'fastapi': ['0.121.0', '0.137.2'], 'mako': ['1.3.11', '1.4.2'], 'typing-inspection': [None, '0.4.5']},
    }
    assert receipt['dependency_release'] == expected_dep
    assert packet['dependency_release'] == expected_dep


def _del_manifest(
    deletions: list[dict],
    *,
    authorization='wei-go-20261214-delete-retired-sample',
    schema_version: str = build.DELETION_MANIFEST_SCHEMA,
) -> bytes:
    return json.dumps({
        'schema_version': schema_version,
        'authorization': authorization,
        'deletions': deletions,
    }, indent=2).encode('utf-8')


def test_committed_source_deletion_release_manifest_is_valid_and_inert_without_deletions():
    manifest_path = ROOT / build.DELETION_MANIFEST_PATH
    raw = manifest_path.read_bytes()
    data = json.loads(raw.decode('utf-8'))
    assert data['schema_version'] == build.DELETION_MANIFEST_SCHEMA
    assert data['authorization'] is None or (
        isinstance(data['authorization'], str) and build.DEPENDENCY_AUTH_RE.fullmatch(data['authorization'])
    )
    assert isinstance(data['deletions'], list)
    for entry in data['deletions']:
        assert isinstance(entry, dict)
        assert isinstance(entry.get('path'), str) and entry['path'].startswith('ml-controller/')
        assert isinstance(entry.get('live_blob'), str) and len(entry['live_blob']) == 40
    # R1: even when populated with an authorized deletion, manifest is inert when no production files are deleted.
    assert build.source_deletion_check([], {}, raw, {}, '2026-12-14') is None


def test_source_deletion_check_matrix():
    target = 'ml-controller/services/retired_sample_module.py'
    blob_id = 'a' * 40
    live_blobs = {target: blob_id}
    today = '2026-12-14'
    entry = {'path': target, 'live_blob': blob_id, 'card': 'board#664'}
    valid_manifest = _del_manifest([entry])

    # R1: no deleted production files -> None regardless of manifest (missing, inert, or stale)
    assert build.source_deletion_check([], {}, None, {}, today) is None
    assert build.source_deletion_check([], {}, valid_manifest, {}, today) is None

    # Valid authorized manifest passes and returns receipt summary
    res = build.source_deletion_check([target], live_blobs, valid_manifest, {}, today)
    assert res == {
        'authorization': 'wei-go-20261214-delete-retired-sample',
        'manifest_sha256': admission.sha(valid_manifest),
        'deletions': [entry],
    }

    # R2: missing manifest or null authorization -> legacy error code
    with pytest.raises(RuntimeError, match='controller_source_deletion_requires_separate_review'):
        build.source_deletion_check([target], live_blobs, None, {}, today)
    null_auth = _del_manifest([entry], authorization=None)
    with pytest.raises(RuntimeError, match='controller_source_deletion_requires_separate_review'):
        build.source_deletion_check([target], live_blobs, null_auth, {}, today)

    # R3: bad JSON, non-dict, bad schema_version, bad auth format, future date
    for bad in (
        b'{not json',
        b'[]',
        _del_manifest([entry], schema_version='wrong-v0'),
        _del_manifest([entry], authorization='Wei go'),
        _del_manifest([entry], authorization='wei-go-20261214-UPPER'),
        _del_manifest([entry], authorization='wei-go-20269999-bad-date'),
        _del_manifest([entry], authorization='wei-go-20261215-future-del'),
    ):
        with pytest.raises(RuntimeError, match='controller_source_deletion_authorization_invalid'):
            build.source_deletion_check([target], live_blobs, bad, {}, today)

    # R4: extra path, missing path, duplicate path
    extra = _del_manifest([entry, {'path': 'ml-controller/services/other.py', 'live_blob': 'b' * 40, 'card': 'board#664'}])
    missing = _del_manifest([])
    dup = _del_manifest([entry, entry])
    for bad in (extra, missing, dup):
        with pytest.raises(RuntimeError, match='controller_source_deletion_manifest_mismatch'):
            build.source_deletion_check([target], live_blobs, bad, {}, today)

    # R5: live_blob mismatch
    wrong_blob = _del_manifest([{'path': target, 'live_blob': 'b' * 40, 'card': 'board#664'}])
    with pytest.raises(RuntimeError, match='controller_source_deletion_blob_mismatch'):
        build.source_deletion_check([target], live_blobs, wrong_blob, {}, today)

    # R6: residual reference present
    with pytest.raises(RuntimeError, match=f'controller_source_deletion_still_referenced:{re.escape(target)}'):
        build.source_deletion_check([target], live_blobs, valid_manifest, {target: ['ml-controller/graphs/daily_pipeline_v2.py']}, today)


def test_prepare_source_deletion_integration(tmp_path, monkeypatch):
    remote = tmp_path / 'origin.git'
    git(tmp_path, 'init', '-q', '--bare', str(remote))
    repo = tmp_path / 'repo'
    repo.mkdir()
    git(repo, 'init', '-q', '-b', 'main')
    git(repo, 'config', 'user.email', 't@t')
    git(repo, 'config', 'user.name', 't')
    git(repo, 'config', 'core.autocrlf', 'false')
    git(repo, 'remote', 'add', 'origin', str(remote))

    live_req = 'fastapi==0.121.0\n'
    live_con = 'fastapi==0.121.0\n'
    native_manifest = {'execution_owner_version': 'native-paper-v1:' + 'f' * 64,
                       'runtime_admission': admission.GRANT_PREFIX + 'r-g-20261024'}
    nav_manifest = {'approved_sources': {'allocator_source_identity': {}, 'l3_inference_source_identity': {}}}
    tsconfig = {'include': ['src/**/*.ts', 'src/**/*.d.ts'], 'exclude': ['src/**/*.test.ts', 'src/**/*.testSupport.ts']}

    write(repo, 'Dockerfile', 'FROM python:3.11-slim\nCOPY ml-controller/ /app/\nCOPY worker/ /worker/\n')
    write(repo, '.dockerignore', '.git\n')
    write(repo, 'ml-controller/requirements.txt', live_req)
    write(repo, 'ml-controller/constraints.txt', live_con)
    write(repo, 'ml-controller/services/native_paper_sandbox.py', NATIVE_HOST_SOURCE)
    write(repo, 'ml-controller/services/native_execution_behavior_release.json', json.dumps(native_manifest))
    write(repo, 'ml-controller/services/strategy_nav_source_release.json', json.dumps(nav_manifest))
    write(repo, 'ml-controller/services/legacy_helper.py', 'VALUE = 1\n')
    write(repo, 'ml-controller/services/legacy_helper_v2.py', 'VALUE = 2\n')
    write(repo, 'ml-controller/services/consumer.py', 'from services import legacy_helper\nfrom services import legacy_helper_v2\n')
    write(repo, 'ml-controller/tests/test_legacy.py', 'def test_ok(): assert True\n')
    write(repo, 'ml-controller/README.md', '# notes\n')
    write(repo, 'worker/tsconfig.json', json.dumps(tsconfig))
    write(repo, 'worker/src/index.ts', 'export const ok = 1\n')
    write(repo, 'infra/gcp-scheduler-jobs.json', '{"jobs": []}\n')
    write(repo, build.DEPENDENCY_MANIFEST_PATH, json.dumps({
        'schema_version': build.DEPENDENCY_MANIFEST_SCHEMA,
        'authorization': None,
        'base': {'requirements_sha256': None, 'constraints_sha256': None},
        'target': {'requirements_sha256': None, 'constraints_sha256': None},
        'changes': {},
        'advisories': [],
    }))
    write(repo, build.DELETION_MANIFEST_PATH, json.dumps({
        'schema_version': build.DELETION_MANIFEST_SCHEMA,
        'authorization': None,
        'deletions': [],
    }))
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'live')
    live_sha = git(repo, 'rev-parse', 'HEAD')
    legacy_blob = git(repo, 'rev-parse', f'{live_sha}:ml-controller/services/legacy_helper.py')
    git(repo, 'push', '-q', 'origin', 'main')

    image_ref = controller_image_prefix(runtime_context.PROJECT) + '1' * 64
    baseline = {'source_sha': live_sha, 'image': image_ref, 'service_spec_sha256': 's' * 64, 'jobs': {'j': 'v'}}

    def make_admission(ad_dir: Path, head_sha: str):
        ad_dir.mkdir(parents=True, exist_ok=True)
        (ad_dir / 'baseline.json').write_text(json.dumps(baseline), encoding='utf-8')
        manifest_shas = {
            name: admission.sha(git(repo, 'show', f'{head_sha}:ml-controller/services/{name}').encode('utf-8'))
            for name in admission.MANIFESTS
        }
        (ad_dir / 'admission-receipt.json').write_text(json.dumps({
            'mode': 'reuse',
            'preparation_source_sha': head_sha,
            'manifest_sha256': manifest_shas,
            'native_owner': native_manifest['execution_owner_version'],
            'native_bundle_sha256': None,
            'new_key': native_manifest['runtime_admission'],
        }), encoding='utf-8')

    monkeypatch.setattr(build, 'runtime_baseline', lambda src, exp, live_authority_override=None: baseline)
    monkeypatch.setattr(build, 'upload_coverage', lambda out, req: {'status': 'PASS', 'files': len(req), 'missing': []})

    # 1) Deleting only tests/ and .md does not trigger deletion guard (production() unchanged)
    (repo / 'ml-controller/tests/test_legacy.py').unlink()
    (repo / 'ml-controller/README.md').unlink()
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'delete non-production')
    nonprod_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')
    make_admission(tmp_path / 'adm_nonprod', nonprod_sha)
    receipt_nonprod = build.prepare(repo, tmp_path / 'adm_nonprod', tmp_path / 'out_nonprod', live_sha)
    assert receipt_nonprod['source_deletion'] is None

    # 2) Renaming (D+A) a production file still requires manifest (--no-renames preserved)
    git(repo, 'mv', 'ml-controller/services/legacy_helper.py', 'ml-controller/services/renamed_helper.py')
    git(repo, 'commit', '-qm', 'rename production')
    rename_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')
    make_admission(tmp_path / 'adm_rename', rename_sha)
    with pytest.raises(RuntimeError, match='controller_source_deletion_requires_separate_review'):
        build.prepare(repo, tmp_path / 'adm_rename', tmp_path / 'out_rename', live_sha)

    # 3) Authorized deletion with residual import in consumer.py -> blocked by R6
    auth_str = f"wei-go-{datetime.now(build.TW).strftime('%Y%m%d')}-delete-legacy-helper"
    del_entry = {'path': 'ml-controller/services/legacy_helper.py', 'live_blob': legacy_blob, 'card': 'board#664'}
    manifest_bytes = _del_manifest([del_entry], authorization=auth_str)
    (repo / 'ml-controller/services/renamed_helper.py').unlink()
    (repo / build.DELETION_MANIFEST_PATH).write_bytes(manifest_bytes)
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'delete with residual import')
    ref_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')
    make_admission(tmp_path / 'adm_ref', ref_sha)
    with pytest.raises(RuntimeError, match='controller_source_deletion_still_referenced:ml-controller/services/legacy_helper.py'):
        build.prepare(repo, tmp_path / 'adm_ref', tmp_path / 'out_ref', live_sha)

    # 4) Remove residual import (keep sibling legacy_helper_v2!) -> prepare() succeeds and records source_deletion
    write(repo, 'ml-controller/services/consumer.py', 'from services import legacy_helper_v2\n')
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'clean delete with manifest')
    ok_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')
    make_admission(tmp_path / 'adm_ok', ok_sha)
    out_ok = tmp_path / 'out_ok'
    receipt = build.prepare(repo, tmp_path / 'adm_ok', out_ok, live_sha)
    packet = json.loads((out_ok / 'deployment-build-packet.json').read_bytes())

    expected_del = {
        'authorization': auth_str,
        'manifest_sha256': admission.sha(manifest_bytes),
        'deletions': [del_entry],
    }
    assert receipt['source_deletion'] == expected_del
    assert packet['source_deletion'] == expected_del
    assert packet['cache_from'] == packet['base_image'] == image_ref
    cb = json.loads((out_ok / 'cloudbuild.json').read_bytes())
    assert cb['steps'][0]['name'] == PINNED_CLOUD_BUILD_DOCKER_BUILDER
    assert cb['steps'][1]['name'] == PINNED_CLOUD_BUILD_DOCKER_BUILDER
    assert cb['steps'][0]['env'] == ['DOCKER_BUILDKIT=1']
    assert cb['steps'][0]['args'][cb['steps'][0]['args'].index('--cache-from') + 1] == image_ref

    # 5) Different cache_from digests produce identical context_sha256 (cache_from excluded from context_sha)
    image_ref_alt = controller_image_prefix(runtime_context.PROJECT) + '2' * 64
    baseline_alt = {**baseline, 'image': image_ref_alt}
    adm_alt = tmp_path / 'adm_alt'
    adm_alt.mkdir(parents=True, exist_ok=True)
    (adm_alt / 'baseline.json').write_text(json.dumps(baseline_alt), encoding='utf-8')
    (adm_alt / 'admission-receipt.json').write_bytes((tmp_path / 'adm_ok' / 'admission-receipt.json').read_bytes())
    monkeypatch.setattr(build, 'runtime_baseline', lambda src, exp, live_authority_override=None: baseline_alt)
    out_alt = tmp_path / 'out_alt'
    build.prepare(repo, adm_alt, out_alt, live_sha)
    packet_alt = json.loads((out_alt / 'deployment-build-packet.json').read_bytes())
    assert packet_alt['cache_from'] == image_ref_alt and packet_alt['cache_from'] != packet['cache_from']
    assert packet_alt['context_sha256'] == packet['context_sha256']

    # 6) prepare() fails closed when baseline['image'] is a tag instead of a live digest (no cloudbuild.json written)
    bad_tag_ref = controller_image_prefix(runtime_context.PROJECT).split('@', 1)[0] + ':latest'
    baseline_tag = {**baseline, 'image': bad_tag_ref}
    adm_tag = tmp_path / 'adm_tag'
    adm_tag.mkdir(parents=True, exist_ok=True)
    (adm_tag / 'baseline.json').write_text(json.dumps(baseline_tag), encoding='utf-8')
    (adm_tag / 'admission-receipt.json').write_bytes((tmp_path / 'adm_ok' / 'admission-receipt.json').read_bytes())
    monkeypatch.setattr(build, 'runtime_baseline', lambda src, exp, live_authority_override=None: baseline_tag)
    out_tag = tmp_path / 'out_tag'
    with pytest.raises(RuntimeError, match='cache_source_not_live_digest'):
        build.prepare(repo, adm_tag, out_tag, live_sha)
    assert not (out_tag / 'cloudbuild.json').exists()


def test_find_deleted_source_references_excludes_equivalence_cert_and_bounds_filename(tmp_path):
    repo = tmp_path / 'ref_repo'
    repo.mkdir()
    git(repo, 'init', '-q', '-b', 'main')
    git(repo, 'config', 'user.email', 't@t')
    git(repo, 'config', 'user.name', 't')
    git(repo, 'config', 'core.autocrlf', 'false')

    write(repo, 'ml-controller/services/native_execution_equivalence.json', json.dumps({
        'pipeline': {'retired_foo_service.py': '0' * 64, 'native_paper_foo.py': '1' * 64},
    }))
    write(repo, 'ml-controller/services/other_note.py', '# historical ref: native_paper_foo.py\n')
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'base')
    sha1 = git(repo, 'rev-parse', 'HEAD')

    # Only mentioned inside immutable native_execution_equivalence.json -> not a residual reference.
    assert build.find_deleted_source_references(repo, sha1, ['ml-controller/services/retired_foo_service.py']) == {}
    # Filename boundary prevents routers/foo.py from substring-matching native_paper_foo.py.
    assert build.find_deleted_source_references(repo, sha1, ['ml-controller/routers/foo.py']) == {}
    # Real reference in another ml-controller/*.py is still caught (while equivalence cert is excluded).
    assert build.find_deleted_source_references(repo, sha1, ['ml-controller/services/native_paper_foo.py']) == {
        'ml-controller/services/native_paper_foo.py': ['ml-controller/services/other_note.py'],
    }

    # Same filename appearing in another ml-controller/*.py is still reported as a residual reference.
    write(repo, 'ml-controller/services/consumer.py', 'TARGET = "retired_foo_service.py"\n')
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'add real ref')
    sha2 = git(repo, 'rev-parse', 'HEAD')
    assert build.find_deleted_source_references(repo, sha2, ['ml-controller/services/retired_foo_service.py']) == {
        'ml-controller/services/retired_foo_service.py': ['ml-controller/services/consumer.py'],
    }


def test_live_native_rescore_path_resolves_dynamically():
    assert admission.live_native_rescore_path(NATIVE_HOST_SOURCE) == SYNTHETIC_RESCORE
    no_rescore = "def native_execution_identity():\n    return {'pipeline': ('m1.py',)}\n"
    assert admission.live_native_rescore_path(no_rescore) is None
    bad_rescore = "def native_execution_identity():\n    return {'rescore': 123}\n"
    with pytest.raises(RuntimeError, match='live_native_rescore_path_unparseable'):
        admission.live_native_rescore_path(bad_rescore)


def test_committed_source_deletion_release_manifest_passes_source_deletion_check():
    """Verify the committed deletion manifest blocks unapproved deletions and passes once authorized."""
    manifest_path = ROOT / build.DELETION_MANIFEST_PATH
    raw = manifest_path.read_bytes()
    data = json.loads(raw.decode('utf-8'))
    deletions = data['deletions']
    if not deletions:
        return
    deleted_paths = [entry['path'] for entry in deletions]
    live_blobs = {entry['path']: entry['live_blob'] for entry in deletions}
    for entry in deletions:
        path = entry['path']
        assert not (ROOT / path).exists(), f'declared deleted path still exists: {path}'
        origin_blob = subprocess.run(
            ['git', '-C', str(ROOT), 'rev-parse', '--verify', '-q', f'origin/main:{path}'],
            capture_output=True, text=True, timeout=30,
        )
        if origin_blob.returncode == 0:
            assert origin_blob.stdout.strip() == entry['live_blob']

    # Scan working tree with the exact patterns/scopes/excludes used by find_deleted_source_references.
    referenced = {}
    for path in deleted_paths:
        patterns = build.deletion_reference_patterns(path)
        cmd = ['git', '-C', str(ROOT), 'grep', '-E', '-l']
        for pat in patterns:
            cmd.extend(['-e', pat])
        cmd.extend([
            '--', *build.DELETION_REFERENCE_SCOPES,
            *(f':(exclude){exc}' for exc in build.DELETION_REFERENCE_EXCLUDES),
        ])
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if proc.returncode == 0:
            hits = sorted({line.strip() for line in proc.stdout.splitlines() if line.strip()})
            if hits:
                referenced[path] = hits
        elif proc.returncode != 1:
            raise RuntimeError(proc.stderr)
    assert referenced == {}, f'residual references to declared deletions: {referenced}'

    if not git(ROOT, 'status', '--porcelain', '--untracked-files=no'):
        assert build.find_deleted_source_references(ROOT, 'HEAD', deleted_paths) == {}

    expected_deletions = sorted(deletions, key=lambda d: d['path'])
    if data['authorization'] is None:
        today_tw = datetime.now(build.TW).date().isoformat()
        with pytest.raises(RuntimeError, match='controller_source_deletion_requires_separate_review'):
            build.source_deletion_check(deleted_paths, live_blobs, raw, referenced, today_tw)
        fixture_auth = f"wei-go-{today_tw.replace('-', '')}-test-fixture-approval"
        approved_raw = json.dumps({**data, 'authorization': fixture_auth}, indent=2).encode('utf-8')
        res = build.source_deletion_check(deleted_paths, live_blobs, approved_raw, referenced, today_tw)
        assert res == {
            'authorization': fixture_auth,
            'manifest_sha256': admission.sha(approved_raw),
            'deletions': expected_deletions,
        }
        return

    auth_match = build.DEPENDENCY_AUTH_RE.fullmatch(data['authorization'])
    assert auth_match is not None
    auth_date = f'{auth_match.group(1)[:4]}-{auth_match.group(1)[4:6]}-{auth_match.group(1)[6:8]}'
    today_tw = max(datetime.now(build.TW).date().isoformat(), auth_date)
    res = build.source_deletion_check(deleted_paths, live_blobs, raw, referenced, today_tw)
    assert res == {
        'authorization': data['authorization'],
        'manifest_sha256': admission.sha(raw),
        'deletions': expected_deletions,
    }


def test_prepare_bakes_r33_worker_unit_provenance_into_context_and_probe(tmp_path, monkeypatch):
    """CR r3 S4 (mutation gap 2) + SPEC §14-15: release_build.prepare() bakes deploy_units
    Worker-compatible SHAs into context/ml-controller/services/r33_worker_unit_provenance.json
    and records the baked bytes' digest in probe-plan.json (NOT the empty committed placeholder)."""
    remote = tmp_path / 'origin.git'
    git(tmp_path, 'init', '-q', '--bare', str(remote))
    repo = tmp_path / 'repo'
    repo.mkdir()
    git(repo, 'init', '-q', '-b', 'main')
    git(repo, 'config', 'user.email', 't@t')
    git(repo, 'config', 'user.name', 't')
    git(repo, 'config', 'core.autocrlf', 'false')
    git(repo, 'remote', 'add', 'origin', str(remote))

    native_manifest = {'execution_owner_version': 'native-paper-v1:' + 'f' * 64,
                       'runtime_admission': admission.GRANT_PREFIX + 'r-g-20261224'}
    nav_manifest = {'approved_sources': {'allocator_source_identity': {}, 'l3_inference_source_identity': {}}}
    tsconfig = {'include': ['src/**/*.ts', 'src/**/*.d.ts'], 'exclude': ['src/**/*.test.ts', 'src/**/*.testSupport.ts']}
    placeholder = {
        'schema_version': 'r33-worker-unit-provenance-v1',
        'controller_source_sha': None,
        'worker_unit_compatible_shas': [],
    }
    placeholder_bytes = (json.dumps(placeholder, indent=2) + '\n').encode('utf-8')

    write(repo, 'Dockerfile', 'FROM python:3.11-slim\nCOPY ml-controller/ /app/\nCOPY worker/ /worker/\n')
    write(repo, '.dockerignore', '.git\n')
    write(repo, 'ml-controller/requirements.txt', 'fastapi==0.121.0\n')
    write(repo, 'ml-controller/constraints.txt', 'fastapi==0.121.0\n')
    write(repo, 'ml-controller/services/native_paper_sandbox.py', NATIVE_HOST_SOURCE)
    write(repo, 'ml-controller/services/native_execution_behavior_release.json', json.dumps(native_manifest))
    write(repo, 'ml-controller/services/strategy_nav_source_release.json', json.dumps(nav_manifest))
    write(repo, 'ml-controller/services/r33_worker_unit_provenance.json', placeholder_bytes.decode('utf-8'))
    write(repo, 'ml-controller/services/worker_peer.py', 'VALUE = 1\n')
    write(repo, 'worker/tsconfig.json', json.dumps(tsconfig))
    write(repo, 'worker/src/index.ts', 'export const ok = 1\n')
    write(repo, 'infra/gcp-scheduler-jobs.json', '{"jobs": []}\n')
    write(repo, build.DEPENDENCY_MANIFEST_PATH, json.dumps({
        'schema_version': build.DEPENDENCY_MANIFEST_SCHEMA,
        'authorization': None,
        'base': {'requirements_sha256': None, 'constraints_sha256': None},
        'target': {'requirements_sha256': None, 'constraints_sha256': None},
        'changes': {},
        'advisories': [],
    }))
    write(repo, build.DELETION_MANIFEST_PATH, json.dumps({
        'schema_version': build.DELETION_MANIFEST_SCHEMA,
        'authorization': None,
        'deletions': [],
    }))
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'live worker+controller')
    live_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')

    # Controller-only follow-up commit (Worker unit untouched -> live_sha remains compatible!).
    write(repo, 'ml-controller/services/worker_peer.py', 'VALUE = 2\n')
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'controller only update')
    head_sha = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'push', '-q', 'origin', 'main')

    image_ref = controller_image_prefix(runtime_context.PROJECT) + '1' * 64
    baseline = {'source_sha': live_sha, 'image': image_ref, 'service_spec_sha256': 's' * 64, 'jobs': {'j': 'v'}}
    adm_dir = tmp_path / 'adm'
    adm_dir.mkdir(parents=True, exist_ok=True)
    (adm_dir / 'baseline.json').write_text(json.dumps(baseline), encoding='utf-8')
    manifest_shas = {
        name: admission.sha(git(repo, 'show', f'{head_sha}:ml-controller/services/{name}').encode('utf-8'))
        for name in admission.MANIFESTS
    }
    (adm_dir / 'admission-receipt.json').write_text(json.dumps({
        'mode': 'reuse',
        'preparation_source_sha': head_sha,
        'manifest_sha256': manifest_shas,
        'native_owner': native_manifest['execution_owner_version'],
        'native_bundle_sha256': None,
        'new_key': native_manifest['runtime_admission'],
    }), encoding='utf-8')

    monkeypatch.setattr(build, 'runtime_baseline', lambda src, exp, live_authority_override=None: baseline)
    monkeypatch.setattr(build, 'upload_coverage', lambda out, req: {'status': 'PASS', 'files': len(req), 'missing': []})

    out_dir = tmp_path / 'out'
    build.prepare(repo, adm_dir, out_dir, live_sha)

    baked_path = out_dir / 'context/ml-controller/services/r33_worker_unit_provenance.json'
    assert baked_path.exists()
    baked_bytes = baked_path.read_bytes()
    assert baked_bytes != placeholder_bytes
    baked = json.loads(baked_bytes.decode('utf-8'))
    assert baked['schema_version'] == 'r33-worker-unit-provenance-v1'
    assert baked['controller_source_sha'] == head_sha
    assert head_sha in baked['worker_unit_compatible_shas']
    assert live_sha in baked['worker_unit_compatible_shas']

    probe_plan = json.loads((out_dir / 'probe-plan.json').read_text(encoding='utf-8'))
    assert probe_plan['runtime_files']['services/r33_worker_unit_provenance.json'] == admission.sha(baked_bytes)
    assert probe_plan['runtime_files']['services/r33_worker_unit_provenance.json'] != admission.sha(placeholder_bytes)



