"""Production CD for the Cloud Run services shioaji-proxy and shioaji-research (board#661;
deploy-controller.yml, jobs `shioaji-plan` and `shioaji`).

Modeled on tools/deploy_gateway.py (Build -> no-traffic -> tag URL /health readback -> traffic cutover
-> verify -> rollback on failure), shared between shioaji-proxy and shioaji-research with four
shioaji-specific contracts:
1. /health readback sends BOTH headers:
     Authorization: Bearer <PROXY_SERVICE_TOKEN> (app-level auth; PR #631 returns a minimal payload
     without it, which MUST fail closed as `health_not_authenticated`, never as "no sourceSha")
     X-Serverless-Authorization: Bearer <ID token> (Cloud Run IAM invoker auth for #611)
2. Image provenance is baked into STOCKVISION_SOURCE_SHA and exposed on authenticated /health as
   provenance.sourceSha (schema v1).
3. Secret bindings are reconciled strictly against each service's declared manifest: extra live
   secret envs are stripped via `--remove-secrets=<names>`, missing or mismatched secret bindings
   fail closed, and `--update-secrets` / `--set-secrets` / `--set-env-vars` / `--clear-*` are
   forbidden.
4. Trading-hours submit window guard blocks BOTH shioaji-proxy and shioaji-research on weekdays
   08:30-13:31 Taiwan time (aligned with realtime-runtime-min-0-trading-close), unless a manual
   workflow_dispatch carries SHIOAJI_DEPLOY_OVERRIDE=wei-go-YYYYMMDD-<slug> for today's TW date.

  plan --service proxy|research|all --choice changed|shioaji
  decide --service proxy|research --choice changed|shioaji
  build --service proxy|research --out DIR
  deploy --service proxy|research --image REF --expected-revision REV
  verify --service proxy|research --expect SHA [--revision REV]
  rollback --service proxy|research --to REV

Stdlib only: the job holding the OIDC token installs nothing. Stdout carries only `key=value` lines.
"""
from __future__ import annotations

import argparse
import contextlib
from dataclasses import dataclass
from datetime import datetime, time as clock, timezone
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
for _entry in (ROOT / 'tools', ROOT / 'tools' / 'release'):
    if str(_entry) not in sys.path:
        sys.path.insert(0, str(_entry))

import deploy_gateway  # noqa: E402
import deploy_units  # noqa: E402
from release_build import BUILD_REGION, STAGING, build_region, copy_matches, dockerfile_copies, wait as wait_for_build  # noqa: E402

PROJECT = deploy_gateway.PROJECT
PROJECT_NUMBER = deploy_gateway.PROJECT_NUMBER
REGION = deploy_gateway.REGION
BUILDER = deploy_gateway.BUILDER
SOURCE_LABEL = deploy_gateway.SOURCE_LABEL
SCHEMA_LABEL = deploy_gateway.SCHEMA_LABEL
SOURCE_ENV = deploy_gateway.SOURCE_ENV
WORKFLOW = deploy_gateway.WORKFLOW
TW = deploy_gateway.TW
OVERRIDE = deploy_gateway.OVERRIDE
HEALTH_TRIES = deploy_gateway.HEALTH_TRIES
HEALTH_WAIT = deploy_gateway.HEALTH_WAIT
cd_prefix = deploy_gateway.cd_prefix
source_sha = deploy_gateway.source_sha
touched = deploy_gateway.touched

# TWSE trading window guard (weekdays 08:30-13:31 TW, aligned with realtime-runtime-min-0-trading-close).
TRADING_OPEN, TRADING_CLOSE = clock(8, 30), clock(13, 31)
SYNC_STEP = 'Verify shioaji'
VERIFY_TAG = 'cd-verify'
FORBIDDEN_UPDATE_FLAGS = ('--update-secrets', '--set-secrets', '--set-env-vars', '--clear-')
APP_TOKEN_ENV = 'PROXY_SERVICE_TOKEN'
ID_TOKEN_ENV = 'SHIOAJI_ID_TOKEN'
OVERRIDE_ENV = 'SHIOAJI_DEPLOY_OVERRIDE'


@dataclass(frozen=True)
class ServiceSpec:
    key: str
    service: str
    identity_key: str
    context_dir: str
    dockerfile: str
    recipe: str
    url: str
    repo: str
    confirmed_artifact: str
    sync_job: str
    sync_step: str
    auth_marker_key: str
    declared_secrets: dict[str, tuple[str, str]]


SERVICES: dict[str, ServiceSpec] = {
    'proxy': ServiceSpec(
        key='proxy',
        service='shioaji-proxy',
        identity_key='shioaji_proxy',
        context_dir='shioaji-proxy',
        dockerfile='shioaji-proxy/Dockerfile',
        recipe='cloudbuild.shioaji-proxy.yaml',
        url=f'https://shioaji-proxy-{PROJECT_NUMBER}.{REGION}.run.app',
        repo=f'{REGION}-docker.pkg.dev/{PROJECT}/cloud-run-source-deploy/shioaji-proxy',
        confirmed_artifact='shioaji-proxy-confirmed',
        sync_job='shioaji (proxy)',
        sync_step=SYNC_STEP,
        auth_marker_key='session_epoch',
        declared_secrets={
            'SHIOAJI_API_KEY': ('stockvision-shioaji-api-key', 'latest'),
            'SHIOAJI_SECRET_KEY': ('stockvision-shioaji-secret-key', 'latest'),
            'SHIOAJI_ACCOUNT_ID': ('stockvision-shioaji-account-id', 'latest'),
            'SHIOAJI_PERSON_ID': ('stockvision-shioaji-person-id', 'latest'),
            'PROXY_SERVICE_TOKEN': ('stockvision-shioaji-proxy-service-token', 'latest'),
            'PROXY_HEALTH_READ_TOKEN': ('stockvision-shioaji-proxy-health-read-token', 'latest'),
        },
    ),
    'research': ServiceSpec(
        key='research',
        service='shioaji-research',
        identity_key='shioaji_research',
        context_dir='shioaji-research',
        dockerfile='shioaji-research/Dockerfile',
        recipe='cloudbuild.shioaji-research.yaml',
        url=f'https://shioaji-research-{PROJECT_NUMBER}.{REGION}.run.app',
        repo=f'{REGION}-docker.pkg.dev/{PROJECT}/cloud-run-source-deploy/shioaji-research',
        confirmed_artifact='shioaji-research-confirmed',
        sync_job='shioaji (research)',
        sync_step=SYNC_STEP,
        auth_marker_key='usage',
        declared_secrets={
            'SHIOAJI_API_KEY': ('stockvision-shioaji-api-key', 'latest'),
            'SHIOAJI_SECRET_KEY': ('stockvision-shioaji-secret-key', 'latest'),
            'PROXY_SERVICE_TOKEN': ('stockvision-shioaji-proxy-service-token', 'latest'),
        },
    ),
}


def resolve_spec(service_key: str) -> ServiceSpec:
    if service_key not in SERVICES:
        raise ValueError(f'unknown shioaji service: {service_key!r}')
    return SERVICES[service_key]


def git(*args: str) -> str:
    return subprocess.run(['git', *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


def gc(*args: str, timeout: int = 120) -> str:
    env = {**os.environ, 'CLOUDSDK_PYTHON': os.environ.get('CLOUDSDK_PYTHON', sys.executable)}
    result = subprocess.run(['gcloud', *args, '--project=' + PROJECT], capture_output=True, text=True,
                            timeout=timeout, env=env)
    if result.returncode:
        detail = re.sub(r'(?:https?|gs)://\S+', '<url>', result.stderr.strip())[-500:]
        raise RuntimeError(f'gcloud {" ".join(args[:3])} failed: {detail}')
    return result.stdout


def gc_json(*args: str, timeout: int = 120) -> dict:
    return json.loads(gc(*args, '--format=json', timeout=timeout))


# --- unit inputs ---------------------------------------------------------------------------------------

def _context_path(spec: ServiceSpec, source: str) -> str:
    if source.startswith('/'):
        raise RuntimeError('dockerfile_copy_source_requires_review:' + source)
    segments = [s for s in source.split('/') if s not in ('', '.')]
    if not segments or '..' in segments:
        raise RuntimeError('dockerfile_copy_source_requires_review:' + source)
    return '/'.join([spec.context_dir, *segments])


def inputs(spec: ServiceSpec, dockerfile: str) -> list[str]:
    """The Dockerfile, recipe, and every COPY source resolved relative to the service's context dir."""
    return [
        spec.dockerfile,
        spec.recipe,
        *(_context_path(spec, source) for sources, _ in dockerfile_copies(dockerfile) for source in sources),
    ]


def head_inputs(spec: ServiceSpec) -> list[str]:
    return inputs(spec, git('show', 'HEAD:' + spec.dockerfile))


# --- plan (tokenless) and decide (approved job) --------------------------------------------------------

def last_input_change(spec: ServiceSpec, head: str) -> str:
    """Newest main commit (first parent) that changed a service input ('' if none did)."""
    paths = [
        (':(glob)' + p) if any(c in p for c in '*?[') else p
        for p in inputs(spec, git('show', f'{head}:{spec.dockerfile}'))
    ]
    return git('log', '-1', '--first-parent', '--format=%H', head, '--', *paths)


def confirmed_sha(spec: ServiceSpec) -> str:
    """Commit of the newest unexpired `shioaji-<service>-confirmed` artifact from a trusted run."""
    repo = os.environ['GITHUB_REPOSITORY']
    listed = deploy_units.gh(f'repos/{repo}/actions/artifacts?name={spec.confirmed_artifact}&per_page=100')['artifacts']
    for artifact in sorted(listed, key=lambda a: a.get('created_at') or '', reverse=True):
        run_id = (artifact.get('workflow_run') or {}).get('id')
        if artifact.get('expired') or artifact.get('name') != spec.confirmed_artifact or not run_id:
            continue
        run = deploy_units.gh(f'repos/{repo}/actions/runs/{run_id}')
        if (run.get('path') != f'.github/workflows/{WORKFLOW}' or run.get('head_branch') != 'main'
                or run.get('event') not in ('push', 'workflow_dispatch')
                or (run.get('repository') or {}).get('id') != (run.get('head_repository') or {}).get('id')
                or (run.get('repository') or {}).get('full_name') != repo
                or not deploy_units.SHA.match(run.get('head_sha') or '')):
            print(f'::warning::ignoring {spec.confirmed_artifact} artifact from untrusted run {run_id}', file=sys.stderr)
            continue
        jobs = deploy_units.gh(f'repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100')['jobs']
        steps = next((j.get('steps') or [] for j in jobs if j['name'] == spec.sync_job), [])
        if any(step['name'] == spec.sync_step and step['conclusion'] == 'success' for step in steps):
            return run['head_sha']
        print(f'::warning::ignoring {spec.confirmed_artifact} artifact of run {run_id}: {spec.sync_step} did not pass',
              file=sys.stderr)
    return ''


def in_trading_hours(now: datetime) -> bool:
    local = now.astimezone(TW)
    return local.weekday() < 5 and TRADING_OPEN <= local.time() < TRADING_CLOSE


def on_main(sha: str, head: str) -> bool:
    return sha in git('rev-list', '--first-parent', head).split()


def _plan_one(spec: ServiceSpec, choice: str, head: str, remote: str, now: datetime) -> bool:
    if remote != head:
        print(f'::notice::main moved to {remote}; leaving {spec.service} to that run', file=sys.stderr)
        return False
    if choice == 'shioaji':
        return True
    change = last_input_change(spec, head)
    confirmed = confirmed_sha(spec)
    if change and confirmed and (confirmed == change or deploy_units.is_ancestor(change, confirmed)) \
            and on_main(confirmed, head):
        return False
    if os.environ.get('GITHUB_EVENT_NAME') != 'workflow_dispatch' and in_trading_hours(now):
        message = (f'{spec.service} change {change[:12] or "(unknown)"} waits for deployment: TWSE trading hours '
                   '(08:30-13:31 Taiwan time), so this push plans no deploy; the first push after the close '
                   'or a dispatch with units=shioaji does')
        print('::warning::' + message, file=sys.stderr)
        summary = os.environ.get('GITHUB_STEP_SUMMARY')
        if summary:
            with open(summary, 'a', encoding='utf-8') as stream:
                stream.write(message + '\n')
        return False
    print(f'::notice::{spec.service} confirmed at {confirmed[:12] or "none"}, inputs last changed at '
          f'{change[:12] or "never"}; the {spec.sync_job} job reads its live version', file=sys.stderr)
    return True


def plan(service_key: str, choice: str, now=None) -> dict[str, str]:
    now = now or datetime.now(timezone.utc)
    head = git('rev-parse', 'HEAD')
    remote = git('ls-remote', 'origin', 'refs/heads/main').split()[0]
    if service_key == 'all':
        out: dict[str, str] = {}
        selected: list[str] = []
        for key, spec in SERVICES.items():
            planned = _plan_one(spec, choice, head, remote, now)
            out[key] = str(planned).lower()
            if planned:
                selected.append(key)
        out['any'] = str(bool(selected)).lower()
        out['services'] = json.dumps(selected, separators=(',', ':'))
        return out
    spec = resolve_spec(service_key)
    return {spec.key: str(_plan_one(spec, choice, head, remote, now)).lower()}


def decision(spec: ServiceSpec, choice: str, head: str, live: str) -> dict[str, str]:
    if live == head:
        print(f'::notice::{spec.service} already serves {head}', file=sys.stderr)
        return {'deploy': 'false', 'gate_base': ''}
    if not live:
        print(f'::warning::{spec.service} /health reports no source commit; deploying HEAD (gated from HEAD only)',
              file=sys.stderr)
        return {'deploy': 'true', 'gate_base': ''}
    if not deploy_units.SHA.match(live) or not deploy_units.is_ancestor(live, head):
        raise SystemExit(
            f'::error::{spec.service} live version {live} is not in main history; merge it into main before deploying'
        )
    if choice == 'changed' and not touched(git('diff', '--name-only', live, head).splitlines(), head_inputs(spec)):
        print(f'::notice::{spec.service} live at {live}; nothing in {live[:12]}..{head[:12]} changes it, not deploying',
              file=sys.stderr)
        return {'deploy': 'false', 'gate_base': ''}
    return {'deploy': 'true', 'gate_base': live}


def describe_service(spec: ServiceSpec) -> dict:
    return gc_json('run', 'services', 'describe', spec.service, '--region=' + REGION)


def describe_revision(spec: ServiceSpec, name: str) -> dict:
    return gc_json('run', 'revisions', 'describe', name, '--region=' + REGION)


def serving_revision(spec: ServiceSpec, service: dict) -> str:
    """The one revision holding 100% traffic (0% tagged revisions are ignored)."""
    serving = [row for row in service.get('status', {}).get('traffic', []) if row.get('percent')]
    if len(serving) != 1 or serving[0].get('percent') != 100 or not serving[0].get('revisionName'):
        raise RuntimeError(f'{spec.service}_traffic_not_on_one_revision:' + ','.join(
            f'{row.get("revisionName")}={row.get("percent")}' for row in serving))
    return serving[0]['revisionName']


def check_service(spec: ServiceSpec, service: dict) -> None:
    """Validate service URLs, no STOCKVISION_SOURCE_SHA env override, and zero volumes."""
    urls = service.get('metadata', {}).get('annotations', {}).get('run.googleapis.com/urls')
    if urls and spec.url not in json.loads(urls):
        raise RuntimeError(f'{spec.service}_url_not_a_service_url')
    template_spec = service['spec']['template']['spec']
    if template_spec.get('volumes'):
        raise RuntimeError(f'{spec.service}_volumes_not_allowed')
    for container in template_spec['containers']:
        if container.get('volumeMounts'):
            raise RuntimeError(f'{spec.service}_volumes_not_allowed')
        if any(e.get('name') == SOURCE_ENV for e in container.get('env', [])):
            raise RuntimeError(f'{spec.service}_service_env_overrides_the_image_source_sha')


def extract_secret_envs(service: dict) -> dict[str, tuple[str, str]]:
    """Map live secret env var name -> (secret_name, version); never reads or returns values."""
    bindings: dict[str, tuple[str, str]] = {}
    for container in service['spec']['template']['spec']['containers']:
        for entry in container.get('env', []):
            env_name = entry.get('name')
            if not env_name:
                continue
            holder = entry.get('valueFrom') or entry.get('valueSource')
            if not isinstance(holder, dict):
                continue
            ref = holder.get('secretKeyRef')
            if not isinstance(ref, dict):
                continue
            raw_secret = str(ref.get('name') or ref.get('secret') or '').strip()
            if '/secrets/' in raw_secret:
                raw_secret = raw_secret.split('/secrets/', 1)[1]
            version = str(ref.get('key') or ref.get('version') or '').strip()
            bindings[str(env_name)] = (raw_secret, version)
    return bindings


def reconcile_secrets(spec: ServiceSpec, service: dict) -> list[str]:
    """Compare live secret env bindings with the service's declared table.

    - Missing declared secret env -> fail closed (`secret_binding_missing:<env>`).
    - Secret name or version differs from declaration -> fail closed (`secret_binding_mismatch:<env>:...`).
    - Extra undeclared secret env(s) -> return sorted env names to strip via `--remove-secrets`.
    """
    live = extract_secret_envs(service)
    for env_name in sorted(spec.declared_secrets):
        if env_name not in live:
            raise RuntimeError(f'secret_binding_missing:{env_name}')
        expected_secret, expected_version = spec.declared_secrets[env_name]
        actual_secret, actual_version = live[env_name]
        if (actual_secret, actual_version) != (expected_secret, expected_version):
            raise RuntimeError(
                f'secret_binding_mismatch:{env_name}:{actual_secret}:{actual_version}'
                f'!=expected:{expected_secret}:{expected_version}'
            )
    extra = sorted(set(live) - set(spec.declared_secrets))
    if extra:
        print(f'::warning::{spec.service} has undeclared secret env(s) to remove: {",".join(extra)}',
              file=sys.stderr)
    return extra


def read_health(
    spec: ServiceSpec,
    app_token: str,
    id_token: str,
    *,
    url: str | None = None,
    opener=urllib.request.urlopen,
    sleep=time.sleep,
) -> dict:
    """Read /health with BOTH Authorization (app Bearer token) and X-Serverless-Authorization (Cloud Run ID token).

    Never includes either token in logs or exceptions. Fails closed without retry on 401/403/404 or
    on a 200 minimal/unauthenticated payload missing the service's authenticated marker key.
    """
    if not app_token:
        raise RuntimeError(f'{spec.service}_app_token_missing')
    if not id_token:
        raise RuntimeError(f'{spec.service}_id_token_missing')
    target = (url or spec.url).rstrip('/') + '/health'
    request = urllib.request.Request(
        target,
        headers={
            'Authorization': 'Bearer ' + app_token,
            'X-Serverless-Authorization': 'Bearer ' + id_token,
            'Cache-Control': 'no-cache',
            'User-Agent': 'stockvision-deploy-shioaji',
        },
    )
    last = ''
    for attempt in range(HEALTH_TRIES):
        try:
            with opener(request, timeout=30) as response:
                body = json.load(response)
            if not isinstance(body, dict):
                raise ValueError('health_not_an_object')
            if spec.auth_marker_key not in body:
                raise RuntimeError('health_not_authenticated')
            return body
        except urllib.error.HTTPError as error:
            if error.code in (401, 403, 404):
                raise RuntimeError(f'health_refused:{error.code}') from None
            last = f'http_{error.code}'
        except RuntimeError:
            raise
        except (OSError, ValueError) as error:
            # Class name only: never interpolate str(error), which could carry headers or URLs.
            last = type(error).__name__
        if attempt + 1 < HEALTH_TRIES:
            sleep(HEALTH_WAIT)
    raise RuntimeError(f'{spec.service}_health_unreadable:{last}') from None


def override(value: str, now: datetime) -> str:
    """Wei's override of the trading-hours guard: wei-go-YYYYMMDD-<slug> for today's Taiwan date, else ''."""
    value = (value or '').strip()
    if not value:
        return ''
    match = OVERRIDE.match(value)
    if not match or match.group(1) != now.astimezone(TW).strftime('%Y%m%d'):
        raise RuntimeError('shioaji_submit_window_override_invalid (wei-go-YYYYMMDD-<slug>, today in Taiwan time)')
    return value


def guard_window(spec: ServiceSpec, now: datetime) -> None:
    """Block BOTH shioaji-proxy and shioaji-research during TWSE trading hours (08:30-13:31 TW) unless overridden."""
    if not in_trading_hours(now):
        return
    granted = override(os.environ.get(OVERRIDE_ENV, ''), now)
    if not granted:
        raise RuntimeError(
            f'{spec.service}_trading_hours_guard:twse_trading_hours '
            '(deploy outside 08:30-13:31 Taiwan time, or dispatch with shioaji_override)'
        )
    print(f'::warning::{spec.service} trading-hours guard overridden by {granted}', file=sys.stderr)


def decide(service_key: str, choice: str, now=None) -> dict[str, str]:
    spec = resolve_spec(service_key)
    head = git('rev-parse', 'HEAD')
    service = describe_service(spec)
    check_service(spec, service)
    reconcile_secrets(spec, service)
    revision = serving_revision(spec, service)
    health = read_health(
        spec,
        os.environ.get(APP_TOKEN_ENV, ''),
        os.environ.get(ID_TOKEN_ENV, ''),
    )
    live = source_sha(health)
    result = decision(spec, choice, head, live)
    if result['deploy'] == 'true':
        guard_window(spec, now or datetime.now(timezone.utc))
    return {**result, 'live_sha': live, 'revision': revision}


# --- build ---------------------------------------------------------------------------------------------

def build_context(spec: ServiceSpec, head: str, out: Path) -> Path:
    """The committed bytes at HEAD of the recipe, Dockerfile, and its COPY sources; nothing else."""
    patterns = inputs(spec, git('show', f'{head}:{spec.dockerfile}'))
    tracked = git('ls-tree', '-r', '--name-only', '--full-tree', head).splitlines()
    selected = sorted({path for path in tracked for pattern in patterns if copy_matches(pattern, path)})
    missing = [pattern for pattern in patterns if not any(copy_matches(pattern, path) for path in selected)]
    if missing:
        raise RuntimeError(f'{spec.service}_copy_source_not_committed:' + ','.join(missing))
    raw = subprocess.run(['git', 'archive', '--format=tar', head, '--', *selected], cwd=ROOT, check=True,
                         capture_output=True).stdout
    context = out / 'context'
    context.mkdir(parents=True)
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        for member in archive.getmembers():
            if member.isfile() and member.name in selected:
                target = context / member.name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.extractfile(member).read())
    if sorted(p.relative_to(context).as_posix() for p in context.rglob('*') if p.is_file()) != selected:
        raise RuntimeError(f'{spec.service}_context_incomplete')
    (context / '.gcloudignore').write_text('.gcloudignore\n', encoding='utf-8')
    return context


def submit_args(spec: ServiceSpec, context: Path, head: str) -> list[str]:
    return [
        'builds', 'submit', str(context),
        '--config=' + str(context / spec.recipe),
        '--substitutions=_SOURCE_SHA=' + head,
        '--region=' + BUILD_REGION,
        '--gcs-source-staging-dir=' + STAGING,
        '--async',
    ]


def built_image(spec: ServiceSpec, build_doc: dict, head: str) -> str:
    """<repo>@<digest> of a successful build of HEAD, tagged <commit>, run by the builder SA."""
    if build_doc.get('status') != 'SUCCESS':
        raise RuntimeError(f'{spec.service}_build_not_successful:' + str(build_doc.get('status')))
    if not build_doc.get('serviceAccount', '').endswith('/' + BUILDER):
        raise RuntimeError(f'{spec.service}_build_service_account_unexpected')
    if build_doc.get('substitutions', {}).get('_SOURCE_SHA') != head:
        raise RuntimeError(f'{spec.service}_build_source_mismatch')
    images = build_doc.get('results', {}).get('images', [])
    if (len(images) != 1 or images[0].get('name') != f'{spec.repo}:{head}'
            or not re.fullmatch(r'sha256:[0-9a-f]{64}', images[0].get('digest', ''))):
        raise RuntimeError(f'{spec.service}_build_image_unexpected')
    return spec.repo + '@' + images[0]['digest']


def build(service_key: str, out: Path) -> dict[str, str]:
    spec = resolve_spec(service_key)
    if out.exists():
        raise RuntimeError('output_exists_choose_new_directory')
    head = git('rev-parse', 'HEAD')
    context = build_context(spec, head, out)
    started = gc_json(*submit_args(spec, context, head), timeout=600)
    start_record = {'id': started['id'], **({'name': started['name']} if 'name' in started else {})}
    (out / 'build-start.json').write_text(json.dumps(start_record), encoding='utf-8')
    print(f'{spec.service} build {started["id"]} submitted', file=sys.stderr)
    region = build_region(started)
    with contextlib.redirect_stdout(sys.stderr):
        result = wait_for_build(out, describe=lambda: gc_json('builds', 'describe', started['id'], '--region=' + region))
    return {'image': built_image(spec, result, head)}


# --- deploy, verify, rollback --------------------------------------------------------------------------

def check_revision(spec: ServiceSpec, revision: dict, image: str) -> None:
    containers = revision['spec']['containers']
    if len(containers) != 1 or containers[0].get('image') != image or revision.get('status', {}).get('imageDigest') != image:
        raise RuntimeError(f'{spec.service}_revision_image_mismatch')
    ready = {c['type']: c['status'] for c in revision.get('status', {}).get('conditions', [])}
    if ready.get('Ready') != 'True':
        raise RuntimeError(f'{spec.service}_revision_not_ready')


def update_args(spec: ServiceSpec, image: str, suffix: str, head: str, extra_secrets: list[str]) -> list[str]:
    args = [
        'run', 'services', 'update', spec.service,
        '--region=' + REGION,
        '--image=' + image,
        '--revision-suffix=' + suffix,
        '--no-traffic',
        f'--update-labels={SOURCE_LABEL}={head},{SCHEMA_LABEL}=v1',
        '--quiet',
    ]
    if extra_secrets:
        args.append('--remove-secrets=' + ','.join(extra_secrets))
    for flag in args:
        if any(flag.startswith(bad) for bad in FORBIDDEN_UPDATE_FLAGS):
            raise RuntimeError(f'forbidden_update_flag:{flag}')
    return args


def tagged_revision_url(spec: ServiceSpec, service: dict, tag: str, revision: str) -> str:
    matches = [
        row for row in service.get('status', {}).get('traffic', [])
        if row.get('tag') == tag and row.get('revisionName') == revision
    ]
    if len(matches) != 1 or not str(matches[0].get('url') or '').startswith('https://'):
        raise RuntimeError(f'{spec.service}_tag_url_missing:{tag}:{revision}')
    return str(matches[0]['url'])


def move_traffic(spec: ServiceSpec, revision: str) -> None:
    gc('run', 'services', 'update-traffic', spec.service, '--region=' + REGION, f'--to-revisions={revision}=100',
       '--quiet', timeout=600)
    serving = serving_revision(spec, describe_service(spec))
    if serving != revision:
        raise RuntimeError(f'{spec.service}_traffic_not_moved:{serving}')


def manual_rollback_command(spec: ServiceSpec, previous: str) -> str:
    return f'gcloud run services update-traffic {spec.service} --region={REGION} --to-revisions={previous}=100'


def deploy(service_key: str, image: str, expected_revision: str, now=None, *, now_fn=None) -> dict[str, str]:
    spec = resolve_spec(service_key)
    get_now = now_fn or ((lambda: now) if now is not None else (lambda: datetime.now(timezone.utc)))
    started = get_now()
    head = git('rev-parse', 'HEAD')
    if not re.fullmatch(re.escape(spec.repo) + r'@sha256:[0-9a-f]{64}', image):
        raise RuntimeError(f'{spec.service}_image_not_digest_pinned')
    service = describe_service(spec)
    check_service(spec, service)
    extra_secrets = reconcile_secrets(spec, service)
    before = serving_revision(spec, service)
    if before != expected_revision:
        raise RuntimeError(f'{spec.service}_serving_revision_changed_since_decide:{before}')
    # Approval and the build can take hours after decide: re-check the trading-hours guard right before write.
    guard_window(spec, started)
    suffix = cd_prefix(head) + started.strftime('%m%d%H%M%S')
    revision = f'{spec.service}-{suffix}'
    gc(*update_args(spec, image, suffix, head, extra_secrets), timeout=900)
    check_revision(spec, describe_revision(spec, revision), image)
    print(f'staged {revision} (no traffic)', file=sys.stderr)
    # Expose the staged no-traffic revision via a reusable verify tag and read back its /health before cutover.
    gc('run', 'services', 'update-traffic', spec.service, '--region=' + REGION,
       f'--update-tags={VERIFY_TAG}={revision}', '--quiet', timeout=600)
    staged_service = describe_service(spec)
    if serving_revision(spec, staged_service) != before:
        raise RuntimeError(f'{spec.service}_traffic_changed_before_tag_readback')
    tag_url = tagged_revision_url(spec, staged_service, VERIFY_TAG, revision)
    tag_health = read_health(
        spec,
        os.environ.get(APP_TOKEN_ENV, ''),
        os.environ.get(ID_TOKEN_ENV, ''),
        url=tag_url,
    )
    tag_sha = source_sha(tag_health)
    if tag_sha != head:
        raise RuntimeError(f'{spec.service}_tag_health_source_sha:{tag_sha or "none"}!={head}')
    print(f'verified tag /health for {revision} ({head[:12]})', file=sys.stderr)
    # Wei 12/17 AQ: staging + tag readback can span minutes; re-check trading hours right before cutover.
    guard_window(spec, get_now())
    # Emit manual rollback command BEFORE mutating traffic so it is recorded even if cutover + auto-rollback fail.
    rollback_cmd = manual_rollback_command(spec, before)
    print(f'manual rollback command: {rollback_cmd}', file=sys.stderr)
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary, 'a', encoding='utf-8') as stream:
            stream.write(f'### {spec.service} manual rollback\n`{rollback_cmd}`\n')
    try:
        move_traffic(spec, revision)
    except BaseException as error:
        print(f'::error::{revision} did not take traffic ({type(error).__name__}); moving it back to {before}',
              file=sys.stderr)
        move_traffic(spec, before)
        raise
    return {'revision': revision}


def check_service_health(spec: ServiceSpec, health: dict) -> None:
    if spec.key == 'proxy':
        if health.get('process_poisoned') is not False:
            raise RuntimeError('shioaji-proxy_health_process_poisoned')
        if health.get('auth_configured') is not True:
            raise RuntimeError('shioaji-proxy_health_auth_not_configured')
        bar_store = health.get('bar_store')
        if not isinstance(bar_store, dict) or bar_store.get('enabled') is not True:
            raise RuntimeError('shioaji-proxy_health_bar_store_disabled')
    elif spec.key == 'research':
        if health.get('connected') is not True:
            raise RuntimeError('shioaji-research_health_disconnected')


def verify(service_key: str, expect: str, revision: str = '') -> None:
    spec = resolve_spec(service_key)
    service = describe_service(spec)
    check_service(spec, service)
    extra_secrets = reconcile_secrets(spec, service)
    if revision and extra_secrets:
        raise RuntimeError(f'{spec.service}_undeclared_secrets_present:{",".join(extra_secrets)}')
    serving = serving_revision(spec, service)
    if revision and serving != revision:
        raise RuntimeError(f'{spec.service}_serving_revision_unexpected:{serving}')
    health = read_health(
        spec,
        os.environ.get(APP_TOKEN_ENV, ''),
        os.environ.get(ID_TOKEN_ENV, ''),
    )
    actual = source_sha(health)
    if actual != expect:
        raise RuntimeError(f'{spec.service}_health_source_sha:{actual or "none"}!={expect}')
    check_service_health(spec, health)
    print(f'{spec.service} /health reports {expect} ({serving})', file=sys.stderr)


def rollback(service_key: str, previous: str) -> str:
    """After a failed or cancelled deploy / verify: traffic back to `previous` only when traffic is on
    `previous` and this commit's CD revisions. Traffic on any other revision is left alone and fails."""
    spec = resolve_spec(service_key)
    ours = f'{spec.service}-{cd_prefix(git("rev-parse", "HEAD"))}'
    serving = {
        row.get('revisionName')
        for row in describe_service(spec).get('status', {}).get('traffic', [])
        if row.get('percent')
    }
    if serving == {previous}:
        return 'unchanged'
    if not serving or any(name != previous and not str(name).startswith(ours) for name in serving):
        raise RuntimeError(f'{spec.service}_rollback_refused_traffic_on:' + ','.join(sorted(map(str, serving))))
    move_traffic(spec, previous)
    return 'moved'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='action', required=True)

    p = sub.add_parser('plan')
    p.add_argument('--service', choices=['proxy', 'research', 'all'], required=True)
    p.add_argument('--choice', choices=['changed', 'shioaji'], default='changed')

    p = sub.add_parser('decide')
    p.add_argument('--service', choices=['proxy', 'research'], required=True)
    p.add_argument('--choice', choices=['changed', 'shioaji'], default='changed')

    p = sub.add_parser('build')
    p.add_argument('--service', choices=['proxy', 'research'], required=True)
    p.add_argument('--out', type=Path, required=True)

    p = sub.add_parser('deploy')
    p.add_argument('--service', choices=['proxy', 'research'], required=True)
    p.add_argument('--image', required=True)
    p.add_argument('--expected-revision', required=True)

    p = sub.add_parser('verify')
    p.add_argument('--service', choices=['proxy', 'research'], required=True)
    p.add_argument('--expect', required=True)
    p.add_argument('--revision', default='')

    p = sub.add_parser('rollback')
    p.add_argument('--service', choices=['proxy', 'research'], required=True)
    p.add_argument('--to', required=True)

    args = parser.parse_args(argv)
    if args.action == 'verify':
        if not deploy_units.SHA.match(args.expect):
            raise SystemExit(f'::error::nothing to verify shioaji-{args.service} against ({args.expect or "empty"})')
        verify(args.service, args.expect, args.revision)
        return 0
    if args.action == 'rollback':
        print(f'shioaji-{args.service} traffic on {args.to}: {rollback(args.service, args.to)}', file=sys.stderr)
        return 0
    result = {
        'plan': lambda: plan(args.service, args.choice),
        'decide': lambda: decide(args.service, args.choice),
        'build': lambda: build(args.service, args.out),
        'deploy': lambda: deploy(args.service, args.image, args.expected_revision),
    }[args.action]()
    for key, value in result.items():
        print(f'{key}={value}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
