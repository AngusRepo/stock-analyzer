"""Production CD for the Cloud Run service stockvision-execution-gateway (deploy-controller.yml, jobs
`gateway-plan` and `gateway`; CD-GATEWAY-COVERAGE-1130).

The unit's inputs are Dockerfile.execution-gateway, every path it COPYs and cloudbuild.execution-gateway.yaml.
The live version is /health `provenance.sourceSha`, baked into the image at build time. The service is
IAM-private, so only the approved job can read it (an ID token for the gateway URL, GATEWAY_ID_TOKEN).
Confirmed point: each `Verify gateway` success uploads the artifact `gateway-confirmed` (90-day retention). The
tokenless plan reads the newest one (one artifacts list call, then its run and jobs), accepts it only from a
deploy-controller.yml push / dispatch run on main of this repository whose `gateway` job passed that step, and
asks for an approval only when that commit is not the last main commit that changed a gateway input or a later
one. An expired or missing artifact reads as unconfirmed: one extra approval, whose run records a new one;
never a missed deploy. So an unchanged gateway never holds the production-controller queue.
The gateway is a singleton broker session: decide and deploy refuse during TWSE trading hours (weekdays
08:30-13:30 Taiwan time, pre-open orders included) and while /health shows a started / connected session or
broker access enabled, unless a manual dispatch carries Wei's override (GATEWAY_SESSION_OVERRIDE=
wei-go-YYYYMMDD-<slug>, today's date). A push during those hours plans no candidate at all (no approval request).

  plan --choice changed|gateway      tokenless: prints gateway=true|false
  decide --choice changed|gateway    reads live: prints deploy=, live_sha=, gate_base=, revision= (serving revision,
                                     the rollback target)
  build --out DIR                    Cloud Build of HEAD's committed recipe and COPY sources (tag <commit>):
                                     prints image=<repo>@sha256:...
  deploy --image REF --expected-revision REV
                                     no-traffic revision of that digest, read back, then 100% traffic to it;
                                     traffic goes back to REV when the switch does not verify. prints revision=
  verify --expect SHA [--revision REV]
                                     /health of the serving gateway reports SHA (and REV serves all traffic)
  rollback --to REV                  the job's failure / cancel step: 100% traffic back to REV when traffic is on
                                     REV and this commit's CD revisions only (a no-op when already on REV)
Stdlib only: the job holding the OIDC token installs nothing. Stdout carries only `key=value` lines.
"""
from __future__ import annotations

import argparse
import contextlib
from datetime import datetime, time as clock, timedelta, timezone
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
import deploy_units  # noqa: E402  (gh, is_ancestor, SHA; the ci gate runs through its CLI)
from release_build import BUILD_REGION, STAGING, build_region, copy_matches, dockerfile_copies, wait as wait_for_build  # noqa: E402

PROJECT, PROJECT_NUMBER, REGION = 'gen-lang-client-0602998820', '530028717113', 'asia-east1'
SERVICE = 'stockvision-execution-gateway'
# The deterministic Cloud Run URL; deploy-controller.yml mints the ID token for this audience.
URL = f'https://{SERVICE}-{PROJECT_NUMBER}.{REGION}.run.app'
REPO = f'{REGION}-docker.pkg.dev/{PROJECT}/cloud-run-source-deploy/{SERVICE}'
BUILDER = f'stockvision-cloudrun-builder@{PROJECT}.iam.gserviceaccount.com'
DOCKERFILE, RECIPE = 'Dockerfile.execution-gateway', 'cloudbuild.execution-gateway.yaml'
SOURCE_LABEL, SCHEMA_LABEL = 'stockvision-source-sha', 'stockvision-provenance-schema'
SOURCE_ENV = 'STOCKVISION_SOURCE_SHA'
# The job step whose success records its run's commit as the gateway's confirmed point; a test pins it.
WORKFLOW, SYNC_JOB, SYNC_STEP = 'deploy-controller.yml', 'gateway', 'Verify gateway'
# The confirmed-point marker: uploaded by that step, read by plan (a test pins both sides).
CONFIRMED_ARTIFACT = 'gateway-confirmed'
# TWSE regular session in Taiwan time, Monday-Friday (holidays included: refusing on one is only conservative).
TW = timezone(timedelta(hours=8))
TRADING_OPEN, TRADING_CLOSE = clock(8, 30), clock(13, 30)
OVERRIDE = re.compile(r'^wei-go-(\d{8})-[a-z0-9][a-z0-9-]{1,40}$')
# min=0: the first /health may start an instance; ~3 min covers a cold start of the gateway image.
HEALTH_TRIES, HEALTH_WAIT = 18, 10


def git(*args: str) -> str:
    return subprocess.run(['git', *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


def gc(*args: str, timeout: int = 120) -> str:
    env = {**os.environ, 'CLOUDSDK_PYTHON': os.environ.get('CLOUDSDK_PYTHON', sys.executable)}
    result = subprocess.run(['gcloud', *args, '--project=' + PROJECT], capture_output=True, text=True,
                            timeout=timeout, env=env)
    if result.returncode:
        # Public logs: messages carry console / log URLs and bucket paths; keep the text, drop the links.
        detail = re.sub(r'(?:https?|gs)://\S+', '<url>', result.stderr.strip())[-500:]
        raise RuntimeError(f'gcloud {" ".join(args[:3])} failed: {detail}')
    return result.stdout


def gc_json(*args: str, timeout: int = 120) -> dict:
    return json.loads(gc(*args, '--format=json', timeout=timeout))


# --- unit inputs ---------------------------------------------------------------------------------------

def inputs(dockerfile: str) -> list[str]:
    """The recipe, the Dockerfile and every COPY source (ADD, --from and JSON form fail closed)."""
    return [DOCKERFILE, RECIPE, *(source for sources, _ in dockerfile_copies(dockerfile) for source in sources)]


def touched(changed: list[str], patterns: list[str]) -> bool:
    return any(copy_matches(pattern, path) for path in changed for pattern in patterns)


def head_inputs() -> list[str]:
    return inputs(git('show', 'HEAD:' + DOCKERFILE))


# --- plan (tokenless) and decide (approved job) -----------------------------------------------------------

def last_input_change(head: str) -> str:
    """Newest main commit (first parent: the merge, not the PR branch commit it brought in) that changed a
    gateway input ('' if none did)."""
    paths = [(':(glob)' + p) if any(c in p for c in '*?[') else p for p in inputs(git('show', f'{head}:{DOCKERFILE}'))]
    return git('log', '-1', '--first-parent', '--format=%H', head, '--', *paths)


def confirmed_sha() -> str:
    """Commit of the newest unexpired `gateway-confirmed` artifact that a trusted run produced ('' if none).
    Trusted: deploy-controller.yml, push or workflow_dispatch, on main of this repository (not a fork's run),
    and its `gateway` job passed `Verify gateway`. Any other workflow or branch could upload that name."""
    repo = os.environ['GITHUB_REPOSITORY']
    listed = deploy_units.gh(f'repos/{repo}/actions/artifacts?name={CONFIRMED_ARTIFACT}&per_page=100')['artifacts']
    for artifact in sorted(listed, key=lambda a: a.get('created_at') or '', reverse=True):
        run_id = (artifact.get('workflow_run') or {}).get('id')
        if artifact.get('expired') or artifact.get('name') != CONFIRMED_ARTIFACT or not run_id:
            continue
        run = deploy_units.gh(f'repos/{repo}/actions/runs/{run_id}')
        if (run.get('path') != f'.github/workflows/{WORKFLOW}' or run.get('head_branch') != 'main'
                or run.get('event') not in ('push', 'workflow_dispatch')
                or (run.get('repository') or {}).get('id') != (run.get('head_repository') or {}).get('id')
                or (run.get('repository') or {}).get('full_name') != repo
                or not deploy_units.SHA.match(run.get('head_sha') or '')):
            print(f'::warning::ignoring {CONFIRMED_ARTIFACT} artifact from untrusted run {run_id}', file=sys.stderr)
            continue
        jobs = deploy_units.gh(f'repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100')['jobs']
        steps = next((j.get('steps') or [] for j in jobs if j['name'] == SYNC_JOB), [])
        if any(step['name'] == SYNC_STEP and step['conclusion'] == 'success' for step in steps):
            return run['head_sha']
        print(f'::warning::ignoring {CONFIRMED_ARTIFACT} artifact of run {run_id}: {SYNC_STEP} did not pass', file=sys.stderr)
    return ''


def in_trading_hours(now: datetime) -> bool:
    local = now.astimezone(TW)
    return local.weekday() < 5 and TRADING_OPEN <= local.time() < TRADING_CLOSE


def on_main(sha: str, head: str) -> bool:
    """sha is a main commit of HEAD's history (first parent), not just an ancestor brought in by a merge."""
    return sha in git('rev-list', '--first-parent', head).split()


def plan(choice: str, now=None) -> dict[str, str]:
    """Whether the approved job should read live and decide. Asks for an approval only when the newest
    confirmed commit is not at or after the last gateway input change, and never on a push in trading hours."""
    head = git('rev-parse', 'HEAD')
    remote = git('ls-remote', 'origin', 'refs/heads/main').split()[0]
    if remote != head:
        print(f'::notice::main moved to {remote}; leaving the gateway to that run', file=sys.stderr)
        return {'gateway': 'false'}
    if choice == 'gateway':
        return {'gateway': 'true'}
    change = last_input_change(head)
    confirmed = confirmed_sha()
    if change and confirmed and (confirmed == change or deploy_units.is_ancestor(change, confirmed)) \
            and on_main(confirmed, head):
        return {'gateway': 'false'}
    if os.environ.get('GITHUB_EVENT_NAME') != 'workflow_dispatch' and in_trading_hours(now or datetime.now(timezone.utc)):
        # decide would refuse anyway; an approval request now would only hold the controller queue. The change
        # stays unconfirmed, so the first push after the close (or a dispatch) plans it.
        message = (f'gateway change {change[:12] or "(unknown)"} waits for deployment: TWSE trading hours '
                   '(08:30-13:30 Taiwan time), so this push plans no gateway deploy; the first push after the close '
                   'or a dispatch with units=gateway does')
        print('::warning::' + message, file=sys.stderr)
        summary = os.environ.get('GITHUB_STEP_SUMMARY')
        if summary:
            with open(summary, 'a', encoding='utf-8') as stream:
                stream.write(message + '\n')
        return {'gateway': 'false'}
    print(f'::notice::gateway confirmed at {confirmed[:12] or "none"}, inputs last changed at {change[:12] or "never"}; '
          'the gateway job reads its live version', file=sys.stderr)
    return {'gateway': 'true'}


def decision(choice: str, head: str, live: str) -> dict[str, str]:
    """deploy_units.monitoring_decision for the gateway: deploy when live..HEAD changes a gateway input
    (or units=gateway); a live image without a commit (built before /health reported one) deploys HEAD,
    gated from HEAD only; a live commit main never merged fails closed."""
    if live == head:
        print(f'::notice::gateway already serves {head}', file=sys.stderr)
        return {'deploy': 'false', 'gate_base': ''}
    if not live:
        print('::warning::gateway /health reports no source commit; deploying HEAD (gated from HEAD only)', file=sys.stderr)
        return {'deploy': 'true', 'gate_base': ''}
    if not deploy_units.SHA.match(live) or not deploy_units.is_ancestor(live, head):
        raise SystemExit(f'::error::gateway live version {live} is not in main history; merge it into main before deploying')
    if choice == 'changed' and not touched(git('diff', '--name-only', live, head).splitlines(), head_inputs()):
        print(f'::notice::gateway live at {live}; nothing in {live[:12]}..{head[:12]} changes it, not deploying', file=sys.stderr)
        return {'deploy': 'false', 'gate_base': ''}
    return {'deploy': 'true', 'gate_base': live}


def describe_service() -> dict:
    return gc_json('run', 'services', 'describe', SERVICE, '--region=' + REGION)


def describe_revision(name: str) -> dict:
    return gc_json('run', 'revisions', 'describe', name, '--region=' + REGION)


def serving_revision(service: dict) -> str:
    """The one revision holding all traffic (names and percents only in errors: traffic rows carry tag URLs)."""
    serving = [row for row in service.get('status', {}).get('traffic', []) if row.get('percent')]
    if len(serving) != 1 or serving[0].get('percent') != 100 or not serving[0].get('revisionName'):
        raise RuntimeError('gateway_traffic_not_on_one_revision:' + ','.join(
            f'{row.get("revisionName")}={row.get("percent")}' for row in serving))
    return serving[0]['revisionName']


def check_service(service: dict) -> None:
    """What the readback relies on: the ID token's audience is one of the service's URLs, and no service env
    overrides the commit baked into the image (it would make /health report a commit the image is not)."""
    urls = service.get('metadata', {}).get('annotations', {}).get('run.googleapis.com/urls')
    if urls and URL not in json.loads(urls):
        raise RuntimeError('gateway_url_not_a_service_url')
    for container in service['spec']['template']['spec']['containers']:
        if any(e.get('name') == SOURCE_ENV for e in container.get('env', [])):
            raise RuntimeError('gateway_service_env_overrides_the_image_source_sha')


def source_sha(health: dict) -> str:
    """/health provenance.sourceSha ('' when the image reports none)."""
    sha = str((health.get('provenance') or {}).get('sourceSha') or '')
    return sha if deploy_units.SHA.match(sha) else ''


def read_health(token: str, *, opener=urllib.request.urlopen, sleep=time.sleep) -> dict:
    """The gateway's /health. Unreadable fails closed: a gateway whose /health CD cannot read is one whose
    deploy it cannot verify either."""
    if not token:
        raise RuntimeError('gateway_id_token_missing')
    request = urllib.request.Request(URL + '/health', headers={
        'Authorization': 'Bearer ' + token, 'Cache-Control': 'no-cache', 'User-Agent': 'stockvision-deploy-gateway'})
    last = ''
    for attempt in range(HEALTH_TRIES):
        try:
            with opener(request, timeout=30) as response:
                body = json.load(response)
            if not isinstance(body, dict):
                raise ValueError('health_not_an_object')
            return body
        except urllib.error.HTTPError as error:
            if error.code in (401, 403, 404):
                # 403: stockvision-cd-deployer lacks run.routes.invoke on the gateway (or ingress is not "all").
                raise RuntimeError(f'gateway_health_refused:{error.code}') from None
            last = f'http_{error.code}'
        except (OSError, ValueError) as error:  # cold start, timeout, reset, a non-JSON answer
            last = type(error).__name__
        if attempt + 1 < HEALTH_TRIES:
            sleep(HEALTH_WAIT)
    raise RuntimeError(f'gateway_health_unreadable:{last}')


def override(value: str, now: datetime) -> str:
    """Wei's override of the session guard: wei-go-YYYYMMDD-<slug> for today's Taiwan date, else ''."""
    value = (value or '').strip()
    if not value:
        return ''
    match = OVERRIDE.match(value)
    if not match or match.group(1) != now.astimezone(TW).strftime('%Y%m%d'):
        raise RuntimeError('gateway_session_override_invalid (wei-go-YYYYMMDD-<slug>, today in Taiwan time)')
    return value


def session_risks(health: dict, now: datetime) -> list[str]:
    """Why replacing the gateway now could drop broker callbacks or run two sessions / reconcilers at once
    (traffic moves while the old instance still runs)."""
    risks = []
    if in_trading_hours(now):
        risks.append('twse_trading_hours')
    state = health.get('gateway') if isinstance(health.get('gateway'), dict) else {}
    for key in ('started', 'connected'):
        if state.get(key):
            risks.append('broker_session_' + key)
    for key in ('live_submit_enabled', 'shadow_broker_read_enabled'):
        if health.get(key):
            risks.append(key)
    return risks


def guard_session(health: dict, now: datetime) -> None:
    risks = session_risks(health, now)
    if not risks:
        return
    granted = override(os.environ.get('GATEWAY_SESSION_OVERRIDE', ''), now)
    if not granted:
        raise RuntimeError('gateway_session_guard:' + ','.join(risks)
                           + ' (deploy outside 08:30-13:30 Taiwan time with no broker session, or dispatch with gateway_override)')
    print(f'::warning::gateway session guard overridden by {granted}: ' + ','.join(risks), file=sys.stderr)


def decide(choice: str, now=None) -> dict[str, str]:
    head = git('rev-parse', 'HEAD')
    service = describe_service()
    check_service(service)
    revision = serving_revision(service)
    health = read_health(os.environ.get('GATEWAY_ID_TOKEN', ''))
    live = source_sha(health)
    result = decision(choice, head, live)
    if result['deploy'] == 'true':
        guard_session(health, now or datetime.now(timezone.utc))
    return {**result, 'live_sha': live, 'revision': revision}


# --- build -----------------------------------------------------------------------------------------------

def build_context(head: str, out: Path) -> Path:
    """The committed bytes at HEAD of the recipe, the Dockerfile and its COPY sources; nothing else is uploaded."""
    patterns = inputs(git('show', f'{head}:{DOCKERFILE}'))
    tracked = git('ls-tree', '-r', '--name-only', '--full-tree', head).splitlines()
    selected = sorted({path for path in tracked for pattern in patterns if copy_matches(pattern, path)})
    missing = [pattern for pattern in patterns if not any(copy_matches(pattern, path) for path in selected)]
    if missing:
        raise RuntimeError('gateway_copy_source_not_committed:' + ','.join(missing))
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
        raise RuntimeError('gateway_context_incomplete')
    (context / '.gcloudignore').write_text('.gcloudignore\n', encoding='utf-8')
    return context


def submit_args(context: Path, head: str) -> list[str]:
    return ['builds', 'submit', str(context), '--config=' + str(context / RECIPE),
            '--substitutions=_SOURCE_SHA=' + head, '--region=' + BUILD_REGION,
            '--gcs-source-staging-dir=' + STAGING, '--async']


def built_image(build: dict, head: str) -> str:
    """<repo>@<digest> of a successful build of HEAD, tagged <commit>, run by the builder SA."""
    if build.get('status') != 'SUCCESS':
        raise RuntimeError('gateway_build_not_successful:' + str(build.get('status')))
    if not build.get('serviceAccount', '').endswith('/' + BUILDER):
        raise RuntimeError('gateway_build_service_account_unexpected')
    if build.get('substitutions', {}).get('_SOURCE_SHA') != head:
        raise RuntimeError('gateway_build_source_mismatch')
    images = build.get('results', {}).get('images', [])
    if (len(images) != 1 or images[0].get('name') != f'{REPO}:{head}'
            or not re.fullmatch(r'sha256:[0-9a-f]{64}', images[0].get('digest', ''))):
        raise RuntimeError('gateway_build_image_unexpected')
    return REPO + '@' + images[0]['digest']


def build(out: Path) -> dict[str, str]:
    if out.exists():
        raise RuntimeError('output_exists_choose_new_directory')
    head = git('rev-parse', 'HEAD')
    context = build_context(head, out)
    started = gc_json(*submit_args(context, head), timeout=600)
    start_record = {'id': started['id'], **({'name': started['name']} if 'name' in started else {})}
    (out / 'build-start.json').write_text(json.dumps(start_record), encoding='utf-8')
    print(f'build {started["id"]} submitted', file=sys.stderr)
    region = build_region(started)
    with contextlib.redirect_stdout(sys.stderr):  # its status lines must not reach $GITHUB_OUTPUT
        result = wait_for_build(out, describe=lambda: gc_json('builds', 'describe', started['id'], '--region=' + region))
    return {'image': built_image(result, head)}


# --- deploy, verify, rollback ----------------------------------------------------------------------------

def check_revision(revision: dict, image: str) -> None:
    containers = revision['spec']['containers']
    if len(containers) != 1 or containers[0].get('image') != image or revision.get('status', {}).get('imageDigest') != image:
        raise RuntimeError('gateway_revision_image_mismatch')
    ready = {c['type']: c['status'] for c in revision.get('status', {}).get('conditions', [])}
    if ready.get('Ready') != 'True':
        raise RuntimeError('gateway_revision_not_ready')


def move_traffic(revision: str) -> None:
    gc('run', 'services', 'update-traffic', SERVICE, '--region=' + REGION, f'--to-revisions={revision}=100',
       '--quiet', timeout=600)
    serving = serving_revision(describe_service())
    if serving != revision:
        raise RuntimeError(f'gateway_traffic_not_moved:{serving}')


def cd_prefix(head: str) -> str:
    return 'cd-' + head[:12] + '-'


def deploy(image: str, expected_revision: str, now=None) -> dict[str, str]:
    head = git('rev-parse', 'HEAD')
    if not re.fullmatch(re.escape(REPO) + r'@sha256:[0-9a-f]{64}', image):
        raise RuntimeError('gateway_image_not_digest_pinned')
    service = describe_service()
    check_service(service)
    before = serving_revision(service)
    if before != expected_revision:
        raise RuntimeError(f'gateway_serving_revision_changed_since_decide:{before}')
    # Approval and the build can take hours after decide: re-check the session right before the first write.
    guard_session(read_health(os.environ.get('GATEWAY_ID_TOKEN', '')), now or datetime.now(timezone.utc))
    suffix = cd_prefix(head) + (now or datetime.now(timezone.utc)).strftime('%m%d%H%M%S')
    revision = f'{SERVICE}-{suffix}'
    # Image and source labels only: every other setting (env, secrets, scaling, SA, ingress) stays the template's.
    gc('run', 'services', 'update', SERVICE, '--region=' + REGION, '--image=' + image, '--revision-suffix=' + suffix,
       '--no-traffic', f'--update-labels={SOURCE_LABEL}={head},{SCHEMA_LABEL}=v1', '--quiet', timeout=900)
    check_revision(describe_revision(revision), image)
    print(f'staged {revision} (no traffic)', file=sys.stderr)
    try:
        move_traffic(revision)
    except BaseException as error:
        print(f'::error::{revision} did not take traffic ({type(error).__name__}); moving it back to {before}', file=sys.stderr)
        move_traffic(before)
        raise
    return {'revision': revision}


def verify(expect: str, revision: str = '') -> None:
    service = describe_service()
    serving = serving_revision(service)
    if revision and serving != revision:
        raise RuntimeError(f'gateway_serving_revision_unexpected:{serving}')
    actual = source_sha(read_health(os.environ.get('GATEWAY_ID_TOKEN', '')))
    if actual != expect:
        raise RuntimeError(f'gateway_health_source_sha:{actual or "none"}!={expect}')
    print(f'gateway /health reports {expect} ({serving})', file=sys.stderr)


def rollback(previous: str) -> str:
    """After a failed or cancelled deploy / verify: traffic back to `previous` when it is on `previous` and this
    commit's CD revisions only. Traffic on any other revision (a manual move) is left alone and fails."""
    ours = f'{SERVICE}-{cd_prefix(git("rev-parse", "HEAD"))}'
    serving = {row.get('revisionName') for row in describe_service().get('status', {}).get('traffic', []) if row.get('percent')}
    if serving == {previous}:
        return 'unchanged'
    if not serving or any(name != previous and not str(name).startswith(ours) for name in serving):
        raise RuntimeError('gateway_rollback_refused_traffic_on:' + ','.join(sorted(map(str, serving))))
    move_traffic(previous)
    return 'moved'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='action', required=True)
    for name in ('plan', 'decide'):
        sub.add_parser(name).add_argument('--choice', choices=['changed', 'gateway'], default='changed')
    sub.add_parser('build').add_argument('--out', type=Path, required=True)
    p = sub.add_parser('deploy')
    p.add_argument('--image', required=True)
    p.add_argument('--expected-revision', required=True)
    p = sub.add_parser('verify')
    p.add_argument('--expect', required=True)
    p.add_argument('--revision', default='')
    sub.add_parser('rollback').add_argument('--to', required=True)
    args = parser.parse_args(argv)
    if args.action == 'verify':
        if not deploy_units.SHA.match(args.expect):
            raise SystemExit(f'::error::nothing to verify the gateway against ({args.expect or "empty"})')
        verify(args.expect, args.revision)
        return 0
    if args.action == 'rollback':
        print(f'gateway traffic on {args.to}: {rollback(args.to)}', file=sys.stderr)
        return 0
    result = {'plan': lambda: plan(args.choice), 'decide': lambda: decide(args.choice),
              'build': lambda: build(args.out),
              'deploy': lambda: deploy(args.image, args.expected_revision)}[args.action]()
    for key, value in result.items():
        print(f'{key}={value}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
