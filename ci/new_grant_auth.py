"""Read and verify GitHub Actions `new-grant` environment approval comments (Card #192 PR-1).

Uses Python stdlib (`urllib.request`) only — no third-party HTTP dependencies.
Reuses `validate_authorization_bytes` from `ci/repin_release.py` so verbatim authorization rules
have a single owner.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Callable
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
for _entry in (str(ROOT / 'ci'), str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import release_admission as admission  # noqa: E402
from repin_release import RepinError, validate_authorization_bytes  # noqa: E402

DEFAULT_REPO = 'AngusRepo/stock-analyzer'
DEFAULT_ENVIRONMENT = 'new-grant'
DEFAULT_APPROVERS = ('AngusRepo',)
REPIN_WORKFLOW_PATH = '.github/workflows/repin.yml'
TRAILER_RE = re.compile(r'^(Repin-[A-Za-z0-9-]+):[ \t]+(.+)$')
HEX64_RE = re.compile(r'^[0-9a-f]{64}$')
HEX40_RE = re.compile(r'^[0-9a-f]{40}$')
RELEASE_ID_RE = re.compile(r'^[a-z0-9][a-z0-9-]{5,90}$')


class AuthError(RuntimeError):
    """Fail-closed error whose `code` is printed on stderr line 1."""

    def __init__(self, code: str, detail: str = '') -> None:
        self.code = code
        self.detail = detail
        super().__init__(f'{code}: {detail}' if detail else code)


def parse_approvers(raw: str | None = None) -> set[str]:
    text = os.environ.get('NEW_GRANT_APPROVERS', '') if raw is None else raw
    items = {part.strip() for part in text.split(',') if part.strip()}
    return items or set(DEFAULT_APPROVERS)


def default_github_get(path: str, token: str) -> Any:
    url = 'https://api.github.com' + path
    req = urllib.request.Request(
        url,
        headers={
            'Authorization': f'Bearer {token}',
            'Accept': 'application/vnd.github+json',
            'X-GitHub-Api-Version': '2022-11-28',
            'User-Agent': 'stockvision-new-grant-auth/1.0',
        },
        method='GET',
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode('utf-8'))
    except urllib.error.HTTPError as exc:
        raise AuthError('github_api_http_error', f'status={exc.code} path={path}') from None
    except urllib.error.URLError as exc:
        raise AuthError('github_api_transport_error', str(exc.reason)) from None


def _require_token(token: str | None = None) -> str:
    value = (token if token is not None else os.environ.get('GH_TOKEN', '')).strip()
    if not value:
        raise AuthError('gh_token_missing')
    return value


def select_unique_approval(
    approvals: Any,
    *,
    environment: str,
    approvers: set[str],
) -> dict[str, Any]:
    """Select the unique approved review for `environment` by an allowed approver."""
    if not isinstance(approvals, list) or not approvals:
        raise AuthError('approval_not_unique', 'count=0')

    env_matches = [
        item for item in approvals
        if isinstance(item, dict)
        and any(
            isinstance(env_obj, dict) and env_obj.get('name') == environment
            for env_obj in (item.get('environments') or [])
        )
    ]
    if not env_matches:
        raise AuthError('approval_environment_mismatch', f'expected={environment}')

    approved_matches = [item for item in env_matches if item.get('state') == 'approved']
    if not approved_matches:
        states = sorted({str(item.get('state') or '') for item in env_matches})
        raise AuthError('approval_not_approved', f'states={",".join(states)}')

    approver_matches = [
        item for item in approved_matches
        if isinstance(item.get('user'), dict) and item['user'].get('login') in approvers
    ]
    if not approver_matches:
        logins = sorted({str((item.get('user') or {}).get('login') or '') for item in approved_matches})
        raise AuthError('approval_approver_not_allowed', f'logins={",".join(logins)}')

    if len(approver_matches) != 1:
        raise AuthError('approval_not_unique', f'count={len(approver_matches)}')
    return approver_matches[0]


def validate_approval_comment(comment: Any, *, release_id: str) -> tuple[bytes, str]:
    if not isinstance(release_id, str) or not RELEASE_ID_RE.fullmatch(release_id):
        raise AuthError('release_id_invalid')
    if not isinstance(comment, str):
        raise AuthError('authorization_not_verbatim', 'comment_not_string')
    raw = comment.encode('utf-8')
    try:
        raw_bytes, text = validate_authorization_bytes(raw)
    except RepinError as exc:
        raise AuthError(exc.code, exc.detail) from None
    # SPEC §5.3: approval comment must explicitly name this release_id (not a bare 'ok' or different release).
    if not re.search(rf'(?<![a-z0-9-]){re.escape(release_id)}(?![a-z0-9-])', text):
        raise AuthError('authorization_missing_release_id', f'expected={release_id}')
    return raw_bytes, text


def read_approval(
    *,
    run_id: str,
    release_id: str,
    environment: str = DEFAULT_ENVIRONMENT,
    out: Path,
    run_attempt: str = '1',
    repo: str = DEFAULT_REPO,
    approvers: set[str] | None = None,
    token: str | None = None,
    github_get: Callable[[str, str], Any] = default_github_get,
) -> dict[str, Any]:
    tok = _require_token(token)
    if not isinstance(release_id, str) or not RELEASE_ID_RE.fullmatch(release_id):
        raise AuthError('release_id_invalid')
    allowed = approvers if approvers is not None else parse_approvers()
    approvals = github_get(f'/repos/{repo}/actions/runs/{run_id}/approvals', tok)
    selected = select_unique_approval(approvals, environment=environment, approvers=allowed)
    raw_bytes, _text = validate_approval_comment(selected.get('comment'), release_id=release_id)
    auth_sha = hashlib.sha256(raw_bytes).hexdigest()

    out.mkdir(parents=True, exist_ok=True)
    # Write raw bytes verbatim without adding or stripping any newline.
    (out / 'authorization.txt').write_bytes(raw_bytes)
    (out / 'authorization.sha256').write_text(auth_sha + '\n', encoding='utf-8', newline='\n')
    meta = {
        'run_id': str(run_id),
        'run_attempt': str(run_attempt),
        'release_id': release_id,
        'approver': str((selected.get('user') or {}).get('login') or ''),
        'environment': environment,
        'authorization_sha256': auth_sha,
    }
    (out / 'approval.json').write_text(
        json.dumps(meta, ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8',
        newline='\n',
    )
    return meta


def _git(source: Path, *args: str, raw: bool = False) -> Any:
    proc = subprocess.run(
        ['git', '-C', str(source), *args],
        capture_output=True,
        check=False,
        timeout=60,
    )
    if proc.returncode != 0:
        stderr = proc.stderr.decode('utf-8', errors='replace').strip()
        raise AuthError('git_command_failed', f'args={" ".join(args)} stderr={stderr}')
    return proc.stdout if raw else proc.stdout.decode('utf-8').strip()


def parse_repin_trailers(commit_message: str) -> dict[str, str]:
    trailers: dict[str, str] = {}
    for line in commit_message.splitlines():
        match = TRAILER_RE.match(line.strip())
        if match:
            trailers[match.group(1)] = match.group(2).strip()
    return trailers


def find_latest_repin_commit(source: Path, live: str, head: str) -> tuple[str, dict[str, str]]:
    revs_out = _git(source, 'log', '--format=%H', f'{live}..{head}')
    for rev in [r for r in revs_out.splitlines() if r.strip()]:
        msg = _git(source, 'show', '-s', '--format=%B', rev)
        trailers = parse_repin_trailers(msg)
        if 'Repin-Approval-Run' in trailers:
            return rev, trailers
    raise AuthError('repin_approval_trailer_missing')


def verify_head(
    *,
    source: Path,
    live: str,
    head: str = 'HEAD',
    environment: str = DEFAULT_ENVIRONMENT,
    repo: str = DEFAULT_REPO,
    approvers: set[str] | None = None,
    token: str | None = None,
    github_get: Callable[[str, str], Any] = default_github_get,
) -> dict[str, Any]:
    tok = _require_token(token)
    allowed = approvers if approvers is not None else parse_approvers()

    repin_commit, trailers = find_latest_repin_commit(source, live, head)
    for rel in admission.MANIFEST_PATHS:
        commit_blob = _git(source, 'rev-parse', f'{repin_commit}:{rel}')
        head_blob = _git(source, 'rev-parse', f'{head}:{rel}')
        if commit_blob != head_blob:
            raise AuthError('head_manifests_not_from_ci_repin', f'path={rel}')

    run_spec = trailers.get('Repin-Approval-Run', '')
    parts = run_spec.split('/', 1)
    run_id = parts[0].strip()
    run_attempt = parts[1].strip() if len(parts) == 2 else '1'
    if not run_id.isdigit():
        raise AuthError('repin_approval_run_invalid', f'value={run_spec}')

    trailer_auth_sha = trailers.get('Repin-Authorization-Sha256', '')
    if not HEX64_RE.fullmatch(trailer_auth_sha):
        raise AuthError('authorization_trailer_sha_mismatch', 'invalid_trailer_hex')

    trailer_bundle_sha = trailers.get('Repin-Bundle-Sha256', '')
    if not HEX64_RE.fullmatch(trailer_bundle_sha):
        raise AuthError('bundle_trailer_sha_invalid', 'invalid_bundle_hex')

    # SPEC §5.1: bind approval to exact PR head commit and release id (rejects replay across commits & squash merges).
    trailer_head = trailers.get('Repin-Head', '')
    if not HEX40_RE.fullmatch(trailer_head):
        raise AuthError('approval_not_bound_to_commit', 'repin_head_trailer_invalid')

    trailer_release_id = trailers.get('Repin-Release-Id', '')
    if not RELEASE_ID_RE.fullmatch(trailer_release_id):
        raise AuthError('approval_not_bound_to_commit', 'repin_release_id_trailer_invalid')

    parents_tokens = _git(source, 'rev-list', '--parents', '-n', '1', repin_commit).split()
    parents = parents_tokens[1:]
    if len(parents) != 1 or parents[0] != trailer_head:
        raise AuthError('approval_not_bound_to_commit', 'repin_commit_parent_mismatch')

    head_behavior_raw = _git(source, 'show', f'{head}:{admission.MANIFEST_PATHS[0]}', raw=True)
    try:
        head_behavior = json.loads(head_behavior_raw.decode('utf-8'))
    except Exception:
        raise AuthError('head_behavior_manifest_invalid') from None
    expected_grant_key = admission.GRANT_PREFIX + trailer_release_id
    if head_behavior.get('runtime_admission') != expected_grant_key:
        raise AuthError('approval_not_bound_to_commit', 'release_id_manifest_mismatch')

    run_info = github_get(f'/repos/{repo}/actions/runs/{run_id}', tok)
    if not isinstance(run_info, dict):
        raise AuthError('repin_run_invalid')
    if run_info.get('path') != REPIN_WORKFLOW_PATH:
        raise AuthError('repin_run_workflow_mismatch', f'path={run_info.get("path")}')
    if run_info.get('event') != 'workflow_run':
        raise AuthError('repin_run_event_mismatch', f'event={run_info.get("event")}')
    if run_info.get('conclusion') != 'success':
        raise AuthError('repin_run_not_succeeded', f'conclusion={run_info.get("conclusion")}')
    run_repo = (run_info.get('repository') or {}).get('full_name')
    if run_repo != repo:
        raise AuthError('repin_run_repo_mismatch', f'repo={run_repo}')

    raw_title = run_info.get('display_title')
    if raw_title is None:
        raw_title = run_info.get('name')
    run_title = raw_title.strip() if isinstance(raw_title, str) else ''
    if run_title != f'repin {trailer_head}':
        raise AuthError('approval_not_bound_to_commit', 'run_title_head_mismatch')

    approvals = github_get(f'/repos/{repo}/actions/runs/{run_id}/approvals', tok)
    selected = select_unique_approval(approvals, environment=environment, approvers=allowed)
    comment_bytes, _comment_text = validate_approval_comment(
        selected.get('comment'),
        release_id=trailer_release_id,
    )

    manifest_auth = head_behavior.get('authorization')
    if not isinstance(manifest_auth, str) or manifest_auth.encode('utf-8') != comment_bytes:
        raise AuthError('authorization_differs_from_approval')

    computed_sha = hashlib.sha256(comment_bytes).hexdigest()
    if trailer_auth_sha != computed_sha:
        raise AuthError('authorization_trailer_sha_mismatch')

    trailer_live = trailers.get('Repin-Live', '')
    if trailer_live and not HEX40_RE.fullmatch(trailer_live):
        raise AuthError('repin_live_trailer_invalid')

    return {
        'verified': True,
        'repin_commit': repin_commit,
        'repin_head': trailer_head,
        'release_id': trailer_release_id,
        'run_id': run_id,
        'run_attempt': run_attempt,
        'approver': str((selected.get('user') or {}).get('login') or ''),
        'authorization_sha256': computed_sha,
        'bundle_sha256': trailer_bundle_sha,
        'live_trailer': trailer_live,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = parser.add_subparsers(dest='command', required=True)

    p_read = sub.add_parser('read', allow_abbrev=False)
    p_read.add_argument('--run-id', required=True)
    p_read.add_argument('--release-id', required=True)
    p_read.add_argument('--run-attempt', default=os.environ.get('GITHUB_RUN_ATTEMPT', '1'))
    p_read.add_argument('--environment', default=DEFAULT_ENVIRONMENT)
    p_read.add_argument('--out', type=Path, required=True)
    p_read.add_argument('--repo', default=DEFAULT_REPO)

    p_verify = sub.add_parser('verify-head', allow_abbrev=False)
    p_verify.add_argument('--live', required=True)
    p_verify.add_argument('--head', default='HEAD')
    p_verify.add_argument('--source', type=Path, default=Path('.'))
    p_verify.add_argument('--environment', default=DEFAULT_ENVIRONMENT)
    p_verify.add_argument('--repo', default=DEFAULT_REPO)
    return parser


def main(
    argv: list[str] | None = None,
    *,
    github_get: Callable[[str, str], Any] = default_github_get,
) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == 'read':
            result = read_approval(
                run_id=args.run_id,
                release_id=args.release_id,
                run_attempt=args.run_attempt,
                environment=args.environment,
                out=args.out,
                repo=args.repo,
                github_get=github_get,
            )
        else:
            result = verify_head(
                source=args.source,
                live=args.live,
                head=args.head,
                environment=args.environment,
                repo=args.repo,
                github_get=github_get,
            )
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except AuthError as exc:
        print(exc.code, file=sys.stderr)
        if exc.detail:
            print(exc.detail, file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
