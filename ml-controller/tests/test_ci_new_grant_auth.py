"""Unit tests for ci/new_grant_auth.py (Card #192 PR-1 + PR A §5.1 / §5.3 / §5.5).

All GitHub API calls are injected fakes; 0 cloud or network calls.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
for _entry in (str(ROOT / 'ci'), str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import new_grant_auth as auth  # noqa: E402
import release_admission as admission  # noqa: E402

RELEASE_ID = 'train-20261216'
AUTH_ZH = f'go，{RELEASE_ID} re-pin＋push＋開 PR＋merge 部署（Recommended）'
BEHAVIOR_REL, SOURCE_REL = admission.MANIFEST_PATHS
BUNDLE_SHA = 'a' * 64


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _approval(
    *,
    state: str = 'approved',
    env_name: str = 'new-grant',
    login: str = 'AngusRepo',
    comment: str = AUTH_ZH,
) -> dict[str, Any]:
    return {
        'state': state,
        'comment': comment,
        'user': {'login': login},
        'environments': [{'id': 1, 'name': env_name}],
    }


def _make_run_info(
    *,
    pr_head_sha: str,
    path: str = '.github/workflows/repin.yml',
    event: str = 'workflow_run',
    conclusion: str = 'success',
    repo_full_name: str = 'AngusRepo/stock-analyzer',
    display_title: str | None = None,
    name: str | None = None,
) -> dict[str, Any]:
    info: dict[str, Any] = {
        'id': 987654,
        'path': path,
        'event': event,
        'conclusion': conclusion,
        'repository': {'full_name': repo_full_name},
        'display_title': f'repin {pr_head_sha}' if display_title is None else display_title,
        'name': f'repin {pr_head_sha}' if name is None else name,
    }
    return info


def test_read_preserves_utf8_cjk_comment_verbatim_and_omits_raw_text_from_approval_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    monkeypatch.delenv('NEW_GRANT_APPROVERS', raising=False)
    out = tmp_path / 'auth-out'

    def fake_get(path: str, token: str) -> Any:
        assert path == '/repos/AngusRepo/stock-analyzer/actions/runs/12345/approvals'
        assert token == 'fake-token'
        return [_approval(comment=AUTH_ZH)]

    rc = auth.main(
        [
            'read',
            '--run-id', '12345',
            '--release-id', RELEASE_ID,
            '--run-attempt', '2',
            '--environment', 'new-grant',
            '--out', str(out),
        ],
        github_get=fake_get,
    )
    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert (out / 'authorization.txt').read_bytes() == AUTH_ZH.encode('utf-8')
    expected_sha = _sha(AUTH_ZH.encode('utf-8'))
    assert (out / 'authorization.sha256').read_text(encoding='utf-8').strip() == expected_sha
    approval_json = (out / 'approval.json').read_text(encoding='utf-8')
    assert AUTH_ZH not in approval_json
    assert AUTH_ZH not in captured.out
    meta = json.loads(approval_json)
    assert meta == {
        'run_id': '12345',
        'run_attempt': '2',
        'release_id': RELEASE_ID,
        'approver': 'AngusRepo',
        'environment': 'new-grant',
        'authorization_sha256': expected_sha,
    }


@pytest.mark.parametrize(
    ('approvals', 'expected_code'),
    [
        ([], 'approval_not_unique'),
        ([_approval(), _approval()], 'approval_not_unique'),
        ([_approval(state='rejected')], 'approval_not_approved'),
        ([_approval(env_name='production')], 'approval_environment_mismatch'),
        ([_approval(login='outsider-bot')], 'approval_approver_not_allowed'),
    ],
)
def test_read_rejects_invalid_approval_set_with_distinct_codes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, approvals, expected_code
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    monkeypatch.setenv('NEW_GRANT_APPROVERS', 'AngusRepo')
    out = tmp_path / 'auth-bad'

    rc = auth.main(
        ['read', '--run-id', '12345', '--release-id', RELEASE_ID, '--environment', 'new-grant', '--out', str(out)],
        github_get=lambda _p, _t: approvals,
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err.splitlines()[0] == expected_code
    assert not (out / 'authorization.txt').exists()


@pytest.mark.parametrize('bad_comment', ['', AUTH_ZH + '\n', AUTH_ZH + '\r\n', ' ' + AUTH_ZH, AUTH_ZH + ' '])
def test_read_rejects_non_verbatim_comment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, bad_comment: str
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    out = tmp_path / 'auth-non-verbatim'

    rc = auth.main(
        ['read', '--run-id', '12345', '--release-id', RELEASE_ID, '--environment', 'new-grant', '--out', str(out)],
        github_get=lambda _p, _t: [_approval(comment=bad_comment)],
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err.splitlines()[0] == 'authorization_not_verbatim'


@pytest.mark.parametrize(
    'missing_rid_comment',
    [
        'ok',
        'go, approved',
        f'go，{RELEASE_ID}-v2 re-pin',
        f'go，old-{RELEASE_ID} re-pin',
        'go，train-20261215 re-pin',
    ],
)
def test_read_rejects_comment_missing_exact_release_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, missing_rid_comment: str
) -> None:
    """SPEC §5.3: bare 'ok', wrong release id, or prefix-colliding release id MUST fail closed."""
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    out = tmp_path / 'auth-missing-rid'

    rc = auth.main(
        ['read', '--run-id', '12345', '--release-id', RELEASE_ID, '--environment', 'new-grant', '--out', str(out)],
        github_get=lambda _p, _t: [_approval(comment=missing_rid_comment)],
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err.splitlines()[0] == 'authorization_missing_release_id'
    assert not (out / 'authorization.txt').exists()


def _make_verify_repo(
    tmp_path: Path,
    *,
    manifest_auth: str = AUTH_ZH,
    manifest_runtime_admission: str = admission.GRANT_PREFIX + RELEASE_ID,
    trailer_auth_sha: str | None = None,
    trailer_bundle_sha: str = BUNDLE_SHA,
    trailer_head: str | None = None,
    omit_trailer_head: bool = False,
    trailer_release_id: str | None = RELEASE_ID,
    omit_trailer_release_id: bool = False,
    modify_manifest_after_repin: bool = False,
    merge_style: str = 'direct',
) -> tuple[Path, str, str]:
    """Build a test git repo with live baseline -> PR head commit -> repin commit (+ optional merge).

    Returns (repo, live_sha, pr_head_sha).
    """
    repo = tmp_path / 'repo'
    repo.mkdir(parents=True, exist_ok=True)
    for cmd in (
        ('init', '-q', '-b', 'main'),
        ('config', 'user.email', 'test@example.com'),
        ('config', 'user.name', 'Test'),
        ('config', 'core.autocrlf', 'false'),
    ):
        _git(repo, *cmd)

    def write(rel: str, text: str) -> None:
        p = repo / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding='utf-8', newline='\n')

    write(BEHAVIOR_REL, json.dumps({'authorization': 'old auth', 'runtime_admission': admission.GRANT_PREFIX + 'old-20261201'}, indent=2) + '\n')
    write(SOURCE_REL, json.dumps({'execution_owner_version': 'native-paper-v1:' + '0' * 64}, indent=2) + '\n')
    write('ml-controller/services/feature.py', 'v = 1\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'live baseline')
    live_sha = _git(repo, 'rev-parse', 'HEAD')

    if merge_style in ('merge-commit', 'squash'):
        _git(repo, 'checkout', '-qb', 'feat/pr-change')

    # PR change commit (the commit Wei approved in repin.yml)
    write('ml-controller/services/feature.py', 'v = 2\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'PR feature change')
    pr_head_sha = _git(repo, 'rev-parse', 'HEAD')

    # Re-pin commit whose unique parent is pr_head_sha
    write(BEHAVIOR_REL, json.dumps({'authorization': manifest_auth, 'runtime_admission': manifest_runtime_admission}, indent=2) + '\n')
    write(SOURCE_REL, json.dumps({'execution_owner_version': 'native-paper-v1:' + '1' * 64}, indent=2) + '\n')
    _git(repo, 'add', '-A')
    auth_sha = trailer_auth_sha if trailer_auth_sha is not None else _sha(AUTH_ZH.encode('utf-8'))
    eff_head = pr_head_sha if trailer_head is None else trailer_head
    lines = [
        f'chore(release): re-pin native identity {RELEASE_ID}',
        '',
        'Repin-Approval-Run: 987654/1',
        f'Repin-Authorization-Sha256: {auth_sha}',
        f'Repin-Bundle-Sha256: {trailer_bundle_sha}',
        f'Repin-Live: {live_sha}',
    ]
    if not omit_trailer_head:
        lines.append(f'Repin-Head: {eff_head}')
    if not omit_trailer_release_id and trailer_release_id is not None:
        lines.append(f'Repin-Release-Id: {trailer_release_id}')
    msg = '\n'.join(lines) + '\n'
    _git(repo, 'commit', '-qm', msg)

    if merge_style == 'merge-commit':
        _git(repo, 'checkout', '-q', 'main')
        _git(repo, 'merge', '--no-ff', '-qm', 'Merge PR #999', 'feat/pr-change')
    elif merge_style == 'squash':
        # Squash merge collapses PR feature + repin into a single commit whose parent is live_sha (!= pr_head_sha)
        _git(repo, 'checkout', '-q', 'main')
        _git(repo, 'merge', '--squash', '-q', 'feat/pr-change')
        _git(repo, 'commit', '-qm', msg)

    if modify_manifest_after_repin:
        write(BEHAVIOR_REL, json.dumps({'authorization': manifest_auth, 'runtime_admission': 'tampered'}, indent=2) + '\n')
        _git(repo, 'commit', '-qam', 'tamper manifest after repin')

    return repo, live_sha, pr_head_sha


@pytest.mark.parametrize('merge_style', ['direct', 'merge-commit'])
def test_verify_head_happy_path_direct_and_merge_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, merge_style: str
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    monkeypatch.setenv('NEW_GRANT_APPROVERS', 'AngusRepo')
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path, merge_style=merge_style)

    def fake_get(path: str, _tok: str) -> Any:
        if path.endswith('/runs/987654'):
            return _make_run_info(pr_head_sha=pr_head_sha)
        if path.endswith('/runs/987654/approvals'):
            return [_approval(comment=AUTH_ZH)]
        raise AssertionError(f'unexpected path {path}')

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    captured = capsys.readouterr()
    assert rc == 0, captured.err
    payload = json.loads(captured.out)
    assert payload['verified'] is True
    assert payload['run_id'] == '987654'
    assert payload['repin_head'] == pr_head_sha
    assert payload['release_id'] == RELEASE_ID
    assert payload['bundle_sha256'] == BUNDLE_SHA
    assert AUTH_ZH not in captured.out


def test_verify_head_rejects_squash_merge_with_approval_not_bound_to_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """SPEC §5.1: squash merge loses PR head parent binding -> approval_not_bound_to_commit."""
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path, merge_style='squash')

    rc = auth.main(
        ['verify-head', '--source', str(repo), '--live', live_sha],
        github_get=lambda p, _t: _make_run_info(pr_head_sha=pr_head_sha) if p.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)],
    )
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'approval_not_bound_to_commit'


def test_verify_head_rejects_replayed_old_approval_run_from_another_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """SPEC §5.1: run display_title SHA != Repin-Head -> approval_not_bound_to_commit."""
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, _pr_head_sha = _make_verify_repo(tmp_path)
    other_commit_sha = 'd' * 40

    def fake_get(path: str, _tok: str) -> Any:
        if path.endswith('/runs/987654'):
            return _make_run_info(pr_head_sha=other_commit_sha)
        return [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'approval_not_bound_to_commit'


@pytest.mark.parametrize(
    'repo_kwargs',
    [
        {'omit_trailer_head': True},
        {'trailer_head': 'e' * 40},
        {'omit_trailer_release_id': True},
        {'trailer_release_id': 'train-20261299'},
        {'manifest_runtime_admission': admission.GRANT_PREFIX + 'train-20261299'},
    ],
)
def test_verify_head_rejects_commit_binding_trailer_or_release_id_mutations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, repo_kwargs: dict[str, Any]
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path, **repo_kwargs)

    rc = auth.main(
        ['verify-head', '--source', str(repo), '--live', live_sha],
        github_get=lambda p, _t: _make_run_info(pr_head_sha=pr_head_sha) if p.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)],
    )
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'approval_not_bound_to_commit'


def test_verify_head_rejects_merge_commit_masquerading_as_repin_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """SPEC §5.1: repin commit must have a UNIQUE parent (len(parents) == 1)."""
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo = tmp_path / 'merge-as-repin'
    repo.mkdir()
    for cmd in (
        ('init', '-q', '-b', 'main'),
        ('config', 'user.email', 'test@example.com'),
        ('config', 'user.name', 'Test'),
        ('config', 'core.autocrlf', 'false'),
    ):
        _git(repo, *cmd)

    def write(rel: str, text: str) -> None:
        p = repo / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding='utf-8', newline='\n')

    write(BEHAVIOR_REL, json.dumps({'authorization': 'old', 'runtime_admission': admission.GRANT_PREFIX + 'old-20261201'}, indent=2) + '\n')
    write(SOURCE_REL, json.dumps({'execution_owner_version': 'native-paper-v1:' + '0' * 64}, indent=2) + '\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'live')
    live_sha = _git(repo, 'rev-parse', 'HEAD')

    _git(repo, 'checkout', '-qb', 'side')
    write('side.txt', 'side\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'side commit')
    side_sha = _git(repo, 'rev-parse', 'HEAD')

    _git(repo, 'checkout', '-q', 'main')
    write('main.txt', 'main\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'main commit')

    # Merge commit carrying repin trailers (2 parents!)
    write(BEHAVIOR_REL, json.dumps({'authorization': AUTH_ZH, 'runtime_admission': admission.GRANT_PREFIX + RELEASE_ID}, indent=2) + '\n')
    write(SOURCE_REL, json.dumps({'execution_owner_version': 'native-paper-v1:' + '1' * 64}, indent=2) + '\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'update manifests')
    _git(repo, 'merge', '--no-ff', '--no-commit', 'side')
    msg = (
        f'chore(release): merge masquerading as repin {RELEASE_ID}\n\n'
        'Repin-Approval-Run: 987654/1\n'
        f'Repin-Authorization-Sha256: {_sha(AUTH_ZH.encode("utf-8"))}\n'
        f'Repin-Bundle-Sha256: {BUNDLE_SHA}\n'
        f'Repin-Live: {live_sha}\n'
        f'Repin-Head: {side_sha}\n'
        f'Repin-Release-Id: {RELEASE_ID}\n'
    )
    _git(repo, 'commit', '-qm', msg)

    rc = auth.main(
        ['verify-head', '--source', str(repo), '--live', live_sha],
        github_get=lambda p, _t: _make_run_info(pr_head_sha=side_sha) if p.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)],
    )
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'approval_not_bound_to_commit'


def test_verify_head_rejects_duplicate_approvals_and_ok_only_comment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    # 1. Duplicate approvals (SPEC §5.5) -> approval_not_unique
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path / 'dup')
    rc_dup = auth.main(
        ['verify-head', '--source', str(repo), '--live', live_sha],
        github_get=lambda p, _t: _make_run_info(pr_head_sha=pr_head_sha) if p.endswith('/runs/987654') else [_approval(), _approval()],
    )
    assert rc_dup == 1
    assert capsys.readouterr().err.splitlines()[0] == 'approval_not_unique'

    # 2. Bare 'ok' comment in approval + manifest (SPEC §5.3) -> authorization_missing_release_id
    repo_ok, live_ok, head_ok = _make_verify_repo(
        tmp_path / 'ok-only',
        manifest_auth='ok',
        trailer_auth_sha=_sha(b'ok'),
    )
    rc_ok = auth.main(
        ['verify-head', '--source', str(repo_ok), '--live', live_ok],
        github_get=lambda p, _t: _make_run_info(pr_head_sha=head_ok) if p.endswith('/runs/987654') else [_approval(comment='ok')],
    )
    assert rc_ok == 1
    assert capsys.readouterr().err.splitlines()[0] == 'authorization_missing_release_id'


def test_verify_head_rejects_manifest_blob_modified_after_repin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, _pr_head_sha = _make_verify_repo(tmp_path, modify_manifest_after_repin=True)
    rc = auth.main(
        ['verify-head', '--source', str(repo), '--live', live_sha],
        github_get=lambda _p, _t: pytest.fail('must fail before API call'),
    )
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'head_manifests_not_from_ci_repin'


@pytest.mark.parametrize(
    ('run_overrides', 'expected_code'),
    [
        ({'path': '.github/workflows/ci.yml'}, 'repin_run_workflow_mismatch'),
        ({'event': 'pull_request'}, 'repin_run_event_mismatch'),
        ({'conclusion': 'failure'}, 'repin_run_not_succeeded'),
        ({'repo_full_name': 'evil/fork'}, 'repin_run_repo_mismatch'),
    ],
)
def test_verify_head_rejects_bad_workflow_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, run_overrides, expected_code
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path)

    def fake_get(path: str, _tok: str) -> Any:
        if path.endswith('/runs/987654'):
            return _make_run_info(pr_head_sha=pr_head_sha, **run_overrides)
        return [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == expected_code


def test_verify_head_rejects_manifest_comment_diff_by_one_char(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path, manifest_auth=AUTH_ZH[:-1] + '!')

    def fake_get(path: str, _tok: str) -> Any:
        return _make_run_info(pr_head_sha=pr_head_sha) if path.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'authorization_differs_from_approval'


def test_verify_head_rejects_trailer_sha_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha, pr_head_sha = _make_verify_repo(tmp_path, trailer_auth_sha='f' * 64)

    def fake_get(path: str, _tok: str) -> Any:
        return _make_run_info(pr_head_sha=pr_head_sha) if path.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'authorization_trailer_sha_mismatch'
