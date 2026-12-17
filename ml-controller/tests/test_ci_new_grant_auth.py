"""Unit tests for ci/new_grant_auth.py (Card #192 PR-1).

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

AUTH_ZH = 'go，train-20261216 re-pin＋push＋開 PR＋merge 部署（Recommended）'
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
    path: str = '.github/workflows/repin.yml',
    event: str = 'workflow_run',
    conclusion: str = 'success',
    repo_full_name: str = 'AngusRepo/stock-analyzer',
) -> dict[str, Any]:
    return {
        'id': 987654,
        'path': path,
        'event': event,
        'conclusion': conclusion,
        'repository': {'full_name': repo_full_name},
    }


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
        ['read', '--run-id', '12345', '--run-attempt', '2', '--environment', 'new-grant', '--out', str(out)],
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
        ['read', '--run-id', '12345', '--environment', 'new-grant', '--out', str(out)],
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
        ['read', '--run-id', '12345', '--environment', 'new-grant', '--out', str(out)],
        github_get=lambda _p, _t: [_approval(comment=bad_comment)],
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err.splitlines()[0] == 'authorization_not_verbatim'


def _make_verify_repo(
    tmp_path: Path,
    *,
    manifest_auth: str = AUTH_ZH,
    trailer_auth_sha: str | None = None,
    trailer_bundle_sha: str = BUNDLE_SHA,
    modify_manifest_after_repin: bool = False,
) -> tuple[Path, str]:
    repo = tmp_path / 'repo'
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

    write(BEHAVIOR_REL, json.dumps({'authorization': 'old auth', 'runtime_admission': 'old'}, indent=2) + '\n')
    write(SOURCE_REL, json.dumps({'execution_owner_version': 'native-paper-v1:' + '0' * 64}, indent=2) + '\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'live baseline')
    live_sha = _git(repo, 'rev-parse', 'HEAD')

    write(BEHAVIOR_REL, json.dumps({'authorization': manifest_auth, 'runtime_admission': 'new'}, indent=2) + '\n')
    write(SOURCE_REL, json.dumps({'execution_owner_version': 'native-paper-v1:' + '1' * 64}, indent=2) + '\n')
    _git(repo, 'add', '-A')
    auth_sha = trailer_auth_sha if trailer_auth_sha is not None else _sha(AUTH_ZH.encode('utf-8'))
    msg = (
        'chore(release): re-pin native identity repin-20261216\n\n'
        'Repin-Approval-Run: 987654/1\n'
        f'Repin-Authorization-Sha256: {auth_sha}\n'
        f'Repin-Bundle-Sha256: {trailer_bundle_sha}\n'
        f'Repin-Live: {live_sha}\n'
    )
    _git(repo, 'commit', '-qm', msg)

    if modify_manifest_after_repin:
        write(BEHAVIOR_REL, json.dumps({'authorization': manifest_auth, 'runtime_admission': 'tampered'}, indent=2) + '\n')
        _git(repo, 'commit', '-qam', 'tamper manifest after repin')

    return repo, live_sha


def test_verify_head_happy_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    monkeypatch.setenv('NEW_GRANT_APPROVERS', 'AngusRepo')
    repo, live_sha = _make_verify_repo(tmp_path)

    def fake_get(path: str, _tok: str) -> Any:
        if path.endswith('/runs/987654'):
            return _make_run_info()
        if path.endswith('/runs/987654/approvals'):
            return [_approval(comment=AUTH_ZH)]
        raise AssertionError(f'unexpected path {path}')

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    captured = capsys.readouterr()
    assert rc == 0, captured.err
    payload = json.loads(captured.out)
    assert payload['verified'] is True
    assert payload['run_id'] == '987654'
    assert payload['bundle_sha256'] == BUNDLE_SHA
    assert AUTH_ZH not in captured.out


def test_verify_head_rejects_manifest_blob_modified_after_repin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha = _make_verify_repo(tmp_path, modify_manifest_after_repin=True)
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
    repo, live_sha = _make_verify_repo(tmp_path)

    def fake_get(path: str, _tok: str) -> Any:
        if path.endswith('/runs/987654'):
            return _make_run_info(**run_overrides)
        return [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == expected_code


def test_verify_head_rejects_manifest_comment_diff_by_one_char(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha = _make_verify_repo(tmp_path, manifest_auth=AUTH_ZH[:-1] + '!')

    def fake_get(path: str, _tok: str) -> Any:
        return _make_run_info() if path.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'authorization_differs_from_approval'


def test_verify_head_rejects_trailer_sha_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    monkeypatch.setenv('GH_TOKEN', 'fake-token')
    repo, live_sha = _make_verify_repo(tmp_path, trailer_auth_sha='f' * 64)

    def fake_get(path: str, _tok: str) -> Any:
        return _make_run_info() if path.endswith('/runs/987654') else [_approval(comment=AUTH_ZH)]

    rc = auth.main(['verify-head', '--source', str(repo), '--live', live_sha], github_get=fake_get)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'authorization_trailer_sha_mismatch'
