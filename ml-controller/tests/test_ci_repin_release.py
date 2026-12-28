"""Unit tests for ci/repin_release.py (Phase 1 manual new-grant prepare/formal).

Uses temporary git repositories and injected fakes exclusively — 0 cloud calls, 0 prod writes.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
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

import release_admission as admission  # noqa: E402
import repin_release  # noqa: E402

TW = timezone(timedelta(hours=8))
BEHAVIOR_REL, SOURCE_REL = admission.MANIFEST_PATHS
RELEASE_ID = 'repin-20261210'
AUTH_TEXT = 'go，train-20261210 re-pin＋push＋開 PR＋merge 部署 (Recommended)'
REVIEW_PATH = 'output/herdr-handoff-20261018/sys-cleanup-20261028/runbook_k20_repin_grant.md'
OLD_OWNER = 'native-paper-v1:' + '1' * 64
NEW_OWNER = 'native-paper-v1:' + '2' * 64
PRIOR_KEY = admission.GRANT_PREFIX + 'repin-20261209'
NEW_KEY = admission.GRANT_PREFIX + RELEASE_ID
BUNDLE_BYTES = b'// fake native-paper bundle v1\nmodule.exports = {};\n'
OBSERVED_AT_TW_1600 = '2026-12-10T08:00:00+00:00'


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


class RepinHarness:
    """Self-contained temporary git repo + fake admission/esbuild harness."""

    def __init__(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        *,
        branch: str = 'release/train-20261210',
        lockfile_esbuild: str = '0.27.3',
        installed_esbuild: str = '0.27.3',
        use_donor_symlink: bool = True,
        bundle_bytes: bytes = BUNDLE_BYTES,
        pre_classify_mode: str = 'new-grant',
        post_classify_reasons: list[str] | None = None,
        policy_keys: list[str] | None = None,
        live_step: int = 0,
        now_dt: datetime | None = None,
    ) -> None:
        monkeypatch.delenv('GITHUB_ACTIONS', raising=False)
        self.tmp_path = tmp_path
        self.bundle_bytes = bundle_bytes
        self.pre_classify_mode = pre_classify_mode
        self.post_classify_reasons = (
            post_classify_reasons
            if post_classify_reasons is not None
            else [
                'release_manifest_repinned:native_execution_behavior_release.json',
                'release_manifest_repinned:strategy_nav_source_release.json',
                'native_identity_inputs_changed:ml-controller/services/m2.py',
            ]
        )
        self.policy_keys = list(policy_keys or [])
        self.live_step = live_step
        self.now_dt = now_dt or datetime(2026, 12, 10, 17, 0, 0, tzinfo=TW)

        self.origin = tmp_path / 'origin.git'
        subprocess.run(['git', 'init', '--bare', '-q', str(self.origin)], check=True)

        self.repo = tmp_path / 'repo'
        self.repo.mkdir()
        for cmd in (
            ('init', '-q', '-b', 'main'),
            ('config', 'user.email', 'test@example.com'),
            ('config', 'user.name', 'Test'),
            ('config', 'core.autocrlf', 'false'),
            ('remote', 'add', 'origin', str(self.origin)),
        ):
            _git(self.repo, *cmd)

        behavior = {
            'schema_version': 'native-paper-behavior-release-v1',
            'execution_owner_version': OLD_OWNER,
            'scope': 'paper',
            'source_equivalence': False,
            'maturity_transfer': False,
            'efficacy_status': 'unproven',
            'authorization': 'previous authorization',
            'review': REVIEW_PATH,
            'runtime_admission': PRIOR_KEY,
        }
        source_manifest = {
            'schema_version': 'strategy-nav-source-release-v1',
            'scope': 'paper',
            'execution_owner_version': OLD_OWNER,
            'approved_sources': {'allocator_source_identity': {'a.py': '0' * 64}},
            'review': REVIEW_PATH,
        }
        lockfile = {
            'name': 'stockvision-worker',
            'lockfileVersion': 3,
            'packages': {
                'node_modules/esbuild': {'version': lockfile_esbuild},
            },
        }
        self._write_repo_file('.gitignore', 'worker/node_modules/\n')
        self._write_repo_file(BEHAVIOR_REL, json.dumps(behavior, indent=2) + '\n')
        self._write_repo_file(SOURCE_REL, json.dumps(source_manifest, indent=2) + '\n')
        self._write_repo_file('worker/package-lock.json', json.dumps(lockfile, indent=2) + '\n')
        self._write_repo_file('ml-controller/services/m2.py', 'x = 1\n')
        self._write_repo_file('ml-controller/services/extra.py', 'extra = 1\n')
        _git(self.repo, 'add', '-A')
        _git(self.repo, 'commit', '-qm', 'live baseline')
        self.live_sha = _git(self.repo, 'rev-parse', 'HEAD')
        _git(self.repo, 'push', '-q', 'origin', 'main')

        if branch != 'main':
            _git(self.repo, 'switch', '-q', '-c', branch)
        self._write_repo_file('ml-controller/services/m2.py', 'x = 2\n')
        _git(self.repo, 'commit', '-qam', 'change native input')

        if use_donor_symlink:
            self.donor_nm = tmp_path / 'donor_node_modules'
            pkg = self.donor_nm / 'esbuild' / 'package.json'
            pkg.parent.mkdir(parents=True, exist_ok=True)
            pkg.write_text(json.dumps({'name': 'esbuild', 'version': installed_esbuild}) + '\n', encoding='utf-8')
        else:
            self.donor_nm = None
            pkg = self.repo / 'worker' / 'node_modules' / 'esbuild' / 'package.json'
            pkg.parent.mkdir(parents=True, exist_ok=True)
            pkg.write_text(json.dumps({'name': 'esbuild', 'version': installed_esbuild}) + '\n', encoding='utf-8')

        self.auth_file = tmp_path / 'AUTHORIZATION.txt'
        self.auth_file.write_bytes(AUTH_TEXT.encode('utf-8'))

        # Recording + fault injection knobs
        self.admission_argvs: list[list[str]] = []
        self.esbuild_argvs: list[list[str]] = []
        self.policy_grant_calls: list[tuple[list[str], dict[str, str]]] = []
        self.classify_calls: list[tuple[str, str]] = []
        self.active_runs: list[dict[str, Any]] = []
        self.remote_main_override: str | None = None

        # Fault-injection hooks for fake admission
        self.manifest_auth_override: str | None = None
        self.grant_auth_override: str | None = None
        self.touch_extra_file: bool = False
        self.mutate_manifest_in_formal: bool = False
        self.over_warn: bool = False
        self.cloud_writes: int = 0
        self.receipt_bundle_sha_override: str | None = None
        self.policy_grants_to_write: list[dict[str, Any]] | None = None
        self.skip_policy_grant_copy: bool = False
        self.policy_grant_returncode: int = 0
        self.policy_grant_stderr: str = ''

    def _write_repo_file(self, rel: str, content: str) -> None:
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding='utf-8', newline='\n')

    def fake_esbuild_exec(self, argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        self.esbuild_argvs.append(list(argv))
        outfile = next(a.split('=', 1)[1] for a in argv if a.startswith('--outfile='))
        metafile = next(a.split('=', 1)[1] for a in argv if a.startswith('--metafile='))
        Path(outfile).write_bytes(self.bundle_bytes)
        Path(metafile).write_text(json.dumps({'inputs': {}, 'outputs': {}}) + '\n', encoding='utf-8')
        return subprocess.CompletedProcess(argv, 0, stdout='', stderr='')

    def fake_classify(self, source: Path, live: str, rev: str, identities: dict | None = None) -> dict[str, Any]:
        self.classify_calls.append((live, rev))
        if len(self.classify_calls) == 1:
            if self.pre_classify_mode == 'reuse':
                return {'mode': 'reuse', 'reasons': []}
            return {'mode': 'new-grant', 'reasons': ['native_identity_inputs_changed:ml-controller/services/m2.py']}
        # Second call is post-repin classify on the synthetic commit object
        return {'mode': 'new-grant', 'reasons': list(self.post_classify_reasons)}

    def fake_run_admission(self, argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        self.admission_argvs.append(list(argv))
        args_map: dict[str, str] = {}
        i = 0
        while i < len(argv):
            token = argv[i]
            if token.startswith('--') and '=' in token:
                k, v = token.split('=', 1)
                args_map[k] = v
                i += 1
            elif token.startswith('--') and i + 1 < len(argv) and not argv[i + 1].startswith('--'):
                args_map[token] = argv[i + 1]
                i += 2
            else:
                i += 1
        source = Path(args_map['--source'])
        out = Path(args_map['--out'])
        live = args_map['--expected-live-source']
        bundle_path = Path(args_map['--new-native-bundle'])
        rid = args_map['--release-id']
        auth = args_map['--authorization']
        review = args_map.get('--review', REVIEW_PATH)

        adm_dir = out / 'admission'
        adm_dir.mkdir(parents=True, exist_ok=False)
        bundle_raw = bundle_path.read_bytes()
        bundle_sha = _sha(bundle_raw)
        (adm_dir / 'native-paper.cjs').write_bytes(bundle_raw)

        behavior = {
            'schema_version': 'native-paper-behavior-release-v1',
            'execution_owner_version': NEW_OWNER,
            'scope': 'paper',
            'source_equivalence': False,
            'maturity_transfer': False,
            'efficacy_status': 'unproven',
            'authorization': self.manifest_auth_override if self.manifest_auth_override is not None else auth,
            'review': review + ('-drift' if self.mutate_manifest_in_formal else ''),
            'runtime_admission': admission.GRANT_PREFIX + rid,
        }
        source_manifest = {
            'schema_version': 'strategy-nav-source-release-v1',
            'scope': 'paper',
            'execution_owner_version': NEW_OWNER,
            'production_baseline_source': live,
            'approved_sources': {'allocator_source_identity': {'a.py': '9' * 64}},
            'review': review,
        }
        (source / BEHAVIOR_REL).write_text(json.dumps(behavior, indent=2, ensure_ascii=False) + '\n', encoding='utf-8', newline='\n')
        (source / SOURCE_REL).write_text(json.dumps(source_manifest, indent=2, ensure_ascii=False) + '\n', encoding='utf-8', newline='\n')
        if self.touch_extra_file:
            (source / 'ml-controller/services/extra.py').write_text('extra = 999\n', encoding='utf-8')

        grant = {
            'schema_version': 'active8-paper-runtime-approval-v1',
            'scope': 'paper',
            'approved': True,
            'source_reference': self.grant_auth_override if self.grant_auth_override is not None else auth,
            'secret_sentinel_never_stdout': 'DO_NOT_PRINT_GRANT_BODY',
        }
        (adm_dir / 'source-grant.json').write_text(json.dumps(grant, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        (adm_dir / 'baseline.json').write_text(
            json.dumps({'observed_at': OBSERVED_AT_TW_1600, 'source_sha': live}, indent=2) + '\n',
            encoding='utf-8',
        )
        policy_chain_arg = args_map.get('--policy-chain')
        policy_chain_sha = (
            _sha(Path(policy_chain_arg).read_bytes())
            if policy_chain_arg and Path(policy_chain_arg).is_file()
            else None
        )
        receipt = {
            'mode': 'new-grant',
            'status': 'local_only_prepared_not_published',
            'cloud_writes': self.cloud_writes,
            'live_step': self.live_step,
            'prior_key': PRIOR_KEY,
            'new_key': admission.GRANT_PREFIX + rid,
            'production_baseline_source': live,
            'native_owner': NEW_OWNER,
            'native_bundle_sha256': self.receipt_bundle_sha_override or bundle_sha,
            'policy_keys': list(self.policy_keys),
            'policy_chain_sha256': policy_chain_sha,
            'grant_size': {'bytes': 14_700_000, 'over_warn': self.over_warn},
        }
        (adm_dir / 'admission-receipt.json').write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(receipt) + '\n', stderr='')

    def fake_run_policy_grant(
        self, argv: list[str], env: dict[str, str], cwd: Path
    ) -> subprocess.CompletedProcess[str]:
        self.policy_grant_calls.append((list(argv), dict(env)))
        if self.policy_grant_returncode != 0:
            return subprocess.CompletedProcess(
                argv,
                self.policy_grant_returncode,
                stdout='',
                stderr=self.policy_grant_stderr or 'grant validation failed\n',
            )
        out_idx = argv.index('--out') + 1
        chain_dir = Path(argv[out_idx])
        if not self.skip_policy_grant_copy:
            grants = (
                self.policy_grants_to_write
                if self.policy_grants_to_write is not None
                else [{'key': k, 'approval_checksum': 'a' * 64} for k in self.policy_keys]
            )
            (chain_dir / 'policy-grants.json').write_text(json.dumps(grants, indent=2) + '\n', encoding='utf-8')
        return subprocess.CompletedProcess(argv, 0, stdout='{"status":"grants_validated_locally"}\n', stderr='')

    def deps(self) -> repin_release.Deps:
        def remote_main(source: Path) -> str:
            if self.remote_main_override is not None:
                return self.remote_main_override
            return repin_release.default_remote_main_sha(source)

        return repin_release.Deps(
            run_admission=self.fake_run_admission,
            run_policy_grant=self.fake_run_policy_grant,
            esbuild_exec=self.fake_esbuild_exec,
            classify=self.fake_classify,
            static_identities=lambda _s, _rev: {
                'allocator_source_identity': {'a.py': '0' * 64},
                'l3_inference_source_identity': {'b.py': '0' * 64},
            },
            live_sha=lambda: self.live_sha,
            controller_runs_active=lambda: list(self.active_runs),
            remote_main_sha=remote_main,
            now=lambda: self.now_dt,
            python='/fake/python',
            node_modules_donor=self.donor_nm,
        )

    def prepare_and_merge_to_main(self) -> Path:
        """Run happy-path prepare --commit, merge into main, and push to local bare origin."""
        prep_out = self.tmp_path / 'prep-out'
        rc = repin_release.main(
            [
                'prepare',
                '--source', str(self.repo),
                '--out', str(prep_out),
                '--release-id', RELEASE_ID,
                '--authorization-file', str(self.auth_file),
                '--review', REVIEW_PATH,
                '--commit',
            ],
            deps=self.deps(),
        )
        assert rc == 0
        branch = _git(self.repo, 'branch', '--show-current')
        _git(self.repo, 'switch', '-q', 'main')
        _git(self.repo, 'merge', '-q', '--no-edit', branch)
        _git(self.repo, 'push', '-q', 'origin', 'main')
        return prep_out


def test_prepare_happy_path_commits_only_two_manifests_and_writes_artifacts(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, use_donor_symlink=True)
    head_before = _git(h.repo, 'rev-parse', 'HEAD')
    out_dir = tmp_path / 'out-prep'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
            '--commit',
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc == 0, captured.err

    # Exactly 1 commit added, touching ONLY the two manifests, with required commit message
    head_after = _git(h.repo, 'rev-parse', 'HEAD')
    assert head_after != head_before
    assert _git(h.repo, 'rev-list', '--count', f'{head_before}..{head_after}') == '1'
    assert _git(h.repo, 'log', '-1', '--format=%s') == f'chore(release): re-pin native identity {RELEASE_ID}'
    committed_files = set(_git(h.repo, 'diff-tree', '--no-commit-id', '--name-only', '-r', head_after).splitlines())
    assert committed_files == set(admission.MANIFEST_PATHS)
    assert not (h.repo / 'worker' / 'node_modules').exists() and not (h.repo / 'worker' / 'node_modules').is_symlink()

    # Summary + artifacts + hygiene
    summary = json.loads((out_dir / 'repin-summary.json').read_text(encoding='utf-8'))
    assert summary['passed'] is True
    assert summary['cloud_writes'] == 0
    assert len(summary['checks']) == 14
    assert all(summary['checks'].values())
    assert summary['authorization_sha256'] == _sha(AUTH_TEXT.encode('utf-8'))
    assert AUTH_TEXT not in (out_dir / 'repin-summary.json').read_text(encoding='utf-8')
    assert (out_dir / 'authorization.sha256').read_text(encoding='utf-8').strip() == _sha(AUTH_TEXT.encode('utf-8'))

    pr_section = (out_dir / 'pr-section.md').read_text(encoding='utf-8')
    assert f'```text\n{AUTH_TEXT}\n```' in pr_section
    assert _sha(AUTH_TEXT.encode('utf-8')) in pr_section

    # Hygiene: never leak source-grant body, raw authorization, or bucket name to stdout
    assert 'DO_NOT_PRINT_GRANT_BODY' not in captured.out
    assert AUTH_TEXT not in captured.out
    assert 'gs://' not in captured.out

    # Dockerfile:44 esbuild flags verified
    assert len(h.esbuild_argvs) == 1
    assert 'src/node-runner/nativePaperJobMain.ts' in h.esbuild_argvs[0]
    assert '--bundle' in h.esbuild_argvs[0]
    assert '--platform=node' in h.esbuild_argvs[0]
    assert '--format=cjs' in h.esbuild_argvs[0]


def test_formal_happy_path_reads_manifest_auth_and_stages_policy_grants(tmp_path, monkeypatch, capsys) -> None:
    p1_key = NEW_KEY + '-p1'
    h = RepinHarness(
        tmp_path,
        monkeypatch,
        policy_keys=[p1_key],
        now_dt=datetime(2026, 12, 10, 20, 0, 0, tzinfo=TW),
    )
    prep_out = h.prepare_and_merge_to_main()
    h.admission_argvs.clear()

    chain_dir = tmp_path / 'chain'
    chain_dir.mkdir()
    chain_file = chain_dir / 'policy-chain.json'
    chain_file.write_text('[{"activation": {}}]\n', encoding='utf-8')
    formal_out = tmp_path / 'formal-out'

    monkeypatch.delenv('NATIVE_PAPER_RUNNER', raising=False)
    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(formal_out),
            '--prepare-out', str(prep_out),
            '--policy-chain', str(chain_file),
            '--chain-dir', str(chain_dir),
            '--workspace-root', str(tmp_path),
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc == 0, captured.err

    # F1: Both admission and policy-grant subprocesses MUST come from --source (merged main), NOT ROOT
    assert h.repo.resolve() != repin_release.ROOT.resolve()
    assert len(h.admission_argvs) == 1
    assert h.admission_argvs[0][1] == str((h.repo / 'tools' / 'release' / 'release.py').resolve())
    # Auth passed to admission came verbatim from committed HEAD behavior manifest using --authorization=...
    assert f'--authorization={AUTH_TEXT}' in h.admission_argvs[0]

    # Policy grant tool invoked from --source with --admission-dir (no hand-set NATIVE_PAPER_RUNNER)
    assert len(h.policy_grant_calls) == 1
    grant_argv, grant_env = h.policy_grant_calls[0]
    assert grant_argv[1] == str((h.repo / 'tools' / 'activate_l4_policy.py').resolve())
    assert 'grant' in grant_argv
    idx = grant_argv.index('--admission-dir')
    assert grant_argv[idx + 1] == str((formal_out / 'admission').resolve())
    assert 'NATIVE_PAPER_RUNNER' not in grant_env
    staged_grants = json.loads((formal_out / 'admission' / 'policy-grants.json').read_text(encoding='utf-8'))
    assert len(staged_grants) == 1
    assert (formal_out / 'logs' / 'admission.log').is_file()
    assert (formal_out / 'logs' / 'policy-grant.log').is_file()

    summary = json.loads((formal_out / 'formal-summary.json').read_text(encoding='utf-8'))
    assert summary['passed'] is True
    assert summary['checks']['manifest_diff_empty'] is True
    assert summary['checks']['policy_grants'] is True
    assert summary['checks']['submit_window'] is True
    assert all(summary['checks'].values())
    assert 'DO_NOT_PRINT_GRANT_BODY' not in captured.out


def test_formal_cli_rejects_raw_authorization_flag(tmp_path) -> None:
    parser = repin_release.build_parser()
    with pytest.raises(SystemExit) as excinfo:
        parser.parse_args([
            'formal',
            '--source', str(tmp_path),
            '--out', str(tmp_path / 'out'),
            '--prepare-out', str(tmp_path / 'prep'),
            '--authorization', 'raw-string-forbidden',
        ])
    assert excinfo.value.code != 0


def test_prepare_reuse_exits_0_no_out_no_admission(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, pre_classify_mode='reuse')
    out_dir = tmp_path / 'out-reuse'
    head_before = _git(h.repo, 'rev-parse', 'HEAD')

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
            '--commit',
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out.strip() == 'no_repin_needed'
    assert not out_dir.exists()
    assert h.admission_argvs == []
    assert h.esbuild_argvs == []
    assert _git(h.repo, 'rev-parse', 'HEAD') == head_before


@pytest.mark.parametrize('bad_bytes', [
    (AUTH_TEXT + '\n').encode('utf-8'),
    (AUTH_TEXT + '\r\n').encode('utf-8'),
    (' ' + AUTH_TEXT).encode('utf-8'),
    b'',
])
def test_prepare_rejects_non_verbatim_authorization(tmp_path, monkeypatch, capsys, bad_bytes) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h.auth_file.write_bytes(bad_bytes)
    out_dir = tmp_path / 'out-bad-auth'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'authorization_not_verbatim'
    assert h.admission_argvs == []
    assert not out_dir.exists()


def test_prepare_fails_auth_manifest_exact_and_does_not_commit(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h.manifest_auth_override = AUTH_TEXT[:-1] + '!'
    head_before = _git(h.repo, 'rev-parse', 'HEAD')
    out_dir = tmp_path / 'out-auth-diff'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
            '--commit',
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'auth_manifest_exact'
    assert _git(h.repo, 'rev-parse', 'HEAD') == head_before
    summary = json.loads((out_dir / 'repin-summary.json').read_text(encoding='utf-8'))
    assert summary['checks']['auth_manifest_exact'] is False


def test_prepare_fails_only_two_manifests_when_third_file_changed(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h.touch_extra_file = True
    head_before = _git(h.repo, 'rev-parse', 'HEAD')
    out_dir = tmp_path / 'out-third-file'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
            '--commit',
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'only_two_manifests'
    assert _git(h.repo, 'rev-parse', 'HEAD') == head_before


@pytest.mark.parametrize('bad_reason', [
    'allocator_source_identity_differs_from_manifest:l4_opb_selection.py',
    'l3_inference_source_identity_differs_from_manifest:paired_nav_recommendation_path.py',
])
def test_prepare_fails_postrepin_classify_when_source_identity_differs(tmp_path, monkeypatch, capsys, bad_reason) -> None:
    h = RepinHarness(
        tmp_path,
        monkeypatch,
        post_classify_reasons=[
            'release_manifest_repinned:native_execution_behavior_release.json',
            bad_reason,
        ],
    )
    head_before = _git(h.repo, 'rev-parse', 'HEAD')
    out_dir = tmp_path / 'out-postrepin'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
            '--commit',
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'postrepin_classify'
    assert _git(h.repo, 'rev-parse', 'HEAD') == head_before
    # Post-repin classify inspected a synthetic commit containing the updated manifest without moving HEAD
    assert len(h.classify_calls) == 2
    probe_ref = h.classify_calls[1][1]
    assert probe_ref != head_before
    probe_behavior = json.loads(_git(h.repo, 'show', f'{probe_ref}:{BEHAVIOR_REL}'))
    assert probe_behavior['runtime_admission'] == NEW_KEY


def test_prepare_fails_esbuild_version_differs_from_lockfile_and_cleans_symlink(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, lockfile_esbuild='0.27.3', installed_esbuild='0.25.0', use_donor_symlink=True)
    out_dir = tmp_path / 'out-esbuild'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'esbuild_version_differs_from_lockfile'
    assert h.admission_argvs == []
    assert not (h.repo / 'worker' / 'node_modules').exists()
    assert not (h.repo / 'worker' / 'node_modules').is_symlink()


@pytest.mark.parametrize('status', ['queued', 'in_progress', 'waiting'])
def test_preflight_fails_when_controller_deploy_in_progress(tmp_path, monkeypatch, capsys, status) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h.active_runs = [{'databaseId': 999, 'status': status, 'headSha': h.live_sha}]
    out_dir = tmp_path / 'out-active-cd'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'controller_deploy_in_progress'
    assert h.admission_argvs == []


def test_preflight_rejects_out_inside_source_existing_out_and_github_actions(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)

    # 1. --out inside --source
    rc_in = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(h.repo / 'nested-out'),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    assert rc_in != 0
    assert capsys.readouterr().err.splitlines()[0] == 'out_inside_source'

    # 2. --out already exists
    existing = tmp_path / 'existing-out'
    existing.mkdir()
    rc_ex = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(existing),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    assert rc_ex != 0
    assert capsys.readouterr().err.splitlines()[0] == 'out_already_exists'

    # 3. GITHUB_ACTIONS=true rejected in both prepare and formal
    monkeypatch.setenv('GITHUB_ACTIONS', 'true')
    rc_ci = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'ci-out'),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    assert rc_ci != 0
    assert capsys.readouterr().err.splitlines()[0] == 'repin_tool_is_manual_only_in_phase1'
    assert h.admission_argvs == []


def test_formal_fails_when_head_not_origin_main_or_not_main_branch(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()
    h.admission_argvs.clear()

    # 1. origin/main moved ahead of HEAD
    h.remote_main_override = 'f' * 40
    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-stale'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'head_not_origin_main'
    assert h.admission_argvs == []

    # 2. Not on branch main
    h.remote_main_override = None
    _git(h.repo, 'switch', '-q', '-c', 'not-main')
    rc_branch = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-branch'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc_branch != 0
    assert capsys.readouterr().err.splitlines()[0] == 'source_not_on_main_branch'
    assert h.admission_argvs == []


def test_formal_fails_bundle_sha_when_bundle_differs_from_prepare(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()
    h.admission_argvs.clear()
    h.bundle_bytes = b'// drifted bundle bytes\n'

    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-drift'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'bundle_sha'
    assert h.admission_argvs == []


def test_formal_fails_manifest_diff_empty_when_admission_changes_manifest(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()
    h.mutate_manifest_in_formal = True

    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-diff'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'manifest_diff_empty'


def test_formal_fails_policy_grants_when_missing_or_wrong_count(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, policy_keys=[NEW_KEY + '-p1'])
    prep_out = h.prepare_and_merge_to_main()

    # 1. Missing policy-grants.json
    rc_missing = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-no-pg'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc_missing != 0
    assert capsys.readouterr().err.splitlines()[0] == 'policy_grants'

    # 2. Wrong grant count (2 grants for 1 policy_key)
    chain_dir = tmp_path / 'chain-wrong'
    chain_dir.mkdir()
    chain_file = chain_dir / 'policy-chain.json'
    chain_file.write_text('[{"activation": {}}]\n', encoding='utf-8')
    h.policy_grants_to_write = [{'k': 1}, {'k': 2}]

    rc_wrong = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-wrong-pg'),
            '--prepare-out', str(prep_out),
            '--policy-chain', str(chain_file),
            '--chain-dir', str(chain_dir),
            '--workspace-root', str(tmp_path),
        ],
        deps=h.deps(),
    )
    assert rc_wrong != 0
    assert capsys.readouterr().err.splitlines()[0] == 'policy_grants'


def test_formal_submit_window_tw_2139_pass_and_213930_fail(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()

    # 21:39:00 Asia/Taipei on same TW day as baseline (16:00 TW) -> PASS
    h.now_dt = datetime(2026, 12, 10, 21, 39, 0, tzinfo=TW)
    rc_ok = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-2139'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc_ok == 0, capsys.readouterr().err
    capsys.readouterr()

    # 21:39:30 Asia/Taipei on same TW day -> FAIL submit_window
    h.now_dt = datetime(2026, 12, 10, 21, 39, 30, tzinfo=TW)
    rc_late = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-213930'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc_late != 0
    assert capsys.readouterr().err.splitlines()[0] == 'submit_window'


def test_admission_argv_includes_no_publish_and_never_publish(tmp_path, monkeypatch) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()
    formal_out = tmp_path / 'formal-argv'
    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(formal_out),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc == 0
    assert len(h.admission_argvs) == 2
    for argv in h.admission_argvs:
        assert '--new-grant' in argv
        assert '--no-publish' in argv
        assert '--publish' not in argv


def test_formal_authorization_file_mismatch_fails_before_admission(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()
    h.admission_argvs.clear()
    other_auth = tmp_path / 'OTHER_AUTH.txt'
    other_auth.write_bytes((AUTH_TEXT + ' extra').encode('utf-8'))

    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-auth-mismatch'),
            '--prepare-out', str(prep_out),
            '--authorization-file', str(other_auth),
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'auth_manifest_exact'
    assert h.admission_argvs == []


def test_formal_policy_chain_requires_workspace_root(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, policy_keys=[NEW_KEY + '-p1'])
    prep_out = h.prepare_and_merge_to_main()
    h.admission_argvs.clear()

    chain_dir = tmp_path / 'chain-missing-ws'
    chain_dir.mkdir()
    chain_file = chain_dir / 'policy-chain.json'
    chain_file.write_text('[{"activation": {}}]\n', encoding='utf-8')

    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-no-ws'),
            '--prepare-out', str(prep_out),
            '--policy-chain', str(chain_file),
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'workspace_root_required_for_policy_chain'
    assert h.admission_argvs == []


def test_formal_policy_grant_nonzero_fails_with_log_and_no_policy_grants(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, policy_keys=[NEW_KEY + '-p1'])
    prep_out = h.prepare_and_merge_to_main()

    chain_dir = tmp_path / 'chain-fail'
    chain_dir.mkdir()
    chain_file = chain_dir / 'policy-chain.json'
    chain_file.write_text('[{"activation": {}}]\n', encoding='utf-8')
    # Pre-seed a stale policy-grants.json in chain_dir to verify failed grant NEVER copies it
    (chain_dir / 'policy-grants.json').write_text('[{"stale": true}]\n', encoding='utf-8')
    h.policy_grant_returncode = 1
    h.policy_grant_stderr = 'RuntimeError: policy_grant_signature_mismatch\n'
    formal_out = tmp_path / 'formal-grant-fail'

    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(formal_out),
            '--prepare-out', str(prep_out),
            '--policy-chain', str(chain_file),
            '--chain-dir', str(chain_dir),
            '--workspace-root', str(tmp_path),
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'policy_grant_failed'
    assert not (formal_out / 'admission' / 'policy-grants.json').exists()
    assert (formal_out / 'logs' / 'admission.log').is_file()
    grant_log = (formal_out / 'logs' / 'policy-grant.log').read_text(encoding='utf-8')
    assert 'returncode=1' in grant_log
    assert 'policy_grant_signature_mismatch' in grant_log


def test_preflight_rejects_untracked_file(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    (h.repo / '.DS_Store').write_text('stray\n', encoding='utf-8')
    out_dir = tmp_path / 'out-untracked'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'source_tree_dirty'
    assert not out_dir.exists()
    assert h.admission_argvs == []


def test_prepare_authorization_starting_with_dash_uses_equals_syntax(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    dash_auth = '- go, release repin-20261210 approved'
    h.auth_file.write_bytes(dash_auth.encode('utf-8'))
    out_dir = tmp_path / 'out-dash-auth'

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(out_dir),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    assert rc == 0, capsys.readouterr().err
    assert f'--authorization={dash_auth}' in h.admission_argvs[0]
    assert (out_dir / 'logs' / 'admission.log').is_file()


def test_main_handles_corrupt_lockfile_json_without_traceback(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    (h.repo / 'worker' / 'package-lock.json').write_text('{not valid json', encoding='utf-8')
    _git(h.repo, 'commit', '-qam', 'corrupt lockfile')

    rc = repin_release.main(
        [
            'prepare',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'out-bad-json'),
            '--release-id', RELEASE_ID,
            '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH,
        ],
        deps=h.deps(),
    )
    captured = capsys.readouterr()
    assert rc != 0
    assert captured.err.splitlines()[0] == 'esbuild_version_differs_from_lockfile'
    assert 'Traceback' not in captured.err


def test_formal_rejects_failed_or_uncommitted_prepare_summary(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    prep_out = h.prepare_and_merge_to_main()
    h.admission_argvs.clear()
    summary_path = prep_out / 'repin-summary.json'
    orig_summary = json.loads(summary_path.read_text(encoding='utf-8'))

    # 1. passed=False in prepare summary
    bad_passed = {**orig_summary, 'passed': False}
    summary_path.write_text(json.dumps(bad_passed) + '\n', encoding='utf-8')
    rc1 = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-prep-failed'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc1 != 0
    assert capsys.readouterr().err.splitlines()[0] == 'prepare_summary_not_passed'
    assert h.admission_argvs == []

    # 2. Missing commit_sha in prepare summary (prepare ran without --commit)
    no_commit = {k: v for k, v in orig_summary.items() if k != 'commit_sha'}
    summary_path.write_text(json.dumps(no_commit) + '\n', encoding='utf-8')
    rc2 = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-prep-uncommitted'),
            '--prepare-out', str(prep_out),
        ],
        deps=h.deps(),
    )
    assert rc2 != 0
    assert capsys.readouterr().err.splitlines()[0] == 'prepare_commit_missing'
    assert h.admission_argvs == []


def test_formal_rejects_mismatched_chain_dir_policy_chain_sha256(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, policy_keys=[NEW_KEY + '-p1'])
    prep_out = h.prepare_and_merge_to_main()

    chain_a = tmp_path / 'chain-a'
    chain_b = tmp_path / 'chain-b'
    chain_a.mkdir()
    chain_b.mkdir()
    (chain_a / 'policy-chain.json').write_text('[{"activation": {"v": 1}}]\n', encoding='utf-8')
    (chain_b / 'policy-chain.json').write_text('[{"activation": {"v": 2}}]\n', encoding='utf-8')

    rc = repin_release.main(
        [
            'formal',
            '--source', str(h.repo),
            '--out', str(tmp_path / 'formal-chain-mismatch'),
            '--prepare-out', str(prep_out),
            '--policy-chain', str(chain_a / 'policy-chain.json'),
            '--chain-dir', str(chain_b),
            '--workspace-root', str(tmp_path),
        ],
        deps=h.deps(),
    )
    assert rc != 0
    assert capsys.readouterr().err.splitlines()[0] == 'policy_chain_sha256_mismatch'
    assert h.policy_grant_calls == []


# ---------------------------------------------------------------------------
# Card #192 PR-1 tests: detect, prepare --replay / --expect-bundle-sha256, finalize
# ---------------------------------------------------------------------------

def test_detect_three_modes_and_board_header_compatibility(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h._write_repo_file(REVIEW_PATH, '# review\n')
    _git(h.repo, 'add', REVIEW_PATH)
    _git(h.repo, 'commit', '-qm', 'add review doc')
    head_sha = _git(h.repo, 'rev-parse', 'HEAD')

    # 1. mode=reuse
    h.pre_classify_mode = 'reuse'
    gh_out_reuse = tmp_path / 'gh-out-reuse.txt'
    rc1 = repin_release.main(
        ['detect', '--source', str(h.repo), '--pr', '700', '--head', head_sha, '--github-output', str(gh_out_reuse)],
        deps=h.deps(),
    )
    assert rc1 == 0
    assert json.loads(capsys.readouterr().out)['mode'] == 'reuse'
    assert 'mode=reuse\n' in gh_out_reuse.read_text(encoding='utf-8')

    # 2. mode=new-grant with Board: header + Release-Id / Review / Policy-Chain-Sha256
    h.pre_classify_mode = 'new-grant'
    h.classify_calls.clear()
    pr_body = (
        'Board: stockvision-board#192\n'
        'Release-Id: repin-20261216\n'
        f'Review: {REVIEW_PATH}\n'
        f'Policy-Chain-Sha256: {"a" * 64}\n\n'
        '## Summary\nBody prose mentioning Release-Id: ignored\n'
    )
    deps = h.deps()
    deps.pr_body = lambda _n: pr_body
    gh_out_ng = tmp_path / 'gh-out-ng.txt'
    rc2 = repin_release.main(
        ['detect', '--source', str(h.repo), '--pr', '701', '--head', head_sha, '--head-branch', 'release/train-20261216', '--github-output', str(gh_out_ng)],
        deps=deps,
    )
    assert rc2 == 0
    ng_payload = json.loads(capsys.readouterr().out)
    assert ng_payload['mode'] == 'new-grant'
    assert ng_payload['release_id'] == 'repin-20261216'
    assert ng_payload['review'] == REVIEW_PATH
    assert ng_payload['policy_chain_sha256'] == 'a' * 64

    # 3. mode=already-repinned when HEAD carries Repin-Approval-Run trailer and classify reasons are post-repin only
    h._write_repo_file('ml-controller/services/m2.py', 'x = 3\n')
    _git(h.repo, 'commit', '-qam', 'chore(release): re-pin\n\nRepin-Approval-Run: 12345/1\n')
    repinned_head = _git(h.repo, 'rev-parse', 'HEAD')
    deps3 = h.deps()
    seen_identities: list[Any] = []

    def classify_with_ids(_s, _l, _r, identities=None):
        seen_identities.append(identities)
        return {
            'mode': 'new-grant',
            'reasons': ['release_manifest_repinned:native_execution_behavior_release.json'],
        }

    deps3.classify = classify_with_ids
    rc3 = repin_release.main(
        ['detect', '--source', str(h.repo), '--pr', '702', '--head', repinned_head],
        deps=deps3,
    )
    assert rc3 == 0
    assert json.loads(capsys.readouterr().out)['mode'] == 'already-repinned'
    assert len(seen_identities) == 1 and isinstance(seen_identities[0], dict)


@pytest.mark.parametrize(
    ('bad_body', 'expected_code'),
    [
        ('Release-Id: repin-20261216\nReview: ' + REVIEW_PATH + '\n', 'pr_fields_missing:board'),
        ('Board: stockvision-board#192\nReview: ' + REVIEW_PATH + '\n', 'pr_fields_missing:release_id'),
        ('Board: stockvision-board#192\nRelease-Id: BAD_UPPER\nReview: ' + REVIEW_PATH + '\n', 'pr_fields_missing:release_id'),
        ('Board: stockvision-board#192\nRelease-Id: repin-20261216\nReview: /abs/path.md\n', 'pr_fields_missing:review'),
        ('Board: stockvision-board#192\nRelease-Id: repin-20261216\nReview: nonexistent/file.md\n', 'pr_fields_missing:review'),
        ('Board: stockvision-board#192\nRelease-Id: repin-20261216\nReview: ' + REVIEW_PATH + '\nPolicy-Chain-Sha256: nothex\n', 'pr_fields_missing:policy_chain_sha256'),
    ],
)
def test_detect_rejects_missing_or_invalid_pr_fields(tmp_path, monkeypatch, capsys, bad_body, expected_code) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h._write_repo_file(REVIEW_PATH, '# review\n')
    _git(h.repo, 'add', REVIEW_PATH)
    _git(h.repo, 'commit', '-qm', 'add review doc')
    head_sha = _git(h.repo, 'rev-parse', 'HEAD')
    deps = h.deps()
    deps.pr_body = lambda _n: bad_body
    rc = repin_release.main(['detect', '--source', str(h.repo), '--pr', '703', '--head', head_sha], deps=deps)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == expected_code


@pytest.mark.parametrize(
    'board_line',
    [
        'Board: stockvision-board#192',
        'Board：stockvision-board#192',
        'Board issue: stockvision-board#192',
        'stockvision-board#192',
    ],
)
def test_detect_accepts_all_mark_live_board_headers_before_release_fields(
    tmp_path, monkeypatch, capsys, board_line: str
) -> None:
    board_dir = str((ROOT / 'ci' / 'board').resolve())
    if board_dir not in sys.path:
        sys.path.insert(0, board_dir)
    import mark_live

    h = RepinHarness(tmp_path, monkeypatch)
    h._write_repo_file(REVIEW_PATH, '# review\n')
    _git(h.repo, 'add', REVIEW_PATH)
    _git(h.repo, 'commit', '-qm', 'add review doc')
    head_sha = _git(h.repo, 'rev-parse', 'HEAD')

    body = f'{board_line}\nRelease-Id: repin-20261216\nReview: {REVIEW_PATH}\n\n## Summary\n'
    assert mark_live._header_board_refs(body) == {192}
    deps = h.deps()
    deps.pr_body = lambda _n: body
    rc = repin_release.main(['detect', '--source', str(h.repo), '--pr', '704', '--head', head_sha], deps=deps)
    assert rc == 0, capsys.readouterr().err
    out = json.loads(capsys.readouterr().out)
    assert out['mode'] == 'new-grant'
    assert out['release_id'] == 'repin-20261216'


def test_detect_rejects_board_header_after_release_fields(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch)
    h._write_repo_file(REVIEW_PATH, '# review\n')
    _git(h.repo, 'add', REVIEW_PATH)
    _git(h.repo, 'commit', '-qm', 'add review doc')
    head_sha = _git(h.repo, 'rev-parse', 'HEAD')

    bad_order = f'Release-Id: repin-20261216\nReview: {REVIEW_PATH}\nBoard: stockvision-board#192\n'
    deps = h.deps()
    deps.pr_body = lambda _n: bad_order
    rc = repin_release.main(['detect', '--source', str(h.repo), '--pr', '705', '--head', head_sha], deps=deps)
    assert rc == 1
    assert capsys.readouterr().err.splitlines()[0] == 'pr_fields_missing:board_header_order'


def test_prepare_replay_uses_snapshot_without_gh_or_health_and_checks_sandbox_and_bundle_sha(
    tmp_path, monkeypatch, capsys
) -> None:
    h = RepinHarness(tmp_path, monkeypatch, use_donor_symlink=False)
    prior_dir = tmp_path / 'prior'
    prior_dir.mkdir()
    snap_path = tmp_path / 'snapshot.json'
    snap_path.write_text(
        json.dumps({
            'live_sha': h.live_sha,
            'controller_runs_active': [],
            'prior_dir': str(prior_dir),
        }),
        encoding='utf-8',
    )

    # Scrub any host/CI env keys matching the sandbox blacklist so the clean-sandbox cases are deterministic
    import os
    from repin_replay import rules as replay_rules
    for k in replay_rules.find_forbidden_env_keys(os.environ):
        monkeypatch.delenv(k, raising=False)

    # Without REPIN_SANDBOX=1 -> repin_replay_outside_sandbox
    monkeypatch.delenv('REPIN_SANDBOX', raising=False)
    deps_no_net = h.deps()
    deps_no_net.controller_runs_active = lambda: pytest.fail('must not call gh in replay mode')
    deps_no_net.live_sha = lambda: pytest.fail('must not call /health in replay mode')
    rc_out = repin_release.main(
        [
            'prepare', '--source', str(h.repo), '--out', str(tmp_path / 'out-nosandbox'),
            '--release-id', RELEASE_ID, '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH, '--replay', str(snap_path),
        ],
        deps=deps_no_net,
    )
    assert rc_out == 1
    assert capsys.readouterr().err.splitlines()[0] == 'repin_replay_outside_sandbox'

    # With REPIN_SANDBOX=1 and forbidden env var -> repin_replay_outside_sandbox
    monkeypatch.setenv('REPIN_SANDBOX', '1')
    monkeypatch.setenv('ACTIONS_ID_TOKEN_REQUEST_TOKEN', 'leaked')
    rc_bad_env = repin_release.main(
        [
            'prepare', '--source', str(h.repo), '--out', str(tmp_path / 'out-badenv'),
            '--release-id', RELEASE_ID, '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH, '--replay', str(snap_path),
        ],
        deps=deps_no_net,
    )
    assert rc_bad_env == 1
    assert capsys.readouterr().err.splitlines()[0] == 'repin_replay_outside_sandbox'
    monkeypatch.delenv('ACTIONS_ID_TOKEN_REQUEST_TOKEN', raising=False)

    # Mismatched --expect-bundle-sha256 -> bundle_sha_ci_mismatch
    rc_bad_sha = repin_release.main(
        [
            'prepare', '--source', str(h.repo), '--out', str(tmp_path / 'out-badsha'),
            '--release-id', RELEASE_ID, '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH, '--replay', str(snap_path),
            '--expect-bundle-sha256', '0' * 64,
        ],
        deps=deps_no_net,
    )
    assert rc_bad_sha == 1
    assert capsys.readouterr().err.splitlines()[0] == 'bundle_sha_ci_mismatch'

    # Happy path replay: succeeds with 0 gh/health calls and passes --prior-dir from snapshot
    h.classify_calls.clear()
    h.admission_argvs.clear()
    rc_ok = repin_release.main(
        [
            'prepare', '--source', str(h.repo), '--out', str(tmp_path / 'out-replay-ok'),
            '--release-id', RELEASE_ID, '--authorization-file', str(h.auth_file),
            '--review', REVIEW_PATH, '--replay', str(snap_path),
            '--expect-bundle-sha256', _sha(BUNDLE_BYTES),
        ],
        deps=deps_no_net,
    )
    assert rc_ok == 0, capsys.readouterr().err
    assert '--prior-dir' in h.admission_argvs[0]
    assert str(prior_dir) in h.admission_argvs[0]


def test_finalize_preconditions_and_exit_codes(tmp_path, monkeypatch, capsys) -> None:
    h = RepinHarness(tmp_path, monkeypatch, branch='main')
    head_sha = _git(h.repo, 'rev-parse', 'HEAD')
    rel_out = tmp_path / 'rel-out'
    (rel_out / 'rollout').mkdir(parents=True)
    (rel_out / 'verify').mkdir(parents=True)

    # 1. Not verified -> exit 1
    (rel_out / 'rollout' / 'controller-release.json').write_text(
        json.dumps({'status': 'rolled_out', 'source_sha': head_sha}), encoding='utf-8',
    )
    (rel_out / 'verify' / 'verify.json').write_text('{"ok": true}\n', encoding='utf-8')
    deps = h.deps()
    deps.live_sha = lambda: head_sha
    rc1 = repin_release.main(['finalize', '--source', str(h.repo), '--release-out', str(rel_out)], deps=deps)
    assert rc1 == 1
    assert capsys.readouterr().err.splitlines()[0] == 'release_not_verified'

    # 2. Live != source_sha -> exit 1
    (rel_out / 'rollout' / 'controller-release.json').write_text(
        json.dumps({'status': 'verified', 'source_sha': head_sha}), encoding='utf-8',
    )
    deps.live_sha = lambda: 'f' * 40
    rc2 = repin_release.main(['finalize', '--source', str(h.repo), '--release-out', str(rel_out)], deps=deps)
    assert rc2 == 1
    assert capsys.readouterr().err.splitlines()[0] == 'live_sha_mismatch'

    # 3. mark_live fails -> exit 3 with board_update_failed + no-rollback notice
    deps.live_sha = lambda: head_sha
    deps.run_mark_live = lambda argv, _cwd: subprocess.CompletedProcess(argv, 1, stdout='', stderr='graphql fail')
    rc3 = repin_release.main(['finalize', '--source', str(h.repo), '--release-out', str(rel_out)], deps=deps)
    err3 = capsys.readouterr().err
    assert rc3 == 3
    assert err3.splitlines()[0] == 'board_update_failed'
    assert '不需回滾' in err3

    # 4. Success -> exit 0 and invokes mark_live.py --unit controller --sha <head_sha>
    captured_argv: list[list[str]] = []

    def ok_mark_live(argv: list[str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        captured_argv.append(list(argv))
        return subprocess.CompletedProcess(argv, 0, stdout='ok\n', stderr='')

    deps.run_mark_live = ok_mark_live
    rc4 = repin_release.main(['finalize', '--source', str(h.repo), '--release-out', str(rel_out)], deps=deps)
    assert rc4 == 0, capsys.readouterr().err
    assert len(captured_argv) == 1
    assert captured_argv[0][1].endswith('ci/board/mark_live.py')
    assert captured_argv[0][2:] == ['--unit', 'controller', '--sha', head_sha]
