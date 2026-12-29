"""Unit & parity tests for ci/repin_static.py (Card #192 PR A: G1 & G2 static AST/blob reader).

Verifies:
- Static AST/blob identities equal actual Python execution on HEAD (main) AND the last 5 new-grant commits.
- A PR containing a side-effect `ml-controller/services/__init__.py` executes ZERO PR code during `detect`
  (both on normal detect and when static parsing fails closed).
- All G1/G2 AST, filename, symlink, equivalence certificate, and retired-constant mutations fail closed
  with `static_identity_unparseable`.
Zero cloud or network calls.
"""
from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
for _entry in (str(ROOT / 'ci'), str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import release_admission as admission  # noqa: E402
import repin_release  # noqa: E402
import repin_static  # noqa: E402

BEHAVIOR_REL, SOURCE_REL = admission.MANIFEST_PATHS


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _init_static_repo(tmp_path: Path) -> Path:
    """Create a self-contained temp git repo with valid G1/G2 service files."""
    repo = tmp_path / 'static-repo'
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

    a_src = '# alloc member\n'
    b_src = '# rec member\n'
    pipeline_names = tuple(f'p{i}.py' for i in range(1, 7))

    alloc_mod = (
        'from pathlib import Path\n'
        'def allocator_runtime_source_identity() -> dict[str, str]:\n'
        '    import hashlib\n'
        '    base = Path(__file__).parent\n'
        "    names = ('a.py',)\n"
        '    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in names}\n'
    )
    rec_mod = (
        'import hashlib\n'
        'from pathlib import Path\n'
        'def recommendation_source_identity() -> dict[str, str]:\n'
        '    base = Path(__file__).parent\n'
        "    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in ('b.py',)}\n"
    )
    cert = {
        'schema_version': 'allocator-source-equivalence-v1',
        'scope': 'frozen_allocation_economics_unchanged',
        'policy_source_identity': {'a.py': '1' * 64},
        'runtime_source_identity': {'a.py': '2' * 64},
    }
    sandbox_mod = (
        'import hashlib\n'
        'from pathlib import Path\n'
        'def native_execution_identity(runner: Path | None = None) -> str:\n'
        "    return 'native-paper-v1:' + digest({\n"
        "        'bundle': hashlib.sha256(runner.read_bytes()).hexdigest(),\n"
        "        'private_host': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),\n"
        "        'pipeline': {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()\n"
        f'            for name in {pipeline_names!r}}},\n'
        '    })\n'
    )
    retired_mod = (
        "RETIRED_EXECUTION_VARIABLES = {'OLD_VAR': '100'}\n"
        "RETIRED_FROZEN_KV = {'ml:config.old_flag': None}\n"
    )

    write('ml-controller/services/a.py', a_src)
    write('ml-controller/services/b.py', b_src)
    for pname in pipeline_names:
        write(f'ml-controller/services/{pname}', f'# native pipeline member {pname}\n')
    write('ml-controller/services/paired_nav_collection.py', alloc_mod)
    write('ml-controller/services/paired_nav_recommendation_path.py', rec_mod)
    write('ml-controller/services/allocator_source_equivalence.json', json.dumps(cert, indent=2) + '\n')
    write('ml-controller/services/native_paper_sandbox.py', sandbox_mod)
    write('ml-controller/services/strategy_nav_runtime_approval.py', retired_mod)

    a_sha = _sha(a_src.encode('utf-8'))
    b_sha = _sha(b_src.encode('utf-8'))
    behavior = {
        'schema_version': 'native-paper-behavior-release-v1',
        'execution_owner_version': 'native-paper-v1:' + '0' * 64,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'authorization': 'old-auth',
        'review': 'docs/review.md',
        'runtime_admission': admission.GRANT_PREFIX + 'repin-20261201',
    }
    source_manifest = {
        'schema_version': 'strategy-nav-source-release-v1',
        'scope': 'paper',
        'execution_owner_version': 'native-paper-v1:' + '0' * 64,
        'approved_sources': {
            'allocator_source_identity': {'a.py': a_sha},
            'l3_inference_source_identity': {'b.py': b_sha},
        },
        'review': 'docs/review.md',
    }
    write(BEHAVIOR_REL, json.dumps(behavior, indent=2) + '\n')
    write(SOURCE_REL, json.dumps(source_manifest, indent=2) + '\n')
    write('docs/review.md', '# review\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'base')
    return repo


# ---------------------------------------------------------------------------
# G1 Parity: static AST/blob result == executed Python result on HEAD & last 5 new-grant commits
# ---------------------------------------------------------------------------

def test_static_identities_match_executed_identities_on_head_and_last_5_new_grant_commits(tmp_path: Path) -> None:
    # 1. Current HEAD parity
    static_head = repin_static.static_source_identities(ROOT, 'HEAD')
    exec_head = admission.source_identities(ROOT)
    assert static_head == exec_head
    assert len(static_head['allocator_source_identity']) >= 40
    assert len(static_head['l3_inference_source_identity']) >= 40

    # 2. Last 5 new-grant commits touching native_execution_behavior_release.json
    revs = _git(
        ROOT, 'log', '--format=%H', '-n', '5', '--', BEHAVIOR_REL,
    ).splitlines()
    assert len(revs) == 5, f'expected 5 new-grant commits, got {len(revs)}'

    for rev in revs:
        static_rev = repin_static.static_source_identities(ROOT, rev)
        archive_bytes = subprocess.check_output(
            ['git', '-C', str(ROOT), 'archive', rev, '--', 'ml-controller/services'],
            timeout=60,
        )
        dest = tmp_path / rev[:12]
        dest.mkdir(parents=True, exist_ok=True)
        with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode='r:*') as tf:
            for member in tf.getmembers():
                if member.name.startswith('/') or '..' in Path(member.name).parts:
                    raise AssertionError(f'unsafe tar member: {member.name}')
            tf.extractall(dest)
        exec_rev = admission.source_identities(dest)
        manifest_rev = json.loads(
            subprocess.check_output(['git', '-C', str(ROOT), 'show', f'{rev}:{SOURCE_REL}'])
        )
        assert static_rev == exec_rev, f'static != executed at {rev[:12]}'
        assert static_rev == manifest_rev['approved_sources'], f'static != manifest at {rev[:12]}'


def test_static_native_execution_parts_matches_live_native_execution_identity_on_head(tmp_path: Path) -> None:
    fake_bundle = tmp_path / 'native-paper.cjs'
    fake_bundle.write_bytes(b'// bundle bytes\nmodule.exports = {};\n')
    bundle_sha = _sha(fake_bundle.read_bytes())

    from services import native_paper_sandbox as sandbox_mod
    from services.paired_nav_journal import digest

    expected_live_owner = sandbox_mod.native_execution_identity(fake_bundle)
    static_parts = repin_static.static_native_execution_parts(ROOT, 'HEAD', bundle_sha256=bundle_sha)
    static_owner = 'native-paper-v1:' + digest(static_parts)
    assert static_owner == expected_live_owner


# ---------------------------------------------------------------------------
# G1 Acceptance: malicious services/__init__.py MUST NOT execute during detect
# ---------------------------------------------------------------------------

def test_detect_never_executes_pr_services_init_on_normal_or_unparseable_pr(
    tmp_path: Path, capsys
) -> None:
    repo = _init_static_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    pwn_marker = tmp_path / 'pr-code-executed.txt'

    # Create PR branch with a side-effect services/__init__.py AND a changed allocator source
    _git(repo, 'checkout', '-qb', 'pr-malicious')
    (repo / 'ml-controller' / 'services' / '__init__.py').write_text(
        f'from pathlib import Path\nPath({str(pwn_marker)!r}).write_text("PWNED", encoding="utf-8")\n',
        encoding='utf-8',
    )
    (repo / 'ml-controller' / 'services' / 'a.py').write_text('# alloc changed in PR\n', encoding='utf-8')
    (repo / 'docs' / 'pr-only-review.md').write_text('# PR-only review doc\n', encoding='utf-8')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'malicious PR with side-effect __init__')
    pr_head = _git(repo, 'rev-parse', 'HEAD')

    # Switch working tree back to `main` (simulating detect having ONLY git objects for PR, NO pr/ worktree!)
    _git(repo, 'checkout', '-q', 'main')
    assert not (repo / 'docs' / 'pr-only-review.md').exists()

    deps = repin_release.Deps(
        live_sha=lambda: live_sha,
        pr_body=lambda _n: (
            'Board: stockvision-board#192\n'
            'Release-Id: repin-20261227\n'
            'Review: docs/pr-only-review.md\n'
        ),
    )
    rc = repin_release.main(
        ['detect', '--source', str(repo), '--pr', '999', '--head', pr_head],
        deps=deps,
    )
    captured = capsys.readouterr()
    assert rc == 0, captured.err
    payload = json.loads(captured.out)
    assert payload['mode'] == 'new-grant'
    assert payload['review'] == 'docs/pr-only-review.md'
    # CRITICAL G1 invariant: PR's services/__init__.py was NEVER imported/executed
    assert not pwn_marker.exists()

    # Also verify: if PR makes static identity unparseable, detect fails with static_identity_unparseable
    # and STILL never falls back to executing PR code!
    _git(repo, 'checkout', '-q', 'pr-malicious')
    (repo / 'ml-controller' / 'services' / 'paired_nav_collection.py').write_text(
        'NAMES = ("a.py",)\n'
        'def allocator_runtime_source_identity() -> dict[str, str]:\n'
        '    return {n: "0" * 64 for n in NAMES}\n',
        encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', 'make allocator list dynamic')
    bad_head = _git(repo, 'rev-parse', 'HEAD')
    _git(repo, 'checkout', '-q', 'main')

    rc_bad = repin_release.main(
        ['detect', '--source', str(repo), '--pr', '999', '--head', bad_head],
        deps=deps,
    )
    err_bad = capsys.readouterr().err
    assert rc_bad == 1
    assert err_bad.splitlines()[0] == 'static_identity_unparseable'
    assert not pwn_marker.exists()


# ---------------------------------------------------------------------------
# G1 Mutations: variable, *names, second tuple, ../ traversal, symlink
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ('case_name', 'mutated_source'),
    [
        (
            'variable_list',
            'NAMES = ("a.py",)\n'
            'def allocator_runtime_source_identity() -> dict[str, str]:\n'
            '    return {name: "0" * 64 for name in NAMES}\n',
        ),
        (
            'starred_unpack',
            'EXTRA = ("b.py",)\n'
            'def allocator_runtime_source_identity() -> dict[str, str]:\n'
            '    names = ("a.py", *EXTRA)\n'
            '    return {name: "0" * 64 for name in names}\n',
        ),
        (
            'second_tuple',
            'def allocator_runtime_source_identity() -> dict[str, str]:\n'
            '    names = ("a.py",)\n'
            '    extra = ("b.py",)\n'
            '    return {name: "0" * 64 for name in names}\n',
        ),
        (
            'parent_traversal',
            'def allocator_runtime_source_identity() -> dict[str, str]:\n'
            '    names = ("../secret.py",)\n'
            '    return {name: "0" * 64 for name in names}\n',
        ),
        (
            'empty_tuple',
            'def allocator_runtime_source_identity() -> dict[str, str]:\n'
            '    names = ()\n'
            '    return {name: "0" * 64 for name in names}\n',
        ),
        (
            'non_constant_expr',
            'def allocator_runtime_source_identity() -> dict[str, str]:\n'
            '    names = ("a" + ".py",)\n'
            '    return {name: "0" * 64 for name in names}\n',
        ),
    ],
)
def test_g1_ast_mutations_all_fail_closed_with_static_identity_unparseable(
    tmp_path: Path, case_name: str, mutated_source: str
) -> None:
    repo = _init_static_repo(tmp_path / case_name)
    (repo / 'ml-controller' / 'services' / 'paired_nav_collection.py').write_text(
        mutated_source, encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', f'mutate {case_name}')
    head = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(repin_static.StaticIdentityError) as exc:
        repin_static.static_source_identities(repo, head)
    assert exc.value.code == 'static_identity_unparseable'


def test_g1_symlink_member_and_symlink_review_both_rejected(tmp_path: Path) -> None:
    # 1. Symlink member in ml-controller/services/ -> static_identity_unparseable
    repo = _init_static_repo(tmp_path / 'sym-member')
    a_path = repo / 'ml-controller' / 'services' / 'a.py'
    a_path.unlink()
    os.symlink('b.py', a_path)
    _git(repo, 'add', 'ml-controller/services/a.py')
    _git(repo, 'commit', '-qm', 'replace a.py with symlink')
    head = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(repin_static.StaticIdentityError) as exc:
        repin_static.static_source_identities(repo, head)
    assert exc.value.code == 'static_identity_unparseable'
    assert 'symlink_forbidden' in exc.value.detail

    # 2. Symlink Review doc -> git_path_is_regular_blob returns False
    repo2 = _init_static_repo(tmp_path / 'sym-review')
    rev_path = repo2 / 'docs' / 'review.md'
    rev_path.unlink()
    os.symlink('../ml-controller/services/a.py', rev_path)
    _git(repo2, 'add', 'docs/review.md')
    _git(repo2, 'commit', '-qm', 'replace review with symlink')
    head2 = _git(repo2, 'rev-parse', 'HEAD')
    assert repin_static.git_path_is_regular_blob(repo2, head2, 'docs/review.md') is False


def test_g1_allocator_equivalence_certificate_match_mismatch_and_invalid(tmp_path: Path) -> None:
    repo = _init_static_repo(tmp_path)
    a_sha = _sha(b'# alloc member\n')
    policy_sha = '9' * 64

    # 1. Runtime != cert.runtime_source_identity -> returns actual hash
    head1 = _git(repo, 'rev-parse', 'HEAD')
    ids1 = repin_static.static_source_identities(repo, head1)
    assert ids1['allocator_source_identity'] == {'a.py': a_sha}

    # 2. Runtime == cert.runtime_source_identity -> returns policy_source_identity
    cert_match = {
        'schema_version': 'allocator-source-equivalence-v1',
        'scope': 'frozen_allocation_economics_unchanged',
        'policy_source_identity': {'a.py': policy_sha},
        'runtime_source_identity': {'a.py': a_sha},
    }
    (repo / 'ml-controller' / 'services' / 'allocator_source_equivalence.json').write_text(
        json.dumps(cert_match, indent=2) + '\n', encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', 'matching equivalence cert')
    head2 = _git(repo, 'rev-parse', 'HEAD')
    ids2 = repin_static.static_source_identities(repo, head2)
    assert ids2['allocator_source_identity'] == {'a.py': policy_sha}

    # 3. Invalid cert schema -> static_identity_unparseable
    bad_cert = {**cert_match, 'schema_version': 'wrong-v999'}
    (repo / 'ml-controller' / 'services' / 'allocator_source_equivalence.json').write_text(
        json.dumps(bad_cert, indent=2) + '\n', encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', 'bad cert schema')
    head3 = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(repin_static.StaticIdentityError) as exc:
        repin_static.static_source_identities(repo, head3)
    assert exc.value.code == 'static_identity_unparseable'


def test_g1_allocator_equivalence_proof_report_required_and_verified(tmp_path: Path) -> None:
    repo = _init_static_repo(tmp_path / 'proof-check')
    a_sha = _sha(b'# alloc member\n')
    policy_id = {'a.py': '9' * 64}
    runtime_id = {'a.py': a_sha}
    old_c = '1' * 40
    new_c = '2' * 40
    fixture_sha = '3' * 64

    report_body = {
        'schema_version': 'allocator-source-equivalence-proof-v1',
        'generated_at': '2026-12-29T00:00:00+00:00',
        'verdict': 'EQUIVALENT',
        'gates': {'bit_exact': True, 'coverage_gate': True},
        'old_commit': old_c,
        'new_commit': new_c,
        'evidence_fixture_sha256': fixture_sha,
        'old_effective_policy_source_identity_digest': repin_static._canonical_json_sha256(policy_id),
        'new_runtime_source_identity_digest': repin_static._canonical_json_sha256(runtime_id),
        'diffs': [],
        'certificate_written': 'ml-controller/services/allocator_source_equivalence.json',
    }
    receipt_sha = repin_static._canonical_json_sha256(
        {k: v for k, v in report_body.items() if k not in ('generated_at', 'certificate_written')}
    )
    report_body['proof_receipt_sha256'] = receipt_sha

    cert = {
        'schema_version': 'allocator-source-equivalence-v1',
        'scope': 'frozen_allocation_economics_unchanged',
        'evidence_fixture_sha256': fixture_sha,
        'proof_receipt_sha256': receipt_sha,
        'old_commit': old_c,
        'new_commit': new_c,
        'policy_source_identity': policy_id,
        'runtime_source_identity': runtime_id,
    }
    svc = repo / 'ml-controller' / 'services'
    (svc / 'allocator_source_equivalence.json').write_text(json.dumps(cert, indent=2) + '\n', encoding='utf-8')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'cert without proof report')
    # Missing proof report -> treated as NO cert (returns actual runtime hash)
    h_missing = _git(repo, 'rev-parse', 'HEAD')
    assert repin_static.static_source_identities(repo, h_missing)['allocator_source_identity'] == runtime_id

    # Co-committed valid proof report -> resolves to policy_id
    (svc / 'allocator_source_equivalence_proof.json').write_text(
        json.dumps(report_body, indent=2) + '\n', encoding='utf-8',
    )
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'add valid proof report')
    h_valid = _git(repo, 'rev-parse', 'HEAD')
    assert repin_static.static_source_identities(repo, h_valid)['allocator_source_identity'] == policy_id

    # Tampered commit or privacy leak (stock symbol key) -> treated as NO cert
    leaked = {**report_body, 'extra': {'2330': 0.1}}
    leaked['proof_receipt_sha256'] = repin_static._canonical_json_sha256(
        {k: v for k, v in leaked.items() if k not in ('generated_at', 'certificate_written', 'proof_receipt_sha256')}
    )
    cert_leaked = {**cert, 'proof_receipt_sha256': leaked['proof_receipt_sha256']}
    (svc / 'allocator_source_equivalence.json').write_text(json.dumps(cert_leaked, indent=2) + '\n', encoding='utf-8')
    (svc / 'allocator_source_equivalence_proof.json').write_text(json.dumps(leaked, indent=2) + '\n', encoding='utf-8')
    _git(repo, 'commit', '-qam', 'leaked stock code in report')
    h_leaked = _git(repo, 'rev-parse', 'HEAD')
    assert repin_static.static_source_identities(repo, h_leaked)['allocator_source_identity'] == runtime_id


def test_g2_static_native_rescore_and_retired_constants_strictness(tmp_path: Path) -> None:
    repo = _init_static_repo(tmp_path)
    head = _git(repo, 'rev-parse', 'HEAD')

    # Retired constants parsed cleanly
    rv, rfk = repin_static.static_retired_constants(repo, head)
    assert rv == {'OLD_VAR': '100'}
    assert rfk == {'ml:config.old_flag': None}

    # Optional rescore path included when present in native_paper_sandbox.py
    rescore_content = '# legacy rescore\n'
    (repo / 'ml-controller' / 'routers').mkdir(parents=True, exist_ok=True)
    (repo / 'ml-controller' / 'routers' / 'rescore.py').write_text(rescore_content, encoding='utf-8')
    (repo / 'ml-controller' / 'services' / 'native_paper_sandbox.py').write_text(
        'import hashlib\n'
        'from pathlib import Path\n'
        'def native_execution_identity(runner: Path | None = None) -> str:\n'
        "    return 'native-paper-v1:' + digest({\n"
        "        'bundle': hashlib.sha256(runner.read_bytes()).hexdigest(),\n"
        "        'private_host': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),\n"
        "        'rescore': hashlib.sha256((Path(__file__).parents[1] / 'routers/rescore.py').read_bytes()).hexdigest(),\n"
        "        'pipeline': {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()\n"
        "            for name in ('p1.py',)},\n"
        '    })\n',
        encoding='utf-8',
    )
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'add legacy rescore')
    head_rescore = _git(repo, 'rev-parse', 'HEAD')
    parts = repin_static.static_native_execution_parts(repo, head_rescore, bundle_sha256='a' * 64)
    assert parts['rescore'] == _sha(rescore_content.encode('utf-8'))

    # Non-constant expression in RETIRED_EXECUTION_VARIABLES -> static_identity_unparseable
    (repo / 'ml-controller' / 'services' / 'strategy_nav_runtime_approval.py').write_text(
        "import os\n"
        "RETIRED_EXECUTION_VARIABLES = {'OLD_VAR': os.environ.get('X')}\n"
        "RETIRED_FROZEN_KV = {}\n",
        encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', 'non-constant retired var')
    head_bad_ret = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(repin_static.StaticIdentityError) as exc:
        repin_static.static_retired_constants(repo, head_bad_ret)
    assert exc.value.code == 'static_identity_unparseable'
