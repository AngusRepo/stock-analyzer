"""ci/compare_failures.py: CI-executed subprocess gate tests (critical scope, allowlist format/W3, CI_TODAY, expiry).

Division of coverage:
- This file runs in CI (`controller` shards) and guards the end-to-end subprocess gate contract.
- `ci/test_compare_failures.py` provides fast local unit/CLI coverage of parser edge cases,
  Asia/Taipei timezone boundary handling, stacked-PR `main` args, and repo `ci/known_failures.txt`.
"""
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / 'ci' / 'compare_failures.py'
CRITICAL_LIST = REPO / 'ci' / 'critical_controller_tests.txt'
SUITES = ('worker', 'controller', 'frontend', 'hygiene', 'service', 'shioaji', 'r33_colab')
CRITICAL_TEST = 'controller: tests.test_verify_pipeline_graph::test_fixture'
OTHER_TEST = 'controller: tests.test_tabpack_core16::test_fixture'
FIXTURE_TODAY = '2026-12-11'
FIXTURE_EXPIRY = '2026-12-12'


def gate(tmp_path, head=None, base=None, flaky=(), critical_list=CRITICAL_LIST, known_failures=None,
         today=None, extra_args=()):
    """Run the gate over artifacts where every suite reported; head/base map suite -> ids."""
    for side, lists in (('head', head or {}), ('base', base or {})):
        for suite in SUITES:
            out = tmp_path / f'failures-{suite}-{side}'
            out.mkdir()
            (out / 'failures.txt').write_text(''.join(f'{i}\n' for i in lists.get(suite, ())), encoding='utf-8')
    if flaky:
        (tmp_path / 'flaky-controller').mkdir()
        (tmp_path / 'flaky-controller' / 'flaky.txt').write_text(''.join(f'{i}\n' for i in flaky), encoding='utf-8')
    args = [sys.executable, str(SCRIPT), str(tmp_path)] + ([str(critical_list)] if critical_list else []) + list(extra_args)
    # Without GITHUB_STEP_SUMMARY the report only goes to stdout, not into the CI run's summary.
    env = {
        k: v for k, v in os.environ.items()
        if k not in ('GITHUB_STEP_SUMMARY', 'CI_KNOWN_FAILURES', 'CI_TODAY')
    } | {'PYTHONUTF8': '1'}
    if known_failures is not None:
        known_file = tmp_path / 'known_failures.txt'
        known_file.write_text(''.join(f'{line}\n' for line in known_failures), encoding='utf-8')
        env['CI_KNOWN_FAILURES'] = str(known_file)
    if today is not None:
        env['CI_TODAY'] = today
    return subprocess.run(args, capture_output=True, text=True, encoding='utf-8', env=env)


def test_r33_colab_failures_block_unless_allowlisted_preexisting(tmp_path):
    test = 'r33_colab: scripts.r33_colab.runner.tests.test_runner::test_broken_contract'
    cases = (
        ('preexisting-allowlisted', {'r33_colab': [test]}, {'r33_colab': [test]},
         [f'{test} # board#777 allowlisted; remove after {FIXTURE_EXPIRY}'], 0),
        ('preexisting-unlisted', {'r33_colab': [test]}, {'r33_colab': [test]}, [], 1),
        ('new', {'r33_colab': [test]}, {},
         [f'{test} # board#777 allowlisted; remove after {FIXTURE_EXPIRY}'], 1),
        ('install', {'r33_colab': ['r33_colab: dependency install']}, {'r33_colab': ['r33_colab: dependency install']},
         [f'r33_colab: dependency install # board#777 infra; remove after {FIXTURE_EXPIRY}'], 1),
    )
    for name, head, base, known, code in cases:
        root = tmp_path / name
        root.mkdir()
        result = gate(root, head=head, base=base, known_failures=known, today=FIXTURE_TODAY)
        assert result.returncode == code, (name, result.stdout)
        if name == 'new':
            assert '### r33_colab: new failures' in result.stdout and test in result.stdout


def test_clean_head_passes(tmp_path):
    assert gate(tmp_path).returncode == 0


def test_critical_list_covers_core_contracts_and_every_file_exists():
    text = CRITICAL_LIST.read_text(encoding='utf-8')
    for core_file in (
        'ml-controller/tests/test_verify_pipeline_graph.py',
        'ml-controller/tests/test_market_segment_policy.py',
        'ml-controller/tests/test_model_ic_tracker.py',
        'ml-controller/tests/test_train_serve_parity_contract.py',
        'ml-controller/tests/test_sector_flow_proxy.py',
    ):
        assert core_file in text
    assert 'test_tabpack_core16' not in text
    entries = [line.strip() for line in text.splitlines() if line.strip() and not line.strip().startswith('#')]
    assert len(entries) >= 45
    for rel in entries:
        assert (REPO / rel).is_file(), f'missing critical controller test: {rel}'


def test_preexisting_controller_failure_outside_critical_scope_passes_only_when_allowlisted(tmp_path):
    allowed = tmp_path / 'allowed'
    allowed.mkdir()
    result = gate(allowed, head={'controller': [OTHER_TEST]}, base={'controller': [OTHER_TEST]},
                  known_failures=[f'{OTHER_TEST} # board#235 allowlisted fixture; remove after {FIXTURE_EXPIRY}'],
                  today=FIXTURE_TODAY)
    assert result.returncode == 0, result.stdout
    assert '| **unlisted** |' in result.stdout

    unlisted = tmp_path / 'unlisted'
    unlisted.mkdir()
    blocked = gate(unlisted, head={'controller': [OTHER_TEST]}, base={'controller': [OTHER_TEST]},
                   known_failures=[], today=FIXTURE_TODAY)
    assert blocked.returncode == 1, blocked.stdout
    assert 'pre-existing failures not in ci/known_failures.txt' in blocked.stdout
    assert OTHER_TEST in blocked.stdout


def test_preexisting_controller_failure_in_critical_scope_blocks_even_when_allowlisted(tmp_path):
    result = gate(tmp_path, head={'controller': [CRITICAL_TEST]}, base={'controller': [CRITICAL_TEST]},
                  known_failures=[f'{CRITICAL_TEST} # board#235 critical cannot be allowlisted; remove after {FIXTURE_EXPIRY}'],
                  today=FIXTURE_TODAY)
    assert result.returncode == 1
    assert 'failures in the critical scope' in result.stdout and CRITICAL_TEST in result.stdout
    assert 'invalid format' not in result.stdout


def test_preexisting_worker_frontend_hygiene_failures_block(tmp_path):
    for suite, failure in (('worker', 'worker: src/lib/a.test.ts :: a'), ('frontend', 'frontend: vite build'),
                           ('hygiene', 'hygiene: P12 secret scan')):
        root = tmp_path / suite
        root.mkdir()
        assert gate(root, head={suite: [failure]}, base={suite: [failure]}).returncode == 1, suite


def test_preexisting_controller_ids_without_a_test_module_block(tmp_path):
    for n, failure in enumerate(('controller worker-python: src/lib/a.test.ts :: a', 'controller-3: dependency install',
                                 'controller: worker python tests produced no report')):
        root = tmp_path / str(n)
        root.mkdir()
        assert gate(root, head={'controller': [failure]}, base={'controller': [failure]}).returncode == 1, failure


def test_service_failures_block_unless_allowlisted_preexisting(tmp_path):
    # Same module name as a critical controller file: service ids never enter the critical scope,
    # but pre-existing service failures still require an explicit allowlist entry.
    test = 'service: tests.test_verify_pipeline_graph::test_fixture'
    cases = (
        ('preexisting-allowlisted', {'service': [test]}, {'service': [test]},
         [f'{test} # board#235 allowlisted; remove after {FIXTURE_EXPIRY}'], 0),
        ('preexisting-unlisted', {'service': [test]}, {'service': [test]}, [], 1),
        ('new', {'service': [test]}, {},
         [f'{test} # board#235 allowlisted; remove after {FIXTURE_EXPIRY}'], 1),
        ('install', {'service': ['service: dependency install']}, {'service': ['service: dependency install']},
         [f'service: dependency install # board#235 infra; remove after {FIXTURE_EXPIRY}'], 1),
    )
    for name, head, base, known, code in cases:
        root = tmp_path / name
        root.mkdir()
        result = gate(root, head=head, base=base, known_failures=known, today=FIXTURE_TODAY)
        assert result.returncode == code, (name, result.stdout)
        if name == 'preexisting-unlisted':
            assert 'pre-existing failures not in ci/known_failures.txt' in result.stdout and test in result.stdout
        if name == 'new':
            assert '### service: new failures' in result.stdout and test in result.stdout


def test_shioaji_failures_block_unless_allowlisted_preexisting(tmp_path):
    test = 'shioaji: shioaji-proxy/tests.test_proxy::test_fixture'
    cases = (
        ('preexisting-allowlisted', {'shioaji': [test]}, {'shioaji': [test]},
         [f'{test} # board#653 allowlisted; remove after {FIXTURE_EXPIRY}'], 0),
        ('preexisting-unlisted', {'shioaji': [test]}, {'shioaji': [test]}, [], 1),
        ('new', {'shioaji': [test]}, {},
         [f'{test} # board#653 allowlisted; remove after {FIXTURE_EXPIRY}'], 1),
        ('install', {'shioaji': ['shioaji: dependency install']}, {'shioaji': ['shioaji: dependency install']},
         [f'shioaji: dependency install # board#653 infra; remove after {FIXTURE_EXPIRY}'], 1),
    )
    for name, head, base, known, code in cases:
        root = tmp_path / name
        root.mkdir()
        result = gate(root, head=head, base=base, known_failures=known, today=FIXTURE_TODAY)
        assert result.returncode == code, (name, result.stdout)
        if name == 'preexisting-unlisted':
            assert 'pre-existing failures not in ci/known_failures.txt' in result.stdout and test in result.stdout
        if name == 'new':
            assert '### shioaji: new failures' in result.stdout and test in result.stdout


def test_new_failure_in_allowlist_still_blocks(tmp_path):
    result = gate(tmp_path, head={'controller': [OTHER_TEST]}, base={},
                  known_failures=[f'{OTHER_TEST} # board#235 allowlisted; remove after {FIXTURE_EXPIRY}'],
                  today=FIXTURE_TODAY)
    assert result.returncode == 1, result.stdout
    assert '### controller: new failures' in result.stdout and OTHER_TEST in result.stdout
    assert 'invalid format' not in result.stdout


def test_invalid_allowlist_format_blocks(tmp_path):
    result = gate(tmp_path, known_failures=[f'{OTHER_TEST}'], today=FIXTURE_TODAY)
    assert result.returncode == 1, result.stdout
    assert 'invalid format' in result.stdout and 'line 1' in result.stdout and OTHER_TEST in result.stdout


def test_allowlist_missing_remove_after_blocks_per_w3(tmp_path):
    result = gate(tmp_path, head={'controller': [OTHER_TEST]}, base={'controller': [OTHER_TEST]},
                  known_failures=[f'{OTHER_TEST} # board#235 missing expiry date'],
                  today=FIXTURE_TODAY)
    assert result.returncode == 1, result.stdout
    assert 'invalid format' in result.stdout
    assert 'missing required `remove after YYYY-MM-DD`' in result.stdout
    assert OTHER_TEST in result.stdout


def test_allowlist_invalid_remove_after_date_blocks(tmp_path):
    result = gate(tmp_path, known_failures=[f'{OTHER_TEST} # board#235 bad date; remove after 2026-13-01'],
                  today=FIXTURE_TODAY)
    assert result.returncode == 1, result.stdout
    assert 'invalid format' in result.stdout
    assert '2026-13-01' in result.stdout


def test_allowlist_expiry_enforcement_and_passing_reports_both(tmp_path):
    entry = f'{OTHER_TEST} # board#235 fixed-on-main; remove after {FIXTURE_EXPIRY}'

    # On the expiry date itself: still passes (strictly today > expiry).
    on_day = tmp_path / 'on_day'
    on_day.mkdir()
    ok = gate(on_day, head={'controller': [OTHER_TEST]}, base={'controller': [OTHER_TEST]},
              known_failures=[entry], today=FIXTURE_EXPIRY)
    assert ok.returncode == 0, ok.stdout

    # One day after expiry while still failing: blocked and lists test id.
    expired = tmp_path / 'expired'
    expired.mkdir()
    fail = gate(expired, head={'controller': [OTHER_TEST]}, base={'controller': [OTHER_TEST]},
                known_failures=[entry], today='2026-12-13')
    assert fail.returncode == 1, fail.stdout
    assert 'allowlist: expired entries' in fail.stdout
    assert OTHER_TEST in fail.stdout

    # One day after expiry AND now passing: blocked and prints BOTH sections.
    both = tmp_path / 'both'
    both.mkdir()
    fail_both = gate(both, head={}, base={}, known_failures=[entry], today='2026-12-13')
    assert fail_both.returncode == 1, fail_both.stdout
    assert 'allowlist: expired entries' in fail_both.stdout
    assert 'now passing — delete this line from ci/known_failures.txt' in fail_both.stdout
    assert '### controller: known failures now passing (remove from ci/known_failures.txt)' in fail_both.stdout
    assert fail_both.stdout.count(OTHER_TEST) >= 2


def test_cli_today_overrides_ci_today_and_invalid_ci_today_blocks(tmp_path):
    entry = f'{OTHER_TEST} # board#235 override; remove after {FIXTURE_EXPIRY}'
    override_dir = tmp_path / 'override'
    override_dir.mkdir()
    ok = gate(override_dir, head={'controller': [OTHER_TEST]}, base={'controller': [OTHER_TEST]},
              known_failures=[entry], today='2026-12-20', extra_args=('--today', FIXTURE_TODAY))
    assert ok.returncode == 0, ok.stdout + ok.stderr

    bad_dir = tmp_path / 'bad_env'
    bad_dir.mkdir()
    bad = gate(bad_dir, known_failures=[], today='2026-13-99')
    assert bad.returncode != 0
    assert 'invalid CI_TODAY date' in bad.stderr


def test_allowlisted_passing_failure_reports_without_blocking(tmp_path):
    result = gate(tmp_path, head={}, base={},
                  known_failures=[f'{OTHER_TEST} # board#235 fixed-on-main; remove after {FIXTURE_EXPIRY}'],
                  today=FIXTURE_TODAY)
    assert result.returncode == 0, result.stdout
    assert '### controller: known failures now passing (remove from ci/known_failures.txt)' in result.stdout
    assert OTHER_TEST in result.stdout


def test_new_failure_outside_critical_scope_still_blocks_unless_flaky(tmp_path):
    (tmp_path / 'new').mkdir()
    (tmp_path / 'flaky').mkdir()
    assert gate(tmp_path / 'new', head={'controller': [OTHER_TEST]}).returncode == 1
    assert gate(tmp_path / 'flaky', head={'controller': [OTHER_TEST]}, flaky=[OTHER_TEST]).returncode == 0


def test_unreadable_or_invalid_critical_list_blocks(tmp_path):
    empty_file = tmp_path / 'empty.txt'
    empty_file.write_text('# comments only\n\n', encoding='utf-8')
    ghost_file = tmp_path / 'ghost.txt'
    ghost_file.write_text(
        'ml-controller/tests/test_verify_pipeline_graph.py\n'
        'ml-controller/tests/test_nonexistent_ghost_969.py\n',
        encoding='utf-8',
    )
    bad_path_file = tmp_path / 'bad_path.txt'
    bad_path_file.write_text('tests\\test_verify_pipeline_graph.py\n', encoding='utf-8')

    cases = (
        ('absent', None, 'not provided'),
        ('missing', tmp_path / 'none.txt', 'file not found'),
        ('empty', empty_file, 'empty list'),
        ('ghost', ghost_file, 'missing test file'),
        ('bad_path', bad_path_file, 'invalid path'),
    )
    for name, list_path, expected in cases:
        root = tmp_path / name
        root.mkdir()
        result = gate(root, critical_list=list_path)
        assert result.returncode == 1, (name, result.stdout)
        assert expected in result.stdout, (name, result.stdout)
