"""Gate: fail on failures the head has and the base does not, and on any head failure
inside the critical scope.

usage: compare_failures.py [--today YYYY-MM-DD] [--repo-root DIR] <artifacts-dir> <ci/critical_controller_tests.txt> [<main-cache-dir> <main-label>]

Input: a directory of downloaded artifacts failures-<suite>-<side>/failures.txt.
A missing head artifact means the suite did not run and fails the gate; a
missing base artifact is treated as an empty baseline (strictest choice).

Critical scope = the worker, frontend and hygiene suites, the worker tests that drive
controller Python, and the controller test files listed in ci/critical_controller_tests.txt.
There a failure blocks even when the base has it too. A missing, blank, malformed, duplicate,
or stale (non-existent test file) critical list blocks the gate. The service (ml-service),
shioaji (shioaji-proxy/research), and r33_colab (scripts/r33_colab) suites are outside the
critical scope: only their new or unlisted pre-existing failures block.

Every entry in ci/known_failures.txt must carry `# board#<n> <reason>` and a valid
`remove after YYYY-MM-DD` date. Any entry whose expiry date is strictly before today
(Asia/Taipei, UTC+8) blocks the gate until removed or explicitly resolved.

For a PR stacked on another PR's branch, main's cached lists (ci/base_cache.py layout,
controller shards separate) add an informational "vs main" section: failures the head
inherits from its stack base would be new once the stack is cut against main. It never
changes the exit code.
"""
import argparse
from datetime import date, datetime, timedelta, timezone
import os
import re
import sys
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

SUITES = ('worker', 'controller', 'frontend', 'hygiene', 'service', 'shioaji', 'r33_colab')
COUNTED_SUITES = tuple(s for s in SUITES if s != 'hygiene')
COUNTS_LINE_RE = re.compile(r'^([A-Za-z0-9_-]+):\s+executed=(\d+)\s+skipped=(\d+)$')
REMOVED_TESTS_HEADER_RE = re.compile(r'^\s*(?:#{1,6}\s+)?REMOVED-TESTS:\s*$')
REMOVED_TEST_ENTRY_RE = re.compile(r'^\s*-\s+([A-Za-z0-9_-]+):\s+(.+?)\s*—\s*(.+?)\s*$')
FENCE_RE = re.compile(r'^\s*(```|~~~)')
KNOWN_LINE_RE = re.compile(r'^(.+?)\s+#\s+board#(\d+)\s+(\S.*)$')
REMOVE_AFTER_RE = re.compile(r'\bremove after(?:\s+([^\s;,)]+))?', re.IGNORECASE)
ISO_DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')
CRITICAL_TEST_PATH_RE = re.compile(r'^ml-controller/tests/(test_[A-Za-z0-9_]+)\.py$')

try:
    TAIPEI_TZ = ZoneInfo('Asia/Taipei')
except ZoneInfoNotFoundError:
    TAIPEI_TZ = timezone(timedelta(hours=8))

# Fails whenever native identity inputs change without a re-pin; still blocking (main must keep
# building), but labelled so it reads as "re-pin needed" (the native-identity check says what).
REPIN = {'controller: tests.test_native_storage_equivalence::test_exact_running_behavior_release_retains_separate_identity'}


def parse_iso_date(raw):
    if not raw or not ISO_DATE_RE.fullmatch(raw):
        raise ValueError(f'expected YYYY-MM-DD, got {raw!r}')
    return date.fromisoformat(raw)


def today_taipei():
    return datetime.now(TAIPEI_TZ).date()


def resolve_today(explicit_today=None):
    """Resolve the check date: explicit `--today` > `CI_TODAY` env var (tests only) > Asia/Taipei today."""
    if explicit_today is not None:
        return parse_iso_date(explicit_today) if isinstance(explicit_today, str) else explicit_today
    env_today = os.environ.get('CI_TODAY', '').strip()
    if env_today:
        return parse_iso_date(env_today)
    return today_taipei()


def read_known_failures(path):
    """Parse ci/known_failures.txt; every non-blank, non-comment line must carry
    `# board#<n> <reason>` with a valid `remove after YYYY-MM-DD` date."""
    if not path.is_file():
        return {}, [f'file not found: `{path}`']
    entries, errors = {}, []
    for lineno, raw in enumerate(path.read_text(encoding='utf-8').splitlines(), start=1):
        stripped = raw.strip()
        if not stripped or stripped.startswith('#'):
            continue
        match = KNOWN_LINE_RE.match(stripped)
        if not match:
            errors.append(f'line {lineno}: `{stripped}`')
            continue
        failure_id = match.group(1).strip()
        reason = match.group(3)
        date_matches = list(REMOVE_AFTER_RE.finditer(reason))
        if not date_matches:
            errors.append(f'line {lineno}: missing required `remove after YYYY-MM-DD`: `{stripped}`')
            continue
        if len(date_matches) > 1:
            errors.append(f'line {lineno}: multiple `remove after` dates: `{stripped}`')
            continue
        raw_date = date_matches[0].group(1)
        try:
            expiry = parse_iso_date(raw_date)
        except ValueError:
            errors.append(f'line {lineno}: invalid `remove after` date `{raw_date or ""}`: `{stripped}`')
            continue
        if failure_id in entries:
            errors.append(f'line {lineno}: duplicate entry `{failure_id}`')
            continue
        entries[failure_id] = expiry
    return entries, errors


def find_expired_entries(known_entries, today):
    """Return sorted (failure_id, expiry_date) pairs strictly expired as of `today`."""
    return sorted(
        ((failure_id, expiry) for failure_id, expiry in known_entries.items() if today > expiry),
        key=lambda pair: (pair[1], pair[0]),
    )


def read_critical_controller_tests(path, repo_root=None):
    """Parse ci/critical_controller_tests.txt into (module_names, errors).

    Every non-blank, non-comment line must be a repo-relative POSIX path matching
    `ml-controller/tests/test_<name>.py`, have no duplicates, and point to an
    existing file under `repo_root`. A missing, empty, malformed, or stale list
    returns errors so the CI gate fails closed.
    """
    if path is None:
        return set(), ['critical controller test list path not provided']
    list_path = Path(path)
    if not list_path.is_file():
        return set(), [f'file not found: `{list_path}`']
    root = Path(repo_root) if repo_root is not None else Path(__file__).resolve().parent.parent

    modules, errors = set(), []
    for lineno, raw in enumerate(list_path.read_text(encoding='utf-8').splitlines(), start=1):
        stripped = raw.strip()
        if not stripped or stripped.startswith('#'):
            continue
        match = CRITICAL_TEST_PATH_RE.fullmatch(stripped)
        if not match:
            errors.append(
                f'line {lineno}: invalid path `{stripped}` (expected `ml-controller/tests/test_<name>.py`)'
            )
            continue
        module = match.group(1)
        if module in modules:
            errors.append(f'line {lineno}: duplicate entry `{stripped}`')
            continue
        if not (root / stripped).is_file():
            errors.append(f'line {lineno}: missing test file `{stripped}`')
            continue
        modules.add(module)

    if not modules and not errors:
        errors.append(f'empty list in `{list_path}` (no controller test files listed)')
    return modules, errors


def in_critical_scope(suite, failure, critical_modules):
    """Controller ids outside the critical file list keep the head-vs-base rule, and so do service
    (ml-service), shioaji (shioaji-proxy/research), and r33_colab (scripts/r33_colab) tests;
    an id without a test module (dependency install, missing report) is in scope."""
    if suite not in ('controller', 'service', 'shioaji', 'r33_colab') or not failure.startswith(f'{suite}: '):
        return True
    module = re.search(r'\btest_\w+', failure)
    return module is None or (suite == 'controller' and module.group(0) in critical_modules)


def read(root, suite, side):
    path = root / f'failures-{suite}-{side}' / 'failures.txt'
    if not path.exists():
        return None
    return {line.strip() for line in path.read_text(encoding='utf-8').splitlines() if line.strip()}


def parse_counts_file(path, expected_suite=None):
    """Parse a single-line counts.txt file into (executed, skipped), or None if missing/malformed."""
    if not path.exists():
        return None
    lines = [line.strip() for line in path.read_text(encoding='utf-8').splitlines() if line.strip()]
    if len(lines) != 1:
        return None
    match = COUNTS_LINE_RE.fullmatch(lines[0])
    if not match:
        return None
    suite, executed, skipped = match.group(1), int(match.group(2)), int(match.group(3))
    if expected_suite is not None and suite != expected_suite:
        return None
    return executed, skipped


def read_counts(root, suite, side):
    if suite not in COUNTED_SUITES:
        return None
    return parse_counts_file(root / f'failures-{suite}-{side}' / 'counts.txt', expected_suite=suite)


def parse_removed_tests(pr_body):
    """Parse REMOVED-TESTS: sections from a PR body markdown string.

    Accepted bullet format (outside fenced code blocks):
        REMOVED-TESTS:
        - <suite>: <test id or filename> — <reason>

    Lines missing a valid counted `<suite>:` prefix, test reference, em-dash `—`, or reason
    do not count. Returns {suite: [(target, reason), ...]}.
    """
    entries = {}
    seen = set()
    if not pr_body:
        return entries

    in_fence = False
    fence_marker = ''
    in_block = False

    for raw in pr_body.splitlines():
        fence_match = FENCE_RE.match(raw)
        if fence_match:
            marker = fence_match.group(1)
            if not in_fence:
                in_fence = True
                fence_marker = marker
            elif marker == fence_marker:
                in_fence = False
                fence_marker = ''
            continue
        if in_fence:
            continue

        if REMOVED_TESTS_HEADER_RE.match(raw):
            in_block = True
            continue

        if not in_block:
            continue

        stripped = raw.strip()
        if not stripped:
            continue

        if stripped.startswith('-'):
            match = REMOVED_TEST_ENTRY_RE.match(raw)
            if not match:
                continue
            suite, target, reason = match.group(1), match.group(2).strip(), match.group(3).strip()
            if suite not in COUNTED_SUITES or not target or not reason:
                continue
            key = (suite, target, reason)
            if key in seen:
                continue
            seen.add(key)
            entries.setdefault(suite, []).append((target, reason))
        else:
            in_block = False

    return entries


def read_removed_tests(pr_body_path=None, pr_body_text=None):
    if pr_body_text is not None:
        return parse_removed_tests(pr_body_text)
    if pr_body_path is not None and pr_body_path.is_file():
        return parse_removed_tests(pr_body_path.read_text(encoding='utf-8'))
    return {}


def read_rerun(root, suite, kind):
    """Head-only failures that passed when rerun (flaky) or also failed on the base (stale),
    written by ci/rerun_new_failures.py."""
    path = root / f'{kind}-{suite}' / f'{kind}.txt'
    return {l.strip() for l in path.read_text(encoding='utf-8').splitlines() if l.strip()} if path.exists() else set()


def read_flaky(root, suite):
    return read_rerun(root, suite, 'flaky')


def item(n):
    return f'- `{n}`' + (' (re-pin needed: see the native-identity check)' if n in REPIN else '')


def read_main(main_dir, suite):
    """main's cached list for a suite; controller is the union of its shard lists."""
    paths = sorted(main_dir.glob('failures-controller-*.txt')) if suite == 'controller' else [main_dir / f'failures-{suite}.txt']
    if not paths or not all(p.exists() for p in paths):
        return None
    return {l.strip() for p in paths for l in p.read_text(encoding='utf-8').splitlines() if l.strip()}


def read_main_counts(main_dir, suite):
    """main's cached counts for a suite; controller is the sum of its shard counts (all shards required)."""
    if suite not in COUNTED_SUITES:
        return None
    if suite == 'controller':
        failure_paths = sorted(main_dir.glob('failures-controller-*.txt'))
        if not failure_paths:
            return None
        total_exec = 0
        total_skip = 0
        for fpath in failure_paths:
            shard_name = fpath.stem.removeprefix('failures-')
            parsed = parse_counts_file(main_dir / f'counts-{shard_name}.txt', expected_suite=shard_name)
            if parsed is None:
                return None
            total_exec += parsed[0]
            total_skip += parsed[1]
        return total_exec, total_skip
    return parse_counts_file(main_dir / f'counts-{suite}.txt', expected_suite=suite)


def _format_signed(delta):
    return f'+{delta}' if delta > 0 else str(delta)


def main_section(root, main_dir, main_label):
    title = f'## vs main {main_label} (informational, not blocking)'
    if not main_dir.is_dir():
        return [title, '', 'No cached failure lists for main; nothing to compare.']
    rows = ['| suite | new vs main | of which inherited from the stack base | counts vs main |', '|---|---|---|---|']
    notes = []
    for suite in SUITES:
        head, ref = read(root, suite, 'head'), read_main(main_dir, suite)
        if head is None or ref is None:
            rows.append(f'| {suite} | - | - | - |')
            continue
        new_vs_main = head - ref - read_flaky(root, suite) - read_rerun(root, suite, 'stale')
        inherited = sorted(new_vs_main & (read(root, suite, 'base') or set()))
        head_counts = read_counts(root, suite, 'head')
        main_counts = read_main_counts(main_dir, suite)
        if head_counts is not None and main_counts is not None:
            d_exec = head_counts[0] - main_counts[0]
            d_skip = head_counts[1] - main_counts[1]
            counts_cell = (
                f'exec {main_counts[0]}->{head_counts[0]} ({_format_signed(d_exec)}), '
                f'skip {main_counts[1]}->{head_counts[1]} ({_format_signed(d_skip)})'
            )
        else:
            counts_cell = '-'
        rows.append(f'| {suite} | {len(new_vs_main)} | {len(inherited)} | {counts_cell} |')
        if inherited:
            notes.append(f'### {suite}: inherited from the stack base, new against main\n'
                         + '\n'.join(f'- `{i}`' for i in inherited))
    return [title, '', *rows, '', *notes]


def safe_main_section(root, main_dir, main_label):
    """Informational only: whatever goes wrong here must not touch the gate's verdict or report."""
    try:
        return main_section(root, main_dir, main_label)
    except Exception as error:
        return [f'## vs main {main_label} (informational, not blocking)', '', f'Not compared: {error!r}'[:300]]


def evaluate_counts(root, head_present, removed_tests):
    """Evaluate per-suite test count ratchets (executed drop / skipped increase) against REMOVED-TESTS."""
    counts_blocked = False
    rows = [
        '### Test counts',
        '',
        '| suite | base executed | head executed | base skipped | head skipped | status |',
        '|---|---|---|---|---|---|',
    ]
    notes = []
    for suite in COUNTED_SUITES:
        if not head_present.get(suite, False):
            rows.append(f'| {suite} | - | did not run | - | - | **blocked** |')
            continue
        head_c = read_counts(root, suite, 'head')
        base_c = read_counts(root, suite, 'base')
        if head_c is None:
            counts_blocked = True
            b_ex = str(base_c[0]) if base_c is not None else '-'
            b_sk = str(base_c[1]) if base_c is not None else '-'
            rows.append(f'| {suite} | {b_ex} | missing | {b_sk} | missing | **blocked** |')
            notes.append(f'- counts: {suite} head missing (blocking)')
            continue
        if base_c is None:
            rows.append(f'| {suite} | unavailable | {head_c[0]} | unavailable | {head_c[1]} | base unavailable |')
            notes.append(f'- counts: {suite} base unavailable')
            continue

        b_ex, b_sk = base_c
        h_ex, h_sk = head_c
        exec_drop = max(0, b_ex - h_ex)
        skip_inc = max(0, h_sk - b_sk)
        deficit = max(exec_drop, skip_inc)
        if deficit == 0:
            rows.append(f'| {suite} | {b_ex} | {h_ex} | {b_sk} | {h_sk} | ok |')
            continue

        delta_parts = []
        if exec_drop > 0:
            delta_parts.append(f'executed {b_ex} -> {h_ex} (-{exec_drop})')
        if skip_inc > 0:
            delta_parts.append(f'skipped {b_sk} -> {h_sk} (+{skip_inc})')
        delta_desc = ', '.join(delta_parts)

        waivers = removed_tests.get(suite, [])
        if len(waivers) >= deficit:
            rows.append(f'| {suite} | {b_ex} | {h_ex} | {b_sk} | {h_sk} | ⚠️ waived ({len(waivers)}/{deficit}) |')
            waiver_detail = '\n'.join(f'  - `{suite}: {target}` — {reason}' for target, reason in waivers)
            notes.append(
                f'- ⚠️ `{suite}`: {delta_desc} (deficit={deficit}), waived by `REMOVED-TESTS:` '
                f'({len(waivers)} listed):\n{waiver_detail}'
            )
        else:
            counts_blocked = True
            rows.append(f'| {suite} | {b_ex} | {h_ex} | {b_sk} | {h_sk} | **blocked (deficit={deficit})** |')
            notes.append(
                f'- ❌ `{suite}`: {delta_desc} (deficit={deficit}, valid `REMOVED-TESTS:` entries={len(waivers)}) — '
                f'add a `REMOVED-TESTS:` block to the PR body (`- {suite}: <test id> — <reason>`)'
            )

    section = '\n'.join(rows + (['', *notes] if notes else []))
    return counts_blocked, section


def evaluate_gate(
    root,
    critical_tests_file=None,
    main_dir=None,
    main_label='',
    known_path=None,
    today=None,
    check_counts=False,
    pr_body_path=None,
    pr_body_text=None,
    repo_root=None,
):
    critical_modules, critical_errors = read_critical_controller_tests(
        critical_tests_file,
        repo_root=repo_root,
    )
    if known_path is None:
        known_path = Path(os.environ['CI_KNOWN_FAILURES']) if os.environ.get('CI_KNOWN_FAILURES') \
            else (Path(__file__).resolve().parent / 'known_failures.txt')
    check_date = resolve_today(today)

    known_entries, known_errors = read_known_failures(known_path)
    known_failures = set(known_entries)
    expired = find_expired_entries(known_entries, check_date)

    lines = ['| suite | head failures | pre-existing | **new** | **critical** | **unlisted** | flaky | fixed |',
             '|---|---|---|---|---|---|---|---|']
    blocked, details = bool(critical_errors) or (not critical_modules) or bool(known_errors) or bool(expired), []
    if critical_errors:
        details.append(f'### critical scope: invalid controller test list `{critical_tests_file}` (blocking)\n'
                       + '\n'.join(f'- {err}' for err in critical_errors))
    if known_errors:
        details.append(f'### allowlist: invalid format in `{known_path}` (blocking)\n'
                       + '\n'.join(f'- {err}' for err in known_errors))

    all_now_passing = set()
    head_present = {}
    suite_details = []
    for suite in SUITES:
        head, base = read(root, suite, 'head'), read(root, suite, 'base')
        head_present[suite] = head is not None
        if head is None:
            blocked = True
            lines.append(f'| {suite} | did not run | - | **blocked** | - | - | - | - |')
            continue
        base = base or set()
        flaky = (head - base) & read_flaky(root, suite)
        stale = (head - base - flaky) & read_rerun(root, suite, 'stale')
        new, fixed = sorted(head - base - flaky - stale), sorted(base - head)
        preexisting = (head & base) | stale
        # Pre-existing failures (stale ones included) inside the critical scope; new ones are already counted above.
        critical = sorted(f for f in preexisting if in_critical_scope(suite, f, critical_modules))
        unlisted = sorted(preexisting - known_failures)
        now_passing = sorted(k for k in known_failures if k.startswith(f'{suite}: ') and k not in head)
        all_now_passing.update(now_passing)
        blocked |= bool(new) or bool(critical) or bool(unlisted)
        lines.append(f'| {suite} | {len(head)} | {len(head & base) + len(stale)} | **{len(new)}** | **{len(critical)}** | **{len(unlisted)}** | {len(flaky)} | {len(fixed)} |')
        if new:
            suite_details.append(f'### {suite}: new failures\n' + '\n'.join(item(n) for n in new))
        if critical:
            suite_details.append(f'### {suite}: failures in the critical scope (also on base; blocking)\n' + '\n'.join(item(n) for n in critical))
        if unlisted:
            suite_details.append(f'### {suite}: pre-existing failures not in ci/known_failures.txt (blocking)\n'
                                 + '\n'.join(item(u) for u in unlisted))
        if stale:
            suite_details.append(f'### {suite}: pre-existing, missing from the cached base list (also fail on the base now; not blocking)\n'
                                 + '\n'.join(f'- `{s}`' for s in sorted(stale)))
        if flaky:
            suite_details.append(f'### {suite}: flaky (failed on head, passed on rerun; not blocking)\n'
                                 + '\n'.join(f'- `{f}`' for f in sorted(flaky)))
        if fixed:
            suite_details.append(f'### {suite}: fixed\n' + '\n'.join(f'- `{f}`' for f in fixed))
        if now_passing:
            suite_details.append(f'### {suite}: known failures now passing (remove from ci/known_failures.txt)\n'
                                 + '\n'.join(f'- `{k}`' for k in now_passing))

    if expired:
        expired_lines = []
        for failure_id, expiry in expired:
            suffix = ' (now passing — delete this line from ci/known_failures.txt)' if failure_id in all_now_passing else ''
            expired_lines.append(f'- `{failure_id}` — expired after `{expiry.isoformat()}`{suffix}')
        details.append(
            f'### allowlist: expired entries in `{known_path}` as of {check_date.isoformat()} Asia/Taipei (blocking)\n'
            + '\n'.join(expired_lines)
        )
    if check_counts:
        removed_tests = read_removed_tests(pr_body_path=pr_body_path, pr_body_text=pr_body_text)
        counts_blocked, counts_section = evaluate_counts(root, head_present, removed_tests)
        blocked |= counts_blocked
        details.append(counts_section)
    details.extend(suite_details)

    report = '\n'.join([
        '## CI gate: ' + ('❌ blocked' if blocked else '✅ no new failures, critical scope clean'),
        '',
        *lines,
        '',
        *details,
        *(['', *safe_main_section(root, main_dir, main_label)] if main_dir else []),
    ])
    return blocked, report


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description='Compare head vs base CI failure lists.')
    parser.add_argument('artifacts_dir', type=Path)
    parser.add_argument('critical_tests_file', nargs='?', type=Path, default=None)
    parser.add_argument('main_dir', nargs='?', type=Path, default=None)
    parser.add_argument('main_label', nargs='?', default='')
    parser.add_argument(
        '--repo-root',
        type=Path,
        default=None,
        help='Repository root for verifying critical controller test files exist on disk.',
    )
    parser.add_argument(
        '--today',
        default=None,
        help='Override current Asia/Taipei date for allowlist expiry checks (YYYY-MM-DD; overrides CI_TODAY).',
    )
    parser.add_argument(
        '--check-counts',
        action='store_true',
        default=False,
        help='Enforce per-suite test count ratchet (executed drop / skipped increase unless waived by REMOVED-TESTS).',
    )
    parser.add_argument(
        '--pr-body',
        type=Path,
        default=None,
        help='Path to PR body markdown file containing an optional REMOVED-TESTS: waiver block.',
    )
    args = parser.parse_args(argv)
    if args.main_dir is not None and not args.main_label:
        # Match previous len(sys.argv) > 4 behavior: main comparison requires both dir and label.
        args.main_dir = None
    today = None
    if args.today is not None:
        try:
            today = parse_iso_date(args.today)
        except ValueError as err:
            parser.error(f'invalid --today date: {err}')
    elif os.environ.get('CI_TODAY', '').strip():
        try:
            today = parse_iso_date(os.environ['CI_TODAY'].strip())
        except ValueError as err:
            parser.error(f'invalid CI_TODAY date: {err}')
    return args, today


def main(argv=None):
    args, today = parse_args(argv)
    blocked, report = evaluate_gate(
        args.artifacts_dir,
        critical_tests_file=args.critical_tests_file,
        main_dir=args.main_dir,
        main_label=args.main_label,
        today=today,
        check_counts=args.check_counts,
        pr_body_path=args.pr_body,
        repo_root=args.repo_root,
    )
    print(report)
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary, 'a', encoding='utf-8') as fh:
            fh.write(report + '\n')
    return 1 if blocked else 0


if __name__ == '__main__':
    sys.exit(main())
