"""pytest JUnit XML -> "<suite>: executed=<N> skipped=<M>" count summary.

usage: junit_counts.py [--suite SUITE] [--merge-counts PATH ...] [junit_xml ...]

Counts each <testcase> element exactly once:
  - <failure> or <error> present -> executed += 1
  - else <skipped> present (covers pytest.skip and pytest.xfail) -> skipped += 1
  - else (passed) -> executed += 1

Optionally sums existing counts.txt files via --merge-counts (e.g. combining
pytest JUnit XML with node:test counts inside controller-1).
"""
from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET

COUNTS_LINE_RE = re.compile(r'^([A-Za-z0-9_-]+):\s+executed=(\d+)\s+skipped=(\d+)$')
VALID_ROOT_TAGS = frozenset({'testsuite', 'testsuites'})


def format_counts_line(suite: str, executed: int, skipped: int) -> str:
    return f'{suite}: executed={executed} skipped={skipped}'


def parse_counts_text(text: str, expected_suite: str | None = None) -> tuple[str, int, int]:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) != 1:
        raise ValueError(f'expected exactly 1 non-empty counts line, got {len(lines)}')
    match = COUNTS_LINE_RE.fullmatch(lines[0])
    if not match:
        raise ValueError(f'invalid counts line: {lines[0]!r}')
    suite, executed, skipped = match.group(1), int(match.group(2)), int(match.group(3))
    if expected_suite is not None and suite != expected_suite:
        raise ValueError(f'expected suite {expected_suite!r}, got {suite!r}')
    return suite, executed, skipped


def count_junit_xml(path: Path) -> tuple[int, int]:
    tree = ET.parse(path)
    root = tree.getroot()
    if root.tag not in VALID_ROOT_TAGS:
        raise ValueError(f'unexpected JUnit XML root tag {root.tag!r} in {path}')
    executed = 0
    skipped = 0
    for case in root.iter('testcase'):
        if case.find('failure') is not None or case.find('error') is not None:
            executed += 1
        elif case.find('skipped') is not None:
            skipped += 1
        else:
            executed += 1
    return executed, skipped


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Count executed and skipped tests from pytest JUnit XML files.'
    )
    parser.add_argument(
        'junit_files',
        nargs='*',
        type=Path,
        help='One or more pytest JUnit XML files to aggregate.',
    )
    parser.add_argument(
        '--suite',
        default='controller',
        help='Suite label to emit in the output line (default: controller).',
    )
    parser.add_argument(
        '--merge-counts',
        dest='merge_counts',
        action='append',
        type=Path,
        default=[],
        help='Additional counts.txt files whose executed/skipped counts should be added.',
    )
    args = parser.parse_args(argv)
    if not args.junit_files and not args.merge_counts:
        parser.error('at least one JUnit XML file or --merge-counts file is required')
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    total_executed = 0
    total_skipped = 0
    try:
        for xml_path in args.junit_files:
            executed, skipped = count_junit_xml(xml_path)
            total_executed += executed
            total_skipped += skipped
        for counts_path in args.merge_counts:
            _, executed, skipped = parse_counts_text(counts_path.read_text(encoding='utf-8'))
            total_executed += executed
            total_skipped += skipped
    except (OSError, ET.ParseError, ValueError) as exc:
        print(f'junit_counts: {exc}', file=sys.stderr)
        return 1

    print(format_counts_line(args.suite, total_executed, total_skipped))
    return 0


if __name__ == '__main__':
    sys.exit(main())
