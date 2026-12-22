"""Pack main's head failure lists and test counts so a later run whose base is this commit can reuse them.

usage: base_cache.py <artifacts-dir> <out-dir> <suite> ...

Writes <out-dir>/failures-<suite>.txt for every suite (and <out-dir>/counts-<suite>.txt when present),
minus ids that passed on rerun (flaky: cached, they would hide a real regression of that test in every
later PR). Writes nothing when a list is missing or holds an infrastructure failure: a base taken from
a broken run turns every pre-existing failure of that suite into a new one, and re-runs would restore
it again.
"""
import re
import sys
from pathlib import Path

INFRA = re.compile(r': (npm ci|dependency install|shard assignment|.*produced no report)$')


def read(path):
    return [l.strip() for l in path.read_text(encoding='utf-8').splitlines() if l.strip()] if path.exists() else None


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    root, out, suites = Path(args[0]), Path(args[1]), args[2:]
    flaky = set(read(root / 'flaky-controller' / 'flaky.txt') or [])
    lists = {}
    counts = {}
    for suite in suites:
        suite_dir = root / f'failures-{suite}-head'
        ids = read(suite_dir / 'failures.txt')
        if ids is None:
            print(f'{suite}: no head list; not cached')
            return
        infra = [i for i in ids if INFRA.search(i)]
        if infra:
            print(f'{suite}: infrastructure failure {infra[0]!r}; not cached')
            return
        lists[suite] = sorted(set(ids) - flaky)
        counts_path = suite_dir / 'counts.txt'
        if counts_path.is_file():
            counts[suite] = counts_path.read_text(encoding='utf-8')
    out.mkdir(parents=True, exist_ok=True)
    for suite, ids in lists.items():
        (out / f'failures-{suite}.txt').write_text(''.join(i + '\n' for i in ids), encoding='utf-8')
    for suite, raw_counts in counts.items():
        (out / f'counts-{suite}.txt').write_text(raw_counts, encoding='utf-8')
    print(
        f'cached {len(lists)} suites ({sum(map(len, lists.values()))} ids, '
        f'{len(flaky)} flaky dropped, {len(counts)} counts)'
    )


if __name__ == '__main__':
    main()
