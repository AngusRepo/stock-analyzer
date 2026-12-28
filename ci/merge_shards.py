"""Merge controller shard artifacts into the per-side layout the gate reads.

usage: merge_shards.py <artifacts-dir> <shards>

failures-controller-<k>-<side>/failures.txt (k = 1..shards) -> failures-controller-<side>/failures.txt.
failures-controller-<k>-<side>/counts.txt   (k = 1..shards) -> failures-controller-<side>/counts.txt.
A side is merged only when every shard reported failures.txt; otherwise it is left absent, which the
gate treats as "did not run" for head (blocking) and as an empty baseline for base.
Controller counts are written only when every shard reported a valid counts.txt; if any shard is
missing or malformed, failures-controller-<side>/counts.txt is omitted so the gate treats controller
counts for that side as missing.
"""
import re
import sys
from pathlib import Path

COUNTS_LINE_RE = re.compile(r'^([A-Za-z0-9_-]+):\s+executed=(\d+)\s+skipped=(\d+)$')


def _parse_shard_counts(path: Path):
    if not path.exists():
        return None
    lines = [l.strip() for l in path.read_text(encoding='utf-8').splitlines() if l.strip()]
    if len(lines) != 1:
        return None
    match = COUNTS_LINE_RE.fullmatch(lines[0])
    if not match:
        return None
    return int(match.group(2)), int(match.group(3))


def merge_shards(root: Path, shards: int) -> None:
    for side in ('head', 'base'):
        parts = [root / f'failures-controller-{k}-{side}' / 'failures.txt' for k in range(1, shards + 1)]
        missing = [p.parent.name for p in parts if not p.exists()]
        if missing:
            print(f'{side}: missing {", ".join(missing)}; not merged')
            continue
        ids = sorted({l.strip() for p in parts for l in p.read_text(encoding='utf-8').splitlines() if l.strip()})
        out = root / f'failures-controller-{side}'
        out.mkdir(exist_ok=True)
        (out / 'failures.txt').write_text(''.join(i + '\n' for i in ids), encoding='utf-8')
        print(f'{side}: {len(ids)} failures from {shards} shards')

        count_parts = [root / f'failures-controller-{k}-{side}' / 'counts.txt' for k in range(1, shards + 1)]
        parsed = [_parse_shard_counts(p) for p in count_parts]
        out_counts = out / 'counts.txt'
        if all(item is not None for item in parsed):
            total_executed = sum(item[0] for item in parsed)
            total_skipped = sum(item[1] for item in parsed)
            out_counts.write_text(
                f'controller: executed={total_executed} skipped={total_skipped}\n',
                encoding='utf-8',
            )
            print(f'{side}: controller counts executed={total_executed} skipped={total_skipped} from {shards} shards')
        else:
            if out_counts.exists():
                out_counts.unlink()
            bad = [p.parent.name for p, item in zip(count_parts, parsed) if item is None]
            print(f'{side}: missing/invalid counts in {", ".join(bad)}; controller counts omitted')


def main(argv=None) -> int:
    args = sys.argv[1:] if argv is None else argv
    merge_shards(Path(args[0]), int(args[1]))
    return 0


if __name__ == '__main__':
    sys.exit(main())
