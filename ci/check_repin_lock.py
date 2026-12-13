"""Verify ci/requirements-repin.lock matches ml-controller/constraints.txt 1:1 with SHA-256 hashes.

Modeled on ci/check_constraints.py: fails closed whenever constraints.txt drifts from the
hash-locked binary wheel file used by .github/workflows/repin.yml, or when any entry lacks a
valid `--hash=sha256:<64hex>` pin.

Usage: python3 ci/check_repin_lock.py [ml-controller/constraints.txt] [ci/requirements-repin.lock]
"""
from __future__ import annotations

from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONSTRAINTS = ROOT / 'ml-controller' / 'constraints.txt'
DEFAULT_LOCK = ROOT / 'ci' / 'requirements-repin.lock'
BASE = {'pip', 'setuptools', 'wheel'}
HASH_RE = re.compile(r'^--hash=sha256:([0-9a-f]{64})$')


def normalize_name(name: str) -> str:
    return re.sub(r'[-_.]+', '-', name.strip()).lower()


def parse_constraints(path: Path) -> dict[str, str]:
    found: dict[str, str] = {}
    for raw in path.read_text(encoding='utf-8').splitlines():
        line = raw.split('#', 1)[0].strip()
        if not line:
            continue
        name, version = line.split('==', 1)
        found[normalize_name(name)] = version.strip()
    return found


def parse_lock(path: Path) -> tuple[dict[str, str], list[str]]:
    """Return ({normalized_name: version}, list_of_hash_errors)."""
    logical_lines: list[str] = []
    buf = ''
    for raw in path.read_text(encoding='utf-8').splitlines():
        line = raw.split('#', 1)[0].strip()
        if not line:
            if buf:
                logical_lines.append(buf)
                buf = ''
            continue
        if line.endswith('\\'):
            buf = (buf + ' ' + line[:-1].strip()).strip()
        else:
            buf = (buf + ' ' + line).strip()
            logical_lines.append(buf)
            buf = ''
    if buf:
        logical_lines.append(buf)

    found: dict[str, str] = {}
    errors: list[str] = []
    for entry in logical_lines:
        tokens = entry.split()
        spec = tokens[0]
        if '==' not in spec:
            errors.append(f'unpinned_entry:{spec}')
            continue
        name, version = spec.split('==', 1)
        norm = normalize_name(name)
        found[norm] = version.strip()
        hashes = [tok for tok in tokens[1:] if HASH_RE.fullmatch(tok)]
        extra = [tok for tok in tokens[1:] if not HASH_RE.fullmatch(tok)]
        if not hashes:
            errors.append(f'missing_sha256_hash:{norm}=={version}')
        if extra:
            errors.append(f'invalid_lock_tokens:{norm}:{",".join(extra)}')
    return found, errors


def check_lock(constraints_path: Path = DEFAULT_CONSTRAINTS, lock_path: Path = DEFAULT_LOCK) -> list[str]:
    want = parse_constraints(constraints_path)
    got, hash_errors = parse_lock(lock_path)
    drift = sorted(
        f'{k}: constraints={want.get(k)} lock={got.get(k)}'
        for k in (want.keys() | got.keys()) - BASE
        if want.get(k) != got.get(k)
    )
    return drift + hash_errors


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    c_path = Path(args[0]) if len(args) >= 1 else DEFAULT_CONSTRAINTS
    l_path = Path(args[1]) if len(args) >= 2 else DEFAULT_LOCK
    errors = check_lock(c_path, l_path)
    if errors:
        print('\n'.join(errors))
        return 1
    got, _ = parse_lock(l_path)
    print(f'{len(got)} hash-locked packages match {c_path.name}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
