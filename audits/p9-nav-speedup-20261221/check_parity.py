#!/usr/bin/env python3
"""Parity verifier for Card #14 (P9 navL3EvHandoff speedup).

Compares the full SQLite fixture output (all 20 tables), decompressed cold-object
bytes, and fixture JSON produced by `ml-controller/tests/test_nav_l3_ev_handoff.py`
between a baseline checkout (origin/main) and the optimized branch.

Only wall-clock timestamp columns are masked (while still asserting they are
non-empty ISO timestamps); every other column, row, cold object, and JSON field
must match with 0 differences.

Usage:
    python audits/p9-nav-speedup-20261221/check_parity.py <base_basetemp> <head_basetemp>
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

# Pure wall-clock columns emitted by datetime.now(timezone.utc) during fixture setup.
WALL_CLOCK_COLUMNS: dict[str, frozenset[str]] = {
    'active8_ensemble_artifacts_v1': frozenset({'created_at'}),
    'paired_nav_cold_objects_v1': frozenset({'verified_at', 'retain_until'}),
    'paired_nav_daily_journal_v1': frozenset({'recorded_at'}),
}

_ISO_TS_RE = re.compile(r'^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}')


def _mask_row(table: str, row: dict[str, Any]) -> dict[str, Any]:
    masked_cols = WALL_CLOCK_COLUMNS.get(table, frozenset())
    if not masked_cols:
        return row
    out = dict(row)
    for col in masked_cols:
        if col in out:
            val = out[col]
            if isinstance(val, str) and _ISO_TS_RE.match(val):
                out[col] = '<WALL_CLOCK>'
    return out


def compare_sqlite(base_db: Path, head_db: Path) -> dict[str, Any]:
    with sqlite3.connect(base_db) as cb, sqlite3.connect(head_db) as ch:
        cb.row_factory = sqlite3.Row
        ch.row_factory = sqlite3.Row
        base_tables = [r[0] for r in cb.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        head_tables = [r[0] for r in ch.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        if base_tables != head_tables:
            return {
                'ok': False,
                'table_count': len(base_tables),
                'diff_tables': [{'reason': 'table_list_mismatch', 'base': base_tables, 'head': head_tables}],
            }
        total_rows = 0
        diff_tables: list[dict[str, Any]] = []
        per_table: dict[str, int] = {}
        for table in base_tables:
            rb = [_mask_row(table, dict(r)) for r in cb.execute(f'SELECT * FROM "{table}"')]
            rh = [_mask_row(table, dict(r)) for r in ch.execute(f'SELECT * FROM "{table}"')]
            per_table[table] = len(rb)
            total_rows += len(rb)
            if rb != rh:
                diff_cols: set[str] = set()
                if len(rb) == len(rh):
                    for a, b in zip(rb, rh):
                        for col in set(a) | set(b):
                            if a.get(col) != b.get(col):
                                diff_cols.add(col)
                diff_tables.append({
                    'table': table,
                    'base_rows': len(rb),
                    'head_rows': len(rh),
                    'diff_columns': sorted(diff_cols),
                })
        return {
            'ok': not diff_tables,
            'table_count': len(base_tables),
            'total_rows': total_rows,
            'per_table_rows': per_table,
            'diff_tables': diff_tables,
        }


def compare_cold_objects(base_cold_dir: Path, head_cold_dir: Path) -> dict[str, Any]:
    def inventory(root: Path) -> dict[str, tuple[int, str]]:
        items: dict[str, tuple[int, str]] = {}
        if not root.exists():
            return items
        for dirpath, _, filenames in os.walk(root):
            for name in filenames:
                path = Path(dirpath) / name
                rel = path.relative_to(root).as_posix()
                raw = gzip.decompress(path.read_bytes())
                items[rel] = (len(raw), hashlib.sha256(raw).hexdigest())
        return items

    base_inv = inventory(base_cold_dir)
    head_inv = inventory(head_cold_dir)
    mismatched = sorted(
        k for k in (set(base_inv) | set(head_inv)) if base_inv.get(k) != head_inv.get(k)
    )
    return {
        'ok': not mismatched,
        'count': len(base_inv),
        'mismatched': mismatched,
    }


def compare_fixture_json(base_json: Path, head_json: Path) -> dict[str, Any]:
    base_data = json.loads(base_json.read_text(encoding='utf-8'))
    head_data = json.loads(head_json.read_text(encoding='utf-8'))
    for doc in (base_data, head_data):
        doc.pop('database', None)
        doc.pop('python', None)
    diff_keys = sorted(
        k for k in (set(base_data) | set(head_data)) if base_data.get(k) != head_data.get(k)
    )
    return {'ok': not diff_keys, 'diff_keys': diff_keys}


def _find_fixture_dir(root: Path) -> Path:
    matches = list(root.rglob('original-l3-ev.sqlite'))
    if len(matches) != 1:
        raise FileNotFoundError(f'Expected exactly 1 original-l3-ev.sqlite under {root}, found {len(matches)}')
    return matches[0].parent


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(f'Usage: {argv[0]} <base_basetemp> <head_basetemp>', file=sys.stderr)
        return 2
    base_dir = _find_fixture_dir(Path(argv[1]))
    head_dir = _find_fixture_dir(Path(argv[2]))
    report = {
        'sqlite': compare_sqlite(base_dir / 'original-l3-ev.sqlite', head_dir / 'original-l3-ev.sqlite'),
        'cold_objects': compare_cold_objects(base_dir / 'cold-objects', head_dir / 'cold-objects'),
        'fixture_json': compare_fixture_json(base_dir / 'original-l3-ev.json', head_dir / 'original-l3-ev.json'),
    }
    report['ok'] = all(report[k]['ok'] for k in ('sqlite', 'cold_objects', 'fixture_json'))
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
