"""MOMENTUM-POOL-DEF backfill: proposal, plan, dry-run safety and the guarded write (fake D1 via sqlite)."""
from __future__ import annotations

import re
import sqlite3
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / 'tools' / 'd1'))

import backfill_momentum_pool_definition as backfill  # noqa: E402

MARKET = REPO / 'worker' / 'domain-migrations' / 'market'


def test_constants_match_the_worker():
    source = (REPO / 'worker/src/lib/momentumZone.ts').read_text(encoding='utf-8')
    assert re.search(r"export const MOMENTUM_POOL_DEFINITION = '([^']+)'", source).group(1) == backfill.POOL_DEFINITION
    assert int(re.search(r'export const MIN_HISTORY = (\d+)', source).group(1)) == backfill.MIN_HISTORY


def test_proposal_stops_at_the_last_pool_size_change():
    rows = ([{'date': f'2026-01-{d:02d}', 'candidate_count': 25, 'pool_definition': None} for d in range(1, 11)]
            + [{'date': f'2026-02-{d:02d}', 'candidate_count': 640 + d % 3, 'pool_definition': None} for d in range(1, 21)])
    result = backfill.propose(rows)
    assert result['proposed_since'] == '2026-02-01'
    assert result['first_excluded'] == '2026-01-10'
    assert result['run_rows'] == 20 and result['null_rows'] == 30


def test_plan_counts_rows_and_the_first_scored_date():
    rows = [{'date': f'2026-{1 + i // 28:02d}-{1 + i % 28:02d}', 'candidate_count': 600,
             'pct_oversold': None if i == 5 else 0.1, 'pool_definition': None} for i in range(80)]
    got = backfill.plan(rows, rows[10]['date'])
    assert got['rows_to_label'] == 70 and got['comparable_history_rows'] == 70
    assert got['first_scored_date'] == rows[10 + backfill.MIN_HISTORY]['date']
    assert backfill.plan(rows, rows[30]['date'])['first_scored_date'] is None


class FakeMarket:
    """Applies the real market migrations to sqlite and answers scripts/d1/migrations.query/execute_file."""

    def __init__(self, migrated: bool):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        files = ['0002_runtime_owned_tables.sql'] + (['0015_momentum_pool_definition.sql'] if migrated else [])
        for name in files:
            self.db.executescript((MARKET / name).read_text(encoding='utf-8'))
        self.writes: list[str] = []

    def seed(self, rows):
        for date, count, oversold, pool in rows:
            if pool is None:
                self.db.execute('INSERT INTO screener_momentum_snapshots (date, candidate_count, pct_oversold) VALUES (?, ?, ?)',
                                (date, count, oversold))
            else:
                self.db.execute('INSERT INTO screener_momentum_snapshots (date, candidate_count, pct_oversold, pool_definition) '
                                'VALUES (?, ?, ?, ?)', (date, count, oversold, pool))

    def query(self, db, sql):
        assert db == 'market'
        return [dict(r) for r in self.db.execute(sql).fetchall()]

    def execute_file(self, db, path):
        assert db == 'market'
        sql = Path(path).read_text()
        self.writes.append(sql)
        self.db.executescript(sql)


@pytest.fixture
def market(monkeypatch):
    def make(migrated=True):
        fake = FakeMarket(migrated)
        fake.seed([('2026-08-21', 222, 0.13, None), ('2026-08-24', 416, 0.25, None), ('2026-08-28', 632, 0.18, None),
                   ('2026-08-31', 683, None, None), ('2026-09-01', 657, 0.19, None)])
        if migrated:
            fake.seed([('2026-12-03', 640, 0.2, backfill.POOL_DEFINITION)])
        monkeypatch.setattr(backfill, 'query', fake.query)
        monkeypatch.setattr(backfill, 'execute_file', fake.execute_file)
        return fake
    return make


def test_dry_run_never_writes_and_works_before_the_migration(market, tmp_path):
    fake = market(migrated=False)
    result = backfill.main(['--out', str(tmp_path), '--since', '2026-08-28'])
    assert fake.writes == [] and result['migration_0015_applied'] is False
    assert result['plan']['rows_to_label'] == 3 and result['plan']['first_label'] == '2026-08-28'
    assert "date >= '2026-08-28'" in (tmp_path / 'backfill.sql').read_text()


def test_execute_needs_an_explicit_since_and_the_migration(market, tmp_path):
    fake = market()
    with pytest.raises(SystemExit):
        backfill.main(['--out', str(tmp_path), '--execute'])
    with pytest.raises(SystemExit):
        backfill.main(['--out', str(tmp_path), '--execute', '--since', '2026-8-28'])
    assert fake.writes == []
    unmigrated = market(migrated=False)
    with pytest.raises(SystemExit, match='0015_not_applied'):
        backfill.main(['--out', str(tmp_path), '--execute', '--since', '2026-08-28'])
    assert unmigrated.writes == []


def test_execute_labels_only_null_rows_since_and_reads_back(market, tmp_path):
    fake = market()
    fake.db.execute("UPDATE screener_momentum_snapshots SET pool_definition='other' WHERE date='2026-08-31'")
    result = backfill.main(['--out', str(tmp_path), '--execute', '--since', '2026-08-28'])
    assert len(fake.writes) == 1 and 'pool_definition IS NULL' in fake.writes[0]
    got = {r['date']: r['pool_definition'] for r in fake.query('market', 'SELECT date, pool_definition FROM screener_momentum_snapshots')}
    assert got == {'2026-08-21': None, '2026-08-24': None, '2026-08-28': backfill.POOL_DEFINITION,
                   '2026-08-31': 'other', '2026-09-01': backfill.POOL_DEFINITION, '2026-12-03': backfill.POOL_DEFINITION}
    assert result['after']['labelled_rows'] == 3 and result['after']['other_pool_rows'] == 1
    # Idempotent: a rerun writes nothing new.
    backfill.main(['--out', str(tmp_path), '--execute', '--since', '2026-08-28'])
    assert fake.query('market', 'SELECT COUNT(*) AS n FROM screener_momentum_snapshots WHERE pool_definition IS NULL')[0]['n'] == 2


def test_label_update_seeks_the_pool_index(market):
    fake = market()
    detail = ' '.join(r['detail'] for r in fake.query('market', 'EXPLAIN QUERY PLAN ' + backfill.update_sql('2026-08-28').split('\n', 1)[1]))
    assert 'idx_momentum_snapshots_pool_date' in detail and 'SCAN' not in detail
