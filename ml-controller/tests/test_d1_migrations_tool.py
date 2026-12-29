import json
from pathlib import Path
import subprocess

import pytest

from scripts.d1 import migrations as tool
from scripts.d1.migrations import OVERRIDES, DATABASES, WORKER, classify, parse


def write(tmp_path, name, sql):
    path = tmp_path / name
    path.write_text(sql, encoding='utf-8')
    return parse(path)


def test_parse_tracks_final_object_state_and_ignores_comments(tmp_path):
    m = write(tmp_path, '0001_a.sql', '''
        -- CREATE TABLE ghost (x)
        CREATE TABLE IF NOT EXISTS "Alpha" (id INTEGER);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_alpha ON alpha(id);
        ALTER TABLE alpha ADD COLUMN score REAL;
        CREATE TABLE tmp (x); DROP TABLE tmp;
        ALTER TABLE beta RENAME TO gamma;
        /* DROP INDEX idx_alpha */
    ''')
    assert sorted(m.effects) == sorted([
        ('table', 'alpha', True), ('index', 'idx_alpha', True), ('column', 'alpha.score', True),
        ('table', 'tmp', False), ('table', 'beta', False), ('table', 'gamma', True),
    ])


def test_classify_uses_live_schema_for_unrecorded_files(tmp_path):
    items = [
        write(tmp_path, '0001_rec.sql', 'CREATE TABLE a (id);'),
        write(tmp_path, '0002_done.sql', 'CREATE TABLE b (id); ALTER TABLE b ADD COLUMN v;'),
        write(tmp_path, '0003_half.sql', 'CREATE TABLE c (id); CREATE INDEX idx_c ON c(id);'),
        write(tmp_path, '0004_new.sql', 'CREATE TABLE d (id);'),
        write(tmp_path, '0005_data.sql', "UPDATE b SET v = 1;"),
        write(tmp_path, '0006_old.sql', 'CREATE TABLE e (id);'),
        write(tmp_path, '0007_drop.sql', 'DROP TABLE e;'),
    ]
    objects = {('table', 'a'): 'CREATE TABLE a (id)', ('table', 'b'): 'CREATE TABLE b (id, v)', ('table', 'c'): 'CREATE TABLE c (id)'}
    rows = {r['name']: r for r in classify(items, {'0001_rec.sql'}, objects, {'0005_data.sql': True})}
    assert rows['0001_rec.sql']['status'] == 'recorded'
    assert rows['0002_done.sql']['status'] == 'applied_unrecorded'
    assert rows['0003_half.sql'] == {'name': '0003_half.sql', 'status': 'partial', 'checked': 2, 'missing': ['index:idx_c']}
    assert rows['0004_new.sql']['status'] == 'pending'
    assert rows['0005_data.sql']['status'] == 'applied_unrecorded'
    # A later DROP owns table e, so 0006 has nothing left to check; 0007 sees e absent.
    assert rows['0006_old.sql']['status'] == 'unverifiable'
    assert rows['0007_drop.sql']['status'] == 'applied_unrecorded'
    failed = classify([items[4]], set(), objects, {'0005_data.sql': 'wrangler_failed:no such table'})[0]
    assert failed['status'] == 'unverifiable' and 'no such table' in failed['error']


def test_overrides_name_existing_files_of_known_databases():
    data = json.loads(OVERRIDES.read_text(encoding='utf-8'))
    for section in ('probes', 'not_applicable'):
        for db, files in data[section].items():
            assert db in DATABASES
            for name in files:
                assert (WORKER / DATABASES[db][1] / name).is_file(), (db, name)


# X-14-1: `d1 execute --file --remote --json` prints wrangler's upload/poll spinner lines on stdout
# ahead of the JSON summary (wrangler 4.100 spinnerWhile ignores the --json log level).
FILE_STDOUT = '''│ Checking if file needs uploading
│ \U0001F300 Uploading 3f2a.sql
│ \U0001F300 Uploading complete.

[
  {
    "results": [{"Total queries executed": 2, "Rows read": 0, "Rows written": 2, "Database size (MB)": "1.00"}],
    "success": true,
    "finalBookmark": "00000001-00000002",
    "meta": {"duration": 1.5}
  }
]
'''


class FakeD1:
    """Stands in for `npx wrangler d1 execute --remote --json`; --file applies the parsed effects."""

    def __init__(self, items, recorded, objects, file_returncode=0, file_creates=True, fail_insert=False):
        self.items = {m.path.name: m for m in items}
        self.recorded, self.objects = set(recorded), dict(objects)
        self.file_returncode, self.file_creates, self.fail_insert = file_returncode, file_creates, fail_insert
        self.calls = []

    def done(self, argv, rows):
        return subprocess.CompletedProcess(argv, 0, json.dumps([{'results': rows, 'success': True, 'meta': {}}]), '')

    def run(self, argv, **kwargs):
        assert argv[1:6] == ['wrangler@4', 'd1', 'execute', 'stockvision-learning-db', '--remote'] and '--json' in argv
        mode, value = argv[-2], argv[-1]
        self.calls.append((mode, value))
        if mode == '--file':
            if self.file_returncode:
                return subprocess.CompletedProcess(argv, self.file_returncode, '', 'D1 import failed')
            for kind, obj, present in self.items[Path(value).name].effects if self.file_creates else []:
                if kind == 'column':
                    table, column = obj.split('.')
                    self.objects[('table', table)] = self.objects[('table', table)][:-1] + f', {column})'
                elif present:
                    self.objects[(kind, obj)] = f'CREATE {kind.upper()} {obj} (id)'
                else:
                    self.objects.pop((kind, obj), None)
            return subprocess.CompletedProcess(argv, 0, FILE_STDOUT, '')
        assert mode == '--command'
        if value.startswith('INSERT OR IGNORE INTO d1_migrations'):
            if self.fail_insert:
                return subprocess.CompletedProcess(argv, 1, '', '7500: database is locked')
            self.recorded.add(value.split("'")[1])
            return self.done(argv, [])
        if value.startswith('SELECT COUNT(*) AS n FROM d1_migrations WHERE name'):
            return self.done(argv, [{'n': int(value.split("'")[1] in self.recorded)}])
        if value.startswith('SELECT COUNT(*) AS n FROM sqlite_master'):
            return self.done(argv, [{'n': 1}])
        if value == 'SELECT name FROM d1_migrations':
            return self.done(argv, [{'name': n} for n in sorted(self.recorded)])
        assert value.startswith('SELECT type, name, sql FROM sqlite_master'), value
        return self.done(argv, [{'type': k, 'name': n, 'sql': sql} for (k, n), sql in self.objects.items()])


@pytest.fixture
def d1_factory(monkeypatch, tmp_path):
    items = [
        write(tmp_path, '0001_base.sql', 'CREATE TABLE a (id);'),
        write(tmp_path, '0002_new.sql', 'CREATE TABLE b (id); CREATE INDEX idx_b ON b(id); ALTER TABLE a ADD COLUMN v;'),
    ]
    monkeypatch.setattr(tool, 'migrations', lambda db: items)
    monkeypatch.setattr(tool, 'overrides', lambda section, db: {})
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')

    def make(**kwargs):
        d1 = FakeD1(items, {'0001_base.sql'}, {('table', 'a'): 'CREATE TABLE a (id)'}, **kwargs)
        monkeypatch.setattr(tool.subprocess, 'run', d1.run)
        return d1
    return make


def test_query_parses_command_json(d1_factory):
    d1 = d1_factory()
    assert tool.query('learning', 'SELECT name FROM d1_migrations') == [{'name': '0001_base.sql'}]
    assert d1.calls == [('--command', 'SELECT name FROM d1_migrations')]


def test_apply_accepts_non_json_file_output_then_verifies_and_records(d1_factory, capsys):
    d1 = d1_factory()
    tool.apply('learning', execute=True)
    assert d1.recorded == {'0001_base.sql', '0002_new.sql'}
    file_at = [mode for mode, _ in d1.calls].index('--file')
    assert d1.calls[file_at][1].endswith('0002_new.sql')
    # Re-verify follows the import, then the INSERT, then the read that confirms the row.
    after = [value for _, value in d1.calls[file_at + 1:]]
    assert any(v.startswith('SELECT type, name, sql FROM sqlite_master') for v in after[:-2])
    assert after[-2] == "INSERT OR IGNORE INTO d1_migrations (name) VALUES ('0002_new.sql')"
    assert after[-1].startswith('SELECT COUNT(*) AS n FROM d1_migrations WHERE name')
    assert 'apply learning 0002_new.sql' in capsys.readouterr().out
    assert [r['status'] for r in tool.status('learning')] == ['recorded', 'recorded']


def test_apply_dry_run_executes_nothing(d1_factory):
    d1 = d1_factory()
    tool.apply('learning', execute=False)
    assert all(mode == '--command' and not v.startswith('INSERT') for mode, v in d1.calls)
    assert d1.recorded == {'0001_base.sql'}


def test_apply_import_failure_is_not_recorded(d1_factory):
    d1 = d1_factory(file_returncode=1)
    with pytest.raises(SystemExit, match=r'^apply_failed:learning:0002_new.sql:wrangler_failed:learning:D1 import failed'):
        tool.apply('learning', execute=True)
    assert d1.recorded == {'0001_base.sql'}


def test_apply_reports_executed_file_whose_schema_does_not_verify(d1_factory):
    d1 = d1_factory(file_creates=False)
    with pytest.raises(SystemExit) as raised:
        tool.apply('learning', execute=True)
    message = str(raised.value)
    assert message.startswith('apply_executed_not_recorded:learning:0002_new.sql:')
    assert 'apply_verification_failed' in message and 'record --db learning --execute' in message
    assert d1.recorded == {'0001_base.sql'}


def test_apply_reports_executed_file_when_record_fails(d1_factory):
    d1 = d1_factory(fail_insert=True)
    with pytest.raises(SystemExit) as raised:
        tool.apply('learning', execute=True)
    message = str(raised.value)
    assert message.startswith('apply_executed_not_recorded:learning:0002_new.sql:')
    assert 'record_error' in message and 'database is locked' in message
    # The schema is live, so the documented follow-up (status, then record) picks the file up.
    assert {r['name']: r['status'] for r in tool.status('learning')}['0002_new.sql'] == 'applied_unrecorded'
    d1.fail_insert = False
    tool.record('learning', ['0002_new.sql'], execute=True)
    assert d1.recorded == {'0001_base.sql', '0002_new.sql'}


def test_apply_timeout_reports_unknown_outcome(d1_factory, monkeypatch):
    d1 = d1_factory()

    def slow(argv, **kwargs):
        if '--file' in argv:
            raise subprocess.TimeoutExpired(argv, kwargs['timeout'])
        return d1.run(argv, **kwargs)

    monkeypatch.setattr(tool.subprocess, 'run', slow)
    with pytest.raises(SystemExit, match=r'^apply_outcome_unknown:learning:0002_new.sql:wrangler timed out after 600s'):
        tool.apply('learning', execute=True)
    assert d1.recorded == {'0001_base.sql'}


def test_signal_raw_migration_is_recorded_on_prod_and_runs_on_a_repo_built_learning_db():
    # Prod learning-db already has predictions.signal_raw (appended by ALTER, as sqlite_master shows it),
    # so 0080 must classify applied_unrecorded (record, never re-run); a database built from
    # 0001_learning_baseline.sql has no such column, so there it is pending (apply runs the ALTER).
    m = parse(WORKER / DATABASES['learning'][1] / '0080_predictions_signal_raw.sql')
    assert m.effects == [('column', 'predictions.signal_raw', True)]
    prod = {('table', 'predictions'): "CREATE TABLE predictions (\n  id INTEGER PRIMARY KEY AUTOINCREMENT,\n"
            "  created_at         TEXT NOT NULL DEFAULT (datetime('now'))\n, signal_raw TEXT)"}
    repo = {('table', 'predictions'): "CREATE TABLE predictions (\n  id INTEGER PRIMARY KEY AUTOINCREMENT,\n"
            "  created_at         TEXT NOT NULL DEFAULT (datetime('now'))\n)"}
    assert classify([m], set(), prod)[0]['status'] == 'applied_unrecorded'
    assert classify([m], set(), repo)[0] == {'name': m.name, 'status': 'pending', 'checked': 1,
                                             'missing': ['column:predictions.signal_raw']}


# Card #651: learning 0082 / market 0020 DROP and recreate floor-marker triggers under the same names. Prod
# already has the old (79/81-byte and run-time GLOB) triggers, so the object check alone would classify both
# files applied_unrecorded: `apply` would skip them and `record` would mark them done with the old trigger
# still live. Their overrides.json probes read the trigger SQL instead. This drives status and apply end to
# end against a real SQLite database holding the pre-fix schema, with D1's 50-byte LIKE/GLOB limit when the
# interpreter supports setlimit (Python >= 3.11, as in CI).
import sqlite3


def _pre_fix_d1(monkeypatch, db: str, upto: str) -> sqlite3.Connection:
    conn = sqlite3.connect(':memory:', isolation_level=None)
    conn.row_factory = sqlite3.Row
    files = sorted((WORKER / DATABASES[db][1]).glob('*.sql'))
    before = [p for p in files if p.name < upto]
    for path in before:
        conn.executescript(path.read_text(encoding='utf-8'))
    conn.execute('CREATE TABLE d1_migrations (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE, applied_at TEXT)')
    conn.executemany('INSERT INTO d1_migrations (name) VALUES (?)', [(p.name,) for p in before])
    if hasattr(conn, 'setlimit'):
        conn.setlimit(sqlite3.SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 50)
    monkeypatch.setattr(tool, 'query', lambda _db, sql: [dict(r) for r in conn.execute(sql).fetchall()])
    monkeypatch.setattr(tool, 'execute_file', lambda _db, path: conn.executescript(path.read_text(encoding='utf-8')))
    return conn


@pytest.mark.parametrize('db,name,triggers', [
    ('learning', '0082_release_floor_marker_short_glob.sql',
     ['learning_release_floor_marker_v1', 'learning_release_floor_marker_price_horizon_v2']),
    ('market', '0020_release_floor_marker_short_glob.sql', ['market_release_floor_marker_v1']),
])
def test_floor_marker_trigger_rebuild_is_pending_on_prod_until_applied(monkeypatch, capsys, db, name, triggers):
    conn = _pre_fix_d1(monkeypatch, db, name)
    old = {r['name']: r['sql'] for r in conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name IN (%s)" % ','.join('?' * len(triggers)), triggers)}
    assert sorted(old) == sorted(triggers) and all('NOT GLOB' in sql for sql in old.values())
    m = parse(WORKER / DATABASES[db][1] / name)
    objects = tool.live_schema(db)[1]
    # Without the probe the old same-name triggers satisfy the object check: the misclassification.
    assert classify([m], set(), objects)[0]['status'] == 'applied_unrecorded'
    rows = {r['name']: r for r in tool.status(db)}
    assert rows[name] == {'name': name, 'checked': 'probe', 'status': 'pending'}

    tool.apply(db, execute=True)
    assert f'apply {db} {name}' in capsys.readouterr().out
    new = {r['name']: r['sql'] for r in conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name IN (%s)" % ','.join('?' * len(triggers)), triggers)}
    assert sorted(new) == sorted(triggers) and not any('NOT GLOB' in sql for sql in new.values())
    assert conn.execute('SELECT COUNT(*) FROM d1_migrations WHERE name = ?', (name,)).fetchone()[0] == 1
    assert {r['name']: r for r in tool.status(db)}[name]['status'] == 'recorded'
    # Unrecorded again (e.g. after an import whose record step failed): the probe now confirms the new SQL.
    conn.execute('DELETE FROM d1_migrations WHERE name = ?', (name,))
    assert {r['name']: r for r in tool.status(db)}[name] == {'name': name, 'checked': 'probe', 'status': 'applied_unrecorded'}


def test_s12_p6a_drop_migrations_pending_then_applied_without_invalidating_0058(monkeypatch, capsys):
    # Card #238 (S12 P6a): 0058_s12_calibration_work.sql (CREATE) is recorded, followed by
    # 0083_s12_p6a_drop_runtime_tables.sql (DROP). While tables exist 0083 is pending; after
    # DROP it is applied_unrecorded (when unrecorded) / recorded (after apply), and 0058 stays
    # recorded — never re-flagged as pending. Same lifecycle for ops 0032.
    learning_drop = '0083_s12_p6a_drop_runtime_tables.sql'
    conn = _pre_fix_d1(monkeypatch, 'learning', learning_drop)
    try:
        before = {r['name']: r for r in tool.status('learning')}
        assert before['0058_s12_calibration_work.sql']['status'] == 'recorded'
        assert before[learning_drop]['status'] == 'pending'

        tool.apply('learning', execute=True)
        assert f'apply learning {learning_drop}' in capsys.readouterr().out
        after = {r['name']: r for r in tool.status('learning')}
        assert after[learning_drop]['status'] == 'recorded'
        assert after['0058_s12_calibration_work.sql']['status'] == 'recorded'

        # Verify dropped tables and triggers are gone from sqlite_master.
        remaining = conn.execute(
            "SELECT type, name FROM sqlite_master WHERE name LIKE 's12_calibration_work%' OR name = 's12_formal_ev_decisions'"
        ).fetchall()
        assert remaining == []

        # When 0083 is not yet in d1_migrations after DROP, it classifies applied_unrecorded while 0058 stays recorded.
        conn.execute('DELETE FROM d1_migrations WHERE name = ?', (learning_drop,))
        unrecorded = {r['name']: r for r in tool.status('learning')}
        assert unrecorded[learning_drop]['status'] == 'applied_unrecorded'
        assert unrecorded['0058_s12_calibration_work.sql']['status'] == 'recorded'
    finally:
        conn.close()

    ops_drop = '0032_s12_p6a_drop_structure_batch.sql'
    ops_conn = _pre_fix_d1(monkeypatch, 'ops', ops_drop)
    try:
        before_ops = {r['name']: r for r in tool.status('ops')}
        assert before_ops[ops_drop]['status'] == 'pending'

        tool.apply('ops', execute=True)
        assert f'apply ops {ops_drop}' in capsys.readouterr().out
        after_ops = {r['name']: r for r in tool.status('ops')}
        assert after_ops[ops_drop]['status'] == 'recorded'
        assert ops_conn.execute(
            "SELECT name FROM sqlite_master WHERE name IN ('s12_structure_batch_shards','s12_structure_batch_runs')"
        ).fetchall() == []

        ops_conn.execute('DELETE FROM d1_migrations WHERE name = ?', (ops_drop,))
        unrecorded_ops = {r['name']: r for r in tool.status('ops')}
        assert unrecorded_ops[ops_drop]['status'] == 'applied_unrecorded'
    finally:
        ops_conn.close()


def test_ops_0035_market_sessions_retain_probe_and_idempotency(monkeypatch, capsys):
    # Card #874: 0035 is a data-only UPDATE on data_retention_policies, so applier relies on
    # overrides.json probes.ops['0035_market_sessions_retain.sql'] (0 before apply, 1 after).
    name = '0035_market_sessions_retain.sql'
    conn = _pre_fix_d1(monkeypatch, 'ops', name)
    try:
        m = parse(WORKER / DATABASES['ops'][1] / name)
        assert m.effects == []
        # Without the probe, a data-only UPDATE would be unverifiable and block apply.
        assert classify([m], set(), tool.live_schema('ops')[1])[0]['status'] == 'unverifiable'

        before = {r['name']: r for r in tool.status('ops')}
        assert before[name] == {'name': name, 'checked': 'probe', 'status': 'pending'}
        v_before = conn.execute(
            "SELECT version, action FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'"
        ).fetchone()
        assert v_before['action'] == 'archive_delete'

        tool.apply('ops', execute=True)
        assert f'apply ops {name}' in capsys.readouterr().out
        after = {r['name']: r for r in tool.status('ops')}
        assert after[name]['status'] == 'recorded'
        v_after = conn.execute(
            "SELECT version, action FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'"
        ).fetchone()
        assert v_after['action'] == 'retain'
        assert v_after['version'] == v_before['version'] + 1

        # Re-running 0035 changes 0 rows and preserves version.
        cur = conn.execute((WORKER / DATABASES['ops'][1] / name).read_text(encoding='utf-8'))
        assert cur.rowcount == 0
        assert conn.execute(
            "SELECT version FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'"
        ).fetchone()['version'] == v_after['version']

        # When unrecorded after apply, probe classifies applied_unrecorded.
        conn.execute('DELETE FROM d1_migrations WHERE name = ?', (name,))
        assert {r['name']: r for r in tool.status('ops')}[name] == {
            'name': name, 'checked': 'probe', 'status': 'applied_unrecorded',
        }
    finally:
        conn.close()


def test_card_756_pr_c_debate_drop_migrations_parse_classify_and_guard(monkeypatch, capsys):
    # Card #756 (PR-C): pure DROP migrations for paper.debate_memory, research.debate_ab_log,
    # and legacy stockvision-db (triggers + indexes + tables).
    paper_drop = '0018_drop_debate_memory.sql'
    research_drop = '0007_drop_debate_ab_log.sql'
    legacy_drop = '0123_drop_legacy_debate_tables.sql'

    paper_path = WORKER / DATABASES['paper'][1] / paper_drop
    research_path = WORKER / DATABASES['research'][1] / research_drop
    legacy_path = WORKER / DATABASES['legacy'][1] / legacy_drop

    # 1. parse(): every trigger/index/table has present=False.
    m_paper = parse(paper_path)
    assert sorted(m_paper.effects) == sorted([
        ('index', 'idx_debate_memory_sym_date', False),
        ('index', 'idx_debate_memory_date', False),
        ('table', 'debate_memory', False),
    ])
    m_research = parse(research_path)
    assert sorted(m_research.effects) == sorted([
        ('index', 'idx_debate_ab_date', False),
        ('index', 'idx_debate_ab_model', False),
        ('index', 'idx_debate_ab_symbol', False),
        ('table', 'debate_ab_log', False),
    ])
    m_legacy = parse(legacy_path)
    assert sorted(m_legacy.effects) == sorted([
        ('trigger', 'trg_dd_epoch_research_debate_ab_log_insert', False),
        ('trigger', 'trg_dd_epoch_research_debate_ab_log_update', False),
        ('trigger', 'trg_dd_epoch_research_debate_ab_log_delete', False),
        ('index', 'idx_debate_ab_date', False),
        ('index', 'idx_debate_ab_model', False),
        ('index', 'idx_debate_ab_symbol', False),
        ('table', 'debate_ab_log', False),
        ('index', 'idx_debate_memory_sym_date', False),
        ('index', 'idx_debate_memory_date', False),
        ('table', 'debate_memory', False),
    ])

    # 2. Forbidden objects & syntax guard (S3/S4/S5 + pure DROP + no LIKE/GLOB).
    for path in (paper_path, research_path, legacy_path):
        raw = path.read_text(encoding='utf-8')
        low = raw.lower()
        assert 'drop column' not in low, path.name
        assert 'create ' not in low, path.name
        assert 'workers_ai_debate_' not in low, path.name
        assert 'decision_logs' not in low, path.name
        assert 'pending_buy_items' not in low, path.name
        assert 'pending_buy_runs' not in low, path.name
        assert ' like ' not in low and ' glob ' not in low, path.name

    # 3. End-to-end SQLite replay + unrecorded 0002 regression check (never partial!).
    for db, drop_name, dropped_tables, dropped_indexes in [
        ('paper', paper_drop, ('debate_memory',), ('idx_debate_memory_sym_date', 'idx_debate_memory_date')),
        ('research', research_drop, ('debate_ab_log',), ('idx_debate_ab_date', 'idx_debate_ab_model', 'idx_debate_ab_symbol')),
    ]:
        conn = _pre_fix_d1(monkeypatch, db, drop_name)
        try:
            before = {r['name']: r for r in tool.status(db)}
            assert before[drop_name]['status'] == 'pending'

            tool.apply(db, execute=True)
            assert f'apply {db} {drop_name}' in capsys.readouterr().out
            after = {r['name']: r for r in tool.status(db)}
            assert after[drop_name]['status'] == 'recorded'

            # Dropped tables and indexes are gone from sqlite_master.
            rem = conn.execute(
                "SELECT type, name FROM sqlite_master WHERE name IN (%s)" % ','.join('?' * (len(dropped_tables) + len(dropped_indexes))),
                (*dropped_tables, *dropped_indexes),
            ).fetchall()
            assert rem == []

            # Unrecorded drop migration classifies applied_unrecorded, AND unrecorded
            # 0002_runtime_owned_tables.sql MUST NOT classify as partial (explicit DROP INDEX owns them).
            conn.execute('DELETE FROM d1_migrations WHERE name IN (?, ?)', (drop_name, '0002_runtime_owned_tables.sql'))
            unrec = {r['name']: r for r in tool.status(db)}
            assert unrec[drop_name]['status'] == 'applied_unrecorded'
            assert unrec['0002_runtime_owned_tables.sql']['status'] != 'partial', unrec['0002_runtime_owned_tables.sql']
        finally:
            conn.close()

    # 4. Legacy classify: present -> pending, absent -> applied_unrecorded.
    legacy_present = {
        ('trigger', 'trg_dd_epoch_research_debate_ab_log_insert'): 'CREATE TRIGGER trg_dd_epoch_research_debate_ab_log_insert ...',
        ('trigger', 'trg_dd_epoch_research_debate_ab_log_update'): 'CREATE TRIGGER trg_dd_epoch_research_debate_ab_log_update ...',
        ('trigger', 'trg_dd_epoch_research_debate_ab_log_delete'): 'CREATE TRIGGER trg_dd_epoch_research_debate_ab_log_delete ...',
        ('index', 'idx_debate_ab_date'): 'CREATE INDEX idx_debate_ab_date ON debate_ab_log(date DESC)',
        ('index', 'idx_debate_ab_model'): 'CREATE INDEX idx_debate_ab_model ON debate_ab_log(model_assigned, date DESC)',
        ('index', 'idx_debate_ab_symbol'): 'CREATE INDEX idx_debate_ab_symbol ON debate_ab_log(symbol, date DESC)',
        ('table', 'debate_ab_log'): 'CREATE TABLE debate_ab_log (id INTEGER PRIMARY KEY)',
        ('index', 'idx_debate_memory_sym_date'): 'CREATE INDEX idx_debate_memory_sym_date ON debate_memory(symbol, debate_date DESC)',
        ('index', 'idx_debate_memory_date'): 'CREATE INDEX idx_debate_memory_date ON debate_memory(debate_date)',
        ('table', 'debate_memory'): 'CREATE TABLE debate_memory (id INTEGER PRIMARY KEY)',
    }
    assert classify([m_legacy], set(), legacy_present)[0]['status'] == 'pending'
    assert classify([m_legacy], set(), {})[0]['status'] == 'applied_unrecorded'
