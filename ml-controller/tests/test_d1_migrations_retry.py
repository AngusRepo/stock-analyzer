"""D1 7403 read-only retry, error-code classification, budget, and write-never-retry tests for scripts/d1/migrations.py."""
from __future__ import annotations

import json
import subprocess
from types import MappingProxyType

import pytest

from scripts.d1 import migrations as tool


@pytest.fixture(autouse=True)
def _reset_retry_budget():
    tool.reset_d1_retry_budget()
    yield
    tool.reset_d1_retry_budget()


def _ok(argv, rows):
    return subprocess.CompletedProcess(
        argv, 0, json.dumps([{'results': rows, 'success': True, 'meta': {}}]), ''
    )


def _err(argv, stdout='', stderr=''):
    return subprocess.CompletedProcess(argv, 1, stdout, stderr)


def _make_item(tmp_path, name, sql):
    path = tmp_path / name
    path.write_text(sql, encoding='utf-8')
    return tool.parse(path)


def test_retry_policy_constants_are_immutable_and_match_spec():
    assert isinstance(tool.D1_READ_RETRY, MappingProxyType)
    assert dict(tool.D1_READ_RETRY) == {
        'attempts': 4,
        'delays_s': (5, 10, 20),
        'budget_s': 60,
    }
    with pytest.raises(TypeError):
        tool.D1_READ_RETRY['attempts'] = 99


def test_2_1_transient_7403_once_on_live_schema_retries_and_succeeds(monkeypatch, tmp_path, capsys):
    items = [_make_item(tmp_path, '0001_base.sql', 'CREATE TABLE a (id);')]
    monkeypatch.setattr(tool, 'migrations', lambda db: items)
    monkeypatch.setattr(tool, 'overrides', lambda section, db: {})
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')

    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))

    d1_migrations_calls = 0

    def fake_run(argv, **kwargs):
        nonlocal d1_migrations_calls
        sql = argv[-1]
        if sql.startswith('SELECT COUNT(*) AS n FROM sqlite_master'):
            return _ok(argv, [{'n': 1}])
        if sql == 'SELECT name FROM d1_migrations':
            d1_migrations_calls += 1
            if d1_migrations_calls == 1:
                return _err(argv, stderr='✘ [ERROR] A request to the Cloudflare API failed. [code: 7403]\n')
            return _ok(argv, [{'name': '0001_base.sql'}])
        assert sql.startswith('SELECT type, name, sql FROM sqlite_master')
        return _ok(argv, [{'type': 'table', 'name': 'a', 'sql': 'CREATE TABLE a (id)'}])

    monkeypatch.setattr(tool.subprocess, 'run', fake_run)
    rows = tool.status('learning')
    assert [r['status'] for r in rows] == ['recorded']
    assert d1_migrations_calls == 2
    assert sleeps == [5]
    captured = capsys.readouterr()
    assert captured.out == ''
    assert 'wrangler_retry:learning:transient 7403 (attempt 1/4); retrying in 5s' in captured.err


def test_2_1_json_stdout_7403_once_retries_and_succeeds(monkeypatch):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))
    calls = 0

    def fake_run(argv, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return _err(
                argv,
                stdout=json.dumps({
                    'error': {
                        'text': 'A request to the Cloudflare API failed.',
                        'notes': [{'text': 'transient [code: 7403]'}],
                        'code': 7403,
                    }
                }),
                stderr='',
            )
        return _ok(argv, [{'ok': 1}])

    monkeypatch.setattr(tool.subprocess, 'run', fake_run)
    assert tool.query('learning', 'SELECT 1 AS ok') == [{'ok': 1}]
    assert calls == 2
    assert sleeps == [5]


def test_2_2_persistent_7403_exhausts_4_attempts_with_token_hint(monkeypatch):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))
    calls = 0

    def fake_run(argv, **kwargs):
        nonlocal calls
        calls += 1
        return _err(argv, stderr='✘ [ERROR] A request to the Cloudflare API failed. [code: 7403]\n')

    monkeypatch.setattr(tool.subprocess, 'run', fake_run)
    with pytest.raises(RuntimeError) as exc:
        tool.query('learning', 'SELECT name FROM d1_migrations')
    msg = str(exc.value)
    assert '7403' in msg
    assert '4 attempts' in msg
    assert 'token' in msg.lower() and 'account' in msg.lower()
    assert calls == 4
    assert sleeps == [5, 10, 20]


@pytest.mark.parametrize('stdout,stderr', [
    ('', 'err [code: 7403]\n- query failed [code: 7500]'),
    ('{"error":{"code":7403}}', 'no such table [code: 7500]'),
    ('{"error":{"code":7500}}', 'transient [code: 7403]'),
    ('{"error":{"notes":[{"text":"[code: 7403]"}],"code":10000}}', ''),
])
def test_2_3_mixed_7403_and_other_code_never_retries(monkeypatch, stdout, stderr):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))
    calls = 0

    def fake_run(argv, **kwargs):
        nonlocal calls
        calls += 1
        return _err(argv, stdout=stdout, stderr=stderr)

    monkeypatch.setattr(tool.subprocess, 'run', fake_run)
    with pytest.raises(RuntimeError):
        tool.query('learning', 'SELECT name FROM d1_migrations')
    assert calls == 1
    assert sleeps == []


def test_2_4_no_code_and_json_stdout_only_error_never_retry_and_preserve_tails(monkeypatch):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))

    # Case A: codeless error -> 1 attempt
    calls = 0

    def codeless(argv, **kwargs):
        nonlocal calls
        calls += 1
        return _err(argv, stderr='network reset without cloudflare code')

    monkeypatch.setattr(tool.subprocess, 'run', codeless)
    with pytest.raises(RuntimeError, match='network reset without cloudflare code'):
        tool.query('learning', 'SELECT 1')
    assert calls == 1 and sleeps == []

    # Case B: --json stdout-only error (SPEC MODIFIED Requirement) -> 1 attempt, stdout code preserved
    calls = 0
    json_err = json.dumps({'error': {'text': 'no such table: x', 'code': 7500}})

    def stdout_only(argv, **kwargs):
        nonlocal calls
        calls += 1
        return _err(argv, stdout=json_err, stderr='')

    monkeypatch.setattr(tool.subprocess, 'run', stdout_only)
    with pytest.raises(RuntimeError) as exc:
        tool.query('learning', 'SELECT 1')
    assert '7500' in str(exc.value)
    assert calls == 1 and sleeps == []

    # Case C: both stdout and stderr present and > 600 chars -> both tails (<= 600 chars each) included
    long_out = 'O' * 900 + 'STDOUT_TAIL_MARKER'
    long_err = 'E' * 900 + 'STDERR_TAIL_MARKER'

    def both_long(argv, **kwargs):
        return _err(argv, stdout=long_out, stderr=long_err)

    monkeypatch.setattr(tool.subprocess, 'run', both_long)
    with pytest.raises(RuntimeError) as exc_both:
        tool.query('learning', 'SELECT 1')
    msg = str(exc_both.value)
    assert 'STDOUT_TAIL_MARKER' in msg and 'STDERR_TAIL_MARKER' in msg
    assert len(msg) < 1300


def test_2_5_timeout_and_missing_npx_never_retry(monkeypatch):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))
    calls = 0

    def timeout_run(argv, **kwargs):
        nonlocal calls
        calls += 1
        raise subprocess.TimeoutExpired(argv, kwargs['timeout'])

    monkeypatch.setattr(tool.subprocess, 'run', timeout_run)
    with pytest.raises(subprocess.TimeoutExpired):
        tool.query('learning', 'SELECT 1')
    assert calls == 1 and sleeps == []

    monkeypatch.setattr(tool.shutil, 'which', lambda name: None)
    with pytest.raises(RuntimeError, match='npx_not_found'):
        tool.query('learning', 'SELECT 1')
    assert sleeps == []


def test_2_6_writes_never_retry_on_7403_but_record_readback_select_retries(monkeypatch, tmp_path):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))

    # (a) --file receiving 7403 -> NEVER retries (1 call)
    file_calls = 0

    def file_7403(argv, **kwargs):
        nonlocal file_calls
        file_calls += 1
        return _err(argv, stderr='transient [code: 7403]')

    monkeypatch.setattr(tool.subprocess, 'run', file_7403)
    sql_file = tmp_path / '0002_new.sql'
    sql_file.write_text('CREATE TABLE b (id);', encoding='utf-8')
    with pytest.raises(RuntimeError, match='wrangler_failed:learning:.*7403'):
        tool.execute_file('learning', sql_file)
    assert file_calls == 1 and sleeps == []

    # (b) record() INSERT receiving 7403 -> NEVER retries (1 call)
    insert_calls = 0

    def insert_7403(argv, **kwargs):
        nonlocal insert_calls
        insert_calls += 1
        return _err(argv, stderr='transient [code: 7403]')

    monkeypatch.setattr(tool.subprocess, 'run', insert_7403)
    with pytest.raises(RuntimeError, match='wrangler_failed:learning:.*7403'):
        tool.record('learning', ['0002_new.sql'], execute=True)
    assert insert_calls == 1 and sleeps == []

    # (c) record() INSERT succeeds, readback SELECT COUNT(*) receives 7403 once -> retries and succeeds
    readback_calls = 0

    def readback_flaky(argv, **kwargs):
        nonlocal readback_calls
        sql = argv[-1]
        if sql.startswith('INSERT OR IGNORE INTO d1_migrations'):
            return _ok(argv, [])
        assert sql.startswith('SELECT COUNT(*) AS n FROM d1_migrations WHERE name =')
        readback_calls += 1
        if readback_calls == 1:
            return _err(argv, stderr='transient [code: 7403]')
        return _ok(argv, [{'n': 1}])

    monkeypatch.setattr(tool.subprocess, 'run', readback_flaky)
    tool.record('learning', ['0002_new.sql'], execute=True)
    assert readback_calls == 2
    assert sleeps == [5]


def test_2_7_process_shared_budget_caps_total_sleep_at_60s(monkeypatch):
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))

    def always_7403(argv, **kwargs):
        return _err(argv, stderr='transient [code: 7403]')

    monkeypatch.setattr(tool.subprocess, 'run', always_7403)

    # Call 1 consumes 5 + 10 + 20 = 35s (remaining 25s) and hits 4-attempt cap
    with pytest.raises(RuntimeError, match='still failed with 7403 after 4 attempts'):
        tool.query('learning', 'SELECT 1')
    assert sleeps == [5, 10, 20]

    # Call 2 consumes 5 + 10 = 15s (remaining 10s), then next delay 20s > 10s -> budget exhausted
    with pytest.raises(RuntimeError, match=r'D1 read retry budget \(60 s\) exhausted.*7403'):
        tool.query('ops', 'SELECT 1')
    assert sleeps == [5, 10, 20, 5, 10]
    assert sum(sleeps) <= 60


def test_2_8_probe_transient_7403_once_retries_and_does_not_mark_unverifiable(monkeypatch, tmp_path):
    items = [_make_item(tmp_path, '0005_data.sql', 'UPDATE b SET v = 1;')]
    monkeypatch.setattr(tool, 'migrations', lambda db: items)
    monkeypatch.setattr(tool, 'overrides', lambda section, db: {'0005_data.sql': 'SELECT 1 AS ok'} if section == 'probes' else {})
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))

    probe_calls = 0

    def fake_run(argv, **kwargs):
        nonlocal probe_calls
        sql = argv[-1]
        if sql.startswith('SELECT COUNT(*) AS n FROM sqlite_master'):
            return _ok(argv, [{'n': 1}])
        if sql == 'SELECT name FROM d1_migrations':
            return _ok(argv, [])
        if sql.startswith('SELECT type, name, sql FROM sqlite_master'):
            return _ok(argv, [])
        assert sql == 'SELECT 1 AS ok'
        probe_calls += 1
        if probe_calls == 1:
            return _err(argv, stderr='transient [code: 7403]')
        return _ok(argv, [{'ok': 1}])

    monkeypatch.setattr(tool.subprocess, 'run', fake_run)
    rows = tool.status('learning')
    assert rows == [{'name': '0005_data.sql', 'checked': 'probe', 'status': 'applied_unrecorded'}]
    assert probe_calls == 2
    assert sleeps == [5]


@pytest.mark.parametrize('stderr', [
    'A request to the Cloudflare API (/accounts/abc/d1/database/aaaaaaaa-7403-4bbb-8ccc-dddddddddddd/query) failed. no such table [code: 7500]',
    'A request to the Cloudflare API (/accounts/abc/d1/database/aaaaaaaa-7403-4bbb-8ccc-dddddddddddd/query) failed.',
])
def test_2_9_uuid_containing_7403_is_not_treated_as_code_7403(monkeypatch, stderr):
    assert 7403 not in tool._d1_error_codes('', stderr)
    assert tool._is_only_7403('', stderr) is False

    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')
    sleeps: list[float] = []
    monkeypatch.setattr(tool.time, 'sleep', lambda s: sleeps.append(s))
    calls = 0

    def fake_run(argv, **kwargs):
        nonlocal calls
        calls += 1
        return _err(argv, stderr=stderr)

    monkeypatch.setattr(tool.subprocess, 'run', fake_run)
    with pytest.raises(RuntimeError):
        tool.query('learning', 'SELECT 1')
    assert calls == 1 and sleeps == []


def test_q1_status_wrangler_call_counts_across_all_8_databases(monkeypatch):
    """Q1: exact wrangler call counts per DB for `status` when all files are recorded vs when unrecorded probes run."""
    monkeypatch.setattr(tool.shutil, 'which', lambda name: '/usr/bin/npx')

    def count_calls(all_recorded: bool) -> dict[str, int]:
        counts = {db: 0 for db in sorted(tool.DATABASES)}
        by_cf_name = {cf_name: db for db, (cf_name, _) in tool.DATABASES.items()}

        def fake_run(argv, **kwargs):
            db = by_cf_name[argv[4]]
            counts[db] += 1
            sql = argv[-1]
            if sql.startswith('SELECT COUNT(*) AS n FROM sqlite_master'):
                return _ok(argv, [{'n': 1}])
            if sql == 'SELECT name FROM d1_migrations':
                names = [m.name for m in tool.migrations(db)] if all_recorded else []
                return _ok(argv, [{'name': n} for n in names])
            if sql.startswith('SELECT type, name, sql FROM sqlite_master'):
                return _ok(argv, [])
            return _ok(argv, [{'ok': 1}])

        monkeypatch.setattr(tool.subprocess, 'run', fake_run)
        for db in sorted(tool.DATABASES):
            tool.status(db)
        return counts

    # Normal CD state (all migrations recorded): exactly 3 SELECT queries per DB -> 24 calls across 8 DBs.
    recorded_counts = count_calls(all_recorded=True)
    assert recorded_counts == {db: 3 for db in sorted(tool.DATABASES)}
    assert sum(recorded_counts.values()) == 24

    # Worst-case unrecorded state: 3 per DB + 1 per override probe (learning: +4, market: +1, ops: +2 -> 31 calls total).
    unrecorded_counts = count_calls(all_recorded=False)
    assert unrecorded_counts == {
        'core': 3, 'execution': 3, 'learning': 7, 'legacy': 3,
        'market': 4, 'ops': 5, 'paper': 3, 'research': 3,
    }
    assert sum(unrecorded_counts.values()) == 31


@pytest.mark.parametrize('sql,expected', [
    ('SELECT 1', True),
    ('  select name from d1_migrations;  ', True),
    ('-- leading comment\nSELECT 1 AS ok;', True),
    ('/* block comment */ SELECT 1; /* mid */ SELECT 2;', True),
    ('SELECT 1; -- trailing comment', True),
    ("SELECT 'a; DROP TABLE x' AS s", True),
    ("SELECT 'foo--bar' AS s, '/* not a comment */' AS t FROM d1_migrations", True),
    ('SELECT 1; DELETE FROM d1_migrations;', False),
    ("SELECT '/*'; DROP TABLE t; SELECT '*/'", False),
    ('/* SELECT 1 */ INSERT INTO d1_migrations (name) VALUES (\'a.sql\')', False),
    ("INSERT OR IGNORE INTO d1_migrations (name) VALUES ('0001.sql')", False),
    ('UPDATE t SET a = 1', False),
    ('DELETE FROM t', False),
    ('PRAGMA table_info(t)', False),
    ('', False),
    ('   -- only comment\n/* block */  ', False),
    (';;;', False),
    ('SELECT 1 /* unterminated', False),
    ("SELECT 'unterminated", False),
    ('SELECT_NOT_A_KEYWORD FROM t', False),
])
def test_q3_is_read_only_select_handles_comments_multi_statements_and_quotes(sql, expected):
    assert tool._is_read_only_select(sql) is expected
