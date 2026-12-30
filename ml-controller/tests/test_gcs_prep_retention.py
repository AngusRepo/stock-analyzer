"""OOF prep retention deletes only batch shards of old runs that nothing names,
with two-step review-first execution (Wei 12/23 AQ: dry-run list by default;
execute requires approved dry_run_candidates.json + sibling dry_run_report.json
with as_of_date, sha256, keep_days parity, 14d expiry), D1 4-table non-empty
probes + per-table hit counts, shared allowlist monthly freeze + >14d stale
logging + non-zero dispatch guard, soft-delete >= 7d + 403 redaction, 60 runs /
60 GB hard ceiling, strict KV parsing, -pit-<version> sibling protection, and
receipt retry with post-delete error reporting.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import sys
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'ml-controller'))

from scripts import gcs_prep_retention as gpr  # noqa: E402
from services import gcs_prep_retention_monthly as gprm  # noqa: E402

TODAY = date(2026, 10, 31)
NOW_UTC = datetime(2026, 10, 31, 4, 30, tzinfo=timezone.utc)
P = gpr.PREFIX


class Blob:
    def __init__(self, name, size=100, hold=False, text='', created=None, updated=None, generation=7):
        self.name = name
        self.size = size
        self.generation = generation
        self.time_created = created
        self.updated = updated
        self.temporary_hold = hold
        self.event_based_hold = False
        self.md5_hash = 'abc=='
        self.text = text
        self.deleted_with = None

    def download_as_text(self):
        return self.text

    def download_as_bytes(self):
        return self.text.encode('utf-8') if isinstance(self.text, str) else self.text

    def delete(self, if_generation_match=None):
        if if_generation_match != self.generation:
            raise RuntimeError('precondition')
        self.deleted_with = if_generation_match


def run(name, *, hold=False, created=None, batch_size=900, generation=7):
    return [
        Blob(f'{P}{name}/prep/batch_0.npz', batch_size, hold, generation=generation),
        Blob(f'{P}{name}/prep/batch_12.npz', batch_size, created=created, generation=generation),
        Blob(f'{P}{name}/prep/immutable_receipt.json', 5, generation=generation),
        Blob(f'{P}{name}/prep/feature_names.json', 5, generation=generation),
        Blob(f'{P}{name}/prep/cleaning_report_batch_0.json', 5, generation=generation),
    ]


OLD = '2026-06-01-aaa'
RUNS = {
    'old': OLD,
    'recent': '2026-08-15-bbb',
    'pin': '2026-05-01-ccc',
    'canonical': '2026-05-02-ddd',
    'd1': '2026-05-03-eee',
    'cohort': '2026-05-04-fff',
    'held': '2026-05-05-ggg',
    'undated': 'manual-rebuild',
}


def blobs():
    out = []
    for key, name in RUNS.items():
        out += run(name, hold=key == 'held')
    return out


def refs(**over):
    base = {k: {RUNS[k]} for k in ('pin', 'canonical', 'd1', 'cohort')}
    base.update(over)
    return base


def test_only_unreferenced_old_batches_are_candidates():
    report = gpr.plan(blobs(), refs(), TODAY, 90)
    assert list(report['candidate_runs']) == [OLD]
    assert {b.name.rsplit('/', 1)[1] for b in report['_blobs']} == {'batch_0.npz', 'batch_12.npz'}
    assert report['candidate_objects'] == 2 and report['runs_total'] == len(RUNS)
    assert report['kept_by_reason'] == {
        'canonical': 1, 'cohort': 1, 'd1': 1, 'hold': 1, 'pin': 1, 'recent': 1, 'undated': 1,
    }


@pytest.mark.parametrize('key', ['pin', 'canonical', 'd1', 'cohort'])
def test_each_reference_source_keeps_its_run(key):
    report = gpr.plan(blobs(), refs(**{key: set()}), TODAY, 90)
    assert set(report['candidate_runs']) == {OLD, RUNS[key]}


def test_pinned_and_canonical_referenced_runs_never_enter_candidates():
    report = gpr.plan(blobs(), refs(), TODAY, 30)
    candidate_runs = set(report['candidate_runs'])
    candidate_names = {b.name for b in report['_blobs']}
    assert RUNS['pin'] not in candidate_runs
    assert RUNS['canonical'] not in candidate_runs
    assert not any(RUNS['pin'] in n or RUNS['canonical'] in n for n in candidate_names)


def test_pit_sibling_of_pinned_run_is_protected():
    pit_sibling = f"{RUNS['pin']}-pit-v1"
    report = gpr.plan(blobs() + run(pit_sibling), refs(), TODAY, 90)
    assert pit_sibling not in report['candidate_runs']
    assert report['kept_by_reason']['pin_pit_sibling'] == 1
    assert list(report['candidate_runs']) == [OLD]


def test_recent_window_and_holds():
    assert RUNS['recent'] in gpr.plan(blobs(), refs(), TODAY, 30)['candidate_runs']
    unheld = [b for b in blobs() if RUNS['held'] not in b.name] + run(RUNS['held'])
    assert RUNS['held'] in gpr.plan(unheld, refs(), TODAY, 90)['candidate_runs']
    with pytest.raises(ValueError):
        gpr.plan(blobs(), refs(), TODAY, 7)


def test_referenced_runs_missing_from_bucket_are_reported():
    report = gpr.plan(blobs(), refs(d1={RUNS['d1'], '2026-01-01-gone'}), TODAY, 90)
    assert report['referenced_runs_missing'] == {'d1': ['2026-01-01-gone']}


def test_runs_named_parses_paths_in_json_and_uris():
    text = json.dumps({
        'source_gcs_prefix': f'{P}2026-10-08-x-expanded1280',
        'files': [f'gs://stockvision-models/{P}2026-09-01-y/prep/batch_3.npz'],
    })
    assert gpr.runs_named([text, None, '']) == {'2026-10-08-x-expanded1280', '2026-09-01-y'}


def test_repo_pin_file_is_found():
    assert '2026-10-08-19be9b5b8827-955df4d3276b-911673b67497-expanded1280' in gpr.pin_refs()


def test_pin_refs_fails_closed_when_missing_or_corrupt(tmp_path):
    with pytest.raises(gpr.PrepRetentionError, match='pin_dir_missing'):
        gpr.pin_refs(tmp_path / 'does-not-exist')
    with pytest.raises(gpr.PrepRetentionError, match='pin_file_missing'):
        gpr.pin_refs(tmp_path)
    (tmp_path / 'active8_feature_sources.json').write_text('{not json', encoding='utf-8')
    with pytest.raises(json.JSONDecodeError):
        gpr.pin_refs(tmp_path)


def test_d1_refs_scan_every_path_column():
    con = sqlite3.connect(':memory:')
    con.row_factory = sqlite3.Row
    for table, columns in gpr.D1_PATH_COLUMNS.items():
        con.execute(f"CREATE TABLE {table} ({', '.join(c + ' TEXT' for c in columns)})")
        for i, column in enumerate(columns):
            con.execute(f'INSERT INTO {table} ({column}) VALUES (?)', [f'x/{P}{table}-{i}/prep/batch_0.npz'])
    con.execute('INSERT INTO active8_oof_cohorts (artifact_manifest_path) VALUES (?)', ['oof_cohorts/c1/manifest.json'])

    def query(sql, params):
        return [dict(r) for r in con.execute(sql, params)]

    runs, manifests = gpr.d1_refs(query)
    assert runs == {f'{t}-{i}' for t, cs in gpr.D1_PATH_COLUMNS.items() for i in range(len(cs))}
    assert sorted(manifests) == sorted([f'x/{P}active8_oof_cohorts-0/prep/batch_0.npz', 'oof_cohorts/c1/manifest.json'])


def test_manifest_read_failure_aborts():
    class Bucket:
        name = 'stockvision-models'

        def blob(self, path):
            if path == 'missing.json':
                raise FileNotFoundError(path)
            return Blob(path, text=f'{{"source_gcs_prefix": "{P}2026-05-02-ddd"}}')

    assert gpr.manifest_refs(Bucket(), ['gs://stockvision-models/a.json']) == {'2026-05-02-ddd'}
    with pytest.raises(FileNotFoundError):
        gpr.manifest_refs(Bucket(), ['a.json', 'missing.json'])


def test_execute_deletes_with_generation_precondition():
    targets = gpr.plan(blobs(), refs(), TODAY, 90)['_blobs']

    def rewritten(if_generation_match=None):
        raise RuntimeError('precondition')

    targets[0].delete = rewritten
    result = gpr.execute(targets)
    assert result == {'deleted_objects': 1, 'failed': [{'name': targets[0].name, 'error': 'RuntimeError'}]}
    assert targets[1].deleted_with == 7


def test_backfill_created_recently_under_an_old_date_stays():
    created = datetime(2026, 10, 30, 1, tzinfo=timezone.utc)
    report = gpr.plan(run(OLD, created=created) + run('2026-06-02-old'), {}, TODAY, 90)
    assert list(report['candidate_runs']) == ['2026-06-02-old']
    assert report['kept_by_reason'] == {'recent': 1}


def test_cutoff_day_is_kept():
    report = gpr.plan(run('2026-08-02-edge') + run('2026-08-01-out'), {}, TODAY, 90)
    assert report['cutoff_date'] == '2026-08-02' and list(report['candidate_runs']) == ['2026-08-01-out']


@pytest.mark.parametrize('name', ['20261008-a', '2026-W41-3', '2026-10-0x-a', 'x2026-06-01-a'])
def test_only_strict_dated_names_count_as_dated(name):
    assert gpr.run_date(name) is None
    assert gpr.run_date('2026-06-01-a') == date(2026, 6, 1) and gpr.run_date('2026-06-01') == date(2026, 6, 1)


@pytest.mark.parametrize('tail', [',x', ')', '|', '}', '#', '?a', ';', '`', '"', "'", ' ', '/prep', '\\'])
def test_run_names_stop_at_delimiters(tail):
    assert gpr.runs_named([f'see {P}2026-06-01-abc{tail} end']) == {'2026-06-01-abc'}


def test_canonical_manifests_listing_arguments():
    calls = []

    class Bucket:
        def list_blobs(self, **kw):
            calls.append(kw)
            return [Blob('universal/canonical_adjusted_v6/r/prep/manifest.json')]

    assert gpr.canonical_manifests(Bucket()) == ['universal/canonical_adjusted_v6/r/prep/manifest.json']
    assert calls == [{'prefix': 'universal/canonical_adjusted', 'match_glob': '**/prep/manifest.json'}]


def test_check_deletion_cap_enforces_runs_bytes_and_hard_ceiling():
    at_limit_runs = {'candidate_runs': {f'r{i}': {'objects': 1, 'bytes': 100} for i in range(60)}}
    gpr.check_deletion_cap(at_limit_runs)

    over_runs = {'candidate_runs': {f'r{i}': {'objects': 1, 'bytes': 100} for i in range(61)}}
    with pytest.raises(gpr.DeletionCapExceededError, match='runs=61/60'):
        gpr.check_deletion_cap(over_runs)

    at_limit_bytes = {'candidate_runs': {'r0': {'objects': 1, 'bytes': 60_000_000_000}}}
    gpr.check_deletion_cap(at_limit_bytes)

    over_bytes = {'candidate_runs': {'r0': {'objects': 1, 'bytes': 60_000_000_001}}}
    with pytest.raises(gpr.DeletionCapExceededError, match='gb=60.0/60.0'):
        gpr.check_deletion_cap(over_bytes)

    with pytest.raises(ValueError, match='max_runs_out_of_bounds'):
        gpr.check_deletion_cap(at_limit_runs, max_runs=61)
    with pytest.raises(ValueError, match='max_bytes_out_of_bounds'):
        gpr.check_deletion_cap(at_limit_bytes, max_bytes=60_000_000_001)


@pytest.mark.parametrize(
    'raw,expected',
    [
        (None, (None, 'kv_keep_days_missing')),
        ('', (None, 'kv_keep_days_missing')),
        ('{}', (None, 'kv_keep_days_missing')),
        ('{"keep_days": null}', (None, 'kv_keep_days_missing')),
        ('{"dry_run": true}', (None, 'kv_dry_run_enabled')),
        ('{"keep_days": 30, "dry_run": true}', (30, 'kv_dry_run_enabled')),
        ('{"keep_days": 60, "dry_run": true}', (60, 'kv_dry_run_enabled')),
        ('{"keep_days": 29, "dry_run": true}', (None, 'kv_keep_days_invalid')),
        ('{"keep_days": 60, "dry_run": "true"}', (None, 'kv_dry_run_invalid')),
        ('{"keep_days": 60, "dry_run": "false"}', (None, 'kv_dry_run_invalid')),
        ('{"keep_days": 60, "dry_run": 1}', (None, 'kv_dry_run_invalid')),
        ('{"keep_days": 60, "dry_run": 0}', (None, 'kv_dry_run_invalid')),
        ('{"keep_days": 60, "dry_run": null}', (None, 'kv_dry_run_invalid')),
        ('{"keep_days": 60, "dryRun": true}', (None, 'kv_keep_days_invalid')),
        ('{"keep_days": 60, "extra": 1}', (None, 'kv_keep_days_invalid')),
        ('not-json', (None, 'kv_keep_days_invalid')),
        ('{"keep_days": 29}', (None, 'kv_keep_days_invalid')),
        ('{"keep_days": true}', (None, 'kv_keep_days_invalid')),
        ('{"keep_days": "60"}', (None, 'kv_keep_days_invalid')),
        ('{"keep_days": 60}', (60, 'configured')),
        ('{"keep_days": 60, "dry_run": false}', (60, 'configured')),
        ('45', (45, 'configured')),
    ],
)
def test_resolve_kv_keep_days_strict(raw, expected):
    assert gpr.resolve_kv_keep_days(lambda _k: raw) == expected


class FakeUploadedBlob:
    def __init__(self, bucket, path):
        self.bucket = bucket
        self.name = path

    def upload_from_string(self, data, content_type='application/json', if_generation_match=None):
        if self.name in self.bucket.fail_upload_attempts:
            remaining = self.bucket.fail_upload_attempts[self.name]
            if remaining > 0:
                self.bucket.fail_upload_attempts[self.name] = remaining - 1
                raise RuntimeError('transient_upload_error')
        if if_generation_match == 0 and self.name in self.bucket.uploaded:
            raise RuntimeError('already_exists')
        raw = data if isinstance(data, bytes) else data.encode('utf-8')
        self.bucket.uploaded[self.name] = raw
        self.bucket.texts[self.name] = raw.decode('utf-8')

    def download_as_text(self):
        return self.bucket.texts[self.name]

    def download_as_bytes(self):
        val = self.bucket.texts[self.name]
        return val.encode('utf-8') if isinstance(val, str) else val


class FakeBucket:
    name = 'stockvision-models'

    def __init__(self, prep, *, soft_delete_seconds=604800):
        self.prep = prep
        self.texts: dict[str, str] = {}
        self.blob_created: dict[str, datetime] = {}
        self.blob_updated: dict[str, datetime] = {}
        self.uploaded: dict[str, bytes] = {}
        self.fail_upload_attempts: dict[str, int] = {}
        self.soft_delete_policy = (
            types.SimpleNamespace(retention_duration_seconds=soft_delete_seconds)
            if soft_delete_seconds is not None else None
        )
        self.reloaded = 0

    def reload(self):
        self.reloaded += 1

    def list_blobs(self, prefix, match_glob=None):
        if match_glob:
            return [Blob(n) for n in sorted(self.texts) if n.startswith(prefix) and n.endswith('/prep/manifest.json')]
        if prefix == gpr.COHORT_PREFIX:
            return [
                Blob(n, created=self.blob_created.get(n), updated=self.blob_updated.get(n))
                for n in sorted(self.texts)
                if n.startswith(prefix)
            ]
        return [b for b in self.prep if b.name.startswith(prefix)]

    def blob(self, path):
        if path in self.texts or path.startswith(gpr.GCS_RECEIPT_PREFIX):
            return FakeUploadedBlob(self, path)
        raise FileNotFoundError(path)


def fake_services(monkeypatch, bucket, query, *, pin_dir=None):
    class Client:
        def __init__(self, domain, require_specific=False):
            assert domain == 'learning' and require_specific is True

        def query(self, sql, params=None):
            return query(sql, params or [])

    monkeypatch.setitem(sys.modules, 'services.d1_domain_client', types.SimpleNamespace(
        D1DataDomain=types.SimpleNamespace(LEARNING='learning'), DomainD1Client=Client))
    monkeypatch.setitem(sys.modules, 'services.walk_forward_retrain', types.SimpleNamespace(_get_bucket=lambda: bucket))
    if pin_dir is None:
        monkeypatch.setattr(gpr, 'pin_refs', lambda **_kw: {RUNS['pin']})


def make_pin_dir(tmp_path: Path, *, empty_refs: bool = False) -> Path:
    pdir = tmp_path / ('pins_empty' if empty_refs else 'pins')
    pdir.mkdir(exist_ok=True)
    payload = {'2026-05-01': {}} if empty_refs else {'2026-05-01': {'source_gcs_prefix': P + RUNS['pin']}}
    (pdir / 'active8_feature_sources.json').write_text(json.dumps(payload), encoding='utf-8')
    return pdir


def prod_like(monkeypatch, *, prep_blobs=None, soft_delete_seconds=604800, mock_pin_refs=True, empty_d1_table=None):
    bucket = FakeBucket(blobs() if prep_blobs is None else prep_blobs, soft_delete_seconds=soft_delete_seconds)
    bucket.texts['universal/canonical_adjusted_v6/c/prep/manifest.json'] = json.dumps(
        {'source_gcs_prefix': P + RUNS['canonical']})
    bucket.texts['walk_forward/oof_cohorts/c1/manifest.json'] = json.dumps({'x': P + RUNS['cohort']})
    bucket.texts['walk_forward/oof_cohorts/c1/dispatch.json'] = json.dumps({'status': 'terminal_completed'})
    bucket.texts['walk_forward/oof_cohorts/c1/full_fit/2026-10-20.json'] = json.dumps({'status': 'completed'})

    def query(sql, params):
        if sql.startswith('SELECT 1 AS ok FROM '):
            tbl = sql.split('FROM ', 1)[1].split(' ', 1)[0]
            return [] if tbl == empty_d1_table else [{'ok': 1}]
        if 'artifact_manifest_path IS NOT NULL' in sql:
            return [{'v': 'gs://stockvision-models/walk_forward/oof_cohorts/c1/manifest.json'}]
        return [{'v': P + RUNS['d1']}] if 'FROM dataset_snapshots' in sql and 'gcs_uri' in sql else []

    fake_services(monkeypatch, bucket, query, pin_dir=None if mock_pin_refs else True)

    class _FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 31, tzinfo=tz)

    monkeypatch.setattr(gpr, 'datetime', _FakeDatetime)
    return bucket, query


def seed_approved_dry_run(
    bucket,
    query,
    pin_dir: Path,
    *,
    run_id: str = 'gcs-prep-retention-monthly-2026-10-31-dryrun0001',
    keep_days: int = 90,
    today: date = TODAY,
    now: datetime = NOW_UTC,
) -> dict:
    """Produce a genuine dry-run snapshot + report in GCS for subsequent approved execute tests."""
    res = gprm.run_monthly_prep_retention(
        run_id=run_id,
        run_date=today.isoformat(),
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: json.dumps({'keep_days': keep_days}),
        force_dry_run=True,
        today=today,
        now=now,
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'dry_run' and res['deleted_objects'] == 0
    return res


def test_main_dry_run_never_deletes_and_writes_snapshots(monkeypatch, capsys, tmp_path):
    bucket, _ = prod_like(monkeypatch)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('dry-run deleted')
    out_dir = tmp_path / 'dry'
    assert gpr.main(['--out-dir', str(out_dir)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert list(report['candidate_runs']) == [OLD] and 'executed' not in report
    assert report['manifests_read']['canonical'] == 1
    assert report['manifests_read']['cohort'] == 1
    assert report['manifests_read']['d1_table_hits']['dataset_snapshots'] == 1
    assert len(report['manifests_read']['d1_table_hits']) == len(gpr.D1_PATH_COLUMNS)
    assert (out_dir / 'candidates.json').is_file()
    assert (out_dir / 'protected_snapshot.json').is_file()


def test_main_execute_with_matching_snapshot_and_receipt(monkeypatch, capsys, tmp_path):
    bucket, _ = prod_like(monkeypatch)
    dry_dir = tmp_path / 'dry'
    assert gpr.main(['--out-dir', str(dry_dir)]) == 0
    capsys.readouterr()

    exec_dir = tmp_path / 'exec'
    assert gpr.main([
        '--execute',
        '--confirm', gpr.CONFIRM_PHRASE,
        '--expect-candidates', str(dry_dir / 'candidates.json'),
        '--out-dir', str(exec_dir),
    ]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['executed'] == {'deleted_objects': 2, 'failed': []}
    assert report['soft_delete_retention_seconds'] == 604800
    receipt = json.loads((exec_dir / 'execute_receipt.json').read_text(encoding='utf-8'))
    assert receipt['deleted_objects'] == 2 and receipt['planned_count'] == 2
    assert receipt['stale_ignored_dispatches'] == []
    assert 'stockvision-models' not in json.dumps(receipt)


def test_main_execute_reports_failures_with_exit_1(monkeypatch, capsys, tmp_path):
    bucket, _ = prod_like(monkeypatch)
    dry_dir = tmp_path / 'dry'
    assert gpr.main(['--out-dir', str(dry_dir)]) == 0
    capsys.readouterr()

    target = next(b for b in bucket.prep if b.name.endswith(f'{OLD}/prep/batch_0.npz'))
    target.delete = lambda **_k: (_ for _ in ()).throw(RuntimeError('precondition'))
    exec_dir = tmp_path / 'exec'
    assert gpr.main([
        '--execute',
        '--confirm', gpr.CONFIRM_PHRASE,
        '--expect-candidates', str(dry_dir / 'candidates.json'),
        '--out-dir', str(exec_dir),
    ]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report['executed']['deleted_objects'] == 1 and len(report['executed']['failed']) == 1
    assert [b.name for b in bucket.prep if b.deleted_with] == [f'{P}{OLD}/prep/batch_12.npz']


@pytest.mark.parametrize('broken', ['d1', 'canonical_listing', 'canonical_blob', 'cohort_manifest', 'pin'])
def test_main_aborts_before_any_delete_when_a_source_fails(monkeypatch, tmp_path, broken):
    bucket, _ = prod_like(monkeypatch)
    dry_dir = tmp_path / 'dry'
    assert gpr.main(['--out-dir', str(dry_dir)]) == 0

    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted after a reference source failed')
    if broken == 'd1':
        fake_services(monkeypatch, bucket, lambda sql, params: (_ for _ in ()).throw(RuntimeError('d1 down')))
    elif broken == 'canonical_listing':
        listing = bucket.list_blobs
        bucket.list_blobs = lambda prefix, match_glob=None: (_ for _ in ()).throw(RuntimeError('list')) \
            if match_glob else listing(prefix)
    elif broken == 'canonical_blob':
        del bucket.texts['universal/canonical_adjusted_v6/c/prep/manifest.json']
        listing = bucket.list_blobs
        bucket.list_blobs = lambda prefix, match_glob=None: (
            [Blob('universal/canonical_adjusted_v6/c/prep/manifest.json')] if match_glob else listing(prefix)
        )
    elif broken == 'pin':
        monkeypatch.setattr(gpr, 'pin_refs', lambda **_kw: (_ for _ in ()).throw(gpr.PrepRetentionError('pin_missing')))
    else:
        del bucket.texts['walk_forward/oof_cohorts/c1/manifest.json']

    with pytest.raises(Exception):
        gpr.main([
            '--execute',
            '--confirm', gpr.CONFIRM_PHRASE,
            '--expect-candidates', str(dry_dir / 'candidates.json'),
            '--out-dir', str(tmp_path / 'exec'),
        ])


def test_main_rejects_cap_override_above_ceiling_and_missing_args(monkeypatch):
    def unreachable(*_a, **_k):
        raise AssertionError('reached D1 or GCS')

    monkeypatch.setitem(sys.modules, 'services.d1_domain_client', types.SimpleNamespace(
        D1DataDomain=types.SimpleNamespace(LEARNING='learning'), DomainD1Client=unreachable))
    monkeypatch.setitem(sys.modules, 'services.walk_forward_retrain', types.SimpleNamespace(_get_bucket=unreachable))
    for argv in [
        ['--max-runs', '61'],
        ['--max-gb', '60.1'],
        ['--execute', '--confirm', 'yes'],
        ['--execute', '--confirm', gpr.CONFIRM_PHRASE],
        ['--execute', '--confirm', gpr.CONFIRM_PHRASE, '--expect-candidates', 'c.json'],
    ]:
        with pytest.raises(SystemExit) as exc:
            gpr.main(argv)
        assert exc.value.code == 2


# ── Shared Monthly Training Freeze Tests (F1 + M1-c + Bonus 3) ──────────────


@pytest.mark.parametrize(
    'path,payload',
    [
        ('walk_forward/oof_cohorts/c_colab/dispatch.json', {'status': 'external_requested', 'requested_at': '2026-10-30T00:00:00+00:00'}),
        ('walk_forward/oof_cohorts/c_modal/dispatch.json', {'status': 'dispatching', 'created_at': '2026-10-30T00:00:00+00:00'}),
        ('walk_forward/oof_cohorts/c_spawn/dispatch.json', {'status': 'spawned', 'dispatched_at': '2026-10-20T00:00:00+00:00'}),
        ('walk_forward/oof_cohorts/c_unknown/dispatch.json', {'status': 'running'}),
        ('walk_forward/oof_cohorts/c_missing/dispatch.json', {}),
        ('walk_forward/oof_cohorts/c1/full_fit/2026-10-30.json', {'status': 'external_requested', 'requested_at': '2026-10-30T01:00:00+00:00'}),
        ('walk_forward/oof_cohorts/c1/full_fit/2026-10-31.json', {'status': 'spawned', 'dispatched_at': '2026-10-31T01:00:00+00:00'}),
        ('walk_forward/oof_cohorts/c1/full_fit/2026-10-29.json', {'status': 'blocked', 'created_at': '2026-10-29T01:00:00+00:00'}),
    ],
)
def test_freeze_guard_blocks_any_non_terminal_dispatch_or_full_fit(monkeypatch, path, payload):
    bucket, _ = prod_like(monkeypatch)
    bucket.texts[path] = json.dumps(payload)
    with pytest.raises(gpr.PrepRetentionError, match='monthly_training_freeze_active'):
        gpr.check_monthly_training_freeze(bucket, now=NOW_UTC)


def test_freeze_guard_blocks_when_cohorts_exist_but_zero_dispatch_json(monkeypatch):
    bucket, _ = prod_like(monkeypatch)
    del bucket.texts['walk_forward/oof_cohorts/c1/dispatch.json']
    with pytest.raises(gpr.PrepRetentionError, match='monthly_training_freeze_dispatches_missing'):
        gpr.check_monthly_training_freeze(bucket, now=NOW_UTC)


@pytest.mark.parametrize('status', ['terminal_completed', 'terminal_failed', 'failed', 'external_abandoned', 'completed'])
def test_freeze_guard_allows_terminal_allowlist_statuses(monkeypatch, status):
    bucket, _ = prod_like(monkeypatch)
    bucket.texts['walk_forward/oof_cohorts/c2/dispatch.json'] = json.dumps({'status': status})
    bucket.texts['walk_forward/oof_cohorts/c2/full_fit/2026-10-25.json'] = json.dumps({'status': status})
    info = gpr.check_monthly_training_freeze(bucket, now=NOW_UTC)
    assert info['checked_dispatches'] == 2 and info['checked_full_fit'] == 2 and info['stale_ignored'] == []


def test_freeze_guard_ignores_stale_spawned_over_14_days_and_records_in_receipt(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    assert gpr.STALE_FREEZE_DAYS == 14
    stale_started = (NOW_UTC - timedelta(days=15)).isoformat()
    stale_path = 'walk_forward/oof_cohorts/c_old_spawned/dispatch.json'
    bucket.texts[stale_path] = json.dumps({'status': 'spawned', 'dispatched_at': stale_started})
    dry = seed_approved_dry_run(bucket, query, pin_dir)

    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-10-31-stale00000001',
        run_date='2026-10-31',
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 90}',
        out_dir=tmp_path / 'exec',
        expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
        force_dry_run=False,
        today=TODAY,
        now=NOW_UTC,
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'execute' and res['deleted_objects'] == 2
    assert len(res['stale_ignored_dispatches']) == 1
    assert res['stale_ignored_dispatches'][0]['path'] == stale_path
    assert res['stale_ignored_dispatches'][0]['updated_at'] == stale_started
    receipt = json.loads(bucket.uploaded[res['execute_receipt_gcs_path']].decode('utf-8'))
    assert receipt['stale_ignored_dispatches'][0]['path'] == stale_path


@pytest.mark.parametrize(
    'case_name,payload,created_delta,updated_delta',
    [
        ('json_14d_plus_1s', {'status': 'spawned', 'updated_at': (NOW_UTC - timedelta(days=14, seconds=1)).isoformat()}, None, None),
        ('json_dispatched_20d', {'status': 'spawned', 'dispatched_at': (NOW_UTC - timedelta(days=20)).isoformat()}, None, None),
        ('blob_updated_only_41d', {'status': 'spawned'}, timedelta(days=41), timedelta(days=41)),
        ('blob_updated_only_15d_no_created', {'status': 'spawned'}, None, timedelta(days=15)),
    ],
)
def test_freeze_guard_does_not_block_spawned_older_than_14_days(
    monkeypatch, case_name, payload, created_delta, updated_delta
):
    bucket, _ = prod_like(monkeypatch)
    path = f'walk_forward/oof_cohorts/c_stale_{case_name}/dispatch.json'
    bucket.texts[path] = json.dumps(payload)
    if created_delta is not None:
        bucket.blob_created[path] = NOW_UTC - created_delta
    if updated_delta is not None:
        bucket.blob_updated[path] = NOW_UTC - updated_delta
    info = gpr.check_monthly_training_freeze(bucket, now=NOW_UTC)
    assert len(info['stale_ignored']) == 1
    assert info['stale_ignored'][0]['path'] == path
    assert info['stale_ignored'][0]['status'] == 'spawned'


@pytest.mark.parametrize(
    'case_name,payload,created_delta,updated_delta',
    [
        ('json_exact_14d_boundary', {'status': 'spawned', 'updated_at': (NOW_UTC - timedelta(days=14)).isoformat()}, None, None),
        ('json_updated_within_14d', {'status': 'spawned', 'updated_at': (NOW_UTC - timedelta(days=13, hours=23)).isoformat()}, None, None),
        ('old_dispatched_but_recent_json_updated_at', {
            'status': 'spawned',
            'dispatched_at': (NOW_UTC - timedelta(days=45)).isoformat(),
            'updated_at': (NOW_UTC - timedelta(days=3)).isoformat(),
        }, None, None),
        ('old_created_but_recent_blob_updated', {'status': 'spawned'}, timedelta(days=45), timedelta(days=5)),
        ('old_json_dispatched_but_recent_blob_updated', {
            'status': 'spawned',
            'dispatched_at': (NOW_UTC - timedelta(days=45)).isoformat(),
        }, timedelta(days=45), timedelta(days=2)),
        ('missing_all_timestamps_fails_closed', {'status': 'spawned'}, None, None),
    ],
)
def test_freeze_guard_blocks_spawned_updated_within_14_days_or_undated(
    monkeypatch, case_name, payload, created_delta, updated_delta
):
    bucket, _ = prod_like(monkeypatch)
    path = f'walk_forward/oof_cohorts/c_fresh_{case_name}/dispatch.json'
    bucket.texts[path] = json.dumps(payload)
    if created_delta is not None:
        bucket.blob_created[path] = NOW_UTC - created_delta
    if updated_delta is not None:
        bucket.blob_updated[path] = NOW_UTC - updated_delta
    with pytest.raises(gpr.PrepRetentionError, match='monthly_training_freeze_active'):
        gpr.check_monthly_training_freeze(bucket, now=NOW_UTC)


# ── r4 F1: Default Dry-Run & No Self-Scan-And-Execute ───────────────────────


def test_r4_f1_default_runs_dry_run_with_kv_keep_days_and_deletes_zero(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('default run must NEVER delete even when KV keep_days is configured')

    # Omitting force_dry_run -> defaults to dry-run (list-only) using KV keep_days=30
    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-10-31-r4f1def001',
        run_date='2026-10-31',
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 30}',
        today=TODAY,
        now=NOW_UTC,
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'dry_run'
    assert res['deleted_objects'] == 0
    assert res['keep_days'] == 30
    assert res['as_of_date'] == TODAY.isoformat()
    assert len(res['candidates_sha256']) == 64
    assert set(res['candidate_runs']) == {OLD, RUNS['recent']}
    assert res['preflight_checks']['soft_delete']['ok'] is True
    assert res['preflight_checks']['monthly_training_freeze']['ok'] is True
    report_path = f"{gpr.GCS_RECEIPT_PREFIX}{res['run_id']}/dry_run_report.json"
    saved = json.loads(bucket.uploaded[report_path].decode('utf-8'))
    assert saved['as_of_date'] == TODAY.isoformat()
    assert saved['candidates_sha256'] == res['candidates_sha256']
    assert saved['manifests_read']['d1_table_hits']['dataset_snapshots'] == 1


def test_r4_f1_explicit_execute_without_approved_candidates_fails_closed(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('must never delete without approved candidate list')

    with pytest.raises(gpr.PrepRetentionError, match='execute_requires_approved_candidates'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-r4f1nolist',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            force_dry_run=False,
            expect_candidates_gcs_path=None,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


def test_r4_bonus_kv_dry_run_true_preserves_valid_keep_days_for_list(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('must not delete when KV dry_run is true')

    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-10-31-r4kv30dry',
        run_date='2026-10-31',
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 30, "dry_run": true}',
        today=TODAY,
        now=NOW_UTC,
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'dry_run'
    assert res['kv_status'] == 'kv_dry_run_enabled'
    assert res['keep_days'] == 30
    assert set(res['candidate_runs']) == {OLD, RUNS['recent']}
    assert res['deleted_objects'] == 0


def test_r4_bonus_dry_run_preflight_reports_problems_without_blocking_list(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch, soft_delete_seconds=86400)
    pin_dir = make_pin_dir(tmp_path)
    bucket.texts['walk_forward/oof_cohorts/c_active/dispatch.json'] = json.dumps(
        {'status': 'external_requested', 'requested_at': NOW_UTC.isoformat()}
    )
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('dry-run must never delete')

    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-10-31-r4preflight',
        run_date='2026-10-31',
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 90}',
        force_dry_run=True,
        today=TODAY,
        now=NOW_UTC,
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'dry_run' and res['deleted_objects'] == 0
    assert res['preflight_checks']['soft_delete']['ok'] is False
    assert 'soft_delete_retention_insufficient' in res['preflight_checks']['soft_delete']['error']
    assert res['preflight_checks']['monthly_training_freeze']['ok'] is False
    assert 'monthly_training_freeze_active' in res['preflight_checks']['monthly_training_freeze']['error']


# ── r4 F2: Next-Day Approved List, Expiry, Keep-Days, SHA256, Path Checks ───


def test_r4_f2_approved_list_executes_next_day_using_as_of_date(monkeypatch, tmp_path):
    # Include a boundary run (2026-08-02) kept on Oct 31 (cutoff 2026-08-02) that WOULD
    # expire on Nov 1 (cutoff 2026-08-03) if execute used today instead of as_of_date!
    edge_run = '2026-08-02-edge'
    bucket, query = prod_like(monkeypatch, prep_blobs=blobs() + run(edge_run))
    pin_dir = make_pin_dir(tmp_path)

    dry = seed_approved_dry_run(bucket, query, pin_dir, keep_days=90, today=TODAY)
    assert list(dry['candidate_runs']) == [OLD]

    next_day = TODAY + timedelta(days=1)
    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-11-01-r4nextday1',
        run_date=next_day.isoformat(),
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 90}',
        expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
        force_dry_run=False,
        today=next_day,
        now=NOW_UTC + timedelta(days=1),
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'execute'
    assert res['as_of_date'] == TODAY.isoformat()
    assert res['deleted_objects'] == 2
    assert not any(b.deleted_with for b in bucket.prep if edge_run in b.name)


def test_r4_f2_rejects_expired_keep_days_drift_sha_tamper_new_ref_and_bad_path(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir, keep_days=30, today=TODAY)
    cand_path = dry['dry_run_candidates_gcs_path']
    report_path = f"{gpr.GCS_RECEIPT_PREFIX}{dry['run_id']}/dry_run_report.json"

    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('must delete 0 on any F2 violation')

    # 1) Arbitrary non-dry-run path
    with pytest.raises(gpr.PrepRetentionError, match='expect_candidates_gcs_path_invalid'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-01-f2badpath',
            run_date='2026-11-01', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            expect_candidates_gcs_path='universal/some_random.json',
            force_dry_run=False, today=TODAY, now=NOW_UTC, pin_dir=pin_dir,
        )

    # 2) Expired (> 14 days old)
    with pytest.raises(gpr.PrepRetentionError, match='expect_candidates_expired'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-15-f2expired',
            run_date='2026-11-15', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            expect_candidates_gcs_path=cand_path,
            force_dry_run=False, today=TODAY + timedelta(days=15), now=NOW_UTC, pin_dir=pin_dir,
        )

    # 3) KV keep_days changed from 30 -> 60
    with pytest.raises(gpr.PrepRetentionError, match='expect_candidates_keep_days_mismatch'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-01-f2keepchg',
            run_date='2026-11-01', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 60}',
            expect_candidates_gcs_path=cand_path,
            force_dry_run=False, today=TODAY + timedelta(days=1), now=NOW_UTC, pin_dir=pin_dir,
        )

    # 4) Run newly referenced after dry-run -> execute_candidates_mismatch (never deletes intersection)
    bucket.texts['walk_forward/oof_cohorts/c_new/manifest.json'] = json.dumps({'src': P + OLD})
    with pytest.raises(gpr.PrepRetentionError, match='execute_candidates_mismatch'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-01-f2newref1',
            run_date='2026-11-01', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            expect_candidates_gcs_path=cand_path,
            force_dry_run=False, today=TODAY + timedelta(days=1), now=NOW_UTC, pin_dir=pin_dir,
        )
    del bucket.texts['walk_forward/oof_cohorts/c_new/manifest.json']

    # 5) Shard generation drifted -> execute_candidates_mismatch
    old_blob = next(b for b in bucket.prep if b.name.endswith(f'{OLD}/prep/batch_0.npz'))
    old_blob.generation = 99
    with pytest.raises(gpr.PrepRetentionError, match='execute_candidates_mismatch'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-01-f2gendrift',
            run_date='2026-11-01', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            expect_candidates_gcs_path=cand_path,
            force_dry_run=False, today=TODAY + timedelta(days=1), now=NOW_UTC, pin_dir=pin_dir,
        )
    old_blob.generation = 7

    # 6) Tampered candidates JSON (sha256 mismatch)
    orig_cand = bucket.texts[cand_path]
    bucket.texts[cand_path] = orig_cand + ' '
    with pytest.raises(gpr.PrepRetentionError, match='expect_candidates_sha256_mismatch'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-01-f2shabad1',
            run_date='2026-11-01', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            expect_candidates_gcs_path=cand_path,
            force_dry_run=False, today=TODAY + timedelta(days=1), now=NOW_UTC, pin_dir=pin_dir,
        )
    bucket.texts[cand_path] = orig_cand

    # 7) Sibling report mode != dry_run
    orig_report = bucket.texts[report_path]
    bad_rep = json.loads(orig_report)
    bad_rep['mode'] = 'execute'
    bucket.texts[report_path] = json.dumps(bad_rep)
    with pytest.raises(gpr.PrepRetentionError, match='expect_candidates_report_not_dry_run'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-11-01-f2notdry1',
            run_date='2026-11-01', bucket=bucket, learning_query=query,
            kv_get=lambda _k: '{"keep_days": 30}',
            expect_candidates_gcs_path=cand_path,
            force_dry_run=False, today=TODAY + timedelta(days=1), now=NOW_UTC, pin_dir=pin_dir,
        )
    bucket.texts[report_path] = orig_report


# ── r4 F3 + F5: Fail-Closed Empty Reference Sources (incl. 4 Non-Empty D1 Tables) ──


@pytest.mark.parametrize(
    'empty_table',
    ['dataset_snapshots', 'active8_oof_date_eligibility', 'active8_oof_fold_artifacts', 'model_artifact_registry'],
)
def test_r4_f3_each_of_four_non_empty_d1_tables_empty_aborts_with_zero_deleted(monkeypatch, tmp_path, empty_table):
    bucket, query = prod_like(monkeypatch, mock_pin_refs=False, empty_d1_table=empty_table)
    pin_dir = make_pin_dir(tmp_path)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite empty required D1 table')

    with pytest.raises(gpr.PrepRetentionError, match=f'reference_source_empty:d1:{empty_table}'):
        gprm.run_monthly_prep_retention(
            run_id=f'gcs-prep-retention-monthly-2026-10-31-f3{empty_table[:6]}',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 90}',
            force_dry_run=True,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


@pytest.mark.parametrize('empty_source', ['pin', 'd1', 'canonical_manifest', 'gcs_cohort_manifest'])
def test_collect_references_fails_closed_when_any_source_is_empty(monkeypatch, tmp_path, empty_source):
    bucket, query = prod_like(monkeypatch, mock_pin_refs=False)
    pin_dir = make_pin_dir(tmp_path, empty_refs=(empty_source == 'pin'))
    if empty_source == 'd1':
        def empty_cohorts_query(sql, params):
            if sql.startswith('SELECT 1 AS ok FROM '):
                return [{'ok': 1}]
            return []
        query = empty_cohorts_query
    elif empty_source == 'canonical_manifest':
        del bucket.texts['universal/canonical_adjusted_v6/c/prep/manifest.json']
    elif empty_source == 'gcs_cohort_manifest':
        del bucket.texts['walk_forward/oof_cohorts/c1/manifest.json']

    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite empty reference source')

    with pytest.raises(gpr.PrepRetentionError, match=f'reference_source_empty:{empty_source}'):
        gprm.run_monthly_prep_retention(
            run_id=f'gcs-prep-retention-monthly-2026-10-31-empty{empty_source[:6]}',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 90}',
            force_dry_run=True,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


# ── Existing r2/r3 Guard Tests (Updated for Two-Step Approved List) ─────────


def test_monthly_service_dry_run_when_kv_missing_invalid_or_non_false_dry_run(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('must not delete when KV keep_days/dry_run is unsafe')

    unsafe_kvs = [
        None,
        '{}',
        '{"keep_days": 7}',
        '{"keep_days": 60, "dry_run": true}',
        '{"keep_days": 60, "dry_run": "true"}',
        '{"keep_days": 60, "dry_run": 1}',
        '{"keep_days": 60, "dryRun": true}',
        'not-json',
    ]
    for idx, raw_kv in enumerate(unsafe_kvs):
        res = gprm.run_monthly_prep_retention(
            run_id=f'gcs-prep-retention-monthly-2026-10-31-deadbeef0{idx}',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k, val=raw_kv: val,
            out_dir=tmp_path / f'out_{idx}',
            expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
            force_dry_run=False,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )
        assert res['mode'] == 'dry_run'
        assert res['deleted_objects'] == 0


def test_f4_1_monthly_service_blocks_on_training_freeze_with_zero_deleted(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    bucket.texts['walk_forward/oof_cohorts/c_active/dispatch.json'] = json.dumps(
        {'status': 'external_requested', 'requested_at': NOW_UTC.isoformat()}
    )
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted during active Colab training freeze')

    with pytest.raises(gpr.PrepRetentionError, match='monthly_training_freeze_active'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-f4freeze01',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 90}',
            expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
            force_dry_run=False,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


def test_f4_2_monthly_service_blocks_on_soft_delete_under_7d_with_zero_deleted(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch, soft_delete_seconds=86400)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted with soft delete < 604800s')

    with pytest.raises(gpr.PrepRetentionError, match='soft_delete_retention_insufficient'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-f4softdel1',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 90}',
            expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
            force_dry_run=False,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


def test_soft_delete_403_is_wrapped_without_leaking_sa_email(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted when bucket.reload() returned 403')

    class Forbidden(Exception):
        code = 403

    def denied_reload():
        raise Forbidden(
            '403 GET https://storage.googleapis.com/storage/v1/b/stockvision-models: '
            'fake-pipeline-sa@example.invalid does not have storage.buckets.get'
        )

    bucket.reload = denied_reload
    with pytest.raises(gpr.PrepRetentionError) as exc_info:
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-f4soft403',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 90}',
            expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
            force_dry_run=False,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )
    assert str(exc_info.value) == 'soft_delete_policy_unreadable'
    assert 'fake-pipeline-sa' not in str(exc_info.value)
    assert 'stockvision-models' not in str(exc_info.value)


def test_f4_3_monthly_service_respects_force_dry_run_even_with_valid_kv_and_list(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite force_dry_run=True')

    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-10-31-f4dryrun01',
        run_date='2026-10-31',
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 90, "dry_run": false}',
        expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
        force_dry_run=True,
        today=TODAY,
        now=NOW_UTC,
        pin_dir=pin_dir,
    )
    assert res['mode'] == 'dry_run' and res['kv_status'] == 'forced_dry_run' and res['deleted_objects'] == 0


def test_f4_5_monthly_service_uses_strict_kv_read_and_fails_closed(monkeypatch, tmp_path):
    import services.kv_client as kv_client

    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite KV strict read failure')

    calls = []

    def fake_kv_get(key, *, strict=False):
        calls.append((key, strict))
        raise RuntimeError('kv_read_transport_failed')

    monkeypatch.setattr(kv_client, 'get', fake_kv_get)
    with pytest.raises(RuntimeError, match='kv_read_transport_failed'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-f4kvstr01',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=None,
            force_dry_run=True,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )
    assert calls == [(gpr.KV_CONFIG_KEY, True)]


def test_f4_6_gcs_only_cohort_manifest_protects_run_even_when_absent_from_d1(monkeypatch, tmp_path):
    gcs_only_run = '2026-05-06-gcs-cohort-only'
    bucket, query = prod_like(monkeypatch, prep_blobs=blobs() + run(gcs_only_run))
    pin_dir = make_pin_dir(tmp_path)
    bucket.texts['walk_forward/oof_cohorts/c_gcs_only/manifest.json'] = json.dumps(
        {'source': P + gcs_only_run}
    )
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    assert gcs_only_run not in dry['candidate_runs']

    res = gprm.run_monthly_prep_retention(
        run_id='gcs-prep-retention-monthly-2026-10-31-f4gcscoh1',
        run_date='2026-10-31',
        bucket=bucket,
        learning_query=query,
        kv_get=lambda _k: '{"keep_days": 90}',
        expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
        force_dry_run=False,
        today=TODAY,
        now=NOW_UTC,
        pin_dir=pin_dir,
    )
    assert gcs_only_run not in res['candidate_runs']
    assert list(res['candidate_runs']) == [OLD]
    assert not any(b.deleted_with for b in bucket.prep if gcs_only_run in b.name)


def test_f3_receipt_upload_retries_and_fallback_logs_full_receipt_with_actual_deleted(monkeypatch, tmp_path, caplog):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    dry = seed_approved_dry_run(bucket, query, pin_dir)
    run_id = 'gcs-prep-retention-monthly-2026-10-31-f3retry001'
    receipt_path = f'{gpr.GCS_RECEIPT_PREFIX}{run_id}/execute_receipt.json'
    bucket.fail_upload_attempts[receipt_path] = 3

    sleeps = []
    with caplog.at_level(logging.ERROR, logger='gcs_prep_retention_monthly'):
        with pytest.raises(gprm.PostDeleteRetentionError, match='prep_retention_receipt_upload_failed:deleted=2,failed=0') as exc_info:
            gprm.run_monthly_prep_retention(
                run_id=run_id,
                run_date='2026-10-31',
                bucket=bucket,
                learning_query=query,
                kv_get=lambda _k: '{"keep_days": 90}',
                out_dir=tmp_path / 'exec',
                expect_candidates_gcs_path=dry['dry_run_candidates_gcs_path'],
                force_dry_run=False,
                today=TODAY,
                now=NOW_UTC,
                pin_dir=pin_dir,
                sleep_fn=sleeps.append,
            )
    assert exc_info.value.deleted_objects == 2 and exc_info.value.failed_count == 0
    assert len(sleeps) == 2
    assert any('RECEIPT_UPLOAD_FAILED_FALLBACK_LOG' in rec.message and '"deleted_objects": 2' in rec.message for rec in caplog.records)
    assert not any('stockvision-models' in rec.message for rec in caplog.records)


def test_monthly_service_aborts_on_cap_exceeded_runs_or_gb_with_zero_deleted(monkeypatch, tmp_path):
    pin_dir = make_pin_dir(tmp_path)

    many_runs = []
    for i in range(61):
        many_runs += run(f'2026-01-{(i % 28) + 1:02d}-r{i:03d}', batch_size=100)
    bucket_runs, query_runs = prod_like(monkeypatch, prep_blobs=many_runs)
    dry_runs = seed_approved_dry_run(bucket_runs, query_runs, pin_dir, run_id='gcs-prep-retention-monthly-2026-10-31-capruns00')
    for b in bucket_runs.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite exceeding 60 runs cap')
    with pytest.raises(gpr.DeletionCapExceededError, match='runs=61/60'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-aaaa1111bbbb2222',
            run_date='2026-10-31',
            bucket=bucket_runs,
            learning_query=query_runs,
            kv_get=lambda _k: '{"keep_days": 90}',
            expect_candidates_gcs_path=dry_runs['dry_run_candidates_gcs_path'],
            force_dry_run=False,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )

    huge_run = run('2026-01-01-huge', batch_size=31_000_000_000)
    bucket_gb, query_gb = prod_like(monkeypatch, prep_blobs=huge_run)
    dry_gb = seed_approved_dry_run(bucket_gb, query_gb, pin_dir, run_id='gcs-prep-retention-monthly-2026-10-31-capgb0000')
    for b in bucket_gb.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite exceeding 60 GB cap')
    with pytest.raises(gpr.DeletionCapExceededError, match='gb=62.0/60.0'):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-cccc3333dddd4444',
            run_date='2026-10-31',
            bucket=bucket_gb,
            learning_query=query_gb,
            kv_get=lambda _k: '{"keep_days": 90}',
            expect_candidates_gcs_path=dry_gb['dry_run_candidates_gcs_path'],
            force_dry_run=False,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


def test_monthly_service_aborts_when_reference_source_unreadable(monkeypatch, tmp_path):
    bucket, query = prod_like(monkeypatch)
    pin_dir = make_pin_dir(tmp_path)
    for b in bucket.prep:
        b.delete = lambda **_k: pytest.fail('deleted despite unreadable reference source')

    bucket.texts['walk_forward/oof_cohorts/c2/manifest.json'] = json.dumps({'x': 'ok'})
    del bucket.texts['walk_forward/oof_cohorts/c1/manifest.json']
    with pytest.raises(FileNotFoundError):
        gprm.run_monthly_prep_retention(
            run_id='gcs-prep-retention-monthly-2026-10-31-1111222233334444',
            run_date='2026-10-31',
            bucket=bucket,
            learning_query=query,
            kv_get=lambda _k: '{"keep_days": 90}',
            force_dry_run=True,
            today=TODAY,
            now=NOW_UTC,
            pin_dir=pin_dir,
        )


def test_job_mode_closes_callback_with_cap_alert_and_post_delete_counts(monkeypatch):
    import dataset_snapshot_job_main as job_main

    callbacks = []

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(job_main, '_callback_worker', fake_callback)
    monkeypatch.setenv('DATASET_SNAPSHOT_MODE', job_main.GCS_PREP_RETENTION_MONTHLY_MODE)
    monkeypatch.setenv('DATASET_SNAPSHOT_RUN_DATE', '2026-10-31')
    monkeypatch.setenv('DATASET_SNAPSHOT_PRODUCER_RUN_ID', 'gcs-prep-retention-monthly-2026-10-31-abcdef0123456789')

    monkeypatch.setattr(
        gprm,
        'run_monthly_prep_retention',
        lambda **_kw: (_ for _ in ()).throw(
            gpr.DeletionCapExceededError(candidate_runs=65, max_runs=60, candidate_bytes=10_000, max_bytes=60_000_000_000)
        ),
    )
    assert asyncio.run(job_main._run()) == 0
    assert callbacks[-1]['status'] == 'error' and 'ALERT' in callbacks[-1]['summary']

    monkeypatch.setattr(
        gprm,
        'run_monthly_prep_retention',
        lambda **_kw: (_ for _ in ()).throw(
            gprm.PostDeleteRetentionError('prep_retention_partial_delete_failure', deleted_objects=1200, failed_count=3)
        ),
    )
    assert asyncio.run(job_main._run()) == 0
    assert callbacks[-1]['status'] == 'error'
    assert 'deleted=1200 failed=3' in callbacks[-1]['summary']


def test_job_mode_defaults_to_dry_run_and_forwards_env_vars(monkeypatch):
    import dataset_snapshot_job_main as job_main

    captured = []
    callbacks = []

    async def fake_callback(payload):
        callbacks.append(payload)

    def fake_run(**kwargs):
        captured.append(kwargs)
        return {
            'run_id': kwargs['run_id'],
            'mode': 'dry_run' if kwargs['force_dry_run'] else 'execute',
            'kv_status': 'forced_dry_run' if kwargs['force_dry_run'] else 'configured',
            'keep_days': 90,
            'candidate_runs': {},
            'candidate_objects': 0,
            'candidate_gb': 0.0,
            'executed': {'deleted_objects': 0, 'failed': []},
        }

    monkeypatch.setattr(job_main, '_callback_worker', fake_callback)
    monkeypatch.setattr(gprm, 'run_monthly_prep_retention', fake_run)
    monkeypatch.setenv('DATASET_SNAPSHOT_MODE', job_main.GCS_PREP_RETENTION_MONTHLY_MODE)
    monkeypatch.setenv('DATASET_SNAPSHOT_RUN_DATE', '2026-10-31')
    monkeypatch.setenv('DATASET_SNAPSHOT_PRODUCER_RUN_ID', 'gcs-prep-retention-monthly-2026-10-31-0123456789abcdef')

    # Omitting GCS_PREP_RETENTION_FORCE_DRY_RUN MUST default to dry-run (True)!
    monkeypatch.delenv('GCS_PREP_RETENTION_FORCE_DRY_RUN', raising=False)
    monkeypatch.delenv('GCS_PREP_RETENTION_EXPECT_CANDIDATES_GCS_PATH', raising=False)
    assert asyncio.run(job_main._run()) == 0
    assert captured[-1]['force_dry_run'] is True
    assert captured[-1]['expect_candidates_gcs_path'] is None

    # Explicit execute env vars forwarded cleanly
    monkeypatch.setenv('GCS_PREP_RETENTION_FORCE_DRY_RUN', '0')
    monkeypatch.setenv('GCS_PREP_RETENTION_EXPECT_CANDIDATES_GCS_PATH', 'ops/gcs_prep_retention/runs/r1/dry_run_candidates.json')
    assert asyncio.run(job_main._run()) == 0
    assert captured[-1]['force_dry_run'] is False
    assert captured[-1]['expect_candidates_gcs_path'] == 'ops/gcs_prep_retention/runs/r1/dry_run_candidates.json'
    assert callbacks[-1]['status'] == 'success'


def test_router_enforces_dry_run_default_requires_approved_list_and_forwards_params(monkeypatch):
    from fastapi import HTTPException
    from routers import dataset_snapshots as ds_router
    import services.cloud_run_jobs_client as crj

    dispatched = []

    class FakeClient:
        def __init__(self, job_name, require_source_alignment=False):
            self.job_name = job_name
            self.require_source_alignment = require_source_alignment

        def run_job(self, env_overrides=None, reject_if_running=False):
            dispatched.append({
                'job_name': self.job_name,
                'require_source_alignment': self.require_source_alignment,
                'env_overrides': env_overrides,
                'reject_if_running': reject_if_running,
            })
            return types.SimpleNamespace(execution_id='dataset-snapshot-export-xyz')

    monkeypatch.setenv('DATASET_SNAPSHOT_JOB_NAME', 'dataset-snapshot-export')
    monkeypatch.setattr(crj, 'CloudRunJobsClient', FakeClient)

    # 1) Default (dry_run omitted) -> dry_run=True -> FORCE_DRY_RUN='1', no expect path
    req_default = ds_router.GcsPrepRetentionMonthlyRequest(
        run_date='2026-10-31',
        run_id='gcs-prep-retention-monthly-2026-10-31-abcdef0123456789',
    )
    assert req_default.dry_run is True
    res = asyncio.run(ds_router.trigger_gcs_prep_retention_monthly(req_default))
    assert res['status'] == 'dispatched' and res['execution_id'] == 'dataset-snapshot-export-xyz'
    assert dispatched[-1]['env_overrides']['DATASET_SNAPSHOT_MODE'] == 'gcs_prep_retention_monthly'
    assert dispatched[-1]['env_overrides']['GCS_PREP_RETENTION_FORCE_DRY_RUN'] == '1'
    assert 'GCS_PREP_RETENTION_EXPECT_CANDIDATES_GCS_PATH' not in dispatched[-1]['env_overrides']

    # 2) Explicit dry_run=False WITHOUT approved list -> HTTP 422 execute_requires_approved_candidates
    req_no_list = ds_router.GcsPrepRetentionMonthlyRequest(
        run_date='2026-10-31',
        run_id='gcs-prep-retention-monthly-2026-10-31-abcdef0123456789',
        dry_run=False,
    )
    with pytest.raises(HTTPException) as exc:
        asyncio.run(ds_router.trigger_gcs_prep_retention_monthly(req_no_list))
    assert exc.value.status_code == 422
    assert exc.value.detail['error'] == 'execute_requires_approved_candidates'

    # 3) Arbitrary / non-dry-run path -> HTTP 422 gcs_prep_retention_monthly_expect_path_invalid
    for bad_path in [
        'universal/foo.json',
        'ops/gcs_prep_retention/runs/r1/other.json',
        'ops/gcs_prep_retention/runs/../x/dry_run_candidates.json',
        '   ',
    ]:
        req_bad_path = ds_router.GcsPrepRetentionMonthlyRequest(
            run_date='2026-10-31',
            run_id='gcs-prep-retention-monthly-2026-10-31-abcdef0123456789',
            dry_run=False,
            expect_candidates_gcs_path=bad_path,
        )
        with pytest.raises(HTTPException) as exc_bad:
            asyncio.run(ds_router.trigger_gcs_prep_retention_monthly(req_bad_path))
        assert exc_bad.value.status_code == 422
        assert exc_bad.value.detail['error'] == 'gcs_prep_retention_monthly_expect_path_invalid'

    # 4) Explicit dry_run=False WITH valid approved list -> forwards BOTH FORCE_DRY_RUN='0' and path!
    approved_path = 'ops/gcs_prep_retention/runs/gcs-prep-retention-monthly-2026-10-31-dryrun0001/dry_run_candidates.json'
    req_exec = ds_router.GcsPrepRetentionMonthlyRequest(
        run_date='2026-10-31',
        run_id='gcs-prep-retention-monthly-2026-10-31-abcdef0123456789',
        dry_run=False,
        expect_candidates_gcs_path=approved_path,
    )
    res_exec = asyncio.run(ds_router.trigger_gcs_prep_retention_monthly(req_exec))
    assert res_exec['status'] == 'dispatched'
    assert dispatched[-1]['env_overrides']['GCS_PREP_RETENTION_FORCE_DRY_RUN'] == '0'
    assert dispatched[-1]['env_overrides']['GCS_PREP_RETENTION_EXPECT_CANDIDATES_GCS_PATH'] == approved_path

    # 5) Date mismatch -> HTTP 422
    bad_req = ds_router.GcsPrepRetentionMonthlyRequest(
        run_date='2026-10-30',
        run_id='gcs-prep-retention-monthly-2026-10-31-abcdef0123456789',
    )
    with pytest.raises(HTTPException) as exc_date:
        asyncio.run(ds_router.trigger_gcs_prep_retention_monthly(bad_req))
    assert exc_date.value.status_code == 422
