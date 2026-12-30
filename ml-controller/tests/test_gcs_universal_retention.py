"""Reference-aware universal/ retention tests (canonical_adjusted_v4..6 & sequence_long/runs)."""
from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import types

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'ml-controller'))

from scripts import gcs_prep_retention as gpr  # noqa: E402
from scripts import gcs_universal_retention as gur  # noqa: E402

TODAY = date(2026, 12, 11)
FAKE_BUCKET = 'example-models-bucket'


class Blob:
    def __init__(
        self,
        name: str,
        size: int = 100,
        *,
        hold: bool = False,
        event_hold: bool = False,
        text: str = '',
        created: datetime | None = None,
        generation: int = 7,
        md5_hash: str = 'abc123==',
    ):
        self.name = name
        self.size = size
        self.generation = generation
        self.time_created = created
        self.temporary_hold = hold
        self.event_based_hold = event_hold
        self.text = text
        self.md5_hash = md5_hash
        self.deleted_with = None

    def download_as_text(self) -> str:
        return self.text

    def delete(self, if_generation_match=None):
        if if_generation_match != self.generation:
            raise RuntimeError('precondition')
        self.deleted_with = if_generation_match


def canonical_run(
    version: str,
    run_name: str,
    *,
    signal_date_max: str | None = '2026-07-01',
    created_at: str = '2026-07-02T00:00:00+00:00',
    status: str = 'ready',
    sequence_prefix: str = 'universal/sequence_long/latest',
    hold: bool = False,
    event_hold: bool = False,
    created: datetime | None = None,
    with_extras: bool = True,
) -> list[Blob]:
    base = f'universal/{version}/{run_name}'
    manifest: dict = {
        'status': status,
        'created_at': created_at,
        'output_gcs_prefix': base,
        'sequence_gcs_prefix': sequence_prefix,
    }
    if signal_date_max is not None:
        manifest['signal_date_max'] = signal_date_max
    out = [
        Blob(f'{base}/prep/batch_0.npz', 900, hold=hold, event_hold=event_hold, created=created),
        Blob(f'{base}/prep/batch_1.npz', 900, created=created),
        Blob(f'{base}/prep/feature_names.json', 5),
        Blob(f'{base}/prep/manifest.json', 10, text=json.dumps(manifest)),
    ]
    if with_extras:
        out += [
            Blob(f'{base}/frozen_models/lightgbm/a.joblib', 50),
            Blob(f'{base}/oof/c1/w0/lightgbm.npz', 50),
            Blob(f'{base}/oos/v1/tree.npz', 50),
        ]
    return out


def sequence_run(
    run_name: str,
    *,
    date_max: str = '2026-07-01',
    created_at: str = '2026-07-02T00:00:00+00:00',
    status: str = 'ready',
    hold: bool = False,
    created: datetime | None = None,
    bom: bool = False,
) -> list[Blob]:
    base = f'universal/sequence_long/runs/{run_name}'
    manifest = {
        'status': status,
        'created_at': created_at,
        'output_gcs_prefix': base,
        'summary': {'date_max': date_max},
    }
    raw = ('\ufeff' if bom else '') + json.dumps(manifest)
    return [
        Blob(f'{base}/prep/batch_0.npz', 600, hold=hold, created=created),
        Blob(f'{base}/prep/batch_1.npz', 600, created=created),
        Blob(f'{base}/prep/feature_names.json', 5),
        Blob(f'{base}/prep/sequence_manifest.json', 10, text=raw),
    ]


def test_allow_list_never_selects_models_latest_or_non_batch_artifacts():
    protected_only = [
        Blob('universal/timexer/v1/x/model.pt', 500),
        Blob('universal/sequence_long/latest/prep/batch_0.npz', 500),
        Blob('universal/oof_forward_prep_v2/2026-06-01-x/prep/batch_0.npz', 500),
        Blob('universal/feature_pool.json', 5),
        Blob('universal/sequence_long/finlab_5y20260518_plus_3y20260611/prep/batch_0.npz', 500),
    ]
    old_c = canonical_run('canonical_adjusted_v6', '2026-06-01-old', signal_date_max='2026-06-01')
    newer_c = canonical_run('canonical_adjusted_v6', '2026-12-01-new', signal_date_max='2026-12-01')
    report = gur.plan(protected_only + old_c + newer_c, {}, TODAY, 90)
    cand_names = [b.name for b in report['_blobs']]
    assert cand_names == [
        'universal/canonical_adjusted_v6/2026-06-01-old/prep/batch_0.npz',
        'universal/canonical_adjusted_v6/2026-06-01-old/prep/batch_1.npz',
    ]
    assert all(gur.CANDIDATE_RE.match(name) for name in cand_names)
    for forbidden in (
        'universal/timexer/v1/x/model.pt',
        'universal/sequence_long/latest/prep/batch_0.npz',
        'universal/canonical_adjusted_v6/2026-06-01-old/frozen_models/lightgbm/a.joblib',
        'universal/canonical_adjusted_v6/2026-06-01-old/oof/c1/w0/lightgbm.npz',
        'universal/canonical_adjusted_v6/2026-06-01-old/oos/v1/tree.npz',
        'universal/canonical_adjusted_v6/2026-06-01-old/prep/manifest.json',
        'universal/oof_forward_prep_v2/2026-06-01-x/prep/batch_0.npz',
        'universal/feature_pool.json',
    ):
        assert forbidden not in cand_names
        assert forbidden in {b.name for b in report['_protected_blobs']}


def test_oldest_but_only_ready_canonical_run_per_suffix_group_is_kept_as_latest():
    blobs = (
        canonical_run('canonical_adjusted_v6', '2026-06-01-nosuf', signal_date_max='2026-06-01')
        + canonical_run('canonical_adjusted_v6', '2026-06-02-a-expanded1280', signal_date_max='2026-06-02')
        + canonical_run('canonical_adjusted_v6', '2026-06-03-b-expanded1280', signal_date_max='2026-06-03')
        + canonical_run(
            'canonical_adjusted_v6',
            '2026-06-01-r33-formal131-expanded1280-r33w252',
            signal_date_max='2026-06-01',
        )
        # S2: a newer formal137-expanded1280-r33w252 must get its own 3-flag group,
        # never evicting legacy '' or formal131 from 'latest'.
        + canonical_run(
            'canonical_adjusted_v6',
            '2026-06-05-r33-formal137-expanded1280-r33w252',
            signal_date_max='2026-06-05',
        )
        # v4 without signal_date_max falls back to created_at tie-break
        + canonical_run('canonical_adjusted_v4', '20260601-v4a', signal_date_max=None, created_at='2026-06-01T00:00:00Z')
        + canonical_run('canonical_adjusted_v4', '20260602-v4b', signal_date_max=None, created_at='2026-06-02T00:00:00Z')
    )
    assert gur.canonical_suffix_group('2026-06-01-nosuf') == ('', False, False)
    assert gur.canonical_suffix_group('2026-06-02-a-expanded1280') == ('', True, False)
    assert gur.canonical_suffix_group('2026-06-01-r33-formal131-expanded1280-r33w252') == ('formal131', True, True)
    assert gur.canonical_suffix_group('2026-06-05-r33-formal137-expanded1280-r33w252') == ('formal137', True, True)
    assert gur.canonical_suffix_group('2026-06-05-x-formal131') == ('formal131', False, False)

    report = gur.plan(blobs, {}, TODAY, 90)
    assert report['kept_by_reason'] == {'latest': 5}
    assert sorted(report['candidate_runs']) == [
        'canonical_adjusted_v4/20260601-v4a',
        'canonical_adjusted_v6/2026-06-02-a-expanded1280',
    ]


def test_corrupt_canonical_or_sequence_manifest_json_fails_closed():
    bad_canonical = canonical_run('canonical_adjusted_v6', '2026-06-01-corrupt')
    for b in bad_canonical:
        if b.name.endswith('/prep/manifest.json'):
            b.text = '{not valid json'
    with pytest.raises(json.JSONDecodeError):
        gur.plan(bad_canonical, {}, TODAY, 90)

    bad_seq = sequence_run('finlab-v4-daily-20260601-111')
    for b in bad_seq:
        if b.name.endswith('/prep/sequence_manifest.json'):
            b.text = '{not valid json'
    with pytest.raises(json.JSONDecodeError):
        gur.plan(bad_seq, {}, TODAY, 90)


def test_sequence_daily_keeps_latest_5_and_training_3y_5y_always_kept():
    blobs = []
    # 7 old daily runs: 5 newest must stay via 'latest', 2 oldest become candidates
    for day in range(1, 8):
        blobs += sequence_run(
            f'finlab-v4-daily-2026060{day}-178000000000{day}',
            date_max=f'2026-06-0{day}',
            created_at=f'2026-06-0{day}T14:00:00+00:00',
            bom=(day == 7),
        )
    # Old 3y and 5y training runs must stay via 'training' (not counting against daily 5)
    blobs += sequence_run('finlab-v4-3y-r33full-20260501', date_max='2026-05-01')
    blobs += sequence_run('finlab-v4-5y-r33full-20260502', date_max='2026-05-02')
    report = gur.plan(blobs, {}, TODAY, 90)
    assert report['kept_by_reason'] == {'latest': 5, 'training': 2}
    assert sorted(report['candidate_runs']) == [
        'sequence_long/runs/finlab-v4-daily-20260601-1780000000001',
        'sequence_long/runs/finlab-v4-daily-20260602-1780000000002',
    ]


REF_SOURCES = [
    'repo',
    'd1',
    'canonical_manifest',
    'prep_receipt',
    'forward_extension_manifest',
    'cohort_manifest',
    'r33_monthly_candidates',
    'research_ab',
    'model_metadata',
]


@pytest.mark.parametrize('source_key', REF_SOURCES)
def test_each_reference_source_keeps_its_run(source_key):
    target_key = 'canonical_adjusted_v6/2026-06-01-ref'
    newer_key = 'canonical_adjusted_v6/2026-12-01-latest'
    blobs = (
        canonical_run('canonical_adjusted_v6', '2026-06-01-ref', signal_date_max='2026-06-01')
        + canonical_run('canonical_adjusted_v6', '2026-12-01-latest', signal_date_max='2026-12-01')
    )
    kept_report = gur.plan(blobs, {source_key: {target_key}}, TODAY, 90)
    assert target_key not in kept_report['candidate_runs']
    assert kept_report['kept_by_reason'][source_key] == 1
    assert newer_key not in kept_report['candidate_runs']

    unkept_report = gur.plan(blobs, {source_key: set()}, TODAY, 90)
    assert list(unkept_report['candidate_runs']) == [target_key]


def test_recent_hold_undated_and_keep_days_bounds():
    recent_created = datetime(2026, 12, 10, 1, tzinfo=timezone.utc)
    blobs = (
        canonical_run('canonical_adjusted_v6', '2026-12-01-latest', signal_date_max='2026-12-01')
        + canonical_run('canonical_adjusted_v6', '2026-06-01-backfill', signal_date_max='2026-06-01', created=recent_created)
        + canonical_run('canonical_adjusted_v6', '2026-06-02-held', signal_date_max='2026-06-02', hold=True)
        + canonical_run('canonical_adjusted_v6', '2026-06-03-evheld', signal_date_max='2026-06-03', event_hold=True)
        + canonical_run('canonical_adjusted_v6', 'manual-undated-run', signal_date_max='2026-06-04')
        + canonical_run('canonical_adjusted_v6', '2026-06-05-drop', signal_date_max='2026-06-05')
    )
    report = gur.plan(blobs, {}, TODAY, 90)
    assert list(report['candidate_runs']) == ['canonical_adjusted_v6/2026-06-05-drop']
    assert report['kept_by_reason'] == {'hold': 2, 'latest': 1, 'recent': 2, 'undated': 1}
    with pytest.raises(ValueError, match='universal_keep_days_too_small'):
        gur.plan(blobs, {}, TODAY, 29)


@pytest.mark.parametrize(
    ('family', 'run_name', 'expected'),
    [
        ('sequence_long/runs', 'finlab-v4-daily-20260825-1787662855421', date(2026, 8, 25)),
        ('sequence_long/runs', 'finlab-v4-3y-r33full-20261105', date(2026, 11, 5)),
        ('sequence_long/runs', 'finlab-v4-3y-r33trial-20261022d', date(2026, 10, 22)),
        ('sequence_long/runs', 'finlab-v4-5y-r33full-20261204', date(2026, 12, 4)),
        ('sequence_long/runs', 'point-in-time-20260723-e2fa65fa29b0', date(2026, 7, 23)),
        ('sequence_long/runs', 'finlab-v4-daily-20261399-123', None),
        ('sequence_long/runs', 'unrecognized-seq-name', None),
        ('canonical_adjusted_v4', '20260716-e6fa89af', date(2026, 7, 16)),
        ('canonical_adjusted_v4', 'oof_forward_20260725_tail_20260723_v2', None),
        ('canonical_adjusted_v6', '2026-12-04-da6a0f010417-formal131-expanded1280-r33w252', date(2026, 12, 4)),
        ('canonical_adjusted_v6', '2026-02-30-invalid', None),
    ],
)
def test_run_date_parsing_q6(family, run_name, expected):
    assert gur.run_date(family, run_name) == expected


def test_repo_refs_finds_real_research_pins():
    refs = gur.repo_refs()
    assert 'canonical_adjusted_v6/2026-08-25-e504e378f68c-a4b8161d065e-95e848048748' in refs
    assert 'sequence_long/runs/finlab-v4-daily-20260825-1787662855421' in refs


def test_repo_refs_fails_closed_on_missing_dirs_empty_scan_or_missing_sentinels(tmp_path):
    # Empty directory (e.g. Docker container /app where parents[2] is '/') must fail closed.
    with pytest.raises(RuntimeError, match='repo_refs_missing_required_dir'):
        gur.repo_refs(tmp_path)

    (tmp_path / 'ml-controller').mkdir()
    with pytest.raises(RuntimeError, match='repo_refs_missing_required_dir:ml-service'):
        gur.repo_refs(tmp_path)

    (tmp_path / 'ml-service').mkdir()
    with pytest.raises(RuntimeError, match='repo_refs_zero_files_scanned'):
        gur.repo_refs(tmp_path)

    (tmp_path / 'ml-service' / 'dummy.py').write_text('x = 1\n', encoding='utf-8')
    with pytest.raises(RuntimeError, match='repo_refs_missing_sentinel_pins'):
        gur.repo_refs(tmp_path)


def test_repo_refs_ignores_untracked_audit_files_in_git_repo(tmp_path):
    subprocess.run(['git', 'init', '-q', str(tmp_path)], check=True)
    tracked_audit = tmp_path / 'audits' / 'tracked.json'
    untracked_audit = tmp_path / 'audits' / 'untracked_dump.json'
    tracked_audit.parent.mkdir(parents=True)
    tracked_audit.write_text(
        '{"p": "universal/canonical_adjusted_v6/2026-08-01-tracked"}', encoding='utf-8'
    )
    untracked_audit.write_text(
        '{"p": "universal/canonical_adjusted_v6/2026-08-02-untracked"}', encoding='utf-8'
    )
    subprocess.run(['git', '-C', str(tmp_path), 'add', 'audits/tracked.json'], check=True)

    refs = gur.repo_refs(repo_root=tmp_path, scan_dirs=('audits',), required_dirs=(), sentinel_pins=())
    assert refs == {'canonical_adjusted_v6/2026-08-01-tracked'}

    # Non-git fallback still scans files directly
    non_git = tmp_path / 'plain'
    (non_git / 'audits').mkdir(parents=True)
    (non_git / 'audits' / 'a.json').write_text(
        '{"p": "universal/sequence_long/runs/finlab-v4-daily-20260803-1"}', encoding='utf-8'
    )
    assert gur.repo_refs(repo_root=non_git, scan_dirs=('audits',), required_dirs=(), sentinel_pins=()) == {
        'sequence_long/runs/finlab-v4-daily-20260803-1'
    }


def test_model_metadata_paths_includes_timexer_nested_and_excludes_prep_families():
    blobs = [
        Blob('universal/extratrees/metadata_v20261206.json'),
        Blob('universal/timexer/r32-plan-a/020c8250/metadata.json'),
        Blob('universal/tabm/sub/metadata_v1.json'),
        # Excluded: target prep/canonical/sequence families & non-metadata blobs
        Blob('universal/canonical_adjusted_v6/2026-06-01-x/frozen_models/et/metadata_a.json'),
        Blob('universal/canonical_adjusted_v4/20260716-a/metadata_extratrees.json'),
        Blob('universal/oof_forward_prep_v2/2026-12-10-a/prep/immutable_receipt.json'),
        Blob('universal/timexer/r32-plan-a/020c8250/model.pt'),
    ]
    assert gur.model_metadata_paths(blobs) == [
        'universal/extratrees/metadata_v20261206.json',
        'universal/tabm/sub/metadata_v1.json',
        'universal/timexer/r32-plan-a/020c8250/metadata.json',
    ]


def test_d1_refs_scans_every_path_column_for_canonical_and_sequence():
    con = sqlite3.connect(':memory:')
    con.row_factory = sqlite3.Row
    expected = set()
    for t_idx, (table, columns) in enumerate(gpr.D1_PATH_COLUMNS.items()):
        con.execute(f"CREATE TABLE {table} ({', '.join(c + ' TEXT' for c in columns)})")
        for c_idx, column in enumerate(columns):
            if (t_idx + c_idx) % 2 == 0:
                run_id = f'canonical_adjusted_v6/2026-06-01-{table}-{c_idx}'
            else:
                run_id = f'sequence_long/runs/finlab-v4-daily-20260601-{t_idx}{c_idx}'
            expected.add(run_id)
            con.execute(f'INSERT INTO {table} ({column}) VALUES (?)', [f'universal/{run_id}/prep/batch_0.npz'])
    con.execute('INSERT INTO active8_oof_cohorts (artifact_manifest_path) VALUES (?)', ['walk_forward/oof_cohorts/c1/manifest.json'])

    def query(sql, params):
        return [dict(r) for r in con.execute(sql, params)]

    runs, manifests = gur.d1_refs(query)
    assert runs == expected
    assert 'walk_forward/oof_cohorts/c1/manifest.json' in manifests


def test_active_prep_receipt_paths_uses_runs_named_and_requires_existing_shards():
    blobs = [
        Blob('universal/oof_forward_prep_v2/2026-12-01-active/prep/batch_0.npz'),
        Blob('universal/oof_forward_prep_v2/2026-12-01-active/prep/immutable_receipt.json'),
        # Pruned prep run: receipt remains as lineage, no batch shards left
        Blob('universal/oof_forward_prep_v2/2026-06-01-pruned/prep/immutable_receipt.json'),
    ]
    assert gur.active_prep_receipt_paths(blobs) == [
        'universal/oof_forward_prep_v2/2026-12-01-active/prep/immutable_receipt.json'
    ]


class FakeBucket:
    name = FAKE_BUCKET

    def __init__(
        self,
        universal_blobs: list[Blob],
        extra_texts: dict[str, str],
        *,
        soft_delete_seconds: int | None = 604800,
    ):
        self.universal_blobs = universal_blobs
        self.texts: dict[str, str] = {b.name: b.text for b in universal_blobs if b.text}
        self.texts.update(extra_texts)
        self.fail_downloads: set[str] = set()
        self.fail_list_prefixes: set[str] = set()
        self.reloaded = 0
        self.soft_delete_policy = (
            types.SimpleNamespace(retention_duration_seconds=soft_delete_seconds)
            if soft_delete_seconds is not None
            else None
        )

    def reload(self):
        self.reloaded += 1

    def list_blobs(self, prefix: str = ''):
        if prefix in self.fail_list_prefixes:
            raise RuntimeError(f'list_blobs failed for {prefix}')
        if prefix == gur.UNIVERSAL_PREFIX:
            return list(self.universal_blobs)
        return [Blob(name, text=txt) for name, txt in sorted(self.texts.items()) if name.startswith(prefix)]

    def blob(self, path: str):
        if path in self.fail_downloads:
            b = Blob(path)
            b.download_as_text = lambda: (_ for _ in ()).throw(RuntimeError(f'download failed: {path}'))
            return b
        if path not in self.texts:
            raise FileNotFoundError(path)
        return Blob(path, text=self.texts[path])


def fake_services(monkeypatch, bucket, query, repo_pins: set[str] | None = None):
    class Client:
        def __init__(self, domain, require_specific=False):
            assert domain == 'learning' and require_specific is True

        def query(self, sql, params=None):
            return query(sql, params or [])

    monkeypatch.setitem(sys.modules, 'services.d1_domain_client', types.SimpleNamespace(
        D1DataDomain=types.SimpleNamespace(LEARNING='learning'), DomainD1Client=Client))
    monkeypatch.setitem(sys.modules, 'services.walk_forward_retrain', types.SimpleNamespace(_get_bucket=lambda: bucket))
    monkeypatch.setattr(gur, 'repo_refs', lambda: set(repo_pins or set()))
    monkeypatch.setattr(gur, 'datetime', types.SimpleNamespace(now=lambda tz: datetime(2026, 12, 11, tzinfo=tz)))


def prod_like_bucket(monkeypatch, *, soft_delete_seconds: int | None = 604800):
    # Canonical runs covering every reference source (with newer latest runs per family so
    # latest never masks reference protection, killing mutations MB and MF):
    c_old = canonical_run(
        'canonical_adjusted_v6', '2026-06-01-drop', signal_date_max='2026-06-01',
        sequence_prefix='universal/sequence_long/runs/finlab-v4-daily-20260602-111',
    )
    c_r33 = canonical_run('canonical_adjusted_v6', '2026-06-04-r33ref', signal_date_max='2026-06-04')
    c_new = canonical_run('canonical_adjusted_v6', '2026-12-04-keep', signal_date_max='2026-12-04')
    c_v5_gcs_cohort = canonical_run('canonical_adjusted_v5', '2026-06-03-gcscohort', signal_date_max='2026-06-03')
    c_v5_ext = canonical_run('canonical_adjusted_v5', '2026-06-05-extref', signal_date_max='2026-06-05')
    c_v5_latest = canonical_run('canonical_adjusted_v5', '2026-06-10-v5latest', signal_date_max='2026-06-10')
    c_v4_d1_cohort = canonical_run(
        'canonical_adjusted_v4', '20260602-d1cohort', signal_date_max=None, created_at='2026-06-02T00:00:00Z'
    )
    c_v4_latest = canonical_run(
        'canonical_adjusted_v4', '20260610-v4latest', signal_date_max=None, created_at='2026-06-10T00:00:00Z'
    )
    # Sequence runs: 5 recent daily + canonical_manifest ref + model_metadata ref + research_ab ref
    # + 1 old droppable + 1 3y training
    seq_blobs = []
    for d in range(1, 6):
        seq_blobs += sequence_run(f'finlab-v4-daily-2026120{d}-999{d}', date_max=f'2026-12-0{d}')
    seq_blobs += sequence_run('finlab-v4-daily-20260602-111', date_max='2026-06-02')
    seq_blobs += sequence_run('finlab-v4-daily-20260603-222', date_max='2026-06-03')
    seq_blobs += sequence_run('finlab-v4-daily-20260604-333', date_max='2026-06-04')
    seq_blobs += sequence_run('finlab-v4-daily-20260601-000', date_max='2026-06-01')
    seq_blobs += sequence_run('finlab-v4-3y-r33full-20260501', date_max='2026-05-01')

    extras_in_universal = [
        Blob('universal/timexer/v1/x/model.pt', 500),
        Blob(
            'universal/timexer/v1/x/metadata.json',
            20,
            text=json.dumps({'sequence_gcs_prefix': 'universal/sequence_long/runs/finlab-v4-daily-20260603-222'}),
        ),
        Blob('universal/sequence_long/latest/prep/batch_0.npz', 500),
        Blob('universal/extratrees/metadata_v1.json', 20, text=json.dumps({'source': 'none'})),
        Blob('universal/oof_forward_prep_v2/2026-12-10-a/prep/batch_0.npz', 500),
        Blob(
            'universal/oof_forward_prep_v2/2026-12-10-a/prep/immutable_receipt.json',
            20,
            text=json.dumps({'sequence_gcs_prefix': 'universal/sequence_long/runs/finlab-v4-daily-20261205-9995'}),
        ),
    ]
    all_u = (
        c_old + c_r33 + c_new
        + c_v5_gcs_cohort + c_v5_ext + c_v5_latest
        + c_v4_d1_cohort + c_v4_latest
        + seq_blobs + extras_in_universal
    )
    extra_gcs = {
        'walk_forward/oof_forward_extensions/ext1/manifest.json': json.dumps(
            {'prep_prefix': 'universal/canonical_adjusted_v5/2026-06-05-extref'}
        ),
        'walk_forward/oof_cohorts/coh1/manifest.json': json.dumps(
            {'prep_gcs_prefix': 'universal/canonical_adjusted_v4/20260602-d1cohort'}
        ),
        'walk_forward/oof_cohorts/coh1/dispatch.json': json.dumps({'status': 'terminal_completed'}),
        # GCS-only cohort (absent from D1!) — must still protect old v5 run (F1 / MB)
        'walk_forward/oof_cohorts/coh_gcs_only/manifest.json': json.dumps(
            {'prep_gcs_prefix': 'universal/canonical_adjusted_v5/2026-06-03-gcscohort'}
        ),
        # Deeper nested manifest/dispatch must be ignored by single-depth listing
        'walk_forward/oof_cohorts/coh_gcs_only/nested/manifest.json': '{not-read-nested',
        'walk_forward/oof_cohorts/coh_gcs_only/nested/dispatch.json': json.dumps({'status': 'spawned'}),
        'r33/monthly_candidates/c1/bundle.json': json.dumps(
            {'prep_gcs_prefix': 'universal/canonical_adjusted_v6/2026-06-04-r33ref'}
        ),
        'research_ab/run1/summary.json': json.dumps(
            {'sequence_gcs_prefix': 'universal/sequence_long/runs/finlab-v4-daily-20260604-333'}
        ),
    }
    bucket = FakeBucket(all_u, extra_gcs, soft_delete_seconds=soft_delete_seconds)

    def query(sql, params):
        if 'artifact_manifest_path IS NOT NULL' in sql:
            return [{'v': f'gs://{FAKE_BUCKET}/walk_forward/oof_cohorts/coh1/manifest.json'}]
        return []

    fake_services(monkeypatch, bucket, query, repo_pins=set())
    return bucket


def write_approved_candidates(tmp_path: Path, capsys) -> tuple[Path, Path]:
    snap_dir = tmp_path / 'dryrun'
    assert gur.main(['--out-dir', str(snap_dir), '--workers', '1']) == 0
    capsys.readouterr()
    return snap_dir / 'candidates.json', tmp_path / 'exec_out'


def test_main_dry_run_and_snapshots_omit_bucket_name(monkeypatch, capsys, tmp_path):
    bucket = prod_like_bucket(monkeypatch)
    for b in bucket.universal_blobs:
        b.delete = lambda **_k: pytest.fail('dry-run deleted')

    # Default (no --out-dir): writes no files
    assert gur.main(['--workers', '1']) == 0
    stdout_default = capsys.readouterr().out
    assert FAKE_BUCKET not in stdout_default
    report = json.loads(stdout_default)
    assert 'executed' not in report
    assert 'snapshots_written' not in report
    assert sorted(report['candidate_runs']) == [
        'canonical_adjusted_v6/2026-06-01-drop',
        'sequence_long/runs/finlab-v4-daily-20260601-000',
    ]
    assert report['candidate_objects'] == 4
    assert report['kept_by_reason']['latest'] >= 3
    assert report['kept_by_reason']['training'] == 1
    assert report['kept_by_reason']['canonical_manifest'] == 1
    assert report['kept_by_reason']['forward_extension_manifest'] == 1
    # F1 / MB / MF: GCS-only cohort + D1 cohort + r33 bundle + research_ab all keep their runs
    assert report['kept_by_reason']['cohort_manifest'] == 2
    assert report['kept_by_reason']['r33_monthly_candidates'] == 1
    assert report['kept_by_reason']['research_ab'] == 1
    assert report['kept_by_reason']['model_metadata'] == 1
    assert report['manifests_read']['cohort'] == 2
    assert report['manifests_read']['cohort_d1'] == 1
    assert report['manifests_read']['cohort_gcs'] == 2
    assert report['manifests_read']['model_metadata'] == 2

    # With --out-dir: writes candidates.json & protected_snapshot.json without bucket name
    snap_dir = tmp_path / 'snaps'
    assert gur.main(['--out-dir', str(snap_dir), '--workers', '1']) == 0
    stdout_snap = capsys.readouterr().out
    assert FAKE_BUCKET not in stdout_snap
    cand_text = (snap_dir / 'candidates.json').read_text(encoding='utf-8')
    prot_text = (snap_dir / 'protected_snapshot.json').read_text(encoding='utf-8')
    assert FAKE_BUCKET not in cand_text and FAKE_BUCKET not in prot_text
    cand_rows = json.loads(cand_text)
    prot_rows = json.loads(prot_text)
    assert len(cand_rows) == 4
    assert all(set(r) == {'name', 'generation', 'size', 'md5Hash'} for r in cand_rows)
    assert all(gur.CANDIDATE_RE.match(r['name']) for r in cand_rows)
    assert all(set(r) == {'name', 'generation', 'size'} for r in prot_rows)
    assert len(cand_rows) + len(prot_rows) == len(bucket.universal_blobs)


def test_main_execute_matches_expected_and_writes_receipt(monkeypatch, capsys, tmp_path):
    bucket = prod_like_bucket(monkeypatch)
    expect_path, exec_dir = write_approved_candidates(tmp_path, capsys)

    assert gur.main([
        '--execute',
        '--confirm', gur.CONFIRM_PHRASE,
        '--expect-candidates', str(expect_path),
        '--out-dir', str(exec_dir),
        '--workers', '1',
    ]) == 0
    stdout = capsys.readouterr().out
    assert FAKE_BUCKET not in stdout
    report = json.loads(stdout)
    assert bucket.reloaded == 1
    assert report['executed'] == {'deleted_objects': 4, 'failed': []}
    assert report['soft_delete_retention_seconds'] == 604800

    receipt_path = exec_dir / 'execute_receipt.json'
    receipt_text = receipt_path.read_text(encoding='utf-8')
    assert FAKE_BUCKET not in receipt_text
    receipt = json.loads(receipt_text)
    assert set(receipt) == {
        'started_at',
        'finished_at',
        'planned_count',
        'deleted_objects',
        'failed',
        'expect_candidates_sha256',
        'soft_delete_retention_seconds',
        'stale_ignored_dispatches',
    }
    assert receipt['stale_ignored_dispatches'] == []
    assert receipt['planned_count'] == 4
    assert receipt['deleted_objects'] == 4
    assert receipt['failed'] == []
    assert receipt['soft_delete_retention_seconds'] == 604800
    assert len(receipt['expect_candidates_sha256']) == 64


def test_main_execute_generation_mismatch_reports_failed_and_exits_1(monkeypatch, capsys, tmp_path):
    bucket = prod_like_bucket(monkeypatch)
    expect_path, exec_dir = write_approved_candidates(tmp_path, capsys)
    target = next(
        b for b in bucket.universal_blobs
        if b.name == 'universal/canonical_adjusted_v6/2026-06-01-drop/prep/batch_0.npz'
    )
    target.delete = lambda **_k: (_ for _ in ()).throw(RuntimeError('precondition'))

    assert gur.main([
        '--execute',
        '--confirm', gur.CONFIRM_PHRASE,
        '--expect-candidates', str(expect_path),
        '--out-dir', str(exec_dir),
        '--workers', '1',
    ]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report['executed']['deleted_objects'] == 3
    assert report['executed']['failed'] == [{'name': target.name, 'error': 'RuntimeError'}]
    receipt = json.loads((exec_dir / 'execute_receipt.json').read_text(encoding='utf-8'))
    assert receipt['failed'] == [{'name': target.name, 'error': 'RuntimeError'}]


def test_main_execute_aborts_when_expect_candidates_mismatches(monkeypatch, capsys, tmp_path):
    bucket = prod_like_bucket(monkeypatch)
    expect_path, exec_dir = write_approved_candidates(tmp_path, capsys)
    for b in bucket.universal_blobs:
        b.delete = lambda **_k: pytest.fail('deleted despite candidate list mismatch')

    # Tamper generation in approved file -> mismatch -> 0 deletes
    rows = json.loads(expect_path.read_text(encoding='utf-8'))
    rows[0]['generation'] = 999
    expect_path.write_text(json.dumps(rows), encoding='utf-8')
    with pytest.raises(RuntimeError, match='execute_candidates_mismatch'):
        gur.main([
            '--execute',
            '--confirm', gur.CONFIRM_PHRASE,
            '--expect-candidates', str(expect_path),
            '--out-dir', str(exec_dir),
            '--workers', '1',
        ])
    assert not (exec_dir / 'execute_receipt.json').exists()


@pytest.mark.parametrize('retention', [0, 604799, None])
def test_main_execute_aborts_when_soft_delete_retention_insufficient(monkeypatch, capsys, tmp_path, retention):
    bucket = prod_like_bucket(monkeypatch, soft_delete_seconds=retention)
    expect_path, exec_dir = write_approved_candidates(tmp_path, capsys)
    for b in bucket.universal_blobs:
        b.delete = lambda **_k: pytest.fail('deleted despite insufficient soft-delete retention')

    with pytest.raises(RuntimeError, match='soft_delete_retention_insufficient'):
        gur.main([
            '--execute',
            '--confirm', gur.CONFIRM_PHRASE,
            '--expect-candidates', str(expect_path),
            '--out-dir', str(exec_dir),
            '--workers', '1',
        ])
    assert bucket.reloaded == 1


@pytest.mark.parametrize('dispatch_state', ['spawned', 'corrupt_json', 'download_error'])
def test_main_execute_refuses_during_monthly_training_freeze_or_unreadable_dispatch(
    monkeypatch, capsys, tmp_path, dispatch_state
):
    bucket = prod_like_bucket(monkeypatch)
    expect_path, exec_dir = write_approved_candidates(tmp_path, capsys)
    for b in bucket.universal_blobs:
        b.delete = lambda **_k: pytest.fail('deleted during monthly training freeze')

    if dispatch_state == 'spawned':
        bucket.texts['walk_forward/oof_cohorts/coh_monthly/dispatch.json'] = json.dumps({'status': 'spawned'})
        exc_type, match = RuntimeError, 'monthly_training_freeze_active'
    elif dispatch_state == 'corrupt_json':
        bucket.texts['walk_forward/oof_cohorts/coh_monthly/dispatch.json'] = '{bad json'
        exc_type, match = json.JSONDecodeError, None
    else:
        bucket.texts['walk_forward/oof_cohorts/coh_monthly/dispatch.json'] = '{}'
        bucket.fail_downloads.add('walk_forward/oof_cohorts/coh_monthly/dispatch.json')
        exc_type, match = RuntimeError, 'download failed'

    with pytest.raises(exc_type, match=match):
        gur.main([
            '--execute',
            '--confirm', gur.CONFIRM_PHRASE,
            '--expect-candidates', str(expect_path),
            '--out-dir', str(exec_dir),
            '--workers', '1',
        ])


@pytest.mark.parametrize(
    'broken',
    [
        'd1',
        'canonical_manifest',
        'canonical_manifest_corrupt_json',
        'prep_receipt',
        'forward_extension_manifest',
        'forward_extension_list',
        'cohort_manifest',
        'cohort_gcs_only_manifest',
        'r33_monthly_candidates',
        'research_ab',
        'model_metadata',
        'sequence_manifest_latest',
    ],
)
def test_main_fail_closed_aborts_before_any_delete(monkeypatch, capsys, tmp_path, broken):
    bucket = prod_like_bucket(monkeypatch)
    expect_path, exec_dir = write_approved_candidates(tmp_path, capsys)
    for b in bucket.universal_blobs:
        b.delete = lambda **_k: pytest.fail('deleted after a reference source failed')

    if broken == 'd1':
        fake_services(monkeypatch, bucket, lambda sql, params: (_ for _ in ()).throw(RuntimeError('d1 down')))
    elif broken == 'canonical_manifest':
        bucket.fail_downloads.add('universal/canonical_adjusted_v6/2026-06-01-drop/prep/manifest.json')
    elif broken == 'canonical_manifest_corrupt_json':
        bucket.texts['universal/canonical_adjusted_v6/2026-06-01-drop/prep/manifest.json'] = '{broken'
    elif broken == 'prep_receipt':
        bucket.fail_downloads.add('universal/oof_forward_prep_v2/2026-12-10-a/prep/immutable_receipt.json')
    elif broken == 'forward_extension_manifest':
        bucket.fail_downloads.add('walk_forward/oof_forward_extensions/ext1/manifest.json')
    elif broken == 'forward_extension_list':
        bucket.fail_list_prefixes.add('walk_forward/oof_forward_extensions/')
    elif broken == 'cohort_manifest':
        bucket.fail_downloads.add('walk_forward/oof_cohorts/coh1/manifest.json')
    elif broken == 'cohort_gcs_only_manifest':
        bucket.fail_downloads.add('walk_forward/oof_cohorts/coh_gcs_only/manifest.json')
    elif broken == 'r33_monthly_candidates':
        bucket.fail_downloads.add('r33/monthly_candidates/c1/bundle.json')
    elif broken == 'research_ab':
        bucket.fail_downloads.add('research_ab/run1/summary.json')
    elif broken == 'model_metadata':
        bucket.fail_downloads.add('universal/extratrees/metadata_v1.json')
    elif broken == 'sequence_manifest_latest':
        seq_m = next(b for b in bucket.universal_blobs if b.name.endswith('/prep/sequence_manifest.json'))
        seq_m.download_as_text = lambda: (_ for _ in ()).throw(RuntimeError('seq manifest unreadable'))

    with pytest.raises(Exception):
        gur.main([
            '--execute',
            '--confirm', gur.CONFIRM_PHRASE,
            '--expect-candidates', str(expect_path),
            '--out-dir', str(exec_dir),
            '--workers', '1',
        ])


@pytest.mark.parametrize(
    'argv',
    [
        ['--execute', '--confirm', 'wrong-phrase', '--expect-candidates', 'c.json', '--out-dir', 'out'],
        ['--execute', '--confirm', gur.CONFIRM_PHRASE, '--out-dir', 'out'],
        ['--execute', '--confirm', gur.CONFIRM_PHRASE, '--expect-candidates', 'c.json'],
    ],
)
def test_main_execute_requires_confirm_expect_candidates_and_out_dir_before_d1_or_gcs(monkeypatch, argv):
    def unreachable(*_a, **_k):
        raise AssertionError('reached D1 or GCS')

    monkeypatch.setitem(sys.modules, 'services.d1_domain_client', types.SimpleNamespace(
        D1DataDomain=types.SimpleNamespace(LEARNING='learning'), DomainD1Client=unreachable))
    monkeypatch.setitem(sys.modules, 'services.walk_forward_retrain', types.SimpleNamespace(_get_bucket=unreachable))
    with pytest.raises(SystemExit) as exc:
        gur.main(argv)
    assert exc.value.code == 2
