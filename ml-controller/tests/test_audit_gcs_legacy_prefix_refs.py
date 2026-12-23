"""Tests for read-only, fail-closed GCS legacy prefix scanner (Card #909 §3.2 F1)."""
from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'ml-controller'))

from scripts import audit_gcs_legacy_prefix_refs as scanner  # noqa: E402


class FakeBlob:
    def __init__(self, name: str, text: str | None = None, *, fail_read: bool = False):
        self.name = name
        self._text = text
        self._fail_read = fail_read

    def download_as_text(self) -> str:
        if self._fail_read or self._text is None:
            raise RuntimeError(f'read_failed:{self.name}')
        return self._text

    def delete(self, **_kw):
        raise AssertionError('read-only scanner must never delete')

    def upload_from_string(self, *_a, **_kw):
        raise AssertionError('read-only scanner must never write')


class FakeBucket:
    name = 'stockvision-models'

    def __init__(self, blobs: dict[str, FakeBlob]):
        self._blobs = blobs

    def list_blobs(self, prefix: str):
        return [b for name, b in sorted(self._blobs.items()) if name.startswith(prefix)]

    def blob(self, path: str):
        if path not in self._blobs:
            raise FileNotFoundError(path)
        return self._blobs[path]


def sample_bucket() -> FakeBucket:
    items = {
        'walk_forward/oof_cohorts/c1/manifest.json': FakeBlob(
            'walk_forward/oof_cohorts/c1/manifest.json',
            json.dumps({'sequence': 'formal-monthly-r128-sequence/prep/sequence_manifest.json'}),
        ),
        'walk_forward/oof_cohorts/c1/oof_request.json': FakeBlob(
            'walk_forward/oof_cohorts/c1/oof_request.json',
            json.dumps({'cohort_id': 'c1'}),
        ),
        'universal/canonical_adjusted_v6/r1/prep/manifest.json': FakeBlob(
            'universal/canonical_adjusted_v6/r1/prep/manifest.json',
            json.dumps({'sequence_gcs_prefix': 'formal-monthly-r128-sequence'}),
        ),
        'universal/timexer/r32-plan-a/020c8250/metadata.json': FakeBlob(
            'universal/timexer/r32-plan-a/020c8250/metadata.json',
            json.dumps({'run': 'r32-plan-a-fullfit-b3973a4983a8afc4'}),
        ),
        'walk_forward/oof_forward_extensions/e1/manifest.json': FakeBlob(
            'walk_forward/oof_forward_extensions/e1/manifest.json',
            json.dumps({'ok': True}),
        ),
        'r33/monthly_candidates/2026-11.json': FakeBlob(
            'r33/monthly_candidates/2026-11.json',
            json.dumps({'ok': True}),
        ),
        'research_ab/c1/retention_report.json': FakeBlob(
            'research_ab/c1/retention_report.json',
            json.dumps({'ok': True}),
        ),
        'walk_forward/prep_lifecycle/state.json': FakeBlob(
            'walk_forward/prep_lifecycle/state.json',
            json.dumps({'ok': True}),
        ),
        'l4_distribution/candidates/c1.json': FakeBlob(
            'l4_distribution/candidates/c1.json',
            json.dumps({'ok': True}),
        ),
        'l4_distribution/monthly_closures/abc.json': FakeBlob(
            'l4_distribution/monthly_closures/abc.json',
            json.dumps({'ok': True}),
        ),
        'l4_distribution/r2_shadow_index/idx.json': FakeBlob(
            'l4_distribution/r2_shadow_index/idx.json',
            json.dumps({'ok': True}),
        ),
        'l4_distribution/r2_monthly_runs/run1/candidate.json': FakeBlob(
            'l4_distribution/r2_monthly_runs/run1/candidate.json',
            json.dumps({'weights': 'l4_distribution/r2_batches/deadbeef/seed42/weights.npz'}),
        ),
    }
    return FakeBucket(items)


def test_scanner_covers_all_six_families_and_reports_exact_hits():
    report = scanner.scan_bucket(sample_bucket(), max_workers=2)
    assert report['read_only'] is True
    assert report['scanned_by_family'] == {
        'oof_cohorts': 2,
        'canonical_manifests': 1,
        'model_metadata': 1,
        'forward_r33_research': 3,
        'prep_lifecycle': 1,
        'l4_distribution_meta': 3,
        'l4_distribution_r2_monthly_runs': 1,
    }
    assert report['hit_counts'] == {
        'l4_distribution/r2_batches/': 1,
        'formal-monthly-r128-': 2,
        'r32-plan-a-': 1,
    }
    assert report['hits']['l4_distribution/r2_batches/'][0]['family'] == 'l4_distribution_r2_monthly_runs'
    assert 'stockvision-models' not in json.dumps(report)


def test_scanner_fails_closed_on_unreadable_or_corrupt_json():
    bucket = sample_bucket()
    bucket._blobs['walk_forward/prep_lifecycle/state.json'] = FakeBlob(
        'walk_forward/prep_lifecycle/state.json', fail_read=True
    )
    with pytest.raises(scanner.LegacyPrefixAuditError, match='manifest_read_failed'):
        scanner.scan_bucket(bucket, max_workers=1)

    bucket2 = sample_bucket()
    bucket2._blobs['l4_distribution/candidates/c1.json'] = FakeBlob(
        'l4_distribution/candidates/c1.json', '{corrupt-json'
    )
    with pytest.raises(scanner.LegacyPrefixAuditError, match='manifest_json_invalid'):
        scanner.scan_bucket(bucket2, max_workers=1)
