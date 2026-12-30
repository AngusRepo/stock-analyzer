"""Read-only, fail-closed GCS manifest reference audit for Card #909 §3.2.

Scans all 6 GCS JSON families for references to legacy prefixes:
  - l4_distribution/r2_batches/
  - formal-monthly-r128-
  - r32-plan-a-

Families scanned:
  1. oof_cohorts: walk_forward/oof_cohorts/*/manifest.json and oof_request.json
  2. canonical_manifests: universal/canonical_adjusted*/**/prep/manifest.json
  3. model_metadata: universal/<model>/**/metadata*.json
  4. forward_r33_research: walk_forward/oof_forward_extensions/**/manifest.json,
     r33/monthly_candidates/**/*.json, research_ab/**/*.json
  5. prep_lifecycle: walk_forward/prep_lifecycle/**/*.json
  6. l4_distribution_meta: l4_distribution/{candidates,monthly_closures,r2_shadow_index}/**/*.json
     (plus l4_distribution/r2_monthly_runs/**/*.json reported separately so historical
     October R2 bundles are visible without hiding live metadata references)

Fail-closed: if ANY discovered JSON object cannot be downloaded or fails JSON parsing,
the script raises immediately and exits non-zero (never silently reports 0 hits).
Strictly read-only: never modifies or deletes any GCS object. Output is bucket-name-free.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import re
import sys
from typing import Any, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

DEFAULT_TARGETS = (
    'l4_distribution/r2_batches/',
    'formal-monthly-r128-',
    'r32-plan-a-',
)

UNIVERSAL_PREFIX = 'universal/'
COHORT_PREFIX = 'walk_forward/oof_cohorts/'
FORWARD_EXT_PREFIX = 'walk_forward/oof_forward_extensions/'
PREP_LIFECYCLE_PREFIX = 'walk_forward/prep_lifecycle/'
R33_CANDIDATES_PREFIX = 'r33/monthly_candidates/'
RESEARCH_AB_PREFIX = 'research_ab/'
L4_DISTRIBUTION_PREFIX = 'l4_distribution/'

L4_META_SUBPREFIXES = (
    'l4_distribution/candidates/',
    'l4_distribution/monthly_closures/',
    'l4_distribution/r2_shadow_index/',
)
L4_R2_MONTHLY_RUNS_PREFIX = 'l4_distribution/r2_monthly_runs/'

MODEL_METADATA_RE = re.compile(r'^universal/([^/]+)/.*metadata[^/]*\.json$')
EXCLUDED_UNIVERSAL_TOP = frozenset({
    'oof_forward_prep_v2',
    'canonical_adjusted_v4',
    'canonical_adjusted_v5',
    'canonical_adjusted_v6',
    'sequence_long',
})


class LegacyPrefixAuditError(RuntimeError):
    """Raised when a manifest/JSON cannot be listed, downloaded, or parsed (fail-closed)."""


def _list_names(bucket, prefix: str) -> list[str]:
    return sorted(str(b.name) for b in bucket.list_blobs(prefix=prefix))


def discover_family_paths(bucket) -> dict[str, list[str]]:
    """Discover all JSON object paths across the 6 audited GCS families (+ r2_monthly_runs)."""
    cohort_names = _list_names(bucket, COHORT_PREFIX)
    oof_cohorts: list[str] = []
    for name in cohort_names:
        parts = name.removeprefix(COHORT_PREFIX).split('/')
        if len(parts) == 2 and parts[0] and parts[1] in ('manifest.json', 'oof_request.json'):
            oof_cohorts.append(name)

    universal_names = _list_names(bucket, UNIVERSAL_PREFIX)
    canonical_manifests = [
        name for name in universal_names
        if name.startswith('universal/canonical_adjusted') and name.endswith('/prep/manifest.json')
    ]
    model_metadata: list[str] = []
    for name in universal_names:
        match = MODEL_METADATA_RE.match(name)
        if match and match.group(1) not in EXCLUDED_UNIVERSAL_TOP:
            model_metadata.append(name)

    forward_ext = [
        name for name in _list_names(bucket, FORWARD_EXT_PREFIX)
        if name.endswith('/manifest.json')
    ]
    r33_candidates = [
        name for name in _list_names(bucket, R33_CANDIDATES_PREFIX)
        if name.endswith('.json')
    ]
    research_ab = [
        name for name in _list_names(bucket, RESEARCH_AB_PREFIX)
        if name.endswith('.json')
    ]

    prep_lifecycle = [
        name for name in _list_names(bucket, PREP_LIFECYCLE_PREFIX)
        if name.endswith('.json')
    ]

    l4_meta: list[str] = []
    for sub in L4_META_SUBPREFIXES:
        l4_meta.extend(name for name in _list_names(bucket, sub) if name.endswith('.json'))
    l4_r2_monthly_runs = [
        name for name in _list_names(bucket, L4_R2_MONTHLY_RUNS_PREFIX)
        if name.endswith('.json')
    ]

    return {
        'oof_cohorts': sorted(set(oof_cohorts)),
        'canonical_manifests': sorted(set(canonical_manifests)),
        'model_metadata': sorted(set(model_metadata)),
        'forward_r33_research': sorted(set(forward_ext + r33_candidates + research_ab)),
        'prep_lifecycle': sorted(set(prep_lifecycle)),
        'l4_distribution_meta': sorted(set(l4_meta)),
        'l4_distribution_r2_monthly_runs': sorted(set(l4_r2_monthly_runs)),
    }


def _read_and_validate_json(bucket, path: str) -> str:
    """Download object text and validate it parses as JSON (fail-closed)."""
    try:
        raw = bucket.blob(path).download_as_text()
    except Exception as exc:  # noqa: BLE001
        raise LegacyPrefixAuditError(f'manifest_read_failed:{path}:{type(exc).__name__}') from exc
    try:
        json.loads(raw.lstrip('\ufeff'))
    except Exception as exc:  # noqa: BLE001
        raise LegacyPrefixAuditError(f'manifest_json_invalid:{path}:{type(exc).__name__}') from exc
    return raw


def _extract_matches(raw: str, target: str) -> list[str]:
    pattern = re.compile(re.escape(target) + r'[A-Za-z0-9._/-]*')
    return sorted(set(pattern.findall(raw)))


def scan_bucket(
    bucket,
    *,
    targets: Iterable[str] = DEFAULT_TARGETS,
    max_workers: int = 8,
) -> dict[str, Any]:
    """Scan all 6 GCS families for target substrings; fail-closed on any read/parse error."""
    target_list = list(targets)
    families = discover_family_paths(bucket)
    all_paths = sorted({p for paths in families.values() for p in paths})

    workers = max(1, int(max_workers))
    if workers <= 1 or len(all_paths) <= 4:
        texts = {p: _read_and_validate_json(bucket, p) for p in all_paths}
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {p: pool.submit(_read_and_validate_json, bucket, p) for p in all_paths}
            texts = {p: fut.result() for p, fut in futures.items()}

    hits: dict[str, list[dict[str, Any]]] = {t: [] for t in target_list}
    for family, paths in families.items():
        for path in paths:
            raw = texts[path]
            for target in target_list:
                if target in raw:
                    hits[target].append({
                        'family': family,
                        'path': path,
                        'matches': _extract_matches(raw, target),
                    })

    return {
        'read_only': True,
        'targets': target_list,
        'scanned_files_total': len(all_paths),
        'scanned_by_family': {fam: len(paths) for fam, paths in families.items()},
        'hit_counts': {t: len(entries) for t, entries in hits.items()},
        'hits': hits,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--workers', type=int, default=8)
    args = parser.parse_args(argv)

    from services.walk_forward_retrain import _get_bucket
    bucket = _get_bucket()
    if bucket is None:
        raise SystemExit('gcs_bucket_unavailable')
    report = scan_bucket(bucket, max_workers=args.workers)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
