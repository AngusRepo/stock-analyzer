"""Reference-aware retention for GCS universal/{canonical_adjusted_v4..6,sequence_long/runs}.

Dry-run by default; --execute requires --confirm, --expect-candidates, --out-dir,
and a separate Wei go.

Only prep/batch_<n>.npz shards under the allow-listed family prefixes are eligible
candidates:
  - universal/canonical_adjusted_v4/<run>/prep/batch_<n>.npz
  - universal/canonical_adjusted_v5/<run>/prep/batch_<n>.npz
  - universal/canonical_adjusted_v6/<run>/prep/batch_<n>.npz
  - universal/sequence_long/runs/<run>/prep/batch_<n>.npz

Everything else under universal/ (serving models, root JSONs, sequence_long/latest/,
frozen_models/, oof/, oos/, manifests, receipts) is structurally outside the allow-list
and can never become a deletion candidate.

A run is kept when ANY of the 6 rules holds:
  1. recent: run name date or newest object creation date (UTC+8) is within --keep-days
     (default 90, minimum 30),
  2. latest: newest ready canonical run per (family, 3-flag suffix tuple) by
     (signal_date_max, created_at), or one of the newest 5 ready daily
     sequence_long/runs runs by (summary.date_max, created_at),
  3. training: sequence_long/runs run matching -(?:3y|5y)-,
  4. referenced: named by repo non-test files, learning-db D1_PATH_COLUMNS, canonical
     manifests (sequence_gcs_prefix), kept oof_forward_prep_v2 receipts, forward
     extension manifests, GCS + D1 cohort manifests, r33/monthly_candidates JSONs,
     research_ab JSONs, or universal/<model>/metadata*.json,
  5. hold: any object in the run has temporary_hold or event_based_hold,
  6. undated: run name does not match a recognized date pattern.

Before --execute deletes anything, it additionally enforces:
  - exact {(name, generation)} match against --expect-candidates,
  - bucket soft-delete retention >= 604800 seconds (reloaded live),
  - monthly-training freeze guard: no walk_forward/oof_cohorts/*/dispatch.json has
    status == "spawned",
and writes bucket-name-free execute_receipt.json into --out-dir.

If any reference source, manifest, or precondition cannot be verified, the script fails
closed and deletes nothing. Exit status is 1 when any planned delete failed.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Callable, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.gcs_prep_retention import (  # noqa: E402
    BATCH_RE,
    D1_PATH_COLUMNS,
    DEFAULT_KEEP_DAYS,
    PREFIX as PREP_PREFIX,
    created_date,
    execute,
    runs_named,
)

CONFIRM_PHRASE = 'delete-unreferenced-universal-prep-batches'
MIN_KEEP_DAYS = 30
MIN_SOFT_DELETE_RETENTION_SECONDS = 604800
SEQUENCE_DAILY_LATEST_KEEP = 5
UNIVERSAL_PREFIX = 'universal/'
COHORT_PREFIX = 'walk_forward/oof_cohorts/'
CANONICAL_FAMILIES = (
    'canonical_adjusted_v4',
    'canonical_adjusted_v5',
    'canonical_adjusted_v6',
)
SEQUENCE_FAMILY = 'sequence_long/runs'
ALLOWED_FAMILIES = (*CANONICAL_FAMILIES, SEQUENCE_FAMILY)
FAMILY_PREFIXES = tuple(f'universal/{fam}/' for fam in ALLOWED_FAMILIES)

CANDIDATE_RE = re.compile(
    r'^universal/(canonical_adjusted_v[456]|sequence_long/runs)/([^/]+)/prep/batch_\d+\.npz$'
)
TARGET_RUN_RE = re.compile(
    r'universal/((?:canonical_adjusted_v[456]|sequence_long/runs)/[A-Za-z0-9._-]+)'
)
SEQUENCE_RUN_RE = re.compile(r'universal/(sequence_long/runs/[A-Za-z0-9._-]+)')
MODEL_METADATA_RE = re.compile(
    r'^universal/([^/]+)/(?:metadata_[^/]+\.json|[^/]+/metadata_[^/]+\.json|[^/]+/[^/]+/metadata\.json)$'
)
TRAINING_SEQUENCE_RE = re.compile(r'-(?:3y|5y)-')

CANONICAL_FORMAL_RE = re.compile(r'-(formal\d+)(?=-|$)')
CANONICAL_EXPANDED_RE = re.compile(r'-expanded1280(?=-|$)')
CANONICAL_R33W252_RE = re.compile(r'-r33w252(?=-|$)')
CANONICAL_ISO_DATE_RE = re.compile(r'^(\d{4}-\d{2}-\d{2})(?:-|$)')
CANONICAL_COMPACT_DATE_RE = re.compile(r'^(\d{4})(\d{2})(\d{2})(?:-|$)')
SEQUENCE_NAMED_DATE_RE = re.compile(
    r'^(?:finlab-v4-daily-|finlab-v4-(?:3y|5y)-[A-Za-z0-9-]+-|point-in-time-)'
    r'(\d{4})(\d{2})(\d{2})(?:[A-Za-z]|-|$)'
)

REPO_ROOT = Path(__file__).resolve().parents[2]
REPO_SCAN_DIRS = ('ml-controller', 'ml-service', 'worker/src', 'tools', 'scripts', 'audits')
REQUIRED_REPO_DIRS = ('ml-controller', 'ml-service')
SENTINEL_REPO_PINS = frozenset({
    'canonical_adjusted_v6/2026-08-25-e504e378f68c-a4b8161d065e-95e848048748',
    'sequence_long/runs/finlab-v4-daily-20260825-1787662855421',
})
REPO_TEXT_SUFFIXES = frozenset({'.py', '.json', '.ts', '.tsx', '.js', '.mjs', '.cjs', '.yml', '.yaml', '.toml', '.sh', '.ps1', '.sql'})
REPO_SKIP_PARTS = frozenset({'tests', '__pycache__', 'node_modules', '.git', '.venv'})

Query = Callable[[str, list[Any]], list[dict]]


def target_runs_named(texts: Iterable[str], *, sequence_only: bool = False) -> set[str]:
    """Extract canonical_adjusted_v[456]/<run> and sequence_long/runs/<run> identifiers."""
    pattern = SEQUENCE_RUN_RE if sequence_only else TARGET_RUN_RE
    return {m for t in texts if t for m in pattern.findall(t)}


def parse_family_and_run(blob_name: str) -> tuple[str, str, str] | None:
    """Return (family, run_name, rest) if blob_name is under an allow-listed family prefix."""
    for fam, prefix in zip(ALLOWED_FAMILIES, FAMILY_PREFIXES):
        if blob_name.startswith(prefix):
            run, _, rest = blob_name.removeprefix(prefix).partition('/')
            if run and rest:
                return fam, run, rest
            return None
    return None


def canonical_suffix_group(run: str) -> tuple[str, bool, bool]:
    """Group canonical runs by (formal*, expanded1280, r33w252) per active8_prep_lifecycle.py:534-543."""
    formal_match = CANONICAL_FORMAL_RE.search(run)
    return (
        formal_match.group(1) if formal_match else '',
        bool(CANONICAL_EXPANDED_RE.search(run)),
        bool(CANONICAL_R33W252_RE.search(run)),
    )


def is_training_sequence_run(family: str, run: str) -> bool:
    return family == SEQUENCE_FAMILY and bool(TRAINING_SEQUENCE_RE.search(run))


def run_date(family: str, run: str) -> date | None:
    """Parse date from canonical or sequence run name; unrecognized/invalid returns None."""
    if family in CANONICAL_FAMILIES:
        match = CANONICAL_ISO_DATE_RE.match(run)
        if match:
            try:
                return date.fromisoformat(match.group(1))
            except ValueError:
                return None
        compact = CANONICAL_COMPACT_DATE_RE.match(run)
        if compact:
            try:
                return date(int(compact.group(1)), int(compact.group(2)), int(compact.group(3)))
            except ValueError:
                return None
        return None
    if family == SEQUENCE_FAMILY:
        for pattern in (SEQUENCE_NAMED_DATE_RE, CANONICAL_COMPACT_DATE_RE):
            m = pattern.match(run)
            if m:
                try:
                    return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
                except ValueError:
                    return None
        iso = CANONICAL_ISO_DATE_RE.match(run)
        if iso:
            try:
                return date.fromisoformat(iso.group(1))
            except ValueError:
                return None
    return None


def _is_test_path(rel_path: Path) -> bool:
    parts = set(rel_path.parts)
    if parts & REPO_SKIP_PARTS or any(p.startswith('.venv') for p in rel_path.parts):
        return True
    name = rel_path.name.lower()
    return (
        name.startswith('test_')
        or name.endswith('_test.py')
        or '.test.' in name
        or '.spec.' in name
    )


def _iter_repo_files(repo_root: Path, scan_dirs: Iterable[str]) -> list[Path]:
    """List tracked files via git ls-files when inside a git checkout; fallback to rglob otherwise."""
    dirs = [d for d in scan_dirs if (repo_root / d).exists()]
    if not dirs:
        return []
    if (repo_root / '.git').exists():
        raw = subprocess.check_output(
            ['git', '-C', str(repo_root), 'ls-files', '-z', '--', *dirs],
            text=True,
        )
        return sorted(repo_root / p for p in raw.split('\0') if p)
    paths: list[Path] = []
    for rel_dir in dirs:
        paths.extend(p for p in (repo_root / rel_dir).rglob('*') if p.is_file())
    return sorted(paths)


def repo_refs(
    repo_root: Path = REPO_ROOT,
    scan_dirs: Iterable[str] = REPO_SCAN_DIRS,
    *,
    required_dirs: Iterable[str] = REQUIRED_REPO_DIRS,
    sentinel_pins: Iterable[str] = SENTINEL_REPO_PINS,
) -> set[str]:
    """Scan tracked non-test repo files; fail-closed if repo layout or sentinel pins are missing."""
    for req_dir in required_dirs:
        if not (repo_root / req_dir).is_dir():
            raise RuntimeError(f'repo_refs_missing_required_dir:{req_dir}')
    texts: list[str] = []
    for path in _iter_repo_files(repo_root, scan_dirs):
        if not path.is_file() or path.suffix.lower() not in REPO_TEXT_SUFFIXES:
            continue
        rel = path.relative_to(repo_root)
        if _is_test_path(rel):
            continue
        texts.append(path.read_text(encoding='utf-8', errors='replace'))
    if not texts:
        raise RuntimeError('repo_refs_zero_files_scanned')
    found = target_runs_named(texts)
    missing_sentinels = sorted(set(sentinel_pins) - found)
    if missing_sentinels:
        raise RuntimeError(f'repo_refs_missing_sentinel_pins:{",".join(missing_sentinels)}')
    return found


def d1_refs(query: Query) -> tuple[set[str], list[str]]:
    """Runs named in learning-db D1_PATH_COLUMNS, plus cohort manifest paths to read."""
    texts: list[str] = []
    manifests: list[str] = []
    for table, columns in D1_PATH_COLUMNS.items():
        for column in columns:
            rows = query(
                f"SELECT {column} v FROM {table} "
                f"WHERE instr({column}, ?) > 0 OR instr({column}, ?) > 0",
                ['canonical_adjusted', 'sequence_long/runs/'],
            )
            texts += [str(r['v']) for r in rows]
    for row in query(
        "SELECT artifact_manifest_path v FROM active8_oof_cohorts WHERE artifact_manifest_path IS NOT NULL",
        [],
    ):
        manifests.append(str(row['v']))
    return target_runs_named(texts), manifests


def _strip_bucket_uri(bucket, path: str) -> str:
    prefix = f'gs://{bucket.name}/'
    return path.removeprefix(prefix)


def download_texts(bucket, paths: Iterable[str], *, max_workers: int = 1) -> list[str]:
    """Download every object as text; any missing or unreadable object raises (fail-closed)."""
    clean_paths = [_strip_bucket_uri(bucket, p) for p in paths]
    if not clean_paths:
        return []
    if max_workers <= 1 or len(clean_paths) <= 4:
        return [bucket.blob(p).download_as_text() for p in clean_paths]
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(lambda p=p: bucket.blob(p).download_as_text()) for p in clean_paths]
        return [f.result() for f in futures]


def manifest_refs(
    bucket,
    paths: Iterable[str],
    *,
    sequence_only: bool = False,
    max_workers: int = 1,
) -> set[str]:
    """Runs named in the given GCS JSON objects; any download error raises."""
    return target_runs_named(
        download_texts(bucket, paths, max_workers=max_workers),
        sequence_only=sequence_only,
    )


def active_prep_receipt_paths(universal_blobs: Iterable[Any]) -> list[str]:
    """Return immutable_receipt.json paths for oof_forward_prep_v2 runs that still have batch shards."""
    runs_with_batches: set[str] = set()
    receipt_by_run: dict[str, str] = {}
    for blob in universal_blobs:
        name = str(blob.name)
        if not name.startswith(PREP_PREFIX):
            continue
        matched = runs_named([name])
        if not matched:
            continue
        run = next(iter(matched))
        rest = name.removeprefix(f'{PREP_PREFIX}{run}/')
        if BATCH_RE.match(rest):
            runs_with_batches.add(run)
        elif rest == 'prep/immutable_receipt.json':
            receipt_by_run[run] = name
    return sorted(path for run, path in receipt_by_run.items() if run in runs_with_batches)


def model_metadata_paths(universal_blobs: Iterable[Any]) -> list[str]:
    """Return universal/<model>/metadata_*.json paths outside target prep/sequence families."""
    excluded_top = {'oof_forward_prep_v2', 'canonical_adjusted_v4', 'canonical_adjusted_v5',
                    'canonical_adjusted_v6', 'sequence_long'}
    paths: list[str] = []
    for blob in universal_blobs:
        name = str(blob.name)
        match = MODEL_METADATA_RE.match(name)
        if match and match.group(1) not in excluded_top:
            paths.append(name)
    return sorted(paths)


def canonical_manifest_paths(universal_blobs: Iterable[Any]) -> list[str]:
    return sorted(
        str(b.name) for b in universal_blobs
        if str(b.name).startswith('universal/canonical_adjusted')
        and str(b.name).endswith('/prep/manifest.json')
    )


def list_json_paths(bucket, prefix: str, *, suffix: str = '.json') -> list[str]:
    return sorted(str(b.name) for b in bucket.list_blobs(prefix=prefix) if str(b.name).endswith(suffix))


def list_single_depth_paths(bucket, prefix: str, filename: str) -> list[str]:
    """List strictly single-depth <prefix><id>/<filename> objects (never deeper nested files)."""
    norm_prefix = prefix if prefix.endswith('/') else f'{prefix}/'
    out: list[str] = []
    for blob in bucket.list_blobs(prefix=norm_prefix):
        name = str(blob.name)
        if not name.startswith(norm_prefix):
            continue
        parts = name.removeprefix(norm_prefix).split('/')
        if len(parts) == 2 and parts[0] and parts[1] == filename:
            out.append(name)
    return sorted(out)


def check_soft_delete_precondition(bucket) -> int:
    """Reload bucket metadata and require >=7d soft-delete retention before any delete."""
    bucket.reload()
    policy = getattr(bucket, 'soft_delete_policy', None)
    retention = getattr(policy, 'retention_duration_seconds', None) if policy is not None else None
    if isinstance(retention, bool) or not isinstance(retention, int) or retention < MIN_SOFT_DELETE_RETENTION_SECONDS:
        raise RuntimeError(
            f'soft_delete_retention_insufficient:got={retention},min={MIN_SOFT_DELETE_RETENTION_SECONDS}'
        )
    return retention


def check_monthly_training_freeze(bucket, *, max_workers: int = 1) -> int:
    """Refuse --execute if any walk_forward/oof_cohorts/<id>/dispatch.json has status=='spawned'."""
    dispatch_paths = list_single_depth_paths(bucket, COHORT_PREFIX, 'dispatch.json')
    texts = download_texts(bucket, dispatch_paths, max_workers=max_workers)
    active: list[str] = []
    for path, raw in zip(dispatch_paths, texts):
        payload = json.loads(raw.lstrip('\ufeff'))
        if not isinstance(payload, dict):
            raise ValueError(f'cohort_dispatch_not_object:{path}')
        if payload.get('status') == 'spawned':
            active.append(path)
    if active:
        raise RuntimeError(f'monthly_training_freeze_active:{",".join(active)}')
    return len(dispatch_paths)


def load_expected_candidates(path: Path) -> tuple[set[tuple[str, int]], str]:
    """Load and validate an approved candidates.json file; return ({(name, generation)}, sha256)."""
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    parsed = json.loads(raw.decode('utf-8'))
    if not isinstance(parsed, list):
        raise ValueError('expect_candidates_not_list')
    expected: set[tuple[str, int]] = set()
    for item in parsed:
        if not isinstance(item, dict):
            raise ValueError('expect_candidates_item_not_object')
        name = item.get('name')
        generation = item.get('generation')
        if not isinstance(name, str) or not name or isinstance(generation, bool) or not isinstance(generation, int):
            raise ValueError('expect_candidates_item_invalid')
        pair = (name, generation)
        if pair in expected:
            raise ValueError('expect_candidates_duplicate_entry')
        expected.add(pair)
    return expected, digest


def verify_expected_candidates(candidate_blobs: Iterable[Any], expected: set[tuple[str, int]]) -> None:
    """Require recomputed {(name, generation)} to exactly equal the approved candidate set."""
    blobs_list = list(candidate_blobs)
    actual = {(str(b.name), int(b.generation)) for b in blobs_list}
    if len(actual) != len(blobs_list) or actual != expected:
        raise RuntimeError(
            f'execute_candidates_mismatch:missing={len(expected - actual)},unexpected={len(actual - expected)}'
        )


def write_execute_receipt(
    out_dir: Path,
    *,
    started_at: str,
    finished_at: str,
    planned_count: int,
    executed: dict[str, Any],
    expect_candidates_sha256: str,
    soft_delete_retention_seconds: int,
) -> str:
    """Write bucket-name-free execute_receipt.json into out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    receipt = {
        'started_at': started_at,
        'finished_at': finished_at,
        'planned_count': planned_count,
        'deleted_objects': executed['deleted_objects'],
        'failed': executed['failed'],
        'expect_candidates_sha256': expect_candidates_sha256,
        'soft_delete_retention_seconds': soft_delete_retention_seconds,
    }
    receipt_path = out_dir / 'execute_receipt.json'
    receipt_path.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    return str(receipt_path)


def _compute_latest_runs(
    runs: dict[str, tuple[str, str, list[tuple[str, Any]]]],
    *,
    sequence_daily_keep: int = SEQUENCE_DAILY_LATEST_KEEP,
    manifest_texts: dict[str, str] | None = None,
) -> set[str]:
    """Compute D2 rule 2 'latest' protected runs from manifest blobs (fail-closed on read error)."""
    canonical_groups: dict[tuple[str, tuple[str, bool, bool]], list[tuple[str, str, str]]] = {}
    sequence_daily: list[tuple[str, str, str]] = []
    cache = manifest_texts or {}
    for run_key, (family, run_name, items) in sorted(runs.items()):
        if family in CANONICAL_FAMILIES:
            manifest_blob = next((b for rest, b in items if rest == 'prep/manifest.json'), None)
            if manifest_blob is None:
                continue
            raw_text = cache[str(manifest_blob.name)] if str(manifest_blob.name) in cache else manifest_blob.download_as_text()
            manifest = json.loads(raw_text.lstrip('\ufeff'))
            if manifest.get('status') != 'ready':
                continue
            signal_max = str(manifest.get('signal_date_max') or '')[:10]
            created_at = str(manifest.get('created_at') or '')
            group_key = (family, canonical_suffix_group(run_name))
            canonical_groups.setdefault(group_key, []).append((signal_max, created_at, run_key))
        elif family == SEQUENCE_FAMILY and not is_training_sequence_run(family, run_name):
            manifest_blob = next((b for rest, b in items if rest == 'prep/sequence_manifest.json'), None)
            if manifest_blob is None:
                continue
            raw_text = cache[str(manifest_blob.name)] if str(manifest_blob.name) in cache else manifest_blob.download_as_text()
            manifest = json.loads(raw_text.lstrip('\ufeff'))
            if manifest.get('status') != 'ready':
                continue
            date_max = str((manifest.get('summary') or {}).get('date_max') or '')[:10]
            created_at = str(manifest.get('created_at') or '')
            sequence_daily.append((date_max, created_at, run_key))

    latest: set[str] = set()
    for group_items in canonical_groups.values():
        latest.add(max(group_items)[2])
    for _, _, run_key in sorted(sequence_daily, reverse=True)[:sequence_daily_keep]:
        latest.add(run_key)
    return latest


def plan(
    blobs: Iterable[Any],
    referenced: dict[str, set[str]],
    today: date,
    keep_days: int,
    *,
    sequence_daily_keep: int = SEQUENCE_DAILY_LATEST_KEEP,
    manifest_texts: dict[str, str] | None = None,
) -> dict:
    """Group allow-listed universal runs, apply the 6 D2 retention rules, and return plan."""
    if keep_days < MIN_KEEP_DAYS:
        raise ValueError('universal_keep_days_too_small')
    cutoff = today - timedelta(days=keep_days)
    all_blobs = list(blobs)
    runs: dict[str, tuple[str, str, list[tuple[str, Any]]]] = {}
    for blob in all_blobs:
        parsed = parse_family_and_run(str(blob.name))
        if parsed is None:
            continue
        family, run_name, rest = parsed
        run_key = f'{family}/{run_name}'
        if run_key not in runs:
            runs[run_key] = (family, run_name, [])
        runs[run_key][2].append((rest, blob))

    latest_runs = _compute_latest_runs(
        runs, sequence_daily_keep=sequence_daily_keep, manifest_texts=manifest_texts
    )

    kept: dict[str, list[str]] = {}
    candidates: dict[str, list[Any]] = {}
    for run_key, (family, run_name, items) in sorted(runs.items()):
        day = run_date(family, run_name)
        reasons = [name for name, refs in referenced.items() if run_key in refs]
        if run_key in latest_runs:
            reasons.append('latest')
        if is_training_sequence_run(family, run_name):
            reasons.append('training')
        if day is None:
            reasons.append('undated')
        elif day >= cutoff or max((created_date(b) or day for _, b in items), default=day) >= cutoff:
            reasons.append('recent')
        if any(getattr(b, 'temporary_hold', False) or getattr(b, 'event_based_hold', False) for _, b in items):
            reasons.append('hold')
        if reasons:
            kept[run_key] = reasons
            continue
        batches = [
            b for rest, b in items
            if BATCH_RE.match(rest) and CANDIDATE_RE.match(str(b.name))
        ]
        if batches:
            candidates[run_key] = sorted(batches, key=lambda b: str(b.name))

    candidate_blobs = [b for bs in candidates.values() for b in bs]
    candidate_names = {str(b.name) for b in candidate_blobs}
    protected_blobs = sorted(
        (b for b in all_blobs if str(b.name) not in candidate_names),
        key=lambda b: str(b.name),
    )

    by_reason: dict[str, int] = {}
    for reasons in kept.values():
        for reason in reasons:
            by_reason[reason] = by_reason.get(reason, 0) + 1

    run_keys = set(runs)
    return {
        'cutoff_date': cutoff.isoformat(),
        'runs_total': len(runs),
        'runs_kept': len(kept),
        'kept_by_reason': dict(sorted(by_reason.items())),
        'referenced_runs_missing': {
            k: sorted(v - run_keys) for k, v in sorted(referenced.items()) if v - run_keys
        },
        'candidate_runs': {
            run_key: {'objects': len(bs), 'bytes': sum(int(b.size or 0) for b in bs)}
            for run_key, bs in sorted(candidates.items())
        },
        'candidate_objects': len(candidate_blobs),
        'candidate_gb': round(sum(int(b.size or 0) for b in candidate_blobs) / 1e9, 2),
        'protected_objects': len(protected_blobs),
        '_blobs': candidate_blobs,
        '_protected_blobs': protected_blobs,
    }


def write_snapshots(out_dir: Path, candidate_blobs: Iterable[Any], protected_blobs: Iterable[Any]) -> dict[str, str]:
    """Write local candidate list and protected-set snapshot (no bucket names)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    candidates_payload = [
        {
            'name': str(b.name),
            'generation': b.generation,
            'size': int(b.size or 0),
            'md5Hash': getattr(b, 'md5_hash', None),
        }
        for b in sorted(candidate_blobs, key=lambda x: str(x.name))
    ]
    protected_payload = [
        {
            'name': str(b.name),
            'generation': b.generation,
            'size': int(b.size or 0),
        }
        for b in sorted(protected_blobs, key=lambda x: str(x.name))
    ]
    cand_path = out_dir / 'candidates.json'
    prot_path = out_dir / 'protected_snapshot.json'
    cand_path.write_text(json.dumps(candidates_payload, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    prot_path.write_text(json.dumps(protected_payload, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    return {'candidates': str(cand_path), 'protected_snapshot': str(prot_path)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--keep-days', type=int, default=DEFAULT_KEEP_DAYS)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--confirm', default='')
    parser.add_argument('--expect-candidates', default=None)
    parser.add_argument('--out-dir', default=None)
    parser.add_argument('--workers', type=int, default=8)
    args = parser.parse_args(argv)
    if args.execute:
        if args.confirm != CONFIRM_PHRASE:
            parser.error(f'--execute requires --confirm {CONFIRM_PHRASE}')
        if not args.expect_candidates:
            parser.error('--execute requires --expect-candidates <candidates.json>')
        if not args.out_dir:
            parser.error('--execute requires --out-dir <dir>')

    from services.d1_domain_client import D1DataDomain, DomainD1Client
    from services.walk_forward_retrain import _get_bucket

    bucket = _get_bucket()
    if bucket is None:
        raise SystemExit('gcs_bucket_unavailable')

    expected_candidates: set[tuple[str, int]] | None = None
    expect_sha256: str | None = None
    if args.execute:
        expected_candidates, expect_sha256 = load_expected_candidates(Path(args.expect_candidates))

    # require_specific: never fall back to the legacy DB, which could answer with stale tables.
    learning = DomainD1Client(D1DataDomain.LEARNING, require_specific=True)
    d1_runs, d1_cohort_manifests = d1_refs(learning.query)

    universal_blobs = list(bucket.list_blobs(prefix=UNIVERSAL_PREFIX))
    canonical_manifests = canonical_manifest_paths(universal_blobs)
    prep_receipts = active_prep_receipt_paths(universal_blobs)
    model_metas = model_metadata_paths(universal_blobs)
    forward_ext_manifests = list_json_paths(
        bucket, 'walk_forward/oof_forward_extensions/', suffix='/manifest.json'
    )
    gcs_cohort_manifests = list_single_depth_paths(bucket, COHORT_PREFIX, 'manifest.json')
    cohort_manifests = sorted(
        {_strip_bucket_uri(bucket, p) for p in d1_cohort_manifests} | set(gcs_cohort_manifests)
    )
    r33_candidates = list_json_paths(bucket, 'r33/monthly_candidates/', suffix='.json')
    research_ab_files = list_json_paths(bucket, 'research_ab/', suffix='.json')

    workers = max(1, int(args.workers))
    canonical_texts = dict(zip(
        canonical_manifests,
        download_texts(bucket, canonical_manifests, max_workers=workers),
    ))
    referenced = {
        'repo': repo_refs(),
        'd1': d1_runs,
        'canonical_manifest': target_runs_named(canonical_texts.values(), sequence_only=True),
        'prep_receipt': manifest_refs(bucket, prep_receipts, max_workers=workers),
        'forward_extension_manifest': manifest_refs(bucket, forward_ext_manifests, max_workers=workers),
        'cohort_manifest': manifest_refs(bucket, cohort_manifests, max_workers=workers),
        'r33_monthly_candidates': manifest_refs(bucket, r33_candidates, max_workers=workers),
        'research_ab': manifest_refs(bucket, research_ab_files, max_workers=workers),
        'model_metadata': manifest_refs(bucket, model_metas, max_workers=workers),
    }

    today = (datetime.now(timezone.utc) + timedelta(hours=8)).date()
    report = plan(universal_blobs, referenced, today, args.keep_days, manifest_texts=canonical_texts)
    candidate_blobs = report.pop('_blobs')
    protected_blobs = report.pop('_protected_blobs')
    report['manifests_read'] = {
        'canonical': len(canonical_manifests),
        'prep_receipt': len(prep_receipts),
        'forward_extension': len(forward_ext_manifests),
        'cohort': len(cohort_manifests),
        'cohort_d1': len(d1_cohort_manifests),
        'cohort_gcs': len(gcs_cohort_manifests),
        'r33_monthly_candidates': len(r33_candidates),
        'research_ab': len(research_ab_files),
        'model_metadata': len(model_metas),
    }
    if args.execute:
        assert expected_candidates is not None and expect_sha256 is not None
        verify_expected_candidates(candidate_blobs, expected_candidates)
        retention_seconds = check_soft_delete_precondition(bucket)
        check_monthly_training_freeze(bucket, max_workers=workers)
        out_dir = Path(args.out_dir)
        report['snapshots_written'] = write_snapshots(out_dir, candidate_blobs, protected_blobs)
        started_at = datetime.now(timezone.utc).isoformat()
        executed = execute(candidate_blobs)
        finished_at = datetime.now(timezone.utc).isoformat()
        report['executed'] = executed
        report['soft_delete_retention_seconds'] = retention_seconds
        report['execute_receipt'] = write_execute_receipt(
            out_dir,
            started_at=started_at,
            finished_at=finished_at,
            planned_count=len(candidate_blobs),
            executed=executed,
            expect_candidates_sha256=expect_sha256,
            soft_delete_retention_seconds=retention_seconds,
        )
    elif args.out_dir:
        report['snapshots_written'] = write_snapshots(Path(args.out_dir), candidate_blobs, protected_blobs)
    print(json.dumps(report, sort_keys=True))
    return 1 if report.get('executed', {}).get('failed') else 0


if __name__ == '__main__':
    raise SystemExit(main())
