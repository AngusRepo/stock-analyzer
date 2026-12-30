"""Daily OOF prep retention in GCS. Dry-run by default; --execute needs a separate Wei go.

Every trading day writes a full prep run (about 0.93 GB) under universal/oof_forward_prep_v2/<run>/.
Readers use the same day's run, or a run something else names. A run is kept when any of these hold:
  - its name date or its newest object's creation date is within --keep-days (default 90, min 30),
    so a backfill written today under an old business date stays,
  - a repo pin file names it (active8_feature_sources.json and the other services/*.json pins),
  - a canonical_adjusted*/**/prep/manifest.json names it as its source (TimeXer training and forward
    extension read the source shards through that field),
  - a learning-db path column or a cohort manifest (D1 or GCS walk_forward/oof_cohorts/*/manifest.json)
    names it,
  - it is a `-pit-<version>` sibling (services/pit_daily_sources.py) of any referenced run,
  - any of its objects carries a hold, or its name does not start with YYYY-MM-DD-.

Only prep/batch_<n>.npz shards of the other runs are deleted; the receipt, feature names and cleaning
reports stay as lineage. The receipt still says ready, so rerunning prep into the same prefix fails its
checksum check; a rebuild needs a new prefix.

Before --execute deletes anything, it enforces parity guards with gcs_universal_retention.py plus the
per-run blast-radius cap:
  - exact {(name, generation)} match against --expect-candidates (previous dry-run snapshot),
  - per-run cap <= 60 runs AND <= 60 GB (hard ceiling; CLI flags may only lower it),
  - bucket soft-delete retention >= 604800 seconds (7 days, reloaded live),
  - monthly-training freeze guard (shared with gcs_universal_retention.py): every
    walk_forward/oof_cohorts/*/dispatch.json and walk_forward/oof_cohorts/*/full_fit/<YYYY-MM-DD>.json
    must be in an allowlisted terminal status (terminal_*, failed, external_abandoned, completed),
    except stale non-terminal records last updated > 14 days ago which are logged in the receipt,
and writes bucket-name-free execute_receipt.json into --out-dir.

If any reference source is unreadable or returns 0 entries, or any precondition cannot be verified,
nothing is deleted (fail-closed). Exit status is 1 when any planned delete failed.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

_REAL_DATETIME = datetime
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any, Callable, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

CONFIRM_PHRASE = 'delete-unreferenced-oof-prep-batches'
PREFIX = 'universal/oof_forward_prep_v2/'
CANONICAL_PREFIX = 'universal/canonical_adjusted'
COHORT_PREFIX = 'walk_forward/oof_cohorts/'
DEFAULT_KEEP_DAYS = 90
MIN_KEEP_DAYS = 30
MAX_KEEP_DAYS = 3650
MIN_SOFT_DELETE_RETENTION_SECONDS = 604800
MAX_CANDIDATE_RUNS = 60
MAX_CANDIDATE_BYTES = 60_000_000_000
STALE_FREEZE_DAYS = 14
KV_CONFIG_KEY = 'ops:gcs_prep_retention'
ALLOWED_KV_KEYS = frozenset({'keep_days', 'dry_run'})
GCS_RECEIPT_PREFIX = 'ops/gcs_prep_retention/runs/'
APPROVED_CANDIDATES_MAX_AGE_DAYS = 14
APPROVED_CANDIDATES_GCS_PATH_RE = re.compile(
    r'^ops/gcs_prep_retention/runs/([A-Za-z0-9][A-Za-z0-9._-]*)/dry_run_candidates\.json$'
)
D1_NON_EMPTY_TABLES = (
    'dataset_snapshots',
    'active8_oof_date_eligibility',
    'active8_oof_fold_artifacts',
    'model_artifact_registry',
)
REQUIRED_PIN_FILES = ('active8_feature_sources.json',)
TERMINAL_FREEZE_STATUSES = frozenset({'failed', 'external_abandoned', 'completed'})
FREEZE_TIMESTAMP_KEYS = (
    'updated_at',
    'last_updated_at',
    'dispatched_at',
    'spawned_at',
    'requested_at',
    'started_at',
    'created_at',
)

RUN_RE = re.compile(r'universal/oof_forward_prep_v2/([A-Za-z0-9._-]+)')
DATE_RE = re.compile(r'^(\d{4}-\d{2}-\d{2})(?:-|$)')
BATCH_RE = re.compile(r'^prep/batch_\d+\.npz$')
FULL_FIT_RECEIPT_RE = re.compile(
    r'^walk_forward/oof_cohorts/[^/]+/full_fit/\d{4}-\d{2}-\d{2}\.json$'
)
PIN_DIR = Path(__file__).resolve().parents[1] / 'services'
# learning-db columns that hold GCS paths or path-bearing JSON
D1_PATH_COLUMNS = {
    'active8_oof_cohorts': ('artifact_manifest_path',),
    'active8_oof_fold_artifacts': ('artifact_path',),
    'active8_oof_materialized_artifacts': ('artifact_path',),
    'active8_oof_materialized_artifact_history': ('artifact_path',),
    'active8_oof_date_eligibility': ('evidence_artifact_path',),
    'dataset_snapshots': ('gcs_uri', 'metadata_json'),
    'model_artifact_registry': ('artifact_path', 'metadata_path', 'training_manifest_path',
                                'offline_evidence_json', 'live_evidence_json'),
    'expected_return_artifact_payloads': ('source_artifact_path', 'artifact_json'),
    'active8_ensemble_artifacts_v1': ('archive_uri', 'payload_json', 'validation_json'),
    'active8_ensemble_validation_attempts_v1': ('receipt_json',),
    'active8_oof_retention_ledger': ('archive_path',),
    'active8_oof_forward_extension_coverage': ('extension_manifest_path',),
}

Query = Callable[[str, list[Any]], list[dict]]


class PrepRetentionError(RuntimeError):
    """Named fail-closed stop; zero objects were deleted unless explicitly noted."""


class DeletionCapExceededError(PrepRetentionError):
    """Candidate set exceeds the per-run cap (60 runs or 60 GB); zero objects were deleted."""

    def __init__(
        self,
        *,
        candidate_runs: int,
        max_runs: int,
        candidate_bytes: int,
        max_bytes: int,
    ) -> None:
        self.candidate_runs = candidate_runs
        self.max_runs = max_runs
        self.candidate_bytes = candidate_bytes
        self.max_bytes = max_bytes
        self.candidate_gb = round(candidate_bytes / 1e9, 2)
        self.max_gb = round(max_bytes / 1e9, 2)
        super().__init__(
            f'prep_deletion_cap_exceeded:runs={candidate_runs}/{max_runs},'
            f'gb={self.candidate_gb}/{self.max_gb}'
        )


def runs_named(texts: Iterable[str]) -> set[str]:
    return {m for t in texts if t for m in RUN_RE.findall(t)}


def run_date(run: str) -> date | None:
    match = DATE_RE.match(run)
    try:
        return date.fromisoformat(match.group(1)) if match else None
    except ValueError:
        return None


def created_date(blob) -> date | None:
    created = getattr(blob, 'time_created', None)
    return (created.astimezone(timezone.utc) + timedelta(hours=8)).date() if created else None


def _strip_bucket_uri(bucket, path: str) -> str:
    prefix = f'gs://{bucket.name}/'
    return path.removeprefix(prefix)


def _pit_base_run(run: str) -> str | None:
    """Return base run name for `<base>-pit-<version>` siblings (pit_daily_sources.py:32)."""
    base, sep, version = run.partition('-pit-')
    if sep == '-pit-' and base and version:
        return base
    return None


def pin_refs(
    pin_dir: Path = PIN_DIR,
    *,
    required_files: Iterable[str] = REQUIRED_PIN_FILES,
) -> set[str]:
    """Read repo pin JSON files under pin_dir; fail-closed if dir or required pin is missing/unreadable."""
    if not pin_dir.is_dir():
        raise PrepRetentionError(f'pin_dir_missing:{pin_dir}')
    for required in required_files:
        if not (pin_dir / required).is_file():
            raise PrepRetentionError(f'pin_file_missing:{required}')
    paths = sorted(pin_dir.glob('*.json'))
    if not paths:
        raise PrepRetentionError('pin_dir_empty')
    texts: list[str] = []
    for path in paths:
        raw = path.read_text(encoding='utf-8')
        # Parse JSON so a truncated/corrupt pin file fails closed instead of silently missing pins.
        json.loads(raw.lstrip('\ufeff'))
        texts.append(raw)
    return runs_named(texts)


def d1_refs(query: Query) -> tuple[set[str], list[str]]:
    """Runs named in learning-db path columns, plus the cohort manifest paths to read."""
    texts, manifests = [], []
    for table, columns in D1_PATH_COLUMNS.items():
        for column in columns:
            rows = query(f"SELECT {column} v FROM {table} WHERE instr({column}, ?) > 0", ['oof_forward_prep_v2/'])
            texts += [str(r['v']) for r in rows]
    for row in query("SELECT artifact_manifest_path v FROM active8_oof_cohorts WHERE artifact_manifest_path IS NOT NULL", []):
        manifests.append(str(row['v']))
    return runs_named(texts), manifests


def d1_refs_detailed(query: Query) -> tuple[set[str], list[str], dict[str, int]]:
    """Scan all learning-db path columns, verify the 4 non-empty D1 tables, and count per-table hits."""
    for table in D1_NON_EMPTY_TABLES:
        probe = query(f'SELECT 1 AS ok FROM {table} LIMIT 1', [])
        if not probe:
            raise PrepRetentionError(f'reference_source_empty:d1:{table}')
    texts: list[str] = []
    manifests: list[str] = []
    table_hits: dict[str, int] = {}
    for table, columns in D1_PATH_COLUMNS.items():
        hits = 0
        for column in columns:
            rows = query(f"SELECT {column} v FROM {table} WHERE instr({column}, ?) > 0", ['oof_forward_prep_v2/'])
            hits += len(rows)
            texts += [str(r['v']) for r in rows]
        table_hits[table] = hits
    for row in query("SELECT artifact_manifest_path v FROM active8_oof_cohorts WHERE artifact_manifest_path IS NOT NULL", []):
        manifests.append(str(row['v']))
    return runs_named(texts), manifests, table_hits


def manifest_refs(bucket, paths: Iterable[str]) -> set[str]:
    """Runs named in the given manifests; a missing or unreadable manifest raises."""
    return runs_named(bucket.blob(_strip_bucket_uri(bucket, p)).download_as_text() for p in paths)


def canonical_manifests(bucket) -> list[str]:
    return [b.name for b in bucket.list_blobs(prefix=CANONICAL_PREFIX, match_glob='**/prep/manifest.json')]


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


def collect_references(
    bucket,
    query: Query,
    *,
    pin_dir: Path = PIN_DIR,
    required_pin_files: Iterable[str] = REQUIRED_PIN_FILES,
) -> tuple[dict[str, set[str]], dict[str, int]]:
    """Load all reference sources (repo pins, D1, canonical manifests, D1+GCS cohort manifests).

    Fail-closed if any source is unreadable OR if pins, D1 active8_oof_cohorts manifests,
    any of the 4 non-empty D1 tables, canonical manifests, or GCS cohort manifests return
    0 entries (prevents silent empty-listing mass deletion).
    """
    pins = pin_refs(pin_dir=pin_dir, required_files=required_pin_files)
    if not pins:
        raise PrepRetentionError('reference_source_empty:pin')
    d1_runs, d1_cohort_manifests, d1_table_hits = d1_refs_detailed(query)
    if not d1_cohort_manifests:
        raise PrepRetentionError('reference_source_empty:d1')
    canonical = canonical_manifests(bucket)
    if not canonical:
        raise PrepRetentionError('reference_source_empty:canonical_manifest')
    gcs_cohorts = list_single_depth_paths(bucket, COHORT_PREFIX, 'manifest.json')
    if not gcs_cohorts:
        raise PrepRetentionError('reference_source_empty:gcs_cohort_manifest')
    cohort_manifests = sorted(
        {_strip_bucket_uri(bucket, p) for p in d1_cohort_manifests} | set(gcs_cohorts)
    )
    referenced = {
        'pin': pins,
        'canonical_manifest': manifest_refs(bucket, canonical),
        'd1': d1_runs,
        'cohort_manifest': manifest_refs(bucket, cohort_manifests),
    }
    counts: dict[str, Any] = {
        'canonical': len(canonical),
        'cohort': len(cohort_manifests),
        'cohort_d1': len(d1_cohort_manifests),
        'cohort_gcs': len(gcs_cohorts),
        'd1_table_hits': d1_table_hits,
    }
    return referenced, counts


def check_deletion_cap(
    report: dict[str, Any],
    *,
    max_runs: int = MAX_CANDIDATE_RUNS,
    max_bytes: int = MAX_CANDIDATE_BYTES,
) -> None:
    """Abort (delete 0) if planned deletions exceed max_runs or max_bytes.

    Hard ceiling is MAX_CANDIDATE_RUNS (60) and MAX_CANDIDATE_BYTES (60 GB); callers
    may pass stricter (lower) limits, never higher than the hard ceiling.
    """
    if isinstance(max_runs, bool) or not isinstance(max_runs, int) or not (1 <= max_runs <= MAX_CANDIDATE_RUNS):
        raise ValueError(f'max_runs_out_of_bounds:got={max_runs},max={MAX_CANDIDATE_RUNS}')
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or not (1 <= max_bytes <= MAX_CANDIDATE_BYTES):
        raise ValueError(f'max_bytes_out_of_bounds:got={max_bytes},max={MAX_CANDIDATE_BYTES}')
    candidate_runs = report.get('candidate_runs') or {}
    run_count = len(candidate_runs)
    total_bytes = sum(int(entry.get('bytes') or 0) for entry in candidate_runs.values())
    if run_count > max_runs or total_bytes > max_bytes:
        raise DeletionCapExceededError(
            candidate_runs=run_count,
            max_runs=max_runs,
            candidate_bytes=total_bytes,
            max_bytes=max_bytes,
        )


def check_soft_delete_precondition(bucket) -> int:
    """Reload bucket metadata and require >=7d soft-delete retention before any delete."""
    try:
        bucket.reload()
    except Exception as exc:  # noqa: BLE001
        status_code = getattr(exc, 'code', None) or getattr(exc, 'status_code', None)
        if status_code == 403 or type(exc).__name__ == 'Forbidden' or '403' in str(exc):
            # Never leak GCP 403 raw message (embeds runtime SA email & bucket name) into callbacks/logs.
            raise PrepRetentionError('soft_delete_policy_unreadable') from None
        raise
    policy = getattr(bucket, 'soft_delete_policy', None)
    retention = getattr(policy, 'retention_duration_seconds', None) if policy is not None else None
    if isinstance(retention, bool) or not isinstance(retention, int) or retention < MIN_SOFT_DELETE_RETENTION_SECONDS:
        raise PrepRetentionError(
            f'soft_delete_retention_insufficient:got={retention},min={MIN_SOFT_DELETE_RETENTION_SECONDS}'
        )
    return retention


def is_terminal_training_status(status: Any) -> bool:
    """Allowlist ONLY completed/terminal statuses; any other/missing status is treated as active."""
    if not isinstance(status, str):
        return False
    norm = status.strip()
    return norm in TERMINAL_FREEZE_STATUSES or norm.startswith('terminal_')


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith('Z'):
        text = text[:-1] + '+00:00'
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_utc_datetime(val: Any) -> datetime | None:
    if isinstance(val, _REAL_DATETIME):
        return val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
    return _parse_iso_utc(val)


def _extract_freeze_started_at(payload: dict[str, Any], blob: Any) -> datetime | None:
    """Return the latest (most recent) update/activity timestamp across payload keys and GCS blob metadata.

    Fail-closed toward recent activity: taking max() across JSON timestamps (`updated_at`,
    `dispatched_at`, ...) and GCS object metadata (`blob.updated`, `blob.time_created`)
    guarantees that a record created >14d ago but updated within 14d still blocks deletion,
    while genuinely abandoned `spawned` records whose last update is >14d ago do not block.
    """
    candidates: list[datetime] = []
    for key in FREEZE_TIMESTAMP_KEYS:
        parsed = _parse_iso_utc(payload.get(key))
        if parsed is not None:
            candidates.append(parsed)
    for attr in ('updated', 'time_created'):
        parsed = _to_utc_datetime(getattr(blob, attr, None))
        if parsed is not None:
            candidates.append(parsed)
    return max(candidates) if candidates else None


def check_monthly_training_freeze(
    bucket,
    *,
    max_workers: int = 1,
    now: datetime | None = None,
    stale_days: int = STALE_FREEZE_DAYS,
) -> dict[str, Any]:
    """Shared freeze guard for prep & universal retention (fail-closed terminal allowlist).

    Inspects:
      - walk_forward/oof_cohorts/<id>/dispatch.json
      - walk_forward/oof_cohorts/<id>/full_fit/<YYYY-MM-DD>.json

    Any record whose status is NOT allowlisted (`terminal_*`, `failed`, `external_abandoned`,
    `completed`) blocks deletion — including Colab `external_requested`, Modal `dispatching`,
    `spawned`, `full_fit` ending in `blocked` (routers/walk_forward.py:1705, intentionally
    pausing that month's cleanup with an alert as the safe direction), or missing/unknown
    status — UNLESS its latest update timestamp (max across JSON timestamp keys and GCS
    `blob.updated`/`time_created`) is strictly older than `stale_days` (default 14d),
    in which case it is ignored and recorded in `stale_ignored` for the deletion receipt.
    """
    clock = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    stale_cutoff = timedelta(days=stale_days)
    cohort_blobs = list(bucket.list_blobs(prefix=COHORT_PREFIX))

    dispatch_blobs: dict[str, Any] = {}
    full_fit_blobs: dict[str, Any] = {}
    for blob in cohort_blobs:
        name = str(blob.name)
        if not name.startswith(COHORT_PREFIX):
            continue
        parts = name.removeprefix(COHORT_PREFIX).split('/')
        if len(parts) == 2 and parts[0] and parts[1] == 'dispatch.json':
            dispatch_blobs[name] = blob
        elif FULL_FIT_RECEIPT_RE.match(name):
            full_fit_blobs[name] = blob

    if cohort_blobs and not dispatch_blobs:
        raise PrepRetentionError('monthly_training_freeze_dispatches_missing')

    targets = sorted(dispatch_blobs) + sorted(full_fit_blobs)
    blob_by_path = {**dispatch_blobs, **full_fit_blobs}

    def _read_one(path: str) -> str:
        return bucket.blob(path).download_as_text()

    if max_workers <= 1 or len(targets) <= 4:
        texts = [_read_one(p) for p in targets]
    else:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = [pool.submit(_read_one, p) for p in targets]
            texts = [f.result() for f in futures]

    active: list[str] = []
    stale_ignored: list[dict[str, Any]] = []
    for path, raw in zip(targets, texts):
        payload = json.loads(raw.lstrip('\ufeff'))
        if not isinstance(payload, dict):
            raise PrepRetentionError(f'cohort_dispatch_not_object:{path}')
        status = payload.get('status')
        if is_terminal_training_status(status):
            continue
        started_at = _extract_freeze_started_at(payload, blob_by_path[path])
        if started_at is not None and (clock - started_at) > stale_cutoff:
            age_days = round((clock - started_at).total_seconds() / 86400.0, 1)
            stale_ignored.append({
                'path': path,
                'status': str(status) if status is not None else None,
                'updated_at': started_at.isoformat(),
                'started_at': started_at.isoformat(),
                'age_days': age_days,
            })
            continue
        active.append(f'{path}({status!r})')

    if active:
        raise PrepRetentionError(f'monthly_training_freeze_active:{",".join(active)}')
    return {
        'checked_dispatches': len(dispatch_blobs),
        'checked_full_fit': len(full_fit_blobs),
        'stale_ignored': stale_ignored,
    }


def build_candidates_payload(candidate_blobs: Iterable[Any]) -> list[dict[str, Any]]:
    """Build bucket-name-free candidates.json payload."""
    return [
        {
            'name': str(b.name),
            'generation': int(b.generation),
            'size': int(b.size or 0),
            'md5Hash': getattr(b, 'md5_hash', None),
        }
        for b in sorted(candidate_blobs, key=lambda x: str(x.name))
    ]


def build_protected_payload(protected_blobs: Iterable[Any]) -> list[dict[str, Any]]:
    """Build bucket-name-free protected_snapshot.json payload."""
    return [
        {
            'name': str(b.name),
            'generation': int(b.generation),
            'size': int(b.size or 0),
        }
        for b in sorted(protected_blobs, key=lambda x: str(x.name))
    ]


def parse_expected_candidates(raw: bytes) -> tuple[set[tuple[str, int]], str]:
    """Validate serialized candidates JSON bytes; return ({(name, generation)}, sha256)."""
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


def load_expected_candidates(path: Path) -> tuple[set[tuple[str, int]], str]:
    """Load and validate an approved candidates.json file; return ({(name, generation)}, sha256)."""
    return parse_expected_candidates(path.read_bytes())


def verify_expected_candidates(candidate_blobs: Iterable[Any], expected: set[tuple[str, int]]) -> None:
    """Require recomputed {(name, generation)} to exactly equal the approved dry-run candidate set."""
    blobs_list = list(candidate_blobs)
    actual = {(str(b.name), int(b.generation)) for b in blobs_list}
    if len(actual) != len(blobs_list) or actual != expected:
        raise PrepRetentionError(
            f'execute_candidates_mismatch:missing={len(expected - actual)},unexpected={len(actual - expected)}'
        )


def write_snapshots(out_dir: Path, candidate_blobs: Iterable[Any], protected_blobs: Iterable[Any]) -> dict[str, str]:
    """Write local candidate list and protected-set snapshot (no bucket names)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    cand_path = out_dir / 'candidates.json'
    prot_path = out_dir / 'protected_snapshot.json'
    cand_path.write_text(
        json.dumps(build_candidates_payload(candidate_blobs), indent=2, sort_keys=True) + '\n',
        encoding='utf-8',
    )
    prot_path.write_text(
        json.dumps(build_protected_payload(protected_blobs), indent=2, sort_keys=True) + '\n',
        encoding='utf-8',
    )
    return {'candidates': str(cand_path), 'protected_snapshot': str(prot_path)}


def build_execute_receipt(
    *,
    started_at: str,
    finished_at: str,
    planned_count: int,
    planned_runs: int,
    planned_gb: float,
    keep_days: int,
    executed: dict[str, Any],
    expect_candidates_sha256: str,
    soft_delete_retention_seconds: int,
    stale_ignored_dispatches: list[dict[str, Any]] | None = None,
    run_id: str | None = None,
    as_of_date: str | None = None,
    approved_dry_run_report_gcs_path: str | None = None,
) -> dict[str, Any]:
    """Build bucket-name-free execution receipt payload."""
    receipt: dict[str, Any] = {
        'started_at': started_at,
        'finished_at': finished_at,
        'keep_days': keep_days,
        'planned_count': planned_count,
        'planned_runs': planned_runs,
        'planned_gb': planned_gb,
        'deleted_objects': executed['deleted_objects'],
        'failed': executed['failed'],
        'expect_candidates_sha256': expect_candidates_sha256,
        'soft_delete_retention_seconds': soft_delete_retention_seconds,
        'stale_ignored_dispatches': list(stale_ignored_dispatches or []),
    }
    if run_id:
        receipt['run_id'] = run_id
    if as_of_date:
        receipt['as_of_date'] = as_of_date
    if approved_dry_run_report_gcs_path:
        receipt['approved_dry_run_report_gcs_path'] = approved_dry_run_report_gcs_path
    return receipt


def write_execute_receipt(out_dir: Path, receipt: dict[str, Any]) -> str:
    """Write bucket-name-free execute_receipt.json into out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = out_dir / 'execute_receipt.json'
    receipt_path.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    return str(receipt_path)


def resolve_kv_keep_days(reader: Callable[[str], str | None], *, key: str = KV_CONFIG_KEY) -> tuple[int | None, str]:
    """Resolve retention keep_days from KV (strict fail-safe to dry-run).

    Returns (keep_days, status):
      - (int, 'configured') when KV holds a valid integer keep_days in [30, 3650], no unknown keys,
        and dry_run (if present) is strictly boolean False
      - (int | None, 'kv_dry_run_enabled') when KV explicitly sets dry_run=True (preserves valid
        keep_days for dry-run list preview while never allowing execution)
      - (None, 'kv_keep_days_missing') when KV key or keep_days field is absent/null
      - (None, 'kv_dry_run_invalid') when dry_run key is present and not strictly boolean False/True
      - (None, 'kv_keep_days_invalid') when KV payload, unknown keys, or keep_days value is invalid
    Transport/HTTP errors from reader propagate (fail-closed).
    """
    raw = reader(key)
    if raw is None or not str(raw).strip():
        return None, 'kv_keep_days_missing'
    try:
        parsed = json.loads(str(raw).lstrip('\ufeff'))
    except json.JSONDecodeError:
        return None, 'kv_keep_days_invalid'
    dry_run_flag = False
    if isinstance(parsed, dict):
        unknown_keys = set(parsed) - ALLOWED_KV_KEYS
        if unknown_keys:
            return None, 'kv_keep_days_invalid'
        if 'dry_run' in parsed:
            dry_val = parsed['dry_run']
            if dry_val is True:
                dry_run_flag = True
            elif dry_val is not False:
                return None, 'kv_dry_run_invalid'
        value = parsed.get('keep_days')
        if value is None:
            return None, 'kv_dry_run_enabled' if dry_run_flag else 'kv_keep_days_missing'
    elif not isinstance(parsed, bool) and isinstance(parsed, int):
        value = parsed
    else:
        return None, 'kv_keep_days_invalid'
    if isinstance(value, bool) or not isinstance(value, int) or not (MIN_KEEP_DAYS <= value <= MAX_KEEP_DAYS):
        return None, 'kv_keep_days_invalid'
    if dry_run_flag:
        return value, 'kv_dry_run_enabled'
    return value, 'configured'


def plan(blobs: Iterable[Any], referenced: dict[str, set[str]], today: date, keep_days: int) -> dict:
    """Group prep objects by run; return kept runs by reason and the batch shards to delete."""
    if isinstance(keep_days, bool) or not isinstance(keep_days, int) or keep_days < MIN_KEEP_DAYS:
        raise ValueError('prep_keep_days_too_small')
    cutoff = today - timedelta(days=keep_days)
    all_blobs = list(blobs)
    runs: dict[str, list] = {}
    for blob in all_blobs:
        run, _, rest = str(blob.name).removeprefix(PREFIX).partition('/')
        if rest:
            runs.setdefault(run, []).append((rest, blob))
    kept: dict[str, list[str]] = {}
    candidates: dict[str, list] = {}
    for run, items in sorted(runs.items()):
        day = run_date(run)
        pit_base = _pit_base_run(run)
        reasons = [name for name, refs in referenced.items() if run in refs]
        if pit_base is not None:
            for name, refs in referenced.items():
                if pit_base in refs and name not in reasons:
                    reasons.append(f'{name}_pit_sibling')
        if day is None:
            reasons.append('undated')
        elif day >= cutoff or max((created_date(b) or day for _, b in items), default=day) >= cutoff:
            reasons.append('recent')
        if any(getattr(b, 'temporary_hold', False) or getattr(b, 'event_based_hold', False) for _, b in items):
            reasons.append('hold')
        if reasons:
            kept[run] = reasons
            continue
        batches = sorted((b for rest, b in items if BATCH_RE.match(rest)), key=lambda b: str(b.name))
        if batches:
            candidates[run] = batches
    candidate_blobs = [b for bs in candidates.values() for b in bs]
    candidate_names = {str(b.name) for b in candidate_blobs}
    protected_blobs = sorted(
        (b for b in all_blobs if str(b.name) not in candidate_names),
        key=lambda b: str(b.name),
    )
    candidate_bytes = sum(int(b.size or 0) for b in candidate_blobs)
    by_reason: dict[str, int] = {}
    for reasons in kept.values():
        for r in reasons:
            by_reason[r] = by_reason.get(r, 0) + 1
    return {
        'cutoff_date': cutoff.isoformat(),
        'runs_total': len(runs),
        'runs_kept': len(kept),
        'kept_by_reason': dict(sorted(by_reason.items())),
        'referenced_runs_missing': {k: sorted(v - set(runs)) for k, v in referenced.items() if v - set(runs)},
        'candidate_runs': {run: {'objects': len(bs), 'bytes': sum(int(b.size or 0) for b in bs)}
                           for run, bs in candidates.items()},
        'candidate_objects': len(candidate_blobs),
        'candidate_bytes': candidate_bytes,
        'candidate_gb': round(candidate_bytes / 1e9, 2),
        'protected_objects': len(protected_blobs),
        '_blobs': candidate_blobs,
        '_protected_blobs': protected_blobs,
    }


def execute(blobs: Iterable[Any]) -> dict:
    """Delete each shard only if it is still the generation that was planned."""
    deleted, failed = 0, []
    for blob in blobs:
        try:
            blob.delete(if_generation_match=blob.generation)
            deleted += 1
        except Exception as exc:  # keep going; a changed or held object is reported, not retried
            failed.append({'name': blob.name, 'error': type(exc).__name__})
    return {'deleted_objects': deleted, 'failed': failed}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--keep-days', type=int, default=DEFAULT_KEEP_DAYS)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--confirm', default='')
    parser.add_argument('--expect-candidates', default=None)
    parser.add_argument('--out-dir', default=None)
    parser.add_argument('--max-runs', type=int, default=MAX_CANDIDATE_RUNS)
    parser.add_argument('--max-gb', type=float, default=MAX_CANDIDATE_BYTES / 1e9)
    args = parser.parse_args(argv)
    if not (1 <= args.max_runs <= MAX_CANDIDATE_RUNS):
        parser.error(f'--max-runs must be in [1, {MAX_CANDIDATE_RUNS}] (hard ceiling)')
    max_gb_ceiling = MAX_CANDIDATE_BYTES / 1e9
    if not (0 < args.max_gb <= max_gb_ceiling):
        parser.error(f'--max-gb must be in (0, {max_gb_ceiling}] (hard ceiling)')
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

    # require_specific: never fall back to the legacy DB, which could answer with stale tables
    learning = DomainD1Client(D1DataDomain.LEARNING, require_specific=True)
    referenced, manifest_counts = collect_references(bucket, learning.query)
    today = (datetime.now(timezone.utc) + timedelta(hours=8)).date()
    report = plan(bucket.list_blobs(prefix=PREFIX), referenced, today, args.keep_days)
    candidate_blobs = report.pop('_blobs')
    protected_blobs = report.pop('_protected_blobs')
    report['manifests_read'] = manifest_counts
    max_bytes = min(MAX_CANDIDATE_BYTES, max(1, int(round(args.max_gb * 1e9))))
    if args.execute:
        assert expected_candidates is not None and expect_sha256 is not None
        verify_expected_candidates(candidate_blobs, expected_candidates)
        check_deletion_cap(report, max_runs=args.max_runs, max_bytes=max_bytes)
        retention_seconds = check_soft_delete_precondition(bucket)
        freeze_info = check_monthly_training_freeze(bucket)
        out_dir = Path(args.out_dir)
        report['snapshots_written'] = write_snapshots(out_dir, candidate_blobs, protected_blobs)
        started_at = datetime.now(timezone.utc).isoformat()
        executed = execute(candidate_blobs)
        finished_at = datetime.now(timezone.utc).isoformat()
        report['executed'] = executed
        report['soft_delete_retention_seconds'] = retention_seconds
        report['stale_ignored_dispatches'] = freeze_info['stale_ignored']
        receipt = build_execute_receipt(
            started_at=started_at,
            finished_at=finished_at,
            planned_count=len(candidate_blobs),
            planned_runs=len(report['candidate_runs']),
            planned_gb=report['candidate_gb'],
            keep_days=args.keep_days,
            executed=executed,
            expect_candidates_sha256=expect_sha256,
            soft_delete_retention_seconds=retention_seconds,
            stale_ignored_dispatches=freeze_info['stale_ignored'],
        )
        report['execute_receipt'] = write_execute_receipt(out_dir, receipt)
    elif args.out_dir:
        report['snapshots_written'] = write_snapshots(Path(args.out_dir), candidate_blobs, protected_blobs)
    print(json.dumps(report, sort_keys=True))
    return 1 if report.get('executed', {}).get('failed') else 0


if __name__ == '__main__':
    raise SystemExit(main())
