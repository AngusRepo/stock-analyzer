"""Monthly OOF prep shard retention (Board #909 SPEC §3.1 — Wei 12/23 AQ: list first, execute with same list).

Runs inside the existing dataset-snapshot-export Cloud Run Job when
DATASET_SNAPSHOT_MODE=gcs_prep_retention_monthly.

Two-step review-first contract (all fail-closed -> 0 objects deleted):
  1. Default (`force_dry_run=True`, scheduler `sync=1` with no `dry_run`): ALWAYS runs
     dry-run using KV `ops:gcs_prep_retention` `keep_days` (default 90 if unset), writes
     `ops/gcs_prep_retention/runs/<run_id>/dry_run_candidates.json` + sibling
     `dry_run_report.json` (with `as_of_date`, `candidates_sha256`, `keep_days`,
     `manifests_read` including per-table D1 hit counts, and non-blocking `preflight_checks`
     for soft-delete & monthly training freeze), and deletes 0 objects.
  2. Explicit execution (`force_dry_run=False`) REQUIRES an operator-approved
     `expect_candidates_gcs_path` matching
     `ops/gcs_prep_retention/runs/<run_id>/dry_run_candidates.json`.
     Calling execute without an approved list ALWAYS raises
     `PrepRetentionError('execute_requires_approved_candidates')` (no self-scan-and-execute).
  3. Approved list validation before ANY delete:
     - Sibling `dry_run_report.json` must exist with `mode == 'dry_run'`.
     - `candidates_sha256` must match the downloaded `dry_run_candidates.json` bytes.
     - `as_of_date` must be within `APPROVED_CANDIDATES_MAX_AGE_DAYS` (14 days), and is used
       to compute the retention cutoff so next-day approval does not shift the candidate set.
     - Live KV `keep_days` must be valid, `dry_run` must not block execution, and KV
       `keep_days` must exactly equal the report's `keep_days`.
     - Live re-scan of all reference sources (pins, D1 incl. 4 non-empty tables, canonical
       manifests, D1 + GCS cohort manifests) and GCS prep objects must match the approved
       `{(name, generation)}` set exactly (never delete an intersection).
     - Hard cap <= 60 runs AND <= 60 GB, bucket soft-delete >= 604800s, and shared monthly
       training freeze guard (terminal allowlist + >30d stale logging + non-zero dispatches).
  4. Write-once bucket-name-free receipts archived to ops/gcs_prep_retention/runs/<run_id>/
     with retry + structured stdout fallback so post-delete failures never misreport deleted=0.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
from pathlib import Path
import time
from typing import Any, Callable

from scripts.gcs_prep_retention import (
    APPROVED_CANDIDATES_GCS_PATH_RE,
    APPROVED_CANDIDATES_MAX_AGE_DAYS,
    DEFAULT_KEEP_DAYS,
    GCS_RECEIPT_PREFIX,
    KV_CONFIG_KEY,
    MAX_CANDIDATE_BYTES,
    MAX_CANDIDATE_RUNS,
    PIN_DIR,
    PREFIX,
    DeletionCapExceededError,
    PrepRetentionError,
    build_candidates_payload,
    build_execute_receipt,
    check_deletion_cap,
    check_monthly_training_freeze,
    check_soft_delete_precondition,
    collect_references,
    execute,
    parse_expected_candidates,
    plan,
    resolve_kv_keep_days,
    verify_expected_candidates,
    write_execute_receipt,
    write_snapshots,
)

logger = logging.getLogger("gcs_prep_retention_monthly")

RECEIPT_UPLOAD_ATTEMPTS = 3
RECEIPT_UPLOAD_BACKOFF_SECONDS = 0.5


class PostDeleteRetentionError(PrepRetentionError):
    """Raised ONLY after deletion has started; carries actual deleted/failed counts."""

    def __init__(self, code: str, *, deleted_objects: int, failed_count: int, detail: str = '') -> None:
        self.code = code
        self.deleted_objects = deleted_objects
        self.failed_count = failed_count
        self.detail = detail
        suffix = f',{detail}' if detail else ''
        super().__init__(f'{code}:deleted={deleted_objects},failed={failed_count}{suffix}')


def _upload_json_write_once(bucket, path: str, payload: Any) -> bytes:
    raw = (json.dumps(payload, indent=2, sort_keys=True) + '\n').encode('utf-8')
    bucket.blob(path).upload_from_string(raw, content_type='application/json', if_generation_match=0)
    return raw


def _upload_receipt_with_retry(
    bucket,
    path: str,
    receipt: dict[str, Any],
    *,
    attempts: int = RECEIPT_UPLOAD_ATTEMPTS,
    backoff_seconds: float = RECEIPT_UPLOAD_BACKOFF_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bytes:
    """Upload write-once receipt with bounded retries; log full bucket-name-free JSON on total failure."""
    raw = (json.dumps(receipt, indent=2, sort_keys=True) + '\n').encode('utf-8')
    last_exc: Exception | None = None
    for attempt in range(1, max(1, attempts) + 1):
        try:
            bucket.blob(path).upload_from_string(raw, content_type='application/json', if_generation_match=0)
            return raw
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            # If attempt 1 landed on GCS before a dropped response, verify byte-identical readback.
            try:
                existing = bucket.blob(path).download_as_bytes()
                if existing == raw:
                    return raw
            except Exception:  # noqa: BLE001
                pass
            if attempt < attempts and backoff_seconds > 0:
                sleep_fn(backoff_seconds * attempt)
    # Never lose the receipt silently: emit full bucket-name-free receipt to structured Cloud Logging.
    logger.error(
        '[GcsPrepRetentionMonthly] RECEIPT_UPLOAD_FAILED_FALLBACK_LOG path=%s error=%s receipt=%s',
        path,
        type(last_exc).__name__ if last_exc is not None else 'UnknownError',
        json.dumps(receipt, sort_keys=True),
    )
    raise PostDeleteRetentionError(
        'prep_retention_receipt_upload_failed',
        deleted_objects=int(receipt.get('deleted_objects') or 0),
        failed_count=len(receipt.get('failed') or []),
        detail=f'error={type(last_exc).__name__ if last_exc is not None else "UnknownError"}',
    ) from last_exc


def validate_approved_candidates_gcs_path(path: str) -> tuple[str, str]:
    """Require strict ops/gcs_prep_retention/runs/<run_id>/dry_run_candidates.json path.

    Returns (clean_candidates_path, sibling_dry_run_report_path).
    """
    clean = path.strip()
    if '..' in clean.split('/'):
        raise PrepRetentionError(f'expect_candidates_gcs_path_invalid:{clean[:120]}')
    match = APPROVED_CANDIDATES_GCS_PATH_RE.match(clean)
    if not match:
        raise PrepRetentionError(f'expect_candidates_gcs_path_invalid:{clean[:120]}')
    prior_run_id = match.group(1)
    report_path = f'{GCS_RECEIPT_PREFIX}{prior_run_id}/dry_run_report.json'
    return clean, report_path


def _load_and_verify_approved_dry_run(
    bucket: Any,
    *,
    expect_candidates_gcs_path: str,
    resolved_today: date,
    kv_keep_days: int,
    max_age_days: int = APPROVED_CANDIDATES_MAX_AGE_DAYS,
) -> tuple[set[tuple[str, int]], str, date, str, str]:
    """Load approved dry-run candidates + sibling report and enforce all integrity checks."""
    clean_candidates_path, report_path = validate_approved_candidates_gcs_path(expect_candidates_gcs_path)
    try:
        report_raw = bucket.blob(report_path).download_as_bytes()
    except Exception as exc:  # noqa: BLE001
        raise PrepRetentionError(f'expect_candidates_report_unreadable:{type(exc).__name__}') from exc
    try:
        report_meta = json.loads(report_raw.decode('utf-8').lstrip('\ufeff'))
    except Exception as exc:  # noqa: BLE001
        raise PrepRetentionError(f'expect_candidates_report_invalid:{type(exc).__name__}') from exc
    if not isinstance(report_meta, dict) or report_meta.get('mode') != 'dry_run':
        raise PrepRetentionError('expect_candidates_report_not_dry_run')
    declared_path = report_meta.get('dry_run_candidates_gcs_path')
    if declared_path is not None and declared_path != clean_candidates_path:
        raise PrepRetentionError('expect_candidates_report_path_mismatch')

    raw_as_of = report_meta.get('as_of_date')
    if not isinstance(raw_as_of, str):
        raise PrepRetentionError('expect_candidates_as_of_date_invalid')
    try:
        as_of_date = date.fromisoformat(raw_as_of)
    except ValueError as exc:
        raise PrepRetentionError('expect_candidates_as_of_date_invalid') from exc
    if as_of_date.isoformat() != raw_as_of:
        raise PrepRetentionError('expect_candidates_as_of_date_invalid')

    age_days = (resolved_today - as_of_date).days
    if age_days < 0 or age_days > max_age_days:
        raise PrepRetentionError(
            f'expect_candidates_expired:as_of={raw_as_of},age_days={age_days},max_days={max_age_days}'
        )

    report_keep_days = report_meta.get('keep_days')
    if isinstance(report_keep_days, bool) or not isinstance(report_keep_days, int) or report_keep_days != kv_keep_days:
        raise PrepRetentionError(
            f'expect_candidates_keep_days_mismatch:report={report_keep_days},kv={kv_keep_days}'
        )

    expected_sha256 = report_meta.get('candidates_sha256')
    if not isinstance(expected_sha256, str) or len(expected_sha256) != 64:
        raise PrepRetentionError('expect_candidates_sha256_mismatch')

    dry_run_raw = bucket.blob(clean_candidates_path).download_as_bytes()
    expected_candidates, actual_sha256 = parse_expected_candidates(dry_run_raw)
    if actual_sha256 != expected_sha256:
        raise PrepRetentionError('expect_candidates_sha256_mismatch')

    return expected_candidates, actual_sha256, as_of_date, clean_candidates_path, report_path


def _run_dry_run_preflight(bucket: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """Report soft-delete and monthly freeze readiness during dry-run without blocking list generation."""
    soft_delete: dict[str, Any]
    try:
        retention_seconds = check_soft_delete_precondition(bucket)
        soft_delete = {'ok': True, 'retention_seconds': retention_seconds}
    except Exception as exc:  # noqa: BLE001
        soft_delete = {'ok': False, 'error': f'{type(exc).__name__}: {exc}'[:200]}

    freeze: dict[str, Any]
    try:
        freeze_info = check_monthly_training_freeze(bucket, now=now)
        freeze = {
            'ok': True,
            'checked_dispatches': freeze_info['checked_dispatches'],
            'checked_full_fit': freeze_info['checked_full_fit'],
            'stale_ignored_dispatches': freeze_info['stale_ignored'],
        }
    except Exception as exc:  # noqa: BLE001
        freeze = {'ok': False, 'error': f'{type(exc).__name__}: {exc}'[:200]}

    return {'soft_delete': soft_delete, 'monthly_training_freeze': freeze}


def format_summary(result: dict[str, Any]) -> str:
    run_id = result.get('run_id', 'unknown')
    mode = result.get('mode', 'unknown')
    keep_days = result.get('keep_days')
    cand_runs = len(result.get('candidate_runs') or {})
    cand_objs = int(result.get('candidate_objects') or 0)
    cand_gb = result.get('candidate_gb', 0.0)
    deleted = int((result.get('executed') or {}).get('deleted_objects', 0))
    failed = len((result.get('executed') or {}).get('failed') or [])
    kv_status = result.get('kv_status', 'unknown')
    return (
        f"run_id={run_id} mode={mode} kv={kv_status} keep_days={keep_days} "
        f"candidate_runs={cand_runs} candidate_objects={cand_objs} candidate_gb={cand_gb} "
        f"deleted={deleted} failed={failed}"
    )


def run_monthly_prep_retention(
    *,
    run_id: str,
    run_date: str,
    bucket: Any = None,
    learning_query: Callable[[str, list[Any]], list[dict]] | None = None,
    kv_get: Callable[[str], str | None] | None = None,
    out_dir: Path | None = None,
    expect_candidates_gcs_path: str | None = None,
    force_dry_run: bool = True,
    max_runs: int = MAX_CANDIDATE_RUNS,
    max_bytes: int = MAX_CANDIDATE_BYTES,
    today: date | None = None,
    now: datetime | None = None,
    pin_dir: Path = PIN_DIR,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute monthly OOF prep retention (dry-run by default; execute requires approved dry-run list)."""
    if not force_dry_run and not (expect_candidates_gcs_path and expect_candidates_gcs_path.strip()):
        raise PrepRetentionError('execute_requires_approved_candidates')

    if bucket is None:
        from services.walk_forward_retrain import _get_bucket
        bucket = _get_bucket()
        if bucket is None:
            raise PrepRetentionError('gcs_bucket_unavailable')
    if learning_query is None:
        from services.d1_domain_client import D1DataDomain, DomainD1Client
        learning = DomainD1Client(D1DataDomain.LEARNING, require_specific=True)
        learning_query = learning.query
    if kv_get is None:
        from services import kv_client
        kv_get = lambda key: kv_client.get(key, strict=True)  # noqa: E731

    resolved_today = today or (datetime.now(timezone.utc) + timedelta(hours=8)).date()
    run_prefix = f'{GCS_RECEIPT_PREFIX}{run_id}/'

    kv_keep_days, kv_status = resolve_kv_keep_days(kv_get, key=KV_CONFIG_KEY)
    kv_allows_execute = kv_status == 'configured' and kv_keep_days is not None
    should_dry_run = force_dry_run or not kv_allows_execute
    effective_keep_days = kv_keep_days if kv_keep_days is not None else DEFAULT_KEEP_DAYS

    if should_dry_run:
        referenced, manifest_counts = collect_references(bucket, learning_query, pin_dir=pin_dir)
        report = plan(bucket.list_blobs(prefix=PREFIX), referenced, resolved_today, effective_keep_days)
        candidate_blobs = report.pop('_blobs')
        protected_blobs = report.pop('_protected_blobs')
        candidates_payload = build_candidates_payload(candidate_blobs)
        dry_run_candidates_path = f'{run_prefix}dry_run_candidates.json'
        candidates_raw = _upload_json_write_once(bucket, dry_run_candidates_path, candidates_payload)
        candidates_sha256 = hashlib.sha256(candidates_raw).hexdigest()
        preflight = _run_dry_run_preflight(bucket, now=now)
        if out_dir is not None:
            report['snapshots_written'] = write_snapshots(out_dir, candidate_blobs, protected_blobs)
        result = {
            **report,
            'run_id': run_id,
            'run_date': run_date,
            'as_of_date': resolved_today.isoformat(),
            'mode': 'dry_run',
            'kv_status': 'forced_dry_run' if force_dry_run and kv_allows_execute else kv_status,
            'keep_days': effective_keep_days,
            'manifests_read': manifest_counts,
            'preflight_checks': preflight,
            'dry_run_candidates_gcs_path': dry_run_candidates_path,
            'candidates_sha256': candidates_sha256,
            'deleted_objects': 0,
        }
        _upload_json_write_once(bucket, f'{run_prefix}dry_run_report.json', result)
        logger.info('[GcsPrepRetentionMonthly] Dry-run completed: %s', format_summary(result))
        return result

    # Execute path: strictly requires an approved dry-run snapshot (no self-scan-and-execute).
    assert expect_candidates_gcs_path is not None
    expected_candidates, expect_sha256, as_of_date, dry_run_candidates_path, report_path = (
        _load_and_verify_approved_dry_run(
            bucket,
            expect_candidates_gcs_path=expect_candidates_gcs_path,
            resolved_today=resolved_today,
            kv_keep_days=effective_keep_days,
        )
    )

    # Live re-read of all reference sources & prep objects using the approved list's as_of_date.
    referenced, manifest_counts = collect_references(bucket, learning_query, pin_dir=pin_dir)
    report = plan(bucket.list_blobs(prefix=PREFIX), referenced, as_of_date, effective_keep_days)
    candidate_blobs = report.pop('_blobs')
    protected_blobs = report.pop('_protected_blobs')

    verify_expected_candidates(candidate_blobs, expected_candidates)
    check_deletion_cap(report, max_runs=max_runs, max_bytes=max_bytes)
    retention_seconds = check_soft_delete_precondition(bucket)
    freeze_info = check_monthly_training_freeze(bucket, now=now)

    if out_dir is not None:
        report['snapshots_written'] = write_snapshots(out_dir, candidate_blobs, protected_blobs)

    started_at = datetime.now(timezone.utc).isoformat()
    executed = execute(candidate_blobs)
    finished_at = datetime.now(timezone.utc).isoformat()

    receipt = build_execute_receipt(
        started_at=started_at,
        finished_at=finished_at,
        planned_count=len(candidate_blobs),
        planned_runs=len(report['candidate_runs']),
        planned_gb=report['candidate_gb'],
        keep_days=effective_keep_days,
        executed=executed,
        expect_candidates_sha256=expect_sha256,
        soft_delete_retention_seconds=retention_seconds,
        stale_ignored_dispatches=freeze_info['stale_ignored'],
        run_id=run_id,
        as_of_date=as_of_date.isoformat(),
        approved_dry_run_report_gcs_path=report_path,
    )
    local_receipt_path = write_execute_receipt(out_dir, receipt) if out_dir is not None else None
    receipt_gcs_path = f'{run_prefix}execute_receipt.json'
    _upload_receipt_with_retry(bucket, receipt_gcs_path, receipt, sleep_fn=sleep_fn)

    result = {
        **report,
        'run_id': run_id,
        'run_date': run_date,
        'as_of_date': as_of_date.isoformat(),
        'mode': 'execute',
        'kv_status': kv_status,
        'keep_days': effective_keep_days,
        'manifests_read': manifest_counts,
        'dispatches_checked': freeze_info['checked_dispatches'],
        'full_fit_checked': freeze_info['checked_full_fit'],
        'stale_ignored_dispatches': freeze_info['stale_ignored'],
        'soft_delete_retention_seconds': retention_seconds,
        'dry_run_candidates_gcs_path': dry_run_candidates_path,
        'approved_dry_run_report_gcs_path': report_path,
        'execute_receipt_gcs_path': receipt_gcs_path,
        'executed': executed,
        'deleted_objects': executed['deleted_objects'],
    }
    if local_receipt_path is not None:
        result['execute_receipt'] = local_receipt_path

    if executed['failed']:
        logger.error(
            '[GcsPrepRetentionMonthly] Partial deletion failure: deleted=%d failed=%d receipt=%s',
            executed['deleted_objects'],
            len(executed['failed']),
            receipt_gcs_path,
        )
        raise PostDeleteRetentionError(
            'prep_retention_partial_delete_failure',
            deleted_objects=int(executed['deleted_objects']),
            failed_count=len(executed['failed']),
            detail=f'receipt={receipt_gcs_path}',
        )

    logger.info('[GcsPrepRetentionMonthly] Execute completed: %s', format_summary(result))
    return result


__all__ = [
    'DeletionCapExceededError',
    'PostDeleteRetentionError',
    'PrepRetentionError',
    'format_summary',
    'run_monthly_prep_retention',
    'validate_approved_candidates_gcs_path',
]
