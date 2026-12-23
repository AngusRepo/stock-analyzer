"""Monthly automated OOF prep shard retention (Board #909 SPEC §3.1).

Runs inside the existing dataset-snapshot-export Cloud Run Job when
DATASET_SNAPSHOT_MODE=gcs_prep_retention_monthly.

Safety invariants (all fail-closed -> 0 objects deleted):
  1. Retention window (keep_days) is read from KV key `ops:gcs_prep_retention`.
     When missing, invalid, or explicitly `dry_run=true`, only dry-run runs (0 deleted).
  2. Every reference source (repo pins, learning D1 path columns, canonical manifests,
     D1 + GCS cohort manifests) must be readable; any failure aborts with 0 deleted.
  3. Candidate set must match the dry-run snapshot's exact {(name, generation)} set
     (either an operator-provided prior dry-run GCS object or Pass-1 dry-run snapshot
     re-verified against an independent Pass-2 live scan).
  4. Per-run blast-radius cap: max 60 runs AND max 60 GB; exceeding either aborts with
     0 deleted and raises DeletionCapExceededError for structured alerting.
  5. Bucket soft-delete retention >= 604800 seconds (7 days, live reload).
  6. Monthly training freeze guard: no walk_forward/oof_cohorts/*/dispatch.json has
     status == "spawned".
  7. Write-once bucket-name-free receipts archived to ops/gcs_prep_retention/runs/<run_id>/.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from typing import Any, Callable

from scripts.gcs_prep_retention import (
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


def _upload_json_write_once(bucket, path: str, payload: Any) -> bytes:
    raw = (json.dumps(payload, indent=2, sort_keys=True) + '\n').encode('utf-8')
    bucket.blob(path).upload_from_string(raw, content_type='application/json', if_generation_match=0)
    return raw


def _validate_gcs_relative_path(path: str) -> str:
    clean = path.strip()
    if not clean or clean.startswith('/') or '..' in clean.split('/') or '://' in clean:
        raise PrepRetentionError(f'expect_candidates_gcs_path_invalid:{clean[:120]}')
    return clean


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
    force_dry_run: bool = False,
    max_runs: int = MAX_CANDIDATE_RUNS,
    max_bytes: int = MAX_CANDIDATE_BYTES,
    today: date | None = None,
    pin_dir: Path = PIN_DIR,
) -> dict[str, Any]:
    """Execute monthly OOF prep retention with full fail-closed safety guards."""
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
    should_dry_run = force_dry_run or kv_keep_days is None
    effective_keep_days = kv_keep_days if kv_keep_days is not None else DEFAULT_KEEP_DAYS

    if should_dry_run:
        referenced, manifest_counts = collect_references(bucket, learning_query, pin_dir=pin_dir)
        report = plan(bucket.list_blobs(prefix=PREFIX), referenced, resolved_today, effective_keep_days)
        candidate_blobs = report.pop('_blobs')
        protected_blobs = report.pop('_protected_blobs')
        candidates_payload = build_candidates_payload(candidate_blobs)
        dry_run_candidates_path = f'{run_prefix}dry_run_candidates.json'
        _upload_json_write_once(bucket, dry_run_candidates_path, candidates_payload)
        if out_dir is not None:
            report['snapshots_written'] = write_snapshots(out_dir, candidate_blobs, protected_blobs)
        result = {
            **report,
            'run_id': run_id,
            'run_date': run_date,
            'mode': 'dry_run',
            'kv_status': 'forced_dry_run' if force_dry_run and kv_keep_days is not None else kv_status,
            'keep_days': effective_keep_days,
            'manifests_read': manifest_counts,
            'dry_run_candidates_gcs_path': dry_run_candidates_path,
            'deleted_objects': 0,
        }
        _upload_json_write_once(bucket, f'{run_prefix}dry_run_report.json', result)
        logger.info('[GcsPrepRetentionMonthly] Dry-run completed: %s', format_summary(result))
        return result

    # Execute path: obtain dry-run snapshot (either explicit prior GCS snapshot or Pass-1 dry-run).
    if expect_candidates_gcs_path:
        clean_path = _validate_gcs_relative_path(expect_candidates_gcs_path)
        dry_run_raw = bucket.blob(clean_path).download_as_bytes()
        expected_candidates, expect_sha256 = parse_expected_candidates(dry_run_raw)
        dry_run_candidates_path = clean_path
    else:
        ref_pass1, _ = collect_references(bucket, learning_query, pin_dir=pin_dir)
        plan1 = plan(bucket.list_blobs(prefix=PREFIX), ref_pass1, resolved_today, effective_keep_days)
        check_deletion_cap(plan1, max_runs=max_runs, max_bytes=max_bytes)
        pass1_candidates_payload = build_candidates_payload(plan1['_blobs'])
        dry_run_candidates_path = f'{run_prefix}dry_run_candidates.json'
        dry_run_raw = _upload_json_write_once(bucket, dry_run_candidates_path, pass1_candidates_payload)
        expected_candidates, expect_sha256 = parse_expected_candidates(dry_run_raw)

    # Pass-2 independent live re-read & strict precondition checks before ANY delete.
    referenced, manifest_counts = collect_references(bucket, learning_query, pin_dir=pin_dir)
    report = plan(bucket.list_blobs(prefix=PREFIX), referenced, resolved_today, effective_keep_days)
    candidate_blobs = report.pop('_blobs')
    protected_blobs = report.pop('_protected_blobs')

    verify_expected_candidates(candidate_blobs, expected_candidates)
    check_deletion_cap(report, max_runs=max_runs, max_bytes=max_bytes)
    retention_seconds = check_soft_delete_precondition(bucket)
    dispatches_checked = check_monthly_training_freeze(bucket)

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
        run_id=run_id,
    )
    receipt_gcs_path = f'{run_prefix}execute_receipt.json'
    _upload_json_write_once(bucket, receipt_gcs_path, receipt)
    local_receipt_path = write_execute_receipt(out_dir, receipt) if out_dir is not None else None

    result = {
        **report,
        'run_id': run_id,
        'run_date': run_date,
        'mode': 'execute',
        'kv_status': kv_status,
        'keep_days': effective_keep_days,
        'manifests_read': manifest_counts,
        'dispatches_checked': dispatches_checked,
        'soft_delete_retention_seconds': retention_seconds,
        'dry_run_candidates_gcs_path': dry_run_candidates_path,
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
        raise PrepRetentionError(
            f"prep_retention_partial_delete_failure:deleted={executed['deleted_objects']},"
            f"failed={len(executed['failed'])},receipt={receipt_gcs_path}"
        )

    logger.info('[GcsPrepRetentionMonthly] Execute completed: %s', format_summary(result))
    return result


__all__ = [
    'DeletionCapExceededError',
    'PrepRetentionError',
    'format_summary',
    'run_monthly_prep_retention',
]
