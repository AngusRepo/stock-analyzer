import type { Bindings } from '../types'
import { controllerFetch } from './controllerClient'
import { opsCorrelationHeaders } from './opsRuntimeScope'
import { twToday } from './dateUtils'

export const GCS_PREP_RETENTION_MONTHLY_TASK = 'gcs-prep-retention-monthly'
// Mirrors the controller request model (run_id 47-75 chars, 8-32 lowercase hex suffix).
export const GCS_PREP_RETENTION_MONTHLY_RUN_ID_PATTERN = /^gcs-prep-retention-monthly-\d{4}-\d{2}-\d{2}-[a-f0-9]{8,32}$/
export const GCS_PREP_RETENTION_APPROVED_CANDIDATES_PATH_PATTERN =
  /^ops\/gcs_prep_retention\/runs\/[A-Za-z0-9][A-Za-z0-9._-]*\/dry_run_candidates\.json$/

export function isValidGcsPrepRetentionCandidatesPath(path: string): boolean {
  const clean = path.trim()
  if (clean.split('/').includes('..')) return false
  return GCS_PREP_RETENTION_APPROVED_CANDIDATES_PATH_PATTERN.test(clean)
}

/**
 * Default when omitted is dry-run (true) per Wei 12/23 AQ ("list first, execute with same list").
 * Explicit dry_run=0 requests execution (requires approved expect_candidates_gcs_path).
 */
export function parseGcsPrepRetentionDryRunQuery(raw: string | undefined): boolean {
  if (raw === undefined || raw === '1') return true
  if (raw === '0') return false
  throw new Error('gcs_prep_retention_dry_run_invalid:expected_0_or_1')
}

export function buildGcsPrepRetentionMonthlyRunId(
  runDate: string,
  entropy = crypto.randomUUID().replaceAll('-', '').slice(0, 16),
): string {
  const runId = `${GCS_PREP_RETENTION_MONTHLY_TASK}-${runDate}-${entropy.toLowerCase()}`
  if (!GCS_PREP_RETENTION_MONTHLY_RUN_ID_PATTERN.test(runId)) {
    throw new Error('invalid gcs-prep-retention-monthly run_id components')
  }
  return runId
}

function detailError(text: string): string {
  try {
    const detail = (JSON.parse(text) as { detail?: unknown })?.detail
    if (detail && typeof detail === 'object' && typeof (detail as { error?: unknown }).error === 'string') {
      return (detail as { error: string }).error
    }
  } catch {
    // Non-JSON bodies fall through to raw prefix.
  }
  return text.slice(0, 200)
}

/**
 * Monthly oof_forward_prep_v2 GCS batch shard retention: dispatch one Cloud Run Job execution
 * on dataset-snapshot-export (DATASET_SNAPSHOT_MODE=gcs_prep_retention_monthly).
 * Defaults to dry-run (list-only) when dryRun is omitted. Explicit dryRun=false requires an
 * approved ops/gcs_prep_retention/runs/<run_id>/dry_run_candidates.json path.
 * The ticket stays `triggered`; the Job's scheduler-callback closes the run log.
 */
export async function runGcsPrepRetentionMonthly(
  env: Bindings,
  runDate?: string,
  options?: { dryRun?: boolean; expectCandidatesGcsPath?: string },
): Promise<string> {
  if (!env.ML_CONTROLLER_URL) throw new Error('ML_CONTROLLER_URL not set')
  if (runDate && !/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
    return 'failed: gcs-prep-retention-monthly requires YYYY-MM-DD run_date'
  }
  const dryRun = options?.dryRun ?? true
  const expectPath = options?.expectCandidatesGcsPath?.trim() || undefined
  if (expectPath !== undefined && !isValidGcsPrepRetentionCandidatesPath(expectPath)) {
    return 'failed: gcs-prep-retention-monthly gcs_prep_retention_expect_path_invalid'
  }
  if (!dryRun && !expectPath) {
    return 'failed: gcs-prep-retention-monthly execute_requires_approved_candidates'
  }
  const resolvedRunDate = runDate ?? twToday()
  const runId = buildGcsPrepRetentionMonthlyRunId(resolvedRunDate)

  const jsonBody: Record<string, unknown> = {
    run_date: resolvedRunDate,
    run_id: runId,
    dry_run: dryRun,
  }
  if (expectPath) {
    jsonBody.expect_candidates_gcs_path = expectPath
  }

  let resp: Response
  try {
    resp = await controllerFetch(env, '/datasets/gcs-prep-retention/monthly', {
      method: 'POST',
      headers: opsCorrelationHeaders(),
      jsonBody,
      timeoutMs: 60_000,
    })
  } catch (error) {
    return `failed: gcs-prep-retention-monthly controller dispatch error run_id=${runId}: ${error instanceof Error ? error.message : String(error)}`
  }

  const text = await resp.text().catch(() => '')
  if (resp.status === 409) {
    return `failed: gcs-prep-retention-monthly execution already running run_id=${runId} reason=${detailError(text)}`
  }
  if (resp.status === 422) {
    return `failed: gcs-prep-retention-monthly run identity rejected HTTP 422 run_id=${runId} reason=${detailError(text)}`
  }
  if (!resp.ok) {
    return `failed: gcs-prep-retention-monthly controller dispatch HTTP ${resp.status} run_id=${runId} reason=${detailError(text)}`
  }

  let result: Record<string, unknown> = {}
  try {
    result = text ? JSON.parse(text) as Record<string, unknown> : {}
  } catch {
    return `failed: gcs-prep-retention-monthly controller returned non-json run_id=${runId}`
  }
  const executionId = String(result.execution_id ?? '')
  if (result.status !== 'dispatched' || result.run_id !== runId
    || String(result.run_date ?? '') !== resolvedRunDate || !executionId) {
    return `failed: gcs-prep-retention-monthly dispatch not confirmed status=${String(result.status ?? 'missing')} `
      + `expected_run_id=${runId} returned_run_id=${String(result.run_id ?? 'missing')} execution_id=${executionId || 'missing'}`
  }
  return `triggered gcs-prep-retention-monthly run_id=${runId} execution_id=${executionId} callback expected`
}
