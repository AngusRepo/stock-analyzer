import type { Bindings } from '../types'
import { opsCorrelationHeaders } from './opsRuntimeScope'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  enqueuePipelineStage,
  failPipelineExecutionDispatch,
  markPipelineStageFenced,
} from './pipelineStageLease'
import { logSchedulerResult } from './schedulerRunLogger'

export const POST_SCREENER_CONTINUATION_STAGE = 'post_screener_continuation'
export const POST_SCREENER_QUEUED_RECOVERY_SECONDS = 300

async function reclaimStaleQueuedPostScreenerContinuation(
  db: D1Database,
  input: { businessDate: string; canonicalRunId: string },
): Promise<boolean> {
  const recovered = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET queued_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=? AND canonical_run_id=?
       AND status='queued'
       AND COALESCE(queued_at, updated_at) < datetime('now', ?)
    RETURNING canonical_run_id
  `).bind(
    input.businessDate,
    POST_SCREENER_CONTINUATION_STAGE,
    input.canonicalRunId,
    `-${POST_SCREENER_QUEUED_RECOVERY_SECONDS} seconds`,
  ).first<{ canonical_run_id?: string | null }>()
  return String(recovered?.canonical_run_id ?? '') === input.canonicalRunId
}

export async function enqueuePostScreenerPipelineContinuation(
  env: Bindings,
  options: {
    triggerTime: string
    runId: string
    shardCount?: number
    source: string
    summary?: string
  },
): Promise<{ queued: boolean; canonicalRunId: string; status: string }> {
  const shardCount = Math.max(1, Math.floor(Number(options.shardCount ?? 1) || 1))
  const state = await enqueuePipelineStage(databaseForDataDomain(env, 'ops'), {
    businessDate: options.triggerTime,
    stage: POST_SCREENER_CONTINUATION_STAGE,
    runId: options.runId,
    resumeWaiting: true,
    adoptRunIdOnResume: true,
  })
  const reclaimedStaleQueue = !state.shouldEnqueue
    && state.row.status === 'queued'
    && state.row.canonical_run_id === options.runId
    && await reclaimStaleQueuedPostScreenerContinuation(
      databaseForDataDomain(env, 'ops'),
      { businessDate: options.triggerTime, canonicalRunId: options.runId },
    )
  if (!state.shouldEnqueue && !reclaimedStaleQueue) {
    const root = await env.KV.get(
      `scheduler:run:evening-chain:${options.triggerTime}`,
      'json',
    ) as { status?: string; run_id?: string } | null
    const durableStageAdvanced = ['queued', 'running', 'waiting', 'success']
      .includes(String(state.row.status ?? ''))
    if (
      durableStageAdvanced
      && root?.status === 'error'
      && root.run_id === state.row.canonical_run_id
    ) {
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'running',
        summary: `reconciled recovered post-screener continuation for ${options.triggerTime}; run_id=${state.row.canonical_run_id}; durable_stage=${state.row.status}; source=${options.source}`,
        duration_ms: 0,
        run_date: options.triggerTime,
        run_id: state.row.canonical_run_id,
        supersedePrevious: true,
      })
    }
    return {
      queued: false,
      canonicalRunId: state.row.canonical_run_id,
      status: state.row.status,
    }
  }
  if (reclaimedStaleQueue) {
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running',
      summary: `requeued stale post-screener continuation for ${options.triggerTime}; run_id=${options.runId}; source=${options.source}`,
      duration_ms: 0,
      run_date: options.triggerTime,
      run_id: options.runId,
      supersedePrevious: true,
    })
  }
  await logSchedulerResult(env.KV, 'evening-chain', {
    status: 'running',
    summary: options.summary ??
      `event-driven chain queued post-screener continuation for ${options.triggerTime}; run_id=${options.runId}; source=${options.source}`,
    duration_ms: 0,
    run_date: options.triggerTime,
    run_id: state.row.canonical_run_id,
    supersedePrevious: true,
  })
  try {
    await env.UPDATE_QUEUE.send({
      type: 'post_screener_pipeline',
      cursor: 0,
      triggerTime: options.triggerTime,
      runId: state.row.canonical_run_id,
      shardCount,
      attempt: 1,
    })
  } catch (error) {
    await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
      businessDate: options.triggerTime,
      stage: POST_SCREENER_CONTINUATION_STAGE,
      canonicalRunId: state.row.canonical_run_id,
      status: 'error',
      error: error instanceof Error ? error.message : String(error),
    })
    throw error
  }
  await env.KV.put(
    `cron:indicator-queue:${options.triggerTime}:${state.row.canonical_run_id}:post-screener-enqueued`,
    new Date().toISOString(),
    { expirationTtl: 7 * 86400 },
  ).catch((e) => console.warn('[Queue] Post-screener enqueue marker write failed:', e))
  return {
    queued: true,
    canonicalRunId: state.row.canonical_run_id,
    status: reclaimedStaleQueue ? 'requeued' : 'queued',
  }
}

type PipelineExecutionFailure = {
  canonical_run_id: string
  status: string
  last_error: string | null
  updated_at: string
}

export type PipelineProvenanceRecoveryDecision = {
  retry: boolean
  reason: string
}

function sqliteUtcMs(value: string): number {
  const normalized = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(value)
    ? value
    : `${value.replace(' ', 'T')}Z`
  return Date.parse(normalized)
}

// FG-05: one same-date redispatch for errors a rerun can clear. Contract, GPU, identity,
// lineage and memory errors fail the same way again and stay manual.
export const PIPELINE_AUTO_REDISPATCH_STAGE = 'pipeline_auto_redispatch'
export const PIPELINE_DISPATCH_LOST_ERROR = 'pipeline_dispatch_lost_no_execution'
export const TRANSIENT_REDISPATCH_REASON = 'transient_error_redispatch_once_per_date'
// ml-controller d1_client._TRANSIENT_D1_ERROR (exhausted retries) or the Worker D1 overload message,
// as the whole stored error: the job joins several critical errors with '; ' and wraps GPU errors,
// so a D1 message anywhere else in the string may be secondary to a contract or GPU failure.
const TRANSIENT_D1_ERROR = /^(?:[A-Za-z]*Error: )?(?:D1 (?:raw )?request (?:failed: (?:network error: |HTTP (?:429|500|502|503|504): )|unsuccessful: [\s\S]*(?:d1 db is overloaded|requests queued for too long))|D1_ERROR: D1 DB is overloaded)/i
// D+1 05:45 TW: a full rerun (~70 min to L3) must start by then to seal before the 07:15 premarket resume.
const TRANSIENT_REDISPATCH_CUTOFF_UTC = 'T21:45:00Z'

export function pipelineTransientRedispatchDecision(input: {
  failure: PipelineExecutionFailure | null
  businessDate: string
  nowMs: number
}): PipelineProvenanceRecoveryDecision | null {
  const error = String(input.failure?.last_error ?? '')
  if (input.failure?.status !== 'error'
    || !(error === PIPELINE_DISPATCH_LOST_ERROR || (TRANSIENT_D1_ERROR.test(error) && !error.includes('; ')))) {
    return null
  }
  if (input.nowMs >= Date.parse(`${input.businessDate}${TRANSIENT_REDISPATCH_CUTOFF_UTC}`)) {
    return { retry: false, reason: 'transient_redispatch_window_closed' }
  }
  return { retry: true, reason: TRANSIENT_REDISPATCH_REASON }
}

export function pipelineProvenanceRecoveryDecision(input: {
  failure: PipelineExecutionFailure | null
  workerVersion?: Bindings['CF_VERSION_METADATA']
  runtimeApproval?: unknown
}): PipelineProvenanceRecoveryDecision {
  const failure = input.failure
  if (!failure || failure.status !== 'error') return { retry: false, reason: 'pipeline_not_error' }
  const error = String(failure.last_error ?? '')
  const servingContractFailure = /(?:^|Error: )active8_ensemble_base_(?:identity_mismatch|not_serving):(?:LightGBM|XGBoost|ExtraTrees|TabM|GNN|DLinear|TimeXer|PatchTST|iTransformer)(?::|$)/.test(error)
  const cloudFailure = /^pipeline_cloud_run_failed:(memory_limit|task_failed);completed_at=([^;]+);execution=[a-z0-9-]+$/.exec(error)
  const paperApprovalFailure = error === 'active8_nav_current_configuration_changed_or_unverified'
  // A provenance timeout fails before compute, so it needs no repair release. The recovery
  // run id is keyed by release, so the existing CAS allows one retry per release and date.
  const provenanceTimeout = error.includes('pipeline_modal_provenance_timeout_before_compute')
  if (!error.includes('pipeline_modal_source_sha_mismatch') && !servingContractFailure && !cloudFailure && !paperApprovalFailure && !provenanceTimeout) {
    return { retry: false, reason: 'pipeline_error_not_provenance_mismatch' }
  }
  const failureMs = sqliteUtcMs(cloudFailure ? cloudFailure[2] : String(failure.updated_at ?? ''))
  if (paperApprovalFailure) {
    const approval = input.runtimeApproval
    const record = approval && typeof approval === 'object' && !Array.isArray(approval)
      ? approval as Record<string, unknown> : null
    const change = record?.approved_execution_policy_change
    const policy = change && typeof change === 'object' && !Array.isArray(change)
      ? change as Record<string, unknown> : null
    const approvedMs = Date.parse(String(record?.approved_at ?? ''))
    if (record?.schema_version !== 'active8-paper-runtime-approval-v1'
      || record.approved !== true
      || policy?.schema_version !== 'active8-paper-odd-lot-quote-age-change-v1'
      || policy.variable !== 'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS'
      || policy.previous !== 'absent' || policy.approved !== '10000'
      || !Number.isFinite(failureMs) || !Number.isFinite(approvedMs)
      || approvedMs <= failureMs) {
      return { retry: false, reason: 'paper_runtime_reapproval_not_verified_after_failure' }
    }
  }
  const sourceSha = String(input.workerVersion?.tag ?? '').trim()
  const versionId = String(input.workerVersion?.id ?? '').trim()
  const deployedAt = String(input.workerVersion?.timestamp ?? '').trim()
  if (!/^[0-9a-f]{40}$/.test(sourceSha) || !versionId || !deployedAt) {
    return { retry: false, reason: 'worker_release_identity_unavailable' }
  }
  const deployedMs = Date.parse(deployedAt)
  if (!Number.isFinite(failureMs) || !Number.isFinite(deployedMs)) {
    return { retry: false, reason: 'release_timestamp_unparseable' }
  }
  if (deployedMs <= failureMs && !provenanceTimeout) {
    return { retry: false, reason: 'worker_release_not_newer_than_failure' }
  }
  return { retry: true, reason: provenanceTimeout ? 'provenance_timeout_retry_once_per_release'
    : paperApprovalFailure ? 'new_worker_release_after_paper_runtime_reapproval'
      : cloudFailure ? 'new_worker_release_after_cloud_failure' : 'new_worker_release_after_provenance_failure' }
}

export async function reconcilePipelineCloudFailure(
  env: Bindings, businessDate: string, nowMs = Date.now(),
): Promise<{ reason: string }> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const row = await opsDb.prepare(`
    SELECT canonical_run_id, status, cursor_key, last_error, lease_owner, lease_expires_at
      FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'
  `).bind(businessDate).first<{
    canonical_run_id: string; status: string; cursor_key: string | null; last_error: string | null
    lease_owner: string | null; lease_expires_at: string | null
  }>()
  if(row?.last_error==='awaiting_premarket')return {reason:'awaiting_premarket_l3_sealed'}
  if (!row || !(['running', 'waiting'].includes(row.status)
    || (row.status === 'error' && row.last_error?.startsWith('pipeline_cloud_run_failed:')))) {
    return { reason: 'no_unclosed_cloud_execution' }
  }
  if (!env.ML_CONTROLLER_URL || !env.ML_CONTROLLER_SECRET) return { reason: 'controller_status_unavailable' }
  const params = new URLSearchParams({ date: businessDate, run_id: row.canonical_run_id })
  if (row.cursor_key) params.set('execution_name', row.cursor_key)
  const response = await fetch(`${env.ML_CONTROLLER_URL}/pipeline/v2/reconcile?${params}`, {
    method: 'POST', headers: { ...opsCorrelationHeaders(), 'X-Controller-Token': env.ML_CONTROLLER_SECRET },
    signal: AbortSignal.timeout(90_000),
  })
  if (!response.ok) throw new Error(`pipeline_cloud_reconcile_http:${response.status}`)
  const result = await response.json() as {
    schema_version?: string; run_id?: string; run_date?: string; state?: string;
    reason?: string; failure_callback_sent?: boolean
  }
  if (result.schema_version !== 'pipeline-cloud-execution-status-v1'
    || result.run_id !== row.canonical_run_id || result.run_date !== businessDate) {
    throw new Error('pipeline_cloud_reconcile_identity_mismatch')
  }
  // An ambiguous dispatch (controller 5xx or timeout) keeps its reservation as 'running'. Once that
  // lease has expired and the controller finds no execution for the run, nothing will call back.
  if (row.status === 'running' && result.reason === 'exact_run_execution_not_found'
    && row.lease_owner === row.canonical_run_id && sqliteUtcMs(String(row.lease_expires_at ?? '')) < nowMs
    && await failPipelineExecutionDispatch(opsDb, {
      businessDate, attemptId: row.canonical_run_id, error: PIPELINE_DISPATCH_LOST_ERROR,
    })) {
    return { reason: 'lost_dispatch_closed' }
  }
  // The controller invokes the existing exact-run Worker callback/root owner.
  // Re-read D1 below; never manufacture terminal success from a process exit.
  return { reason: result.failure_callback_sent ? 'cloud_failure_callback_closed' : String(result.reason ?? result.state) }
}

export async function enqueuePostScreenerPipelineRecovery(
  env: Bindings,
  options: {
    businessDate: string
    workerVersion?: Bindings['CF_VERSION_METADATA']
    source: string
    nowMs?: number
  },
): Promise<{ queued: boolean; canonicalRunId: string | null; status: string; reason: string; lastError: string | null }> {
  const nowMs = options.nowMs ?? Date.now()
  await reconcilePipelineCloudFailure(env, options.businessDate, nowMs)
  const opsDb = databaseForDataDomain(env, 'ops')
  const failure = await opsDb.prepare(`
    SELECT canonical_run_id, status, last_error, updated_at
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage='pipeline_execution'
  `).bind(options.businessDate).first<PipelineExecutionFailure>()
  const runtimeApproval = failure?.last_error === 'active8_nav_current_configuration_changed_or_unverified'
    ? await env.KV.get('ml:active8:paper_runtime_approval:v1', 'json') : null
  const provenance = pipelineProvenanceRecoveryDecision({
    failure: failure ?? null,
    workerVersion: options.workerVersion,
    runtimeApproval,
  })
  const decision = provenance.reason === 'pipeline_error_not_provenance_mismatch'
    ? pipelineTransientRedispatchDecision({ failure: failure ?? null, businessDate: options.businessDate, nowMs }) ?? provenance
    : provenance
  const lastError = failure?.last_error ?? null
  if (!decision.retry || !failure) {
    return {
      queued: false,
      canonicalRunId: failure?.canonical_run_id ?? null,
      status: failure?.status ?? 'missing',
      reason: decision.reason,
      lastError,
    }
  }

  const transient = decision.reason === TRANSIENT_REDISPATCH_REASON
  const releaseId = transient ? '' : String(options.workerVersion!.id).trim()
  const sourceSha = transient ? '' : String(options.workerVersion!.tag).trim()
  const recoveryRunId = transient
    ? `pipeline-transient-recovery:${options.businessDate}`
    : `pipeline-provenance-recovery:${options.businessDate}:${releaseId}`
  // The CAS alone does not bound a timeout retry: a failed recovery continuation is
  // adopted back to the chain root id and would pass the CAS again on the same release.
  if (decision.reason === 'provenance_timeout_retry_once_per_release'
    && await env.KV.get(`cron:pipeline-recovery:${options.businessDate}:${releaseId}:enqueued`)) {
    return { queued: false, canonicalRunId: failure.canonical_run_id, status: failure.status,
      reason: 'provenance_timeout_retry_already_used', lastError }
  }
  const cas = opsDb.prepare(`
    UPDATE pipeline_stage_runs
       SET canonical_run_id=?, status='queued', cursor_key=NULL,
           processed_count=0, expected_count=NULL, persisted_count=0,
           attempt_count=0, lease_owner=NULL, lease_expires_at=NULL,
           queued_at=CURRENT_TIMESTAMP, started_at=NULL, completed_at=NULL,
           last_error=NULL, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=?
       AND (
         (status='success' AND canonical_run_id<>?)
         OR (status='error' AND canonical_run_id=?)
       )
       AND EXISTS (
         SELECT 1
           FROM pipeline_stage_runs pipeline
          WHERE pipeline.business_date=?
            AND pipeline.stage='pipeline_execution'
            AND pipeline.canonical_run_id=?
            AND pipeline.status='error'
            AND pipeline.last_error=?
            AND pipeline.updated_at=?
       )
       ${transient ? `AND NOT EXISTS (
         SELECT 1 FROM pipeline_stage_runs marker
          WHERE marker.business_date=? AND marker.stage='${PIPELINE_AUTO_REDISPATCH_STAGE}'
       )` : ''}
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
    recoveryRunId,
    options.businessDate,
    POST_SCREENER_CONTINUATION_STAGE,
    recoveryRunId,
    recoveryRunId,
    options.businessDate,
    failure.canonical_run_id,
    failure.last_error,
    failure.updated_at,
    ...(transient ? [options.businessDate] : []),
  )
  type Row = import('./pipelineStageLease').PipelineStageRow
  let recovered: Row | null
  if (transient) {
    // The once-per-date marker commits in the same batch as the CAS, and only when the CAS
    // queued this recovery id, so a failed recovery continuation can never pass again.
    const [claimed] = await opsDb.batch<Row>([cas, opsDb.prepare(`
      INSERT OR IGNORE INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, completed_at)
      SELECT ?, '${PIPELINE_AUTO_REDISPATCH_STAGE}', ?, 'success', ?, CURRENT_TIMESTAMP
       WHERE EXISTS (
         SELECT 1 FROM pipeline_stage_runs continuation
          WHERE continuation.business_date=? AND continuation.stage=?
            AND continuation.canonical_run_id=? AND continuation.status='queued'
       )
    `).bind(options.businessDate, recoveryRunId, failure.canonical_run_id,
      options.businessDate, POST_SCREENER_CONTINUATION_STAGE, recoveryRunId)])
    recovered = claimed?.results?.[0] ?? null
  } else {
    recovered = await cas.first<Row>()
  }

  if (!recovered) {
    const current = await opsDb.prepare(`
      SELECT canonical_run_id, status
        FROM pipeline_stage_runs
       WHERE business_date=? AND stage=?
    `).bind(options.businessDate, POST_SCREENER_CONTINUATION_STAGE)
      .first<{ canonical_run_id?: string | null; status?: string | null }>()
    // A concurrent tick that lost the CAS sees its winner's recovery still in flight: not blocked.
    const inFlight = transient && current?.canonical_run_id === recoveryRunId
      && ['queued', 'running'].includes(String(current?.status ?? ''))
    const used = transient && !inFlight && await opsDb.prepare(`
      SELECT 1 AS used FROM pipeline_stage_runs WHERE business_date=? AND stage='${PIPELINE_AUTO_REDISPATCH_STAGE}'
    `).bind(options.businessDate).first<{ used: number }>()
    return {
      queued: false,
      canonicalRunId: String(current?.canonical_run_id ?? '').trim() || null,
      // A used retry reports the failed pipeline, so the watchdog treats the date as blocked.
      status: used ? failure.status : String(current?.status ?? 'missing'),
      reason: inFlight ? 'transient_redispatch_in_flight'
        : used ? 'transient_redispatch_already_used'
        : current?.canonical_run_id === recoveryRunId
        ? 'release_recovery_already_claimed'
        : 'recovery_cas_not_acquired',
      lastError,
    }
  }

  await logSchedulerResult(env.KV, 'evening-chain', {
    status: 'running',
    summary: transient
      ? `pipeline transient recovery queued for ${options.businessDate}; failed_run_id=${failure.canonical_run_id}; recovery_run_id=${recoveryRunId}; source=${options.source}`
      : `pipeline provenance recovery queued for ${options.businessDate}; failed_run_id=${failure.canonical_run_id}; recovery_run_id=${recoveryRunId}; source_sha=${sourceSha}; source=${options.source}`,
    duration_ms: 0,
    run_date: options.businessDate,
    run_id: recoveryRunId,
  })
  try {
    await env.UPDATE_QUEUE.send({
      type: 'post_screener_pipeline',
      cursor: 0,
      triggerTime: options.businessDate,
      runId: recoveryRunId,
      shardCount: 1,
      attempt: 1,
    })
  } catch (error) {
    await markPipelineStageFenced(opsDb, {
      businessDate: options.businessDate,
      stage: POST_SCREENER_CONTINUATION_STAGE,
      canonicalRunId: recoveryRunId,
      status: 'error',
      error: error instanceof Error ? error.message : String(error),
    })
    throw error
  }
  if (!transient) {
    await env.KV.put(
      `cron:pipeline-recovery:${options.businessDate}:${releaseId}:enqueued`,
      new Date().toISOString(),
      { expirationTtl: 30 * 86400 },
    ).catch((error) => console.warn('[Queue] Pipeline recovery marker write failed:', error))
  }
  return {
    queued: true,
    canonicalRunId: recoveryRunId,
    status: 'queued',
    reason: decision.reason,
    lastError,
  }
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 */
export const POST_SCREENER_CONTINUATION_PG_SQL = {
  reclaimStaleQueued: {
    statementKey: 'ops:write:c9fb35b49b00ec75',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = $2
   AND canonical_run_id = $3
   AND status = 'queued'
   AND COALESCE(queued_at, updated_at) < to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($4::text)::interval, 'YYYY-MM-DD HH24:MI:SS')
RETURNING canonical_run_id`,
  },
  readPipelineExecutionForCloudReconcile: {
    statementKey: 'ops:read:ba4292d874d3cac1',
    pgSql: `SELECT canonical_run_id, status, cursor_key, last_error, lease_owner, lease_expires_at
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'pipeline_execution'`,
  },
  readPipelineExecutionFailure: {
    statementKey: 'ops:read:129b06efc2fa8fa5',
    pgSql: `SELECT canonical_run_id, status, last_error, updated_at
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'pipeline_execution'`,
  },
  recoveryCasProvenance: {
    statementKey: 'ops:write:2593b246b7c302f2',
    variant: 'provenance',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND (
     (status = 'success' AND canonical_run_id <> $4)
     OR (status = 'error' AND canonical_run_id = $5)
   )
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs pipeline
      WHERE pipeline.business_date = $6
        AND pipeline.stage = 'pipeline_execution'
        AND pipeline.canonical_run_id = $7
        AND pipeline.status = 'error'
        AND pipeline.last_error = $8
        AND pipeline.updated_at = $9
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  recoveryCasTransient: {
    statementKey: 'ops:write:2593b246b7c302f2',
    variant: 'transient',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND (
     (status = 'success' AND canonical_run_id <> $4)
     OR (status = 'error' AND canonical_run_id = $5)
   )
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs pipeline
      WHERE pipeline.business_date = $6
        AND pipeline.stage = 'pipeline_execution'
        AND pipeline.canonical_run_id = $7
        AND pipeline.status = 'error'
        AND pipeline.last_error = $8
        AND pipeline.updated_at = $9
   )
   AND NOT EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs marker
      WHERE marker.business_date = $10
        AND marker.stage = 'pipeline_auto_redispatch'
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  insertAutoRedispatchMarker: {
    statementKey: 'ops:write:2355e9ab260db5fa',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, cursor_key, completed_at
)
SELECT $1::text, 'pipeline_auto_redispatch', $2::text, 'success', $3::text,
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE EXISTS (
   SELECT 1
     FROM ops.pipeline_stage_runs continuation
    WHERE continuation.business_date = $4
      AND continuation.stage = $5
      AND continuation.canonical_run_id = $6
      AND continuation.status = 'queued'
 )
ON CONFLICT DO NOTHING`,
  },
  readContinuationStage: {
    statementKey: 'ops:read:6953f4d89c3b9106',
    pgSql: `SELECT canonical_run_id, status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = $2`,
  },
  checkAutoRedispatchUsed: {
    statementKey: 'ops:read:a4ef95a604b98722',
    pgSql: `SELECT 1 AS used
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'pipeline_auto_redispatch'`,
  },
} as const
