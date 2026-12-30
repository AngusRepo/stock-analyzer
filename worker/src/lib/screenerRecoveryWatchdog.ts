import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { resolveEveningChainRunAuthority } from './eveningChainRunAuthority'
import {
  claimPipelineStage,
  enqueuePipelineStage,
  type PipelineStageRow,
} from './pipelineStageLease'
import {
  enqueuePostScreenerPipelineContinuation,
  enqueuePostScreenerPipelineRecovery,
  TRANSIENT_REDISPATCH_REASON,
} from './postScreenerContinuation'
import { finLabLateRetryCutoffTw } from './finlabSourceContract'
import { manifestRepeatingWindow } from './schedulerManifestGovernance'
import { resolveTwTradingSession } from './schedulerPolicy'
import { alertScreenerChipStale, logScreenerAlertOnce, type ScreenerChipFreshness } from './screenerMarketData'

const SCREENER_STAGE = 'screener_v2'
const SCREENER_LEASE_SECONDS = 6000
const SCREENER_MAX_ATTEMPTS = 3

type TriggerScreener = (
  env: Bindings,
  runDate?: string | null,
  options?: { chainRunId?: string },
) => Promise<unknown>

type FunnelClosure = {
  run_id?: string | null
  universe_count?: number | string | null
  final_count?: number | string | null
}

type CallbackReceipt = {
  accepted: boolean
  reason: string
  canonicalRunId: string | null
  producerRunId: string | null
}

export function screenerLeaseExpired(row: Pick<PipelineStageRow, 'status' | 'lease_expires_at'>, nowMs = Date.now()): boolean {
  if (row.status !== 'running') return false
  const expiresAt = String(row.lease_expires_at ?? '').trim()
  if (!expiresAt) return true
  const normalized = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(expiresAt)
    ? expiresAt
    : `${expiresAt.replace(' ', 'T')}Z`
  const expiresMs = Date.parse(normalized)
  return !Number.isFinite(expiresMs) || expiresMs <= nowMs
}

export function screenerRetryDecision(
  row: Pick<PipelineStageRow, 'status' | 'attempt_count' | 'lease_expires_at'> | null,
  nowMs = Date.now(),
): { retry: boolean; reason: string } {
  if (!row) return { retry: true, reason: 'stage_missing' }
  if (row.status === 'success') return { retry: false, reason: 'stage_success' }
  if (row.status === 'running' && !screenerLeaseExpired(row, nowMs)) {
    return { retry: false, reason: 'active_lease' }
  }
  if (Number(row.attempt_count ?? 0) >= SCREENER_MAX_ATTEMPTS) {
    return { retry: false, reason: 'retry_exhausted' }
  }
  return { retry: true, reason: row.status === 'running' ? 'lease_expired' : `stage_${row.status}` }
}

async function loadScreenerStage(db: D1Database, businessDate: string): Promise<PipelineStageRow | null> {
  return db.prepare(`
    SELECT business_date, stage, canonical_run_id, status, cursor_key,
           processed_count, expected_count, persisted_count, attempt_count,
           lease_owner, lease_expires_at
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage=?
  `).bind(businessDate, SCREENER_STAGE).first<PipelineStageRow>()
}

async function loadCanonicalChainRunId(db: D1Database, businessDate: string): Promise<string | null> {
  const row = await db.prepare(`
    SELECT canonical_run_id
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage='screener_v2'
     ORDER BY updated_at DESC
     LIMIT 1
  `).bind(businessDate).first<{ canonical_run_id?: string | null }>()
  return String(row?.canonical_run_id ?? '').trim() || null
}

function triggerProducerRunId(result: unknown): string | null {
  if (result && typeof result === 'object' && !Array.isArray(result)) {
    const candidate = String((result as Record<string, unknown>).run_id ?? '').trim()
    if (candidate) return candidate
  }
  const match = String(result ?? '').match(/(?:^|\s)run_id=([^\s;]+)/)
  return String(match?.[1] ?? '').trim() || null
}

function activeExecutionCollision(error: unknown): boolean {
  return /already has an active execution/i.test(error instanceof Error ? error.message : String(error))
}

async function bindScreenerProducerRun(
  db: D1Database,
  input: { businessDate: string; canonicalRunId: string; ownerId: string; producerRunId: string },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET cursor_key=?, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
    RETURNING cursor_key
  `).bind(
    input.producerRunId,
    input.businessDate,
    SCREENER_STAGE,
    input.canonicalRunId,
    input.ownerId,
  ).first<{ cursor_key?: string | null }>()
  return row?.cursor_key === input.producerRunId
}

async function settleScreenerTriggerFailure(
  db: D1Database,
  input: {
    businessDate: string
    canonicalRunId: string
    ownerId: string
    error: string
    activeCollision: boolean
  },
): Promise<void> {
  if (input.activeCollision) {
    await db.prepare(`
      UPDATE pipeline_stage_runs
         SET status='waiting', attempt_count=MAX(0, attempt_count-1),
             lease_owner=NULL, lease_expires_at=NULL,
             last_error='screener_active_execution_collision_no_attempt_consumed',
             updated_at=CURRENT_TIMESTAMP
       WHERE business_date=? AND stage=? AND canonical_run_id=?
         AND status='running' AND lease_owner=?
    `).bind(input.businessDate, SCREENER_STAGE, input.canonicalRunId, input.ownerId).run()
    return
  }
  await db.prepare(`
    UPDATE pipeline_stage_runs
       SET status='error', lease_owner=NULL, lease_expires_at=NULL,
           completed_at=CURRENT_TIMESTAMP, last_error=?, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
  `).bind(
    input.error.slice(0, 1000),
    input.businessDate,
    SCREENER_STAGE,
    input.canonicalRunId,
    input.ownerId,
  ).run()
}

async function loadSuccessfulFunnel(
  db: D1Database,
  businessDate: string,
  producerRunId: string,
): Promise<FunnelClosure | null> {
  return db.prepare(`
    SELECT run_id, universe_count, final_count
      FROM screener_funnel_runs
     WHERE date=? AND run_id=? AND status='success' AND COALESCE(universe_count, 0) > 0
  `).bind(businessDate, producerRunId).first<FunnelClosure>()
}

export async function triggerCanonicalScreenerStage(
  env: Bindings,
  input: {
    businessDate: string
    canonicalRunId: string
    trigger: TriggerScreener
    ownerId?: string
  },
): Promise<string> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const state = await enqueuePipelineStage(opsDb, {
    businessDate: input.businessDate,
    stage: SCREENER_STAGE,
    runId: input.canonicalRunId,
    resumeWaiting: true,
    adoptRunIdOnResume: true,
  })
  if (state.row.canonical_run_id !== input.canonicalRunId) {
    throw new Error(
      `screener_stage_lineage_mismatch:${input.businessDate}:${state.row.canonical_run_id}:${input.canonicalRunId}`,
    )
  }
  if (!state.shouldEnqueue) {
    return `LOCKED screener stage status=${state.row.status} attempt=${state.row.attempt_count}`
  }

  const ownerId = input.ownerId || `${input.canonicalRunId}:screener:${Date.now().toString(36)}`
  const claimed = await claimPipelineStage(opsDb, {
    businessDate: input.businessDate,
    stage: SCREENER_STAGE,
    ownerId,
    leaseSeconds: SCREENER_LEASE_SECONDS,
  })
  if (!claimed) return 'LOCKED screener stage claim unavailable'
  if (Number(claimed.attempt_count ?? 0) > SCREENER_MAX_ATTEMPTS) {
    await settleScreenerTriggerFailure(opsDb, {
      businessDate: input.businessDate,
      canonicalRunId: input.canonicalRunId,
      ownerId,
      error: 'screener_recovery_attempt_limit_exceeded',
      activeCollision: false,
    })
    throw new Error(`screener_recovery_attempt_limit_exceeded:${input.businessDate}`)
  }

  try {
    const result = await input.trigger(env, input.businessDate, { chainRunId: input.canonicalRunId })
    const producerRunId = triggerProducerRunId(result)
    if (!producerRunId) throw new Error('screener_trigger_producer_run_id_missing')
    const bound = await bindScreenerProducerRun(opsDb, {
      businessDate: input.businessDate,
      canonicalRunId: input.canonicalRunId,
      ownerId,
      producerRunId,
    })
    if (!bound) throw new Error('screener_trigger_stage_fence_lost')
    return typeof result === 'string' ? result : JSON.stringify(result)?.slice(0, 500) ?? 'triggered'
  } catch (error) {
    await settleScreenerTriggerFailure(opsDb, {
      businessDate: input.businessDate,
      canonicalRunId: input.canonicalRunId,
      ownerId,
      error: error instanceof Error ? error.message : String(error),
      activeCollision: activeExecutionCollision(error),
    })
    throw error
  }
}

export async function recordCanonicalScreenerCallback(
  db: D1Database,
  input: {
    businessDate: string
    canonicalRunId: string
    producerRunId: string
    status: 'success' | 'error' | 'skipped'
    error?: string
  },
): Promise<CallbackReceipt> {
  const stage = await loadScreenerStage(db, input.businessDate)
  if (!stage) return { accepted: false, reason: 'screener_stage_missing', canonicalRunId: null, producerRunId: null }
  if (stage.canonical_run_id !== input.canonicalRunId) {
    return {
      accepted: false,
      reason: 'screener_callback_lineage_mismatch',
      canonicalRunId: stage.canonical_run_id,
      producerRunId: stage.cursor_key,
    }
  }
  if (!stage.cursor_key || stage.cursor_key !== input.producerRunId) {
    return {
      accepted: false,
      reason: 'screener_callback_producer_mismatch',
      canonicalRunId: stage.canonical_run_id,
      producerRunId: stage.cursor_key,
    }
  }
  if (stage.status === 'success' && input.status !== 'success') {
    return {
      accepted: false,
      reason: 'screener_callback_stale_non_success_after_success',
      canonicalRunId: stage.canonical_run_id,
      producerRunId: stage.cursor_key,
    }
  }
  if (stage.status === 'success') {
    return {
      accepted: true,
      reason: 'callback_terminal_already_success',
      canonicalRunId: stage.canonical_run_id,
      producerRunId: stage.cursor_key,
    }
  }
  if (input.status === 'success') {
    const funnel = await loadSuccessfulFunnel(db, input.businessDate, input.producerRunId)
    if (!funnel?.run_id) {
      return {
        accepted: false,
        reason: 'screener_callback_exact_funnel_missing',
        canonicalRunId: stage.canonical_run_id,
        producerRunId: stage.cursor_key,
      }
    }
  }
  const terminalStatus = input.status === 'success' ? 'success' : 'error'
  const updated = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET status=?, last_error=?, lease_owner=NULL, lease_expires_at=NULL,
           completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=? AND canonical_run_id=? AND cursor_key=?
       AND (status<>'success' OR ?='success')
    RETURNING status
  `).bind(
    terminalStatus,
    input.status === 'success' ? null : String(input.error || input.status).slice(0, 1000),
    input.businessDate,
    SCREENER_STAGE,
    input.canonicalRunId,
    input.producerRunId,
    terminalStatus,
  ).first<{ status?: string }>()
  if (!updated) {
    return {
      accepted: false,
      reason: 'screener_callback_stage_fence_lost',
      canonicalRunId: stage.canonical_run_id,
      producerRunId: stage.cursor_key,
    }
  }
  return {
    accepted: true,
    reason: `callback_${input.status}`,
    canonicalRunId: stage.canonical_run_id,
    producerRunId: stage.cursor_key,
  }
}

/**
 * C28-18: the screener job records chip freshness in the funnel metadata; the Worker writes the
 * one-per-date ops stale warn when the watchdog verifies the canonical funnel. Never blocks.
 */
export async function alertScreenerChipStaleFromFunnel(env: Bindings, opsDb: D1Database, businessDate: string,
  funnelRunId: string): Promise<boolean> {
  try {
    const row = await opsDb.prepare('SELECT metadata FROM screener_funnel_runs WHERE date=? AND run_id=?')
      .bind(businessDate, funnelRunId).first<{ metadata?: string | null }>()
    const freshness = row?.metadata ? JSON.parse(row.metadata)?.chipFreshness : null
    if (!freshness || typeof freshness !== 'object' || typeof freshness.stale !== 'boolean') return false
    return await alertScreenerChipStale(env, businessDate, freshness as ScreenerChipFreshness)
  } catch {
    return false
  }
}

/** NEW-86: minutes after the FinLab late-lane retry cutoff before a missing screener run is reported. */
export const SCREENER_MISSING_ALERT_GRACE_MINUTES = 30
/** evening-chain states that can still legitimately start the screener (FinLab late-lane retries log `triggered`). */
const EVENING_CHAIN_ACTIVE = new Set(['waiting', 'running', 'triggered'])

const twDayStartMs = (businessDate: string) => Date.parse(`${businessDate}T00:00:00+08:00`)
const twClock = (ms: number) => new Date(ms + 8 * 3600_000).toISOString().slice(11, 16)

/** The alert opens at the contract cutoff + grace; an active chain defers it to the last same-day watchdog tick. */
export function screenerMissingAlertTimes(businessDate: string): { alertAtMs: number; finalTickMs: number } {
  const [hour, minute] = finLabLateRetryCutoffTw().split(':').map(Number)
  const dayStart = twDayStartMs(businessDate)
  return {
    alertAtMs: dayStart + (hour * 60 + minute + SCREENER_MISSING_ALERT_GRACE_MINUTES) * 60_000,
    finalTickMs: dayStart + manifestRepeatingWindow('screener-v2-watchdog').lastSameDayTwMinute * 60_000,
  }
}

async function alertScreenerRunMissing(env: Bindings, businessDate: string, eveningChain: string): Promise<boolean> {
  return logScreenerAlertOnce(env, `cron:alert:screener-v2-missing:${businessDate}`, 'screener-v2-missing',
    `screener did not run for ${businessDate}: no canonical screener_v2 stage and no successful screener funnel; evening-chain=${eveningChain}`,
    { run_date: businessDate, evening_chain: eveningChain })
}

/** NEW-86: a trading day with no screener run is reported once instead of being skipped silently. Never throws on alerting. */
async function screenerRunMissingSummary(env: Bindings, opsDb: D1Database, businessDate: string, nowMs = Date.now()): Promise<string> {
  const skipped = `SKIPPED canonical screener run missing for ${businessDate}`
  const { alertAtMs, finalTickMs } = screenerMissingAlertTimes(businessDate)
  if (nowMs < alertAtMs) return skipped
  const manual = await opsDb.prepare(`
    SELECT run_id
      FROM screener_funnel_runs
     WHERE date=? AND status='success' AND COALESCE(universe_count, 0) > 0
     LIMIT 1
  `).bind(businessDate).first<{ run_id?: string | null }>()
  if (manual?.run_id) return `${skipped}; funnel=${manual.run_id} succeeded outside the canonical chain`
  const session = await resolveTwTradingSession(env.KV, businessDate)
  if (!session.trading) return `${skipped}; non_trading_day=${session.reason}`
  const chain = await env.KV.get(`scheduler:run:evening-chain:${businessDate}`, 'json') as { status?: string } | null
  const eveningChain = String(chain?.status ?? 'missing')
  if (EVENING_CHAIN_ACTIVE.has(eveningChain) && nowMs < finalTickMs) {
    return `${skipped}; evening-chain=${eveningChain}, alert deferred to ${twClock(finalTickMs)} TW`
  }
  await alertScreenerRunMissing(env, businessDate, eveningChain)
  return `status=error screener_run_missing:${businessDate} evening_chain=${eveningChain}`
}

/** FG-05: one ops warn per date when the pipeline is redispatched automatically, and one when it stays in error. */
export async function alertPipelineRecovery(
  env: Bindings,
  businessDate: string,
  recovery: { queued: boolean; canonicalRunId: string | null; reason: string; lastError: string | null },
): Promise<void> {
  const error = String(recovery.lastError ?? '').slice(0, 300)
  const meta = { run_date: businessDate, run_id: recovery.canonicalRunId, reason: recovery.reason, error }
  if (recovery.queued) {
    await logScreenerAlertOnce(env, `cron:alert:pipeline-auto-redispatch:${businessDate}`, 'pipeline-auto-redispatch',
      `pipeline_execution for ${businessDate} failed with a transient error and was redispatched once: ${error}`, meta)
    return
  }
  await logScreenerAlertOnce(env, `cron:alert:pipeline-error-no-auto-redispatch:${businessDate}`, 'pipeline-error-no-auto-redispatch',
    `pipeline_execution for ${businessDate} is in error and was not redispatched (${recovery.reason}); manual recovery needed: ${error}`, meta)
}

export async function runScreenerRecoveryWatchdog(
  env: Bindings,
  trigger: TriggerScreener,
  businessDate: string,
): Promise<string> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(businessDate)) {
    throw new Error(`invalid_screener_watchdog_date:${businessDate}`)
  }
  const opsDb = databaseForDataDomain(env, 'ops')
  const canonicalRunId = await loadCanonicalChainRunId(opsDb, businessDate)
  if (!canonicalRunId) return screenerRunMissingSummary(env, opsDb, businessDate)

  const authority = await resolveEveningChainRunAuthority(env, {
    businessDate,
    canonicalRunId,
    authorityStage: 'screener_v2',
  })
  if (!authority.allowed) {
    return `SKIPPED screener recovery authority denied: ${authority.reason}`
  }

  const stage = await loadScreenerStage(opsDb, businessDate)
  if (stage && stage.canonical_run_id !== canonicalRunId) {
    throw new Error(
      `screener_watchdog_canonical_lineage_mismatch:${businessDate}:${stage.canonical_run_id}:${canonicalRunId}`,
    )
  }
  const producerRunId = String(stage?.cursor_key ?? '').trim()
  const funnel = producerRunId
    ? await loadSuccessfulFunnel(opsDb, businessDate, producerRunId)
    : null
  if (funnel?.run_id) {
    await alertScreenerChipStaleFromFunnel(env, opsDb, businessDate, funnel.run_id)
    const receipt = await recordCanonicalScreenerCallback(opsDb, {
      businessDate,
      canonicalRunId,
      producerRunId,
      status: 'success',
    })
    if (!receipt.accepted) throw new Error(`screener_watchdog_callback_rejected:${receipt.reason}`)
    const continuation = await enqueuePostScreenerPipelineContinuation(env, {
      triggerTime: businessDate,
      runId: canonicalRunId,
      source: 'screener-v2-watchdog-closure',
      summary: `watchdog verified exact screener funnel=${funnel.run_id} universe=${Number(funnel.universe_count ?? 0)}`,
    })
    const pipelineRecovery = !continuation.queued && continuation.status === 'success'
      ? await enqueuePostScreenerPipelineRecovery(env, {
          businessDate,
          workerVersion: env.CF_VERSION_METADATA,
          source: 'screener-v2-watchdog-pipeline-recovery',
        })
      : null
    const blocked = pipelineRecovery?.status === 'error' && !pipelineRecovery.queued
    if (pipelineRecovery && (blocked || pipelineRecovery.reason === TRANSIENT_REDISPATCH_REASON)) {
      await alertPipelineRecovery(env, businessDate, pipelineRecovery)
    }
    return [
      `${blocked ? 'status=error pipeline_blocked' : 'success'} funnel=${funnel.run_id}`,
      `universe=${Number(funnel.universe_count ?? 0)}`,
      `continuation=${continuation.queued ? 'queued' : `already_${continuation.status}`}`,
      `pipeline_recovery=${pipelineRecovery
        ? (pipelineRecovery.queued ? 'queued' : pipelineRecovery.reason)
        : 'not_needed'}`,
    ].join(' ')
  }
  if (stage?.status === 'success') {
    throw new Error(`screener_stage_success_without_exact_funnel:${businessDate}:${producerRunId || 'missing'}`)
  }

  const decision = screenerRetryDecision(stage)
  if (!decision.retry) {
    if (decision.reason === 'retry_exhausted') {
      throw new Error(`screener_recovery_exhausted:${businessDate}:attempts=${Number(stage?.attempt_count ?? 0)}`)
    }
    return `running screener watchdog reason=${decision.reason} attempt=${Number(stage?.attempt_count ?? 0)}`
  }

  const summary = await triggerCanonicalScreenerStage(env, {
    businessDate,
    canonicalRunId,
    trigger,
    ownerId: `${canonicalRunId}:watchdog:${Date.now().toString(36)}`,
  })
  return `triggered same-day screener recovery reason=${decision.reason}; ${summary}`
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 */
export const SCREENER_RECOVERY_WATCHDOG_PG_SQL = {
  loadScreenerStage: {
    statementKey: 'ops:read:5e9f8ef98b40c050',
    pgSql: `SELECT business_date, stage, canonical_run_id, status, cursor_key,
       processed_count, expected_count, persisted_count, attempt_count,
       lease_owner, lease_expires_at
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = $2`,
  },
  loadCanonicalChainRunId: {
    statementKey: 'ops:read:a7cd7e9cfea942d4',
    pgSql: `SELECT canonical_run_id
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'screener_v2'
 ORDER BY updated_at DESC NULLS LAST
 LIMIT 1`,
  },
  bindProducerRun: {
    statementKey: 'ops:write:f70cde49d9f4fbcf',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET cursor_key = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id = $4
   AND status = 'running'
   AND lease_owner = $5
RETURNING cursor_key`,
  },
  settleTriggerCollision: {
    statementKey: 'ops:write:8fe4859452a53bae',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'waiting',
       attempt_count = GREATEST(0, attempt_count - 1),
       lease_owner = NULL,
       lease_expires_at = NULL,
       last_error = 'screener_active_execution_collision_no_attempt_consumed',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = $2
   AND canonical_run_id = $3
   AND status = 'running'
   AND lease_owner = $4`,
  },
  settleTriggerError: {
    statementKey: 'ops:write:10780ba633cf1dd1',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'error',
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id = $4
   AND status = 'running'
   AND lease_owner = $5`,
  },
  loadSuccessfulFunnel: {
    statementKey: 'ops:read:ab03e2f5a9cc436b',
    pgSql: `SELECT run_id, universe_count, final_count
  FROM ops.screener_funnel_runs
 WHERE date = $1 AND run_id = $2 AND status = 'success' AND COALESCE(universe_count, 0) > 0`,
  },
  recordCanonicalCallback: {
    statementKey: 'ops:write:6b826297be28c665',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = $1,
       last_error = $2,
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3
   AND stage = $4
   AND canonical_run_id = $5
   AND cursor_key = $6
   AND (status <> 'success' OR $7::text = 'success')
RETURNING status`,
  },
  readFunnelMetadata: {
    statementKey: 'ops:read:1e36d733a7e4cb04',
    pgSql: `SELECT metadata
  FROM ops.screener_funnel_runs
 WHERE date = $1 AND run_id = $2`,
  },
  findSuccessfulManualFunnel: {
    statementKey: 'ops:read:528c07f5581f6e6f',
    pgSql: `SELECT run_id
  FROM ops.screener_funnel_runs
 WHERE date = $1 AND status = 'success' AND COALESCE(universe_count, 0) > 0
 LIMIT 1`,
  },
} as const
