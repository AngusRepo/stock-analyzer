import { indicatorFinalizeLeaseActive } from './indicatorFinalizeLease'
import { closeHandedOffIndicatorRun } from './indicatorQueueDispatch'
import { reconcileIndicatorShardsDone } from './indicatorShardLedger'
import type { Bindings, UpdateQueueMsg } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { DAILY_READINESS_STAGE_CATALOG } from './opsChainStageCatalog'
import { isTwHoliday } from './schedulerPolicy'
import { logSchedulerResult, type SchedulerRunLogEntry } from './schedulerRunLogger'

export const INDICATOR_QUEUE_SHARD_COUNT = 4
export const INDICATOR_QUEUE_MAX_DELIVERY_ATTEMPTS = 9
export const INDICATOR_QUEUE_STALE_MS = 8 * 60_000
export const INDICATOR_QUEUE_MAX_RECOVERIES = 6

const INDICATOR_QUEUE_STATE_TTL_SECONDS = 7 * 86400
const INDICATOR_QUEUE_WATCHDOG_LEASE_SECONDS = 7 * 60

/** Explicit authenticated operator continuation, never called by cron.
 * A permanent D1 claim makes ambiguous delivery fail closed. Automatic recovery
 * counters and failure receipts remain unchanged, including after delivery fails.
 */
export async function continueCompletedIndicatorFinalizer(
  env: Bindings, date: string, expectedRunId: string, expectedRecoveries: number,
): Promise<string> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || !expectedRunId
    || !Number.isInteger(expectedRecoveries) || expectedRecoveries < INDICATOR_QUEUE_MAX_RECOVERIES) {
    throw Error('indicator_operator_continuation_invalid_identity')
  }
  const entry = await env.KV.get(`scheduler:run:indicator-queue:${date}`, 'json') as SchedulerRunLogEntry | null
  if (!entry || schedulerRunId(entry) !== expectedRunId) throw Error('indicator_operator_run_mismatch')
  const prefix = runPrefix(date, expectedRunId)
  if (await env.KV.get(`${prefix}:finalized`)) throw Error('indicator_operator_already_finalized')
  if (await indicatorFinalizeLeaseActive(env, date, expectedRunId)
    || await env.KV.get(`${prefix}:watchdog-lease`)) throw Error('indicator_operator_active_lease')
  const recovery = await env.KV.get(`${prefix}:watchdog-recoveries`)
  if (recovery !== String(expectedRecoveries)) throw Error('indicator_operator_recovery_count_changed')
  const shardCount = schedulerShardCount(entry)
  if ((await reconcileIndicatorShardsDone(env, date, expectedRunId, shardCount)).length < shardCount) {
    throw Error('indicator_operator_incomplete_shards')
  }
  const db = databaseForDataDomain(env, 'ops')
  const handedOff = await db.prepare(`SELECT canonical_run_id FROM pipeline_stage_runs
    WHERE business_date=? AND stage='screener_v2' AND cursor_key IS NOT NULL AND cursor_key<>''
      AND status IN ('running','success','waiting')`).bind(date).first()
  if (handedOff) throw Error('indicator_operator_already_handed_off')
  const now = new Date().toISOString()
  const claim = await db.prepare(`INSERT INTO scheduler_locks
    (lock_key,owner,run_date,run_id,created_at,expires_at) VALUES (?,?,?,?,?,?)
    ON CONFLICT(lock_key) DO NOTHING`).bind(`indicator-operator-continuation:${date}:${expectedRunId}`,
      `operator:recoveries=${expectedRecoveries}`, date, expectedRunId, now, '9999-12-31T23:59:59.000Z').run()
  if (Number(claim.meta?.changes ?? 0) !== 1) throw Error('indicator_operator_continuation_already_claimed')
  await env.KV.put(`${prefix}:operator-continuation`, JSON.stringify({run_id:expectedRunId,
    run_date:date, original_recoveries:expectedRecoveries, claimed_at:now, automatic_retry:false}))
  await env.UPDATE_QUEUE.send({type:'finalize_update', cursor:0, triggerTime:date,
    runId:expectedRunId, shardCount, attempt:1, continuationAttempt:1})
  return `operator finalizer continuation enqueued; run_id=${expectedRunId}; retained_recoveries=${expectedRecoveries}`
}

function runPrefix(triggerTime: string, runId: string): string {
  return `cron:indicator-queue:${triggerTime}:${runId}`
}

/** Written by the finalizer when it defers itself with a delayed message; expires shortly after that delay. */
export function indicatorFinalizeDeferredKey(triggerTime: string, runId: string): string {
  return `${runPrefix(triggerTime, runId)}:finalize-deferred`
}

function boundedShardCount(value: unknown): number {
  const parsed = Number(value)
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > 32) return INDICATOR_QUEUE_SHARD_COUNT
  return parsed
}

function schedulerRunId(entry: SchedulerRunLogEntry): string | null {
  const direct = String(entry.run_id ?? '').trim()
  if (direct) return direct
  const matched = String(entry.summary ?? '').match(/(?:^|;\s*)run_id=([^;\s]+)/)
  return matched?.[1] ?? null
}

function schedulerShardCount(entry: SchedulerRunLogEntry): number {
  const matched = String(entry.summary ?? '').match(/(?:^|;\s*)shards=(\d+)/)
  return boundedShardCount(matched?.[1])
}

export function indicatorQueueRetryDelaySeconds(attempts: number, shardIndex = 0): number {
  const safeAttempts = Math.max(1, Math.min(10, Math.floor(Number(attempts) || 1)))
  const exponential = Math.min(300, 15 * (2 ** (safeAttempts - 1)))
  return Math.min(600, exponential + Math.max(0, Math.floor(shardIndex)) * 7)
}

export async function recordIndicatorQueueMessageFailure(
  env: Bindings,
  msg: UpdateQueueMsg,
  error: unknown,
  attempts: number,
): Promise<void> {
  if (msg.type !== 'update_batch') return
  const triggerTime = String(msg.triggerTime ?? '').trim()
  const runId = String(msg.runId ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime) || !runId) return

  const shardIndex = Number.isFinite(msg.shardIndex) ? Number(msg.shardIndex) : 0
  const shardCount = boundedShardCount(msg.shardCount)
  const safeAttempts = Math.max(1, Math.floor(Number(attempts) || 1))
  const message = (error instanceof Error ? error.message : String(error)).slice(0, 1200)
  const prefix = runPrefix(triggerTime, runId)
  await env.KV.put(
    `${prefix}:failure:${shardIndex}`,
    JSON.stringify({
      trigger_time: triggerTime,
      run_id: runId,
      shard_index: shardIndex,
      shard_count: shardCount,
      cursor: Number(msg.cursor ?? 0),
      attempts: safeAttempts,
      error: message,
      failed_at: new Date().toISOString(),
    }),
    { expirationTtl: INDICATOR_QUEUE_STATE_TTL_SECONDS },
  )

  const exhausted = safeAttempts >= INDICATOR_QUEUE_MAX_DELIVERY_ATTEMPTS
  await logSchedulerResult(env.KV, 'indicator-queue', {
    status: exhausted ? 'error' : 'running',
    summary: exhausted
      ? `indicator queue delivery exhausted for ${triggerTime}; run_id=${runId}; shard=${shardIndex + 1}/${shardCount}; cursor=${Number(msg.cursor ?? 0)}; attempts=${safeAttempts}`
      : `indicator queue retry pending for ${triggerTime}; run_id=${runId}; shard=${shardIndex + 1}/${shardCount}; cursor=${Number(msg.cursor ?? 0)}; attempts=${safeAttempts}`,
    duration_ms: 0,
    run_id: runId,
    run_date: triggerTime,
    error: message,
  }, env)
}

export async function recordIndicatorQueueBatchProgress(
  env: Bindings,
  msg: UpdateQueueMsg,
  cursor: number,
  hasMore: boolean,
): Promise<void> {
  const triggerTime = String(msg.triggerTime ?? '').trim()
  const runId = String(msg.runId ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime) || !runId) return
  const shardIndex = Number.isFinite(msg.shardIndex) ? Number(msg.shardIndex) : 0
  const shardCount = boundedShardCount(msg.shardCount)
  const prefix = runPrefix(triggerTime, runId)
  await env.KV.put(`${prefix}:cursor:${shardIndex}`, String(cursor), {
    expirationTtl: INDICATOR_QUEUE_STATE_TTL_SECONDS,
  })
  await env.KV.delete(`${prefix}:failure:${shardIndex}`).catch(() => {})
  await logSchedulerResult(env.KV, 'indicator-queue', {
    status: 'running',
    summary: `indicator queue progress for ${triggerTime}; run_id=${runId}; shard=${shardIndex + 1}/${shardCount}; cursor=${cursor}; has_more=${hasMore ? 1 : 0}`,
    duration_ms: 0,
    run_id: runId,
    run_date: triggerTime,
  })
}

function indicatorQueueExpectedByTw(): string {
  const stage = DAILY_READINESS_STAGE_CATALOG.find((item) => item.stageId === 'indicator-queue')
  const tw = stage?.expectedBy?.tw
  if (!tw || !/^\d{2}:\d{2}$/.test(tw)) {
    throw new Error('indicator_queue_expected_by_missing')
  }
  return tw
}

export function resolveIndicatorWatchdogDate(runDate: string | undefined, nowMs = Date.now()): string {
  if (runDate && runDate.trim()) return runDate.trim()
  const twNowDate = new Date(nowMs + 8 * 3_600_000)
  if (twNowDate.getUTCHours() < 8) {
    return new Date(nowMs - 16 * 3_600_000).toISOString().slice(0, 10)
  }
  return twNowDate.toISOString().slice(0, 10)
}

export async function runIndicatorQueueRecoveryWatchdog(
  env: Bindings,
  runDate?: string,
  schedulerContext?: { businessDate?: string },
): Promise<string> {
  const nowMs = Date.now()
  const triggerTime = resolveIndicatorWatchdogDate(runDate, nowMs)
  if (schedulerContext) schedulerContext.businessDate = triggerTime
  if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
    throw new Error(`indicator_queue_watchdog_invalid_date:${triggerTime}`)
  }
  const entry = await env.KV.get(
    `scheduler:run:indicator-queue:${triggerTime}`,
    'json',
  ) as SchedulerRunLogEntry | null
  if (!entry) {
    const dow = new Date(`${triggerTime}T00:00:00Z`).getUTCDay()
    const tradingDay = dow !== 0 && dow !== 6 && !(await isTwHoliday(env.KV, triggerTime))
    const expectedBy = indicatorQueueExpectedByTw()
    const expectedByMs = Date.parse(`${triggerTime}T${expectedBy}:00+08:00`)
    if (tradingDay && Number.isFinite(expectedByMs) && nowMs >= expectedByMs) {
      const eveningEntry = await env.KV.get(
        `scheduler:run:evening-chain:${triggerTime}`,
        'json',
      ) as SchedulerRunLogEntry | null
      const eveningStatus = String(eveningEntry?.status ?? '').trim() || 'missing'
      const summary = `status=error indicator queue receipt missing past expected_by for ${triggerTime}; expected_by=${expectedBy}; evening_chain=${eveningStatus}`
      await logSchedulerResult(env.KV, 'indicator-queue-watchdog', {
        status: 'error', summary, duration_ms: 0, run_date: triggerTime, error: summary,
      }, env)
      return summary
    }
    const summary = `skipped: indicator queue receipt missing for ${triggerTime}`
    await logSchedulerResult(env.KV, 'indicator-queue-watchdog', {
      status: 'skipped', summary, duration_ms: 0, run_date: triggerTime,
    })
    return summary
  }

  const runId = schedulerRunId(entry)
  if (!runId) throw new Error(`indicator_queue_watchdog_run_id_missing:${triggerTime}`)
  const shardCount = schedulerShardCount(entry)
  const prefix = runPrefix(triggerTime, runId)
  // The finalized marker is written only after the finalizer (or a screener handoff) closed the run;
  // the KV receipt can still say running because the finalizer reports on evening-chain instead.
  if (await env.KV.get(`${prefix}:finalized`)) {
    return `skipped: indicator queue and finalizer already complete for ${triggerTime}; run_id=${runId}`
  }
  const exhaustedKey = `${prefix}:watchdog-exhausted`
  if (await env.KV.get(exhaustedKey)) {
    const summary = `status=error indicator queue watchdog exhausted (already alerted) for ${triggerTime}; run_id=${runId}`
    await logSchedulerResult(env.KV, 'indicator-queue-watchdog', {
      status: 'error', summary, duration_ms: 0, run_id: runId, run_date: triggerTime, error: summary,
    }, env)
    return summary
  }
  const timestampMs = Date.parse(String(entry.timestamp ?? ''))
  const ageMs = Number.isFinite(timestampMs) ? Date.now() - timestampMs : Number.POSITIVE_INFINITY
  if (ageMs < INDICATOR_QUEUE_STALE_MS) {
    return `skipped: indicator queue heartbeat fresh for ${triggerTime}; run_id=${runId}; age_ms=${Math.max(0, ageMs)}`
  }

  // A long-running finalizer is not a lost queue delivery. Do not spend the
  // finite recovery budget or enqueue duplicate work while its D1 lease is live.
  if (await indicatorFinalizeLeaseActive(env, triggerTime, runId)) {
    return `skipped: indicator finalizer lease active for ${triggerTime}; run_id=${runId}`
  }
  // The finalizer released its lease between its own delayed retries; it is still the owner.
  if (await env.KV.get(indicatorFinalizeDeferredKey(triggerTime, runId))) {
    return `skipped: indicator finalizer continuation deferred for ${triggerTime}; run_id=${runId}`
  }
  // Same Ops D1 count as the finalizer (indicatorShardLedger), so a finalize_update queued here is one
  // the finalizer can confirm; a shard missing there (and without a pre-ledger KV done marker to adopt) is
  // re-run from its cursor and records itself.
  const doneShards = new Set(await reconcileIndicatorShardsDone(env, triggerTime, runId, shardCount))
  // Every shard is done and this same run already handed off to screener_v2: the finalizer closed it.
  // A stuck shard, or a screener cursor from another run, still needs recovery.
  if (doneShards.size >= shardCount && await closeHandedOffIndicatorRun(env, triggerTime, runId, { sameRunOnly: true })) {
    return `skipped: indicator run handed off to screener_v2 for ${triggerTime}; run_id=${runId}`
  }

  const leaseKey = `${prefix}:watchdog-lease`
  if (await env.KV.get(leaseKey)) {
    return `skipped: indicator queue watchdog lease active for ${triggerTime}; run_id=${runId}`
  }
  await env.KV.put(leaseKey, new Date().toISOString(), {
    expirationTtl: INDICATOR_QUEUE_WATCHDOG_LEASE_SECONDS,
  })

  const recoveryKey = `${prefix}:watchdog-recoveries`
  const recoveryCount = Number.parseInt((await env.KV.get(recoveryKey)) ?? '0', 10) || 0
  if (recoveryCount >= INDICATOR_QUEUE_MAX_RECOVERIES) {
    const error = `indicator queue watchdog exhausted for ${triggerTime}; run_id=${runId}; recoveries=${recoveryCount}`
    // Alert once. Later ticks until the cron window ends must not rewrite evening-chain or fail again.
    await env.KV.put(exhaustedKey, new Date().toISOString(), { expirationTtl: INDICATOR_QUEUE_STATE_TTL_SECONDS })
    await Promise.all([
      logSchedulerResult(env.KV, 'indicator-queue', {
        status: 'error', summary: error, duration_ms: 0, run_id: runId, run_date: triggerTime, error,
      }, env),
      logSchedulerResult(env.KV, 'evening-chain', {
        status: 'error', summary: error, duration_ms: 0, run_id: runId, run_date: triggerTime, error,
      }, env),
    ])
    throw new Error(error)
  }

  if (doneShards.size >= shardCount) {
    await env.UPDATE_QUEUE.send({
      type: 'finalize_update', cursor: 0, triggerTime, runId, shardCount, attempt: 1, continuationAttempt: 1,
    })
    const nextRecovery = recoveryCount + 1
    await env.KV.put(recoveryKey, String(nextRecovery), {
      expirationTtl: INDICATOR_QUEUE_STATE_TTL_SECONDS,
    })
    const repeated = recoveryCount >= 1
    const watchdogStatus = repeated ? 'error' : 'triggered'
    const prefixToken = repeated ? 'status=error previous_recovery_incomplete' : 'status=triggered'
    const summary = `${prefixToken} indicator finalizer re-enqueued for ${triggerTime}; run_id=${runId}; recovery=${nextRecovery}/${INDICATOR_QUEUE_MAX_RECOVERIES}; done=${doneShards.size}/${shardCount}`
    await logSchedulerResult(env.KV, 'indicator-queue-watchdog', {
      status: watchdogStatus, summary, duration_ms: 0, run_id: runId, run_date: triggerTime,
      error: repeated ? summary : undefined,
    }, repeated ? env : undefined)
    return summary
  }

  const missingShards = Array.from({ length: shardCount }, (_, index) => index)
    .filter((index) => !doneShards.has(index))
  const cursors = await Promise.all(missingShards.map(async (shardIndex) => ({
    shardIndex,
    cursor: Number.parseInt((await env.KV.get(`${prefix}:cursor:${shardIndex}`)) ?? '0', 10) || 0,
  })))
  await env.UPDATE_QUEUE.sendBatch(cursors.map(({ shardIndex, cursor }) => ({
    body: { type: 'update_batch', cursor, triggerTime, runId, shardIndex, shardCount } as UpdateQueueMsg,
  })))
  const nextRecovery = recoveryCount + 1
  await env.KV.put(recoveryKey, String(nextRecovery), {
    expirationTtl: INDICATOR_QUEUE_STATE_TTL_SECONDS,
  })
  const cursorSummary = cursors.map(({ shardIndex, cursor }) => `${shardIndex}:${cursor}`).join(',')
  const repeated = recoveryCount >= 1
  const watchdogStatus = repeated ? 'error' : 'triggered'
  const prefixToken = repeated ? 'status=error previous_recovery_incomplete' : 'status=triggered'
  const summary = `${prefixToken} indicator queue stale shards re-enqueued for ${triggerTime}; run_id=${runId}; recovery=${nextRecovery}/${INDICATOR_QUEUE_MAX_RECOVERIES}; done=${doneShards.size}/${shardCount}; cursors=${cursorSummary}`
  await Promise.all([
    logSchedulerResult(env.KV, 'indicator-queue-watchdog', {
      status: watchdogStatus, summary, duration_ms: 0, run_id: runId, run_date: triggerTime,
      error: repeated ? summary : undefined,
    }, repeated ? env : undefined),
    logSchedulerResult(env.KV, 'indicator-queue', {
      status: 'running', summary, duration_ms: 0, run_id: runId, run_date: triggerTime,
    }),
    logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running', summary, duration_ms: 0, run_id: runId, run_date: triggerTime,
    }),
  ])
  return summary
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants (D1 runtime untouched).
export const INDICATOR_QUEUE_RECOVERY_PG_SQL = {
  readScreenerHandedOff: {
    statementKey: 'ops:read:8253e0185fc25318',
    pgSql: `SELECT canonical_run_id
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'screener_v2'
   AND cursor_key IS NOT NULL
   AND cursor_key <> ''
   AND status IN ('running', 'success', 'waiting')`,
  },
  claimOperatorContinuationLock: {
    statementKey: 'ops:write:0d2407ec37fdf919',
    pgSql: `INSERT INTO ops.scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (lock_key) DO NOTHING`,
  },
} as const
