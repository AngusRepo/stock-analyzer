import type { Bindings, UpdateQueueMsg } from '../types'
import { runWeeklyCleanup, runWeeklyLocalMaintenance } from './localMaintenance'
import { runExternalEvidenceMaterializeDetailed } from './controllerResearchWorkflows'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  isMaintenanceLeaseBusy,
  runWithMaintenanceLease,
  summarizeMaintenanceLeaseResult,
  type MaintenanceLeaseBusy,
} from './maintenanceLease'
import { classifySchedulerSummary, logSchedulerResult } from './schedulerRunLogger'
import {
  readSchedulerExecutionTicket,
  schedulerTicketStatusForRunLog,
  updateSchedulerExecutionTicket,
  type SchedulerExecutionTicketStatus,
} from './schedulerExecutionTickets'
import { refreshPaperKellyCalibration } from './paperKellyCalibration'
import { assertAutomaticPromotionAllowed } from './shadowPromotionGovernance'

type WeeklyRegistryRunner = () => Promise<unknown>

export function requireWeeklyRegistryReadbackSuccess(result: unknown): string {
  const summary = typeof result === 'string' ? result.trim() : ''
  if (!summary.startsWith('model_registry readback=ok')) {
    throw new Error(`weekly model registry readback failed: ${summary || 'non-success response'}`)
  }
  return summary
}

async function putManualRunLog(
  kv: KVNamespace,
  task: string,
  runId: string,
  payload: Record<string, unknown>,
): Promise<void> {
  await kv.put(
    `scheduler:manual:${task}:${runId}`,
    JSON.stringify({
      task,
      run_id: runId,
      timestamp: new Date().toISOString(),
      ...payload,
    }),
    { expirationTtl: 7 * 86400 },
  )
}

export async function runWeeklyCleanupClosure(
  env: Bindings,
  registryRunner?: WeeklyRegistryRunner,
): Promise<string> {
  const cleanup = await runWeeklyCleanup(env)
  const registryReadback = registryRunner
    ? await registryRunner()
    : await (await import('./controllerWorkflows')).runWeeklyModelRegistryCheck(env)
  const registrySummary = requireWeeklyRegistryReadbackSuccess(registryReadback)
  const maintenance = await runWeeklyLocalMaintenance(env)
  if (!cleanup.ok || !maintenance.ok) {
    throw new Error(`weekly cleanup failed ${JSON.stringify({ cleanup, maintenance })}`)
  }
  const knowledgeCutoffDate = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  assertAutomaticPromotionAllowed('paper_kelly', 'paper_position_cap')
  const paperKelly = await refreshPaperKellyCalibration(env, {
    knowledgeCutoffDate,
    allowPromotion: true,
  })
  return `weekly_cleanup_v2 cleanup=${JSON.stringify(cleanup)} maintenance=${JSON.stringify(maintenance)} model-registry=${registrySummary} lifecycle dry-run=required paper-kelly=${paperKelly.status}:${paperKelly.runId}`
}

type DurableTaskResult = {
  summary: string
  receipt?: Record<string, unknown>
  d1Stats?: Record<string, unknown>
}

const DURABLE_TASK_RECOVERY_MAX_ATTEMPTS = 3
const DURABLE_TASK_RECOVERY_MAX_DELAY_SECONDS = 43_200
const DURABLE_TASK_RECOVERY_MIN_DELAY_SECONDS = 5
const DURABLE_TASK_RECOVERY_FENCE_OWNER = 'durable_scheduler_lease_recovery'

export class DurableTaskRecoveryEnqueueError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'DurableTaskRecoveryEnqueueError'
  }
}

export interface DurableTaskRecoverySchedule {
  scheduled: boolean
  reason: 'scheduled' | 'holder_replaced_scheduled' | 'deduplicated' | 'attempt_limit'
  attempt: number
  delaySeconds: number | null
  fenceKey: string | null
}

function maintenanceLeaseExpiryMs(value: string): number {
  const normalized = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(value)
    ? value.replace(' ', 'T') + 'Z'
    : value
  const parsed = Date.parse(normalized)
  return Number.isFinite(parsed) ? parsed : Number.NaN
}

export function durableTaskRecoveryDelaySeconds(leaseExpiresAt: string, nowMs = Date.now()): number {
  const expiresAtMs = maintenanceLeaseExpiryMs(leaseExpiresAt)
  const requested = Number.isFinite(expiresAtMs)
    ? Math.ceil((expiresAtMs - nowMs) / 1000) + DURABLE_TASK_RECOVERY_MIN_DELAY_SECONDS
    : 30
  return Math.min(
    DURABLE_TASK_RECOVERY_MAX_DELAY_SECONDS,
    Math.max(DURABLE_TASK_RECOVERY_MIN_DELAY_SECONDS, requested),
  )
}

function durableTaskRecoveryFenceKey(
  task: NonNullable<UpdateQueueMsg['scheduledTask']>,
  runDate: string,
  holderOwnerId: string,
  attempt: number,
): string {
  return `durable_task_recovery:${task}:${runDate}:${holderOwnerId}:${attempt}`
}

export async function scheduleDurableTaskLeaseRecovery(
  opsDb: D1Database,
  queue: Queue<UpdateQueueMsg>,
  msg: UpdateQueueMsg,
  busy: MaintenanceLeaseBusy,
  nowMs = Date.now(),
): Promise<DurableTaskRecoverySchedule> {
  const task = msg.scheduledTask
  if (!task) throw new DurableTaskRecoveryEnqueueError('durable recovery missing scheduled task')
  const currentAttempt = Math.max(0, Math.floor(Number(msg.durableTaskRecoveryAttempt ?? 0)))
  const expectedOwner = String(msg.durableTaskExpectedLeaseOwner ?? '').trim()
  const holderReplaced = Boolean(expectedOwner && expectedOwner !== busy.holderOwnerId)
  if (currentAttempt >= DURABLE_TASK_RECOVERY_MAX_ATTEMPTS) {
    return {
      scheduled: false,
      reason: 'attempt_limit',
      attempt: currentAttempt,
      delaySeconds: null,
      fenceKey: null,
    }
  }

  const nextAttempt = currentAttempt + 1
  const runId = msg.runId || `${task}-${msg.triggerTime}`
  const fenceKey = durableTaskRecoveryFenceKey(task, msg.triggerTime, busy.holderOwnerId, nextAttempt)
  const delaySeconds = durableTaskRecoveryDelaySeconds(busy.leaseExpiresAt, nowMs)
  const fenceTtlSeconds = Math.min(86_400, Math.max(300, delaySeconds + 900))
  const fenceExpiryModifier = `+${fenceTtlSeconds} seconds`
  let claimed: { lock_key?: string | null } | null
  try {
    claimed = await opsDb.prepare(`
      INSERT INTO scheduler_locks (
        lock_key, owner, run_date, run_id, created_at, expires_at
      ) VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, datetime('now', ?))
      ON CONFLICT(lock_key) DO UPDATE SET
        owner=excluded.owner,
        run_date=excluded.run_date,
        run_id=excluded.run_id,
        created_at=excluded.created_at,
        expires_at=excluded.expires_at
      WHERE scheduler_locks.expires_at IS NULL
         OR scheduler_locks.expires_at <= CURRENT_TIMESTAMP
      RETURNING lock_key
    `).bind(
      fenceKey,
      DURABLE_TASK_RECOVERY_FENCE_OWNER,
      msg.triggerTime,
      runId,
      fenceExpiryModifier,
    ).first<{ lock_key?: string | null }>()
  } catch (error) {
    throw new DurableTaskRecoveryEnqueueError(
      `durable recovery fence failed: ${error instanceof Error ? error.message : String(error)}`,
    )
  }
  if (String(claimed?.lock_key ?? '') !== fenceKey) {
    const existingFence = await opsDb.prepare(`
      SELECT owner, run_id
        FROM scheduler_locks
       WHERE lock_key=?
         AND expires_at > CURRENT_TIMESTAMP
    `).bind(fenceKey).first<{
      owner?: string | null
      run_id?: string | null
    }>()
    const sameClaimResume = String(existingFence?.owner ?? '') === DURABLE_TASK_RECOVERY_FENCE_OWNER
      && String(existingFence?.run_id ?? '') === runId
    if (!sameClaimResume) {
      return {
        scheduled: false,
        reason: 'deduplicated',
        attempt: nextAttempt,
        delaySeconds: null,
        fenceKey,
      }
    }
  }

  try {
    await queue.send({
      ...msg,
      runId,
      durableTaskRecoveryAttempt: nextAttempt,
      durableTaskExpectedLeaseOwner: busy.holderOwnerId,
    }, { delaySeconds })
  } catch (error) {
    await opsDb.prepare(`
      DELETE FROM scheduler_locks
       WHERE lock_key=? AND owner=? AND run_id=?
    `).bind(fenceKey, DURABLE_TASK_RECOVERY_FENCE_OWNER, runId).run().catch(() => {})
    throw new DurableTaskRecoveryEnqueueError(
      `durable recovery enqueue failed: ${error instanceof Error ? error.message : String(error)}`,
    )
  }
  return {
    scheduled: true,
    reason: holderReplaced ? 'holder_replaced_scheduled' : 'scheduled',
    attempt: nextAttempt,
    delaySeconds,
    fenceKey,
  }
}

const RETIRED_S12_CALIBRATION_TASK = 's12-smcvwap-calibration'

export async function releaseDurableTaskRecoveryFence(
  opsDb: D1Database,
  msg: UpdateQueueMsg,
  runId: string,
): Promise<boolean> {
  const task = msg.scheduledTask
  const attempt = Math.max(0, Math.floor(Number(msg.durableTaskRecoveryAttempt ?? 0)))
  const expectedOwner = String(msg.durableTaskExpectedLeaseOwner ?? '').trim()
  if (!task || attempt <= 0 || !expectedOwner) return false
  const fenceKey = durableTaskRecoveryFenceKey(task, msg.triggerTime, expectedOwner, attempt)
  const released = await opsDb.prepare(`
    DELETE FROM scheduler_locks
     WHERE lock_key=? AND owner=? AND run_id=?
    RETURNING lock_key
  `).bind(fenceKey, DURABLE_TASK_RECOVERY_FENCE_OWNER, runId).first<{ lock_key?: string | null }>()
  return String(released?.lock_key ?? '') === fenceKey
}

async function putTerminalReceipt(
  kv: KVNamespace,
  task: string,
  runDate: string,
  runId: string,
  result: DurableTaskResult,
): Promise<void> {
  await kv.put(
    'scheduler:terminal:' + task + ':' + runDate,
    JSON.stringify({
      schema_version: 'scheduler_terminal_receipt_v1',
      task,
      run_date: runDate,
      run_id: runId,
      status: 'success',
      summary: result.summary,
      materialization_receipt: result.receipt ?? null,
      d1_stats: result.d1Stats ?? null,
      completed_at: new Date().toISOString(),
    }),
    { expirationTtl: 30 * 86400 },
  )
}

export type DurableSchedulerTaskRunner = (
  task: NonNullable<UpdateQueueMsg['scheduledTask']>,
  env: Bindings,
  runDate: string,
) => Promise<DurableTaskResult | MaintenanceLeaseBusy>

// The 23:15 TW external-evidence tick reads the day's daily_recommendations. When the evening chain
// lands them later (10/22, 10/27, 10/29, 10/30, 11/10, 11/16, 11/26, 11/27) the run used to
// materialize 0 stock_theme_features and still report ready. It now waits for them through the bounded
// durable recovery (one re-check per TW checkpoint, DURABLE_TASK_RECOVERY_MAX_ATTEMPTS in all), then errors.
const EXTERNAL_EVIDENCE_RECOMMENDATION_CHECKPOINT_HOURS_TW = [24, 26, 32] // 00:00, 02:00, 08:00 TW next day

function utcLeaseTimestamp(ms: number): string {
  return new Date(ms).toISOString().slice(0, 19).replace('T', ' ')
}

/** Next recommendation re-check for runDate, or null once the last checkpoint has passed. */
export function externalEvidenceRecommendationWait(runDate: string, nowMs = Date.now()): MaintenanceLeaseBusy | null {
  const dayStartMs = Date.parse(`${runDate}T00:00:00+08:00`)
  if (!Number.isFinite(dayStartMs)) throw new Error(`external_evidence_run_date_invalid:${runDate}`)
  const next = EXTERNAL_EVIDENCE_RECOMMENDATION_CHECKPOINT_HOURS_TW
    .map((hours) => dayStartMs + hours * 3600_000)
    .find((checkpointMs) => checkpointMs > nowMs + 60_000)
  if (next === undefined) return null
  const leaseExpiresAt = utcLeaseTimestamp(next)
  return {
    skipped: true,
    reason: `awaiting_daily_recommendations:${runDate}:next_check=${leaseExpiresAt.replace(' ', 'T')}Z`,
    leaseGroup: `external_evidence:${runDate}`,
    holderTaskName: 'daily-recommendations',
    holderOwnerId: `daily_recommendations:${runDate}`,
    leaseExpiresAt,
  }
}

async function countDailyRecommendations(env: Bindings, runDate: string): Promise<number> {
  const row = await databaseForDataDomain(env, 'core')
    .prepare('SELECT COUNT(*) AS n FROM daily_recommendations WHERE date = ?')
    .bind(runDate)
    .first<{ n?: number | null }>()
  return Number(row?.n ?? 0)
}

function awaitDailyRecommendations(runDate: string, nowMs?: number): MaintenanceLeaseBusy {
  const wait = externalEvidenceRecommendationWait(runDate, nowMs)
  if (!wait) {
    throw new Error(`external evidence daily_recommendations missing past last checkpoint target=${runDate}`)
  }
  return wait
}

export async function runExternalEvidenceDurableTask(
  env: Bindings,
  runDate: string,
  deps: {
    countRecommendations?: (env: Bindings, runDate: string) => Promise<number>
    materialize?: typeof runExternalEvidenceMaterializeDetailed
    nowMs?: number
  } = {},
): Promise<DurableTaskResult | MaintenanceLeaseBusy> {
  const recommendations = await (deps.countRecommendations ?? countDailyRecommendations)(env, runDate)
  if (recommendations <= 0) return awaitDailyRecommendations(runDate, deps.nowMs)
  const result = await (deps.materialize ?? runExternalEvidenceMaterializeDetailed)(env, runDate)
  if (result.awaitingRecommendations) return awaitDailyRecommendations(runDate, deps.nowMs)
  return { summary: result.summary, receipt: result.receipt, d1Stats: result.d1Stats }
}

async function runDurableTask(
  task: NonNullable<UpdateQueueMsg['scheduledTask']>,
  env: Bindings,
  runDate: string,
): Promise<DurableTaskResult | MaintenanceLeaseBusy> {
  if (task === 'external-evidence') {
    return runExternalEvidenceDurableTask(env, runDate)
  }
  return {
    summary: summarizeMaintenanceLeaseResult(await runWithMaintenanceLease(databaseForDataDomain(env, 'ops'), {
      taskName: 'weekly-cleanup',
      leaseGroup: 'd1_heavy_maintenance',
      leaseSeconds: 300,
      run: () => runWeeklyCleanupClosure(env),
    })),
  }
}

export async function processDurableSchedulerTask(
  msg: UpdateQueueMsg,
  env: Bindings,
  options: { runTask?: DurableSchedulerTaskRunner } = {},
): Promise<void> {
  const task = msg.scheduledTask
  if (String(task) === RETIRED_S12_CALIBRATION_TASK) {
    // S12 weekly calibration was retired on 2026-12-02. A delivery or lease-recovery message
    // enqueued before the deploy settles its ticket as skipped and is ACKed, not retried into the DLQ.
    const runId = msg.runId || `${RETIRED_S12_CALIBRATION_TASK}-${Date.now()}`
    const opsDb = databaseForDataDomain(env, 'ops')
    if (msg.schedulerTicketId) {
      await updateSchedulerExecutionTicket(opsDb, {
        ticketId: msg.schedulerTicketId,
        runId,
        status: 'skipped',
        authority: 'durable_queue',
        summary: 'skipped s12_weekly_calibration_retired_2026_12_02',
      }).catch((error) => console.warn(`[durable-scheduler] retired S12 ticket settle failed: ${error instanceof Error ? error.message : String(error)}`))
    }
    await releaseDurableTaskRecoveryFence(opsDb, msg, runId).catch(() => false)
    console.log(`[durable-scheduler] retired ${RETIRED_S12_CALIBRATION_TASK} run=${runId} acknowledged without work`)
    return
  }
  if (task !== 'external-evidence' && task !== 'weekly-cleanup') {
    throw new Error(`unsupported durable scheduler task: ${String(task)}`)
  }
  const runDate = msg.triggerTime
  const runId = msg.runId || `${task}-${Date.now()}`
  const startedAt = Date.now()
  const ticketDb = databaseForDataDomain(env, 'ops')
  const updateTicket = async (
    status: SchedulerExecutionTicketStatus,
    summary: string,
    error?: string,
  ): Promise<void> => {
    if (!msg.schedulerTicketId) return
    await updateSchedulerExecutionTicket(ticketDb, {
      ticketId: msg.schedulerTicketId,
      runId,
      status,
      authority: 'durable_queue',
      summary,
      error,
    })
  }

  try {
    try {
      await updateTicket('running', 'durable queue consumer started')
    } catch (error) {
      // A queue redelivery after this run's ticket was settled (the consumer rethrows its
      // terminal error): the ticket guard forbids re-running it, so ACK instead of logging
      // a second failure over the real one and retrying into the DLQ.
      const settled = msg.schedulerTicketId
        ? await readSchedulerExecutionTicket(ticketDb, msg.schedulerTicketId).catch(() => null) : null
      if (settled?.run_id === runId && ['success', 'error', 'skipped', 'blocked'].includes(settled.status)) {
        console.warn(`[durable-scheduler] ${task} run=${runId} redelivered after terminal ${settled.status}; acknowledged`)
        return
      }
      throw error
    }
    const taskResult = await (options.runTask ?? runDurableTask)(task, env, runDate)
    if (isMaintenanceLeaseBusy(taskResult)) {
      const opsDb = databaseForDataDomain(env, 'ops')
      const recovery = await scheduleDurableTaskLeaseRecovery(
        opsDb,
        env.UPDATE_QUEUE,
        { ...msg, runId },
        taskResult,
      )
      if (recovery.reason === 'attempt_limit') {
        const result = {
          status: 'error' as const,
          summary: [
            'durable_recovery_exhausted',
            taskResult.reason,
            `owner=${taskResult.holderOwnerId}`,
            `attempt=${recovery.attempt}/${DURABLE_TASK_RECOVERY_MAX_ATTEMPTS}`,
          ].join(' '),
          duration_ms: Date.now() - startedAt,
          run_id: runId,
          run_date: runDate,
          error: 'bounded durable lease recovery exhausted',
        }
        await updateTicket('error', result.summary, result.error)
        await logSchedulerResult(env.KV, task, result, env)
        await putManualRunLog(env.KV, task, runId, result)
        await releaseDurableTaskRecoveryFence(opsDb, msg, runId)
        return
      }
      const result = {
        status: 'running' as const,
        summary: [
          taskResult.reason.startsWith('awaiting_') ? 'durable_dependency_wait' : 'durable_duplicate_ack',
          taskResult.reason,
          `owner=${taskResult.holderOwnerId}`,
          `recovery=${recovery.reason}`,
          `attempt=${recovery.attempt}/${DURABLE_TASK_RECOVERY_MAX_ATTEMPTS}`,
          `delay_seconds=${recovery.delaySeconds ?? 'none'}`,
        ].join(' '),
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: runDate,
      }
      await updateTicket('running', result.summary)
      await logSchedulerResult(env.KV, task, result, env)
      await putManualRunLog(env.KV, task, runId, result)
      if (recovery.reason !== 'deduplicated') {
        await releaseDurableTaskRecoveryFence(opsDb, msg, runId)
      }
      return
    }
    const status = classifySchedulerSummary(taskResult.summary)
    const result = {
      status,
      summary: taskResult.summary,
      details: taskResult.receipt
        ? ['materialization_receipt=' + JSON.stringify(taskResult.receipt)]
        : undefined,
      duration_ms: Date.now() - startedAt,
      run_id: runId,
      run_date: runDate,
    } as const
    await updateTicket(schedulerTicketStatusForRunLog(status), result.summary)
    await logSchedulerResult(env.KV, task, result, env)
    await putManualRunLog(env.KV, task, runId, { ...result, ...taskResult })
    if (status === 'success') {
      await putTerminalReceipt(env.KV, task, runDate, runId, taskResult)
    }
    await releaseDurableTaskRecoveryFence(databaseForDataDomain(env, 'ops'), msg, runId)
  } catch (error) {
    const recoveryEnqueueRetry = error instanceof DurableTaskRecoveryEnqueueError
    const message = error instanceof Error ? error.message : String(error)
    const result = {
      status: recoveryEnqueueRetry ? 'running' as const : 'error' as const,
      summary: recoveryEnqueueRetry ? `durable_recovery_enqueue_retry ${message}` : message,
      duration_ms: Date.now() - startedAt,
      run_id: runId,
      run_date: runDate,
      error: String(error),
    }
    await updateTicket(recoveryEnqueueRetry ? 'running' : 'error', result.summary, recoveryEnqueueRetry ? undefined : result.error)
    await logSchedulerResult(env.KV, task, result, env)
    await putManualRunLog(env.KV, task, runId, result)
    throw error
  }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
// All 3 writes are single-row atomic PK (`lock_key`) operations on `ops.scheduler_locks`.
export const DURABLE_SCHEDULER_TASK_PG_SQL = {
  claimDurableTaskRecoveryFence: {
    statementKey: 'ops:write:df9fd521ea42cb14',
    pgSql: `INSERT INTO ops.scheduler_locks (
  lock_key, owner, run_date, run_id, created_at, expires_at
) VALUES (
  $1, $2, $3, $4,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $5)
)
ON CONFLICT (lock_key) DO UPDATE SET
  owner = EXCLUDED.owner,
  run_date = EXCLUDED.run_date,
  run_id = EXCLUDED.run_id,
  created_at = EXCLUDED.created_at,
  expires_at = EXCLUDED.expires_at
WHERE ops.scheduler_locks.expires_at IS NULL
   OR ops.scheduler_locks.expires_at <= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING lock_key`,
  },
  readActiveDurableTaskRecoveryFence: {
    statementKey: 'ops:read:ee33b05effbc4470',
    pgSql: `SELECT owner, run_id
  FROM ops.scheduler_locks
 WHERE lock_key = $1
   AND expires_at > to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  rollbackDurableTaskRecoveryFence: {
    statementKey: 'ops:write:eef52d20d0c07073',
    pgSql: `DELETE FROM ops.scheduler_locks
 WHERE lock_key = $1 AND owner = $2 AND run_id = $3`,
  },
  releaseDurableTaskRecoveryFence: {
    statementKey: 'ops:write:0a2d95a3a03ea8da',
    pgSql: `DELETE FROM ops.scheduler_locks
 WHERE lock_key = $1 AND owner = $2 AND run_id = $3
RETURNING lock_key`,
  },
  countDailyRecommendations: {
    statementKey: 'core:read:49931e4fecee5328',
    pgSql: `SELECT COUNT(*) AS n
  FROM core.daily_recommendations
 WHERE date = $1`,
  },
} as const
