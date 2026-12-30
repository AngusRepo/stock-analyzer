import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { describeIndicatorFinalizerWait, readIndicatorFinalizeProgress } from './indicatorFinalizeStages'
import { indicatorFinalizeDeferredKey } from './indicatorQueueRecovery'

/**
 * Scheduler page: what a screener with no receipt yet waits on once the indicator queue has finished
 * (the finalizer stage in progress, or that the finalizer was cut off and waits for a takeover).
 * Display only: an unreadable source leaves the plain "waiting" reading.
 */
export async function loadIndicatorFinalizerWait(
  env: Bindings, date: string, runId: string, nowMs: number,
): Promise<{ text: string; interrupted: boolean } | null> {
  try {
    const [progress, finalized, deferred, lease] = await Promise.all([
      readIndicatorFinalizeProgress(env.KV, date, runId),
      env.KV.get(`cron:indicator-queue:${date}:${runId}:finalized`),
      env.KV.get(indicatorFinalizeDeferredKey(date, runId)),
      databaseForDataDomain(env, 'ops').prepare(`SELECT expires_at FROM scheduler_locks WHERE lock_key=? LIMIT 1`)
        .bind(`indicator-finalize:${date}:${runId}`).first<{ expires_at: string | null }>(),
    ])
    return describeIndicatorFinalizerWait({
      progress, finalized: Boolean(finalized), deferred: Boolean(deferred), leaseExpiresAt: lease?.expires_at ?? null, nowMs,
    })
  } catch (error) {
    console.warn('[schedulerStatus] finalizer wait read failed:', error)
    return null
  }
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants (D1 runtime untouched).
export const INDICATOR_FINALIZER_WAIT_PG_SQL = {
  readLeaseExpiry: {
    statementKey: 'ops:read:31d94dd4a7aaef01',
    pgSql: `SELECT expires_at
  FROM ops.scheduler_locks
 WHERE lock_key = $1
 LIMIT 1`,
  },
} as const
