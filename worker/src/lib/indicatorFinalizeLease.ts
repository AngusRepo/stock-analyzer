import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'

export async function indicatorFinalizeLeaseActive(env: Bindings, date: string, runId: string): Promise<boolean> {
  const row = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT expires_at FROM scheduler_locks WHERE lock_key=?
  `).bind(`indicator-finalize:${date}:${runId}`).first<{ expires_at: string | null }>()
  return Boolean(row?.expires_at && Date.parse(row.expires_at) > Date.now())
}

/** Release only this owner after its work settles, including a handled error.
 * A terminated Worker still relies on lease expiry; a failed old owner cannot
 * release the lease of a replacement owner. `keepLease` marks a result whose work
 * handed the lease to a queued next stage; that lease is left for the hop to take over.
 */
export async function withIndicatorFinalizeLease<T>(
  env: Bindings, date: string, runId: string, owner: string, work: () => Promise<T>,
  keepLease?: (result: T) => boolean,
): Promise<T> {
  let handedOff = false
  try {
    const result = await work()
    handedOff = Boolean(keepLease?.(result))
    return result
  } finally {
    if (!handedOff) {
      await databaseForDataDomain(env, 'ops').prepare(`
        UPDATE scheduler_locks SET expires_at=?
         WHERE lock_key=? AND owner=? AND run_date=? AND run_id=?
      `).bind(new Date().toISOString(), `indicator-finalize:${date}:${runId}`, owner, date, runId).run()
    }
  }
}

// Card #956 (P3 ops 956-b2): Additive PG-native SQL constants (D1 runtime untouched).
export const INDICATOR_FINALIZE_LEASE_PG_SQL = {
  loadIndicatorFinalizeLease: {
    statementKey: 'ops:read:dc735dbdd2d5f55f',
    pgSql: `SELECT expires_at
  FROM ops.scheduler_locks
 WHERE lock_key = $1`,
  },
  releaseIndicatorFinalizeLease: {
    statementKey: 'ops:write:578e4e1af8485479',
    pgSql: `UPDATE ops.scheduler_locks
   SET expires_at = $1
 WHERE lock_key = $2 AND owner = $3 AND run_date = $4 AND run_id = $5`,
  },
} as const
