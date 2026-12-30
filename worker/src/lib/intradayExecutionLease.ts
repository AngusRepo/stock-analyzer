import { paperExecutionDate, paperExecutionNow } from './paperExecutionScope'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
const INTRADAY_EXECUTION_LOCK_KEY = 'intraday:execution-loop'
const INTRADAY_EXECUTION_LOCK_OWNER = 'intraday_execution_loop'

export async function acquireIntradayExecutionLease(
  db: D1Database,
  runId: string,
  runDate: string,
  ttlSec = 180,
): Promise<boolean> {
  const now = paperExecutionDate().toISOString()
  const expiresAt = new Date(paperExecutionNow() + Math.max(60, ttlSec) * 1000).toISOString()
  return withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:scheduler_lock:${INTRADAY_EXECUTION_LOCK_KEY}`)],
    async () => {
      const result = await db.prepare(`
    INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
    VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(lock_key) DO UPDATE SET
      owner=excluded.owner,
      run_date=excluded.run_date,
      run_id=excluded.run_id,
      created_at=excluded.created_at,
      expires_at=excluded.expires_at
    WHERE scheduler_locks.expires_at IS NOT NULL
      AND scheduler_locks.expires_at <= excluded.created_at
  `).bind(
        INTRADAY_EXECUTION_LOCK_KEY,
        INTRADAY_EXECUTION_LOCK_OWNER,
        runDate,
        runId,
        now,
        expiresAt,
      ).run()
      return Number(result.meta?.changes ?? 0) > 0
    },
  )
}

export async function refreshIntradayExecutionLease(
  db: D1Database,
  runId: string,
  ttlSec = 180,
): Promise<boolean> {
  const expiresAt = new Date(paperExecutionNow() + Math.max(60, ttlSec) * 1000).toISOString()
  const result = await db.prepare(`
    UPDATE scheduler_locks
       SET expires_at = ?
     WHERE lock_key = ?
       AND owner = ?
       AND run_id = ?
  `).bind(
    expiresAt,
    INTRADAY_EXECUTION_LOCK_KEY,
    INTRADAY_EXECUTION_LOCK_OWNER,
    runId,
  ).run()
  return Number(result.meta?.changes ?? 0) > 0
}

export async function releaseIntradayExecutionLease(
  db: D1Database,
  runId: string,
): Promise<void> {
  await db.prepare(`
    DELETE FROM scheduler_locks
     WHERE lock_key = ?
       AND owner = ?
       AND run_id = ?
  `).bind(
    INTRADAY_EXECUTION_LOCK_KEY,
    INTRADAY_EXECUTION_LOCK_OWNER,
    runId,
  ).run()
}

/** run_id of the live (unexpired) intraday execution lease holder, or null when free/expired. */
export async function readIntradayExecutionLeaseHolder(db: D1Database): Promise<string | null> {
  const row = await db.prepare(`
    SELECT run_id FROM scheduler_locks
     WHERE lock_key = ?
       AND owner = ?
       AND expires_at > ?
  `).bind(
    INTRADAY_EXECUTION_LOCK_KEY,
    INTRADAY_EXECUTION_LOCK_OWNER,
    paperExecutionDate().toISOString(),
  ).first<{ run_id: string }>()
  return row?.run_id ?? null
}

export const EOD_EXIT_LEASE_RUN_PREFIX = 'eod-exit:'

/**
 * #692: the 13:20 intraday tick and the 13:20 EOD exit fire in the same minute. EOD holds the lease for
 * ~0–3 s (12/01–12/14 tickets), and a tick that lost the race used to return `partial`, skipping the last
 * entry slot (and #589's 13:20 deadline fill) on every day with holdings. A tick now waits — bounded — only
 * while the holder is an EOD run; an overlapping intraday tick is still suppressed immediately, and the
 * tick never runs concurrently with EOD (AUD-4).
 */
export async function acquireIntradayExecutionLeaseYieldingToEod(
  db: D1Database,
  runId: string,
  runDate: string,
  options: { waitMs?: number; pollMs?: number; ttlSec?: number; sleep?: (ms: number) => Promise<void> } = {},
): Promise<{ acquired: boolean; waitedForEod: boolean; blockedBy: 'intraday' | 'eod' | 'unknown' | null }> {
  const ttlSec = options.ttlSec ?? 180
  if (await acquireIntradayExecutionLease(db, runId, runDate, ttlSec)) return { acquired: true, waitedForEod: false, blockedBy: null }
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)))
  const pollMs = options.pollMs ?? 1_000
  // Bounded by poll rounds, not a clock: the native paper frame freezes the paper clock and forbids Date.now.
  const maxRounds = Math.max(1, Math.ceil((options.waitMs ?? 45_000) / pollMs))
  let waitedForEod = false
  for (let round = 0; ; round += 1) {
    const holder = await readIntradayExecutionLeaseHolder(db)
    if (holder !== null && !holder.startsWith(EOD_EXIT_LEASE_RUN_PREFIX)) return { acquired: false, waitedForEod, blockedBy: 'intraday' }
    if (holder !== null) waitedForEod = true
    else if (await acquireIntradayExecutionLease(db, runId, runDate, ttlSec)) return { acquired: true, waitedForEod, blockedBy: null }
    // Every unsuccessful round sleeps, so a lock row the read and the acquire disagree on cannot spin D1.
    if (round >= maxRounds) return { acquired: false, waitedForEod, blockedBy: holder !== null ? 'eod' : 'unknown' }
    await sleep(pollMs)
  }
}

// Card #956 (P3 ops 956-ng): Additive PG-native SQL constants (D1 runtime untouched).
// Shared writers across batches on `ops.scheduler_locks`:
//   - worker/src/lib/intradayExecutionLease.ts (956-ng): owns `lock_key = 'intraday:execution-loop'` via single-row PK CAS.
//   - worker/src/lib/indicatorQueueRecovery.ts, weeklyResearchRunFence.ts (956-b3 / PR #934).
//   - worker/src/lib/durableSchedulerTask.ts, indicatorQueueDispatch.ts, optunaQueue.ts, s12ResearchLease.ts (956-b4 / PR #944).
//   - worker/src/lib/indicatorFinalizeLease.ts, indicatorShardLedger.ts, updateOrchestrator.ts.
// All 3 writes are single-row PK `lock_key` atomic CAS operations.
export const INTRADAY_EXECUTION_LEASE_PG_SQL = {
  acquireLease: {
    statementKey: 'ops:write:f45ad0a0cfab99b3',
    pgSql: `INSERT INTO ops.scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (lock_key) DO UPDATE SET
  owner = EXCLUDED.owner,
  run_date = EXCLUDED.run_date,
  run_id = EXCLUDED.run_id,
  created_at = EXCLUDED.created_at,
  expires_at = EXCLUDED.expires_at
WHERE ops.scheduler_locks.expires_at IS NOT NULL
  AND ops.scheduler_locks.expires_at <= EXCLUDED.created_at`,
  },
  refreshLease: {
    statementKey: 'ops:write:838f45f323824b41',
    pgSql: `UPDATE ops.scheduler_locks
   SET expires_at = $1
 WHERE lock_key = $2
   AND owner = $3
   AND run_id = $4`,
  },
  releaseLease: {
    statementKey: 'ops:write:9ecdcaacbe6bd18d',
    pgSql: `DELETE FROM ops.scheduler_locks
 WHERE lock_key = $1
   AND owner = $2
   AND run_id = $3`,
  },
  readLeaseHolder: {
    statementKey: 'ops:read:a0c8d0387520b7fe',
    pgSql: `SELECT run_id
  FROM ops.scheduler_locks
 WHERE lock_key = $1
   AND owner = $2
   AND expires_at > $3`,
  },
} as const
