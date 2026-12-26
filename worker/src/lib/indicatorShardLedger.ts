import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'

/**
 * Indicator shard completion, counted in Ops D1. KV.list is eventually consistent: the last shard could
 * miss its peers' (or its own) done marker, conclude it was not last and leave the run to a second,
 * polling finalize_update chain. A D1 row written before the count is always seen by that count, so the
 * shard that completes the set knows it, and exactly one shard (the finalize owner) runs the finalizer.
 * The recovery watchdog and the operator continuation read the same count. Rows live in scheduler_locks
 * beside the indicator dispatch/finalize leases.
 */
const LEDGER_TTL_MS = 7 * 86400_000
const FINALIZE_OWNER_PREFIX = 'shard:'

const shardDoneKey = (date: string, runId: string, shardIndex: number) =>
  `indicator-shard-done:${date}:${runId}:${shardIndex}`
const finalizeOwnerKey = (date: string, runId: string) => `indicator-finalize-owner:${date}:${runId}`

export async function readIndicatorShardsDone(
  env: Bindings, date: string, runId: string, shardCount: number,
): Promise<number[]> {
  const keys = Array.from({ length: shardCount }, (_, index) => shardDoneKey(date, runId, index))
  const rows = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT lock_key FROM scheduler_locks WHERE lock_key IN (${keys.map(() => '?').join(',')})
  `).bind(...keys).all<{ lock_key: string }>()
  const done = new Set(keys)
  return (rows.results ?? [])
    .filter(row => done.has(row.lock_key))
    .map(row => Number(row.lock_key.slice(row.lock_key.lastIndexOf(':') + 1)))
    .sort((a, b) => a - b)
}

async function insertShardDone(env: Bindings, date: string, runId: string, shardIndex: number, now: Date) {
  await databaseForDataDomain(env, 'ops').prepare(`
    INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
    VALUES (?, 'indicator_shard_done', ?, ?, ?, ?)
    ON CONFLICT(lock_key) DO NOTHING
  `).bind(shardDoneKey(date, runId, shardIndex), date, runId, now.toISOString(),
    new Date(now.getTime() + LEDGER_TTL_MS).toISOString()).run()
}

/**
 * Recovery-path count (watchdog, operator continuation). A Worker that predates the ledger left only the
 * KV done marker; markShardComplete writes that marker after the ledger row, so a marker without a row is
 * such a shard. Recovery adopts it into the ledger, so the finalizer's count agrees, instead of re-running
 * or refusing it. Per-key KV reads happen only while the ledger is short of the full set.
 */
export async function reconcileIndicatorShardsDone(
  env: Bindings, date: string, runId: string, shardCount: number,
): Promise<number[]> {
  const done = await readIndicatorShardsDone(env, date, runId, shardCount)
  if (done.length >= shardCount) return done
  const missing = Array.from({ length: shardCount }, (_, index) => index).filter(index => !done.includes(index))
  const legacy = (await Promise.all(missing.map(async index =>
    await env.KV.get(`cron:indicator-queue:${date}:${runId}:done:${index}`) ? index : null)))
    .filter((index): index is number => index != null)
  if (legacy.length === 0) return done
  const now = new Date()
  for (const index of legacy) await insertShardDone(env, date, runId, index, now)
  console.warn(`[indicator-ledger] adopted pre-ledger done markers ${legacy.join(',')} for ${date}; run_id=${runId}`)
  return readIndicatorShardsDone(env, date, runId, shardCount)
}

/** Records this shard as done; finalizeOwner is true for the one shard that runs the finalizer, on every redelivery. */
export async function recordIndicatorShardDone(
  env: Bindings, date: string, runId: string, shardIndex: number, shardCount: number,
): Promise<{ doneCount: number; finalizeOwner: boolean }> {
  const db = databaseForDataDomain(env, 'ops')
  const now = new Date()
  const expiresAt = new Date(now.getTime() + LEDGER_TTL_MS).toISOString()
  await insertShardDone(env, date, runId, shardIndex, now)
  const doneCount = (await readIndicatorShardsDone(env, date, runId, shardCount)).length
  if (doneCount < shardCount) return { doneCount, finalizeOwner: false }
  // Two shards finishing together can both see the full set; the first claim owns the finalizer.
  const owner = `${FINALIZE_OWNER_PREFIX}${shardIndex}`
  await db.prepare(`
    INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
    VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(lock_key) DO NOTHING
  `).bind(finalizeOwnerKey(date, runId), owner, date, runId, now.toISOString(), expiresAt).run()
  const claim = await db.prepare('SELECT owner FROM scheduler_locks WHERE lock_key=?')
    .bind(finalizeOwnerKey(date, runId)).first<{ owner: string }>()
  return { doneCount, finalizeOwner: claim?.owner === owner }
}

// Card #956 (P3 ops 956-b2): Additive PG-native SQL constants & dynamic builder (D1 runtime untouched).
export function buildReadIndicatorShardsDonePgSql(shardCount: number): string {
  const count = Math.max(1, Math.floor(shardCount))
  const placeholders = Array.from({ length: count }, (_, idx) => `$${idx + 1}`).join(', ')
  return `SELECT lock_key
  FROM ops.scheduler_locks
 WHERE lock_key IN (${placeholders})`
}

export const INDICATOR_SHARD_LEDGER_PG_SQL = {
  insertShardDone: {
    statementKey: 'ops:write:47deee1e74dd199d',
    pgSql: `INSERT INTO ops.scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
VALUES ($1, 'indicator_shard_done', $2, $3, $4, $5)
ON CONFLICT (lock_key) DO NOTHING`,
  },
  claimFinalizeOwner: {
    statementKey: 'ops:write:2edb2465ad3c17d9',
    pgSql: `INSERT INTO ops.scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (lock_key) DO NOTHING`,
  },
  readFinalizeOwner: {
    statementKey: 'ops:read:1cd0e14c9d8c8b2b',
    pgSql: `SELECT owner
  FROM ops.scheduler_locks
 WHERE lock_key = $1`,
  },
} as const
