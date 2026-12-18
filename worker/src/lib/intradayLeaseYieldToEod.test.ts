import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  acquireIntradayExecutionLease,
  acquireIntradayExecutionLeaseYieldingToEod,
  readIntradayExecutionLeaseHolder,
  releaseIntradayExecutionLease,
} from './intradayExecutionLease'

// A D1 stand-in for scheduler_locks with an injectable clock (ISO comparisons, like the real table).
function fakeDb() {
  const locks = new Map<string, { run_id: string; expires_at: string }>()
  const db = {
    prepare(sql: string) {
      let args: unknown[] = []
      const st = {
        bind(...a: unknown[]) { args = a; return st },
        async run() {
          if (/INSERT INTO scheduler_locks/.test(sql)) {
            const [key, , , runId, createdAt, expiresAt] = args as string[]
            const held = locks.get(key)
            if (held && held.expires_at > createdAt) return { success: true, meta: { changes: 0 } }
            locks.set(key, { run_id: runId, expires_at: expiresAt }); return { success: true, meta: { changes: 1 } }
          }
          if (/DELETE FROM scheduler_locks/.test(sql)) {
            const [key, , runId] = args as string[]
            if (locks.get(key)?.run_id === runId) locks.delete(key)
            return { success: true, meta: { changes: 1 } }
          }
          throw new Error('unexpected run ' + sql)
        },
        async first() {
          if (/SELECT run_id FROM scheduler_locks/.test(sql)) {
            const [key, , now] = args as string[]
            const held = locks.get(key)
            return held && held.expires_at > now ? { run_id: held.run_id } : null
          }
          throw new Error('unexpected first ' + sql)
        },
      }
      return st
    },
  }
  return { db: db as unknown as D1Database, locks }
}

const DAY = '2026-12-15'

test('#692: a tick that loses the 13:20 race to EOD waits for EOD to release, then runs', async () => {
  const { db } = fakeDb()
  assert.equal(await acquireIntradayExecutionLease(db, `eod-exit:${DAY}:a`, DAY, 600), true)
  let sleeps = 0
  const r = await acquireIntradayExecutionLeaseYieldingToEod(db, `intraday-check:${DAY}:t`, DAY, {
    pollMs: 1,
    sleep: async () => { sleeps += 1; if (sleeps === 3) await releaseIntradayExecutionLease(db, `eod-exit:${DAY}:a`) },
  })
  assert.deepEqual(r, { acquired: true, waitedForEod: true, blockedBy: null })
  assert.equal(await readIntradayExecutionLeaseHolder(db), `intraday-check:${DAY}:t`)
  assert.equal(sleeps, 3)
})

test('#692: an overlapping intraday tick is still suppressed immediately (no wait)', async () => {
  const { db } = fakeDb()
  assert.equal(await acquireIntradayExecutionLease(db, `intraday-check:${DAY}:prev`, DAY), true)
  let sleeps = 0
  const r = await acquireIntradayExecutionLeaseYieldingToEod(db, `intraday-check:${DAY}:t`, DAY, {
    sleep: async () => { sleeps += 1 },
  })
  assert.deepEqual(r, { acquired: false, waitedForEod: false, blockedBy: 'intraday' })
  assert.equal(sleeps, 0)
  assert.equal(await readIntradayExecutionLeaseHolder(db), `intraday-check:${DAY}:prev`)
})

test('#692: the wait is bounded; a tick never runs while EOD still holds the lease (AUD-4)', async () => {
  const { db } = fakeDb()
  assert.equal(await acquireIntradayExecutionLease(db, `eod-exit:${DAY}:stuck`, DAY, 600), true)
  let t = 0
  const r = await acquireIntradayExecutionLeaseYieldingToEod(db, `intraday-check:${DAY}:t`, DAY, {
    waitMs: 5_000, pollMs: 1_000, sleep: async (ms) => { t += ms },
  })
  assert.deepEqual(r, { acquired: false, waitedForEod: true, blockedBy: 'eod' })
  assert.equal(t, 5_000)
  assert.equal(await readIntradayExecutionLeaseHolder(db), `eod-exit:${DAY}:stuck`)
})

test('#692: if another tick grabs the lease right after EOD releases, the waiter stands down', async () => {
  const { db } = fakeDb()
  assert.equal(await acquireIntradayExecutionLease(db, `eod-exit:${DAY}:a`, DAY, 600), true)
  const r = await acquireIntradayExecutionLeaseYieldingToEod(db, `intraday-check:${DAY}:t`, DAY, {
    sleep: async () => {
      await releaseIntradayExecutionLease(db, `eod-exit:${DAY}:a`)
      assert.equal(await acquireIntradayExecutionLease(db, `intraday-check:${DAY}:other`, DAY), true)
    },
  })
  assert.deepEqual(r, { acquired: false, waitedForEod: true, blockedBy: 'intraday' })
  assert.equal(await readIntradayExecutionLeaseHolder(db), `intraday-check:${DAY}:other`)
})

test('#692: a free lease is acquired at once without reading the holder', async () => {
  const { db } = fakeDb()
  const r = await acquireIntradayExecutionLeaseYieldingToEod(db, `intraday-check:${DAY}:t`, DAY, {
    sleep: async () => { throw new Error('must not wait') },
  })
  assert.deepEqual(r, { acquired: true, waitedForEod: false, blockedBy: null })
})

test('#692: a lock row the holder read cannot see (NULL expiry) sleeps every round instead of spinning D1', async () => {
  const { db, locks } = fakeDb()
  locks.set('intraday:execution-loop', { run_id: 'legacy', expires_at: '9999-12-31T00:00:00.000Z' })
  const stuck = {
    prepare(sql: string) {
      const st = db.prepare(sql) as any
      if (/SELECT run_id FROM scheduler_locks/.test(sql)) return { bind: () => ({ first: async () => null }) }
      return st
    },
  } as unknown as D1Database
  let t = 0, sleeps = 0
  const r = await acquireIntradayExecutionLeaseYieldingToEod(stuck, `intraday-check:${DAY}:t`, DAY, {
    waitMs: 3_000, pollMs: 1_000, sleep: async (ms) => { sleeps += 1; t += ms },
  })
  assert.deepEqual(r, { acquired: false, waitedForEod: false, blockedBy: 'unknown' })
  assert.equal(sleeps, 3)
})

test('#692: runIntradayCheck uses the EOD-yielding acquire (wiring)', () => {
  const src = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
  assert.ok(src.includes('await acquireIntradayExecutionLeaseYieldingToEod(opsDb, runId, today)'))
  assert.ok(!/await acquireIntradayExecutionLease\(opsDb, runId, today\)/.test(src))
})
