// Card #1034 SA #2/#3: walks refreshStrategyMarginalEdgeV4 to the promotion cutover call site.
// `navOwnsStrategyReplacement` only returns true or throws, so `promoted` is unreachable in production today; this
// file swaps that one gate (and records withDomainTransaction) before loading the module, everything else is real.
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import test from 'node:test'

import { LEARNING_READ_OVERLOAD_RETRY_DELAY_MS } from './learningReadPacing'

const load = createRequire(__filename)
const events: string[] = []
let lockDepth = 0

function swapExports(specifier: string, patch: Record<string, unknown>): void {
  const original = load(specifier)
  load.cache[load.resolve(specifier)]!.exports = { ...original, ...patch }
}
swapExports('./strategyAtomicNavReceipt', { navOwnsStrategyReplacement: async () => false })
swapExports('./pgDomainTransaction', {
  withDomainTransaction: async (_db: unknown, domain: string, locks: Array<{ key?: string }>, fn: () => Promise<unknown>) => {
    events.push(`lock:${domain}:${locks.length}`)
    lockDepth += 1
    try { return await fn() } finally { lockDepth -= 1; events.push('unlock') }
  },
})
// The receipt module already pulled the call site in through its own imports: load a copy that binds to the swaps.
delete load.cache[load.resolve('./strategyMarginalEdgeV4')]
const { refreshStrategyMarginalEdgeV4 } = load('./strategyMarginalEdgeV4') as typeof import('./strategyMarginalEdgeV4')

const AS_OF = '2026-04-20'
const CUTOVER = 'INSERT INTO observability_events'
type Cell = { signal_date: string; symbol: string; strategy_id: string; strategy_version: string } & Record<string, unknown>
const cells: Cell[] = []
for (let index = 0; index < 100; index += 1) {
  const date = new Date(Date.UTC(2026, 0, index + 1)).toISOString().slice(0, 10)
  const good = 0.012 + (index % 5) * 0.0004
  const bad = -0.006 + ((index * 3) % 7) * 0.0003
  for (const strategy of ['MATURE', 'INCUMBENT']) {
    const base = {
      signal_date: date, strategy_id: strategy, strategy_version: 'v1',
      family_id: strategy === 'MATURE' ? 'REVENUE_QUALITY_MOMENTUM' : 'TREND_RECLAIM_CONTINUATION',
      production_owner: strategy === 'INCUMBENT' ? 1 : 0,
    }
    cells.push({ ...base, symbol: 'MATURE_GOOD', strategy_hit: strategy === 'MATURE' ? 1 : 0, absolute_return_net: good + 0.003, residual_return_net: good })
    cells.push({ ...base, symbol: 'MATURE_BAD', strategy_hit: strategy === 'INCUMBENT' ? 1 : 0, absolute_return_net: bad - 0.002, residual_return_net: bad })
  }
}
const canonicalRunIds = Object.fromEntries([...new Set(cells.map((row) => row.signal_date))].map((d) => [d, `run-${d}`]))

function fakeDb(cutoverErrors: Error[]): D1Database {
  const prepare = (sql: string) => {
    const normalized = sql.replace(/\s+/g, ' ').trim()
    let args: unknown[] = []
    const stmt = {
      normalized,
      bind: (...values: unknown[]) => { args = values; return stmt },
      run: async () => { events.push(`run:${normalized.slice(0, 60)}`); return { meta: { changes: 1 } } },
      first: async () => (normalized.includes('COUNT(*) AS cnt') ? { cnt: 0 } : null),
      all: async () => {
        if (normalized.includes('FROM strategy_label_matrix_runs_v4')) {
          return { results: Object.entries(canonicalRunIds).map(([signal_date, producer_run_id]) => ({
            producer_run_id, signal_date, labeler_version: 'strategy-labeler-v4-neutral-sentiment-v1',
          })) }
        }
        if (normalized.includes('FROM strategy_label_matrix_v4')) {
          const key = (row: Cell) => `${row.symbol}\0${row.strategy_id}\0${row.strategy_version}`
          const cursor = `${args.at(-5)}\0${args.at(-3)}\0${args.at(-2)}`
          return { results: cells.filter((row) => row.signal_date === args[0] && key(row) > cursor)
            .sort((a, b) => (key(a) < key(b) ? -1 : 1)).slice(0, Number(args.at(-1))) }
        }
        if (normalized.includes("status='active' AND promotion_status='production'")) {
          return { results: [{ strategy_id: 'INCUMBENT', version: 'v1' }] }
        }
        if (normalized.includes("status IN ('active','candidate')")) {
          return { results: [{ strategy_id: 'INCUMBENT', version: 'v1' }, { strategy_id: 'MATURE', version: 'v1' }] }
        }
        return { results: [] }
      },
    }
    return stmt
  }
  return {
    prepare,
    batch: async (statements: Array<{ normalized: string }>) => {
      const cutover = statements.some((row) => row.normalized.startsWith(CUTOVER))
      events.push(cutover ? `cutover:${lockDepth}` : 'batch')
      const error = cutover ? cutoverErrors.shift() : undefined
      if (error) throw error
      return statements.map(() => ({ meta: { changes: 1 } }))
    },
  } as unknown as D1Database
}

async function promote(cutoverErrors: Error[], leaseOkAfterCutoverWait = true) {
  events.length = 0
  let inWritePhase = false
  const leaseLost = new Error('strategy_learning_lease_lost:test')
  return refreshStrategyMarginalEdgeV4(fakeDb(cutoverErrors), AS_OF, {
    allowPromotion: true,
    canonicalRunIds,
    pagePauseMs: 7,
    assertLease: async () => {
      events.push('lease')
      inWritePhase = events.filter((row) => row === 'batch').length >= 2
      if (!leaseOkAfterCutoverWait && inWritePhase) throw leaseLost
    },
    pacing: {
      now: () => 0, // the pacer's own 60 s lease timer never fires: only the call site's lease check can record one
      sleep: async (ms) => {
        assert.equal(lockDepth, 0, 'the pacer must never wait while the advisory lock is held')
        events.push(`sleep:${ms}`)
      },
      log: () => {},
    },
  })
}

test('promotion cutover: pause, then lease check, then lock, then one batch', async () => {
  const result = await promote([])
  assert.equal(result.status, 'promoted', 'the fixture must reach the cutover call site')
  assert.deepEqual(events.slice(-6), ['batch', 'sleep:7', 'lease', 'lock:ops:1', 'cutover:1', 'unlock'])
})

test('promotion cutover: a D1 overload waits outside the lock, checks the lease and takes the lock again', async () => {
  const result = await promote([new Error('D1_ERROR: D1 DB is overloaded')])
  assert.equal(result.status, 'promoted')
  const tail = events.slice(events.indexOf('lock:ops:1') - 2)
  assert.deepEqual(tail, [
    'sleep:7', 'lease', 'lock:ops:1', 'cutover:1', 'unlock',
    'lease', `sleep:${LEARNING_READ_OVERLOAD_RETRY_DELAY_MS}`, 'lease',
    'lease', 'lock:ops:1', 'cutover:1', 'unlock',
  ])
})

test('promotion cutover: a lost lease stops before the lock and sends no cutover batch', async () => {
  await assert.rejects(promote([], false), /strategy_learning_lease_lost/)
  assert.equal(events.some((row) => row.startsWith('lock:') || row.startsWith('cutover:')), false)
})
