/**
 * Card #1047 (cloudsql-migration):
 *   1. In PG mode (via PgD1Adapter against live PG16 when CLOUDSQL_TEST_PG_DSN is set),
 *      writing a pending buy with `debate_turns` via `replacePendingBuyState` MUST persist
 *      and read back `debate_turns` via `loadPendingBuySnapshot` through the real
 *      `PRAGMA table_info(pending_buy_items)` -> `information_schema.columns` path.
 *   2. If the `PRAGMA table_info(pending_buy_items)` schema query fails, `pendingBuyStore` MUST
 *      throw loudly instead of swallowing the error and caching `false` (which previously dropped `debate_turns`).
 */
import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  loadPendingBuySnapshot,
  PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL,
  replacePendingBuyState,
} from './pendingBuyStore'
import { createPackAPgSchemas } from './w3PackATestHarness.testSupport'
import {
  GENERATED_PG_SQL_REGISTRY,
  runWithDbRouting,
  sqlSha8,
  type PgSqlRegistryLookup,
} from './pgD1Adapter'

const PG_DSN = process.env.CLOUDSQL_TEST_PG_DSN || process.env.SV_PG_TEST_DSN || process.env.PG16_TEST_URL || ''

function createInMemoryKv(): KVNamespace {
  const store = new Map<string, string>()
  return {
    async get(key: string, type?: string) {
      const val = store.get(key)
      if (val == null) return null
      return type === 'json' ? JSON.parse(val) : val
    },
    async put(key: string, value: string) {
      store.set(key, String(value))
    },
    async delete(key: string) {
      store.delete(key)
    },
  } as unknown as KVNamespace
}

describe('Card #1047 pendingBuyStore debate_turns PG mode & fail-closed', () => {
  it('fails closed (throws, never caches false) when PRAGMA table_info query fails', async () => {
    let pragmaCalls = 0
    const brokenDb = {
      prepare(sql: string) {
        return {
          bind() {
            return this
          },
          async all() {
            if (sql.includes('PRAGMA table_info(pending_buy_items)')) {
              pragmaCalls += 1
              throw new Error('simulated_schema_introspection_failure')
            }
            return { results: [], success: true, meta: {} }
          },
          async first() {
            return {
              id: 1,
              trade_date: '2026-12-30',
              source_reco_date: '2026-12-29',
              status: 'pending',
              debate_status: 'completed',
              candidate_count: 1,
              error_message: null,
              created_at: '2026-12-30 00:00:00',
              updated_at: '2026-12-30 00:00:00',
            }
          },
          async run() {
            return { results: [], success: true, meta: { changes: 0 } }
          },
        }
      },
      async batch() {
        return []
      },
    } as unknown as D1Database

    const env = { PAPER_DB: brokenDb, DB: brokenDb, KV: createInMemoryKv() } as any
    await assert.rejects(
      () => loadPendingBuySnapshot(env, '2026-12-30'),
      /simulated_schema_introspection_failure/,
    )
    // Must NOT have cached `false`: a second call must still query and fail closed.
    await assert.rejects(
      () => loadPendingBuySnapshot(env, '2026-12-30'),
      /simulated_schema_introspection_failure/,
    )
    assert.equal(pragmaCalls, 2)
  })

  it('CR r1 SA #2: throws and never caches false when PRAGMA table_info succeeds with 0 rows', async () => {
    let pragmaCalls = 0
    const emptyProbeDb = {
      prepare(sql: string) {
        return {
          bind() { return this },
          async all() {
            if (sql.includes('PRAGMA table_info(pending_buy_items)')) {
              pragmaCalls += 1
              return { results: [], success: true, meta: {} }
            }
            return { results: [], success: true, meta: {} }
          },
          async first() {
            return {
              id: 1,
              trade_date: '2026-12-30',
              source_reco_date: '2026-12-29',
              status: 'pending',
              debate_status: 'completed',
              candidate_count: 1,
              error_message: null,
              created_at: '2026-12-30 00:00:00',
              updated_at: '2026-12-30 00:00:00',
            }
          },
          async run() {
            return { results: [], success: true, meta: { changes: 0 } }
          },
        }
      },
      async batch() { return [] },
    } as unknown as D1Database

    const env = { PAPER_DB: emptyProbeDb, DB: emptyProbeDb, KV: createInMemoryKv() } as any
    await assert.rejects(
      () => loadPendingBuySnapshot(env, '2026-12-30'),
      /pending_buy_items_schema_probe_empty/,
    )
    await assert.rejects(
      () => loadPendingBuySnapshot(env, '2026-12-30'),
      /pending_buy_items_schema_probe_empty/,
    )
    assert.equal(pragmaCalls, 2)
  })

  it('CR r1 Mandatory #1: schema probe failure leaves 0 new pending_buy_runs and retry succeeds with exact candidate count', async () => {
    let failProbe = true
    let nextRunId = 1
    const insertedRuns: Array<{ id: number; trade_date: string; status: string; candidate_count: number }> = []
    const insertedItems: Array<{ run_id: number; symbol: string }> = []

    const mockD1 = {
      prepare(sql: string) {
        let bound: unknown[] = []
        const stmt = {
          bind(...vals: unknown[]) {
            bound = vals
            return stmt
          },
          async all() {
            if (sql.includes('PRAGMA table_info(pending_buy_items)')) {
              if (failProbe) throw new Error('transient_d1_pragma_overload')
              return { results: [{ name: 'symbol' }, { name: 'debate_turns_json' }], success: true, meta: {} }
            }
            return { results: [], success: true, meta: {} }
          },
          async first() {
            if (sql.includes('INSERT INTO pending_buy_runs')) {
              const id = nextRunId++
              insertedRuns.push({
                id,
                trade_date: String(bound[0]),
                status: String(bound[2]),
                candidate_count: Number(bound[4]),
              })
              return { id }
            }
            if (sql.includes('COUNT(*)')) {
              const count = insertedItems.filter((r) => r.run_id === Number(bound[0])).length
              return { count }
            }
            return null
          },
          async run() {
            if (sql.includes('INSERT INTO pending_buy_items')) {
              insertedItems.push({ run_id: Number(bound[0]), symbol: String(bound[1]) })
            }
            return { results: [], success: true, meta: { changes: 1 } }
          },
        }
        return stmt
      },
      async batch() { return [] },
    } as unknown as D1Database

    const env = { PAPER_DB: mockD1, DB: mockD1, KV: createInMemoryKv() } as any
    const payload = {
      tradeDate: '2026-12-30',
      sourceRecoDate: '2026-12-29',
      status: 'ready' as const,
      debateStatus: 'completed' as const,
      pendingBuys: [
        {
          symbol: '2330',
          name: 'TSMC',
          signal: 'BUY' as const,
          confidence: 0.85,
          ml_entry_price: 950,
          ml_stop_loss: 900,
          ml_target1: 1020,
          ml_target2: 1080,
          reason: 'r1',
          watch_points: ['volume'],
          debate_verdict: 'APPROVE' as const,
          debate_status: 'completed' as const,
          execution_status: 'pending' as const,
          risk_pct: 0.05,
          kelly_pct: 0.1,
        },
        {
          symbol: '2317',
          name: 'Hon Hai',
          signal: 'BUY' as const,
          confidence: 0.8,
          ml_entry_price: 200,
          ml_stop_loss: 185,
          ml_target1: 220,
          ml_target2: 240,
          reason: 'r2',
          watch_points: ['volume'],
          debate_verdict: 'APPROVE' as const,
          debate_status: 'completed' as const,
          execution_status: 'pending' as const,
          risk_pct: 0.05,
          kelly_pct: 0.1,
        },
      ],
    }

    // Attempt 1: schema probe fails BEFORE any UPDATE/INSERT -> 0 runs created
    await assert.rejects(() => replacePendingBuyState(env, payload), /transient_d1_pragma_overload/)
    assert.equal(insertedRuns.length, 0, 'failed schema probe must leave 0 new pending_buy_runs rows')
    assert.equal(insertedItems.length, 0)

    // Attempt 2: schema probe recovers -> writes 1 run and all 2 pending_buy_items
    failProbe = false
    const runId = await replacePendingBuyState(env, payload)
    assert.equal(runId, 1)
    assert.equal(insertedRuns.length, 1)
    assert.equal(insertedRuns[0].candidate_count, 2)
    assert.equal(insertedItems.length, 2)
    assert.deepEqual(insertedItems.map((r) => r.symbol), ['2330', '2317'])
  })

  it('persists and reads back debate_turns in live PG16 mode via PgD1Adapter', { skip: !PG_DSN }, async () => {
    const { Client } = await import('pg')
    const seedClient = new Client({ connectionString: PG_DSN })
    await seedClient.connect()
    try {
      await createPackAPgSchemas(seedClient)
      await seedClient.query(
        `INSERT INTO paper.l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
         VALUES ('plan-card1047-seed', 1, '2026-12-30', 'pol-seed', 1, 'snap-seed', '{}')
         ON CONFLICT (plan_id) DO NOTHING`,
      )
      await seedClient.query(
        `INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id)
         VALUES (1, 'plan-card1047-seed')
         ON CONFLICT (account_id) DO NOTHING`,
      )
    } finally {
      await seedClient.end()
    }

    const executedPragmaPgSql: string[] = []
    const overlayRegistry: PgSqlRegistryLookup = {
      resolve(domain, d1Sql, params) {
        if (domain === 'paper' && d1Sql.trim() === 'PRAGMA table_info(pending_buy_items)') {
          executedPragmaPgSql.push(PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL)
          return {
            pgSql: PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL,
            params: [],
            direction: 'read',
            sha8: sqlSha8(d1Sql),
            locks: [],
          }
        }
        return GENERATED_PG_SQL_REGISTRY.resolve(domain, d1Sql, params)
      },
    }

    const kv = createInMemoryKv()
    await kv.put('db:routing:v1:paper', JSON.stringify({ mode: 'pg_only' }))
    await kv.put('db:routing:v1:core', JSON.stringify({ mode: 'pg_only' }))
    const coreStub = {
      prepare() {
        return {
          bind() { return this },
          async all() { return { results: [], success: true, meta: {} } },
        }
      },
    } as unknown as D1Database
    const env = {
      HYPERDRIVE: { connectionString: PG_DSN },
      CORE_DB: coreStub,
      DATA_DOMAIN_ACTIVE: 'core,paper',
      KV: kv,
    } as any

      const turns = [
        { agent: 'bull', round: 1, stance: 'BUY', summary: 'strong earnings momentum', source: 'debate_v2' },
        { agent: 'bear', round: 1, stance: 'HOLD', summary: 'valuation stretch', source: 'debate_v2' },
      ]

    await runWithDbRouting(
      env,
      'card1047-live-pg16-test',
      async () => {
        const runId = await replacePendingBuyState(env, {
          tradeDate: '2026-12-30',
          sourceRecoDate: '2026-12-29',
          status: 'ready',
          debateStatus: 'completed',
          pendingBuys: [
            {
              symbol: '2330',
              name: 'TSMC',
              signal: 'BUY',
              confidence: 0.85,
              ml_entry_price: 950,
              ml_stop_loss: 900,
              ml_target1: 1020,
              ml_target2: 1080,
              reason: 'card1047 pg test',
              watch_points: ['volume'],
              debate_verdict: 'APPROVE',
              debate_status: 'completed',
              execution_status: 'pending',
              risk_pct: 0.05,
              kelly_pct: 0.1,
              debate_turns: turns,
            },
          ],
        })

        assert.ok(typeof runId === 'number' && runId > 0, `expected positive runId, got ${runId}`)
        assert.ok(
          executedPragmaPgSql.includes(PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL),
          'Expected PG information_schema query to execute for PRAGMA table_info(pending_buy_items)',
        )

        const snapshot = await loadPendingBuySnapshot(env, '2026-12-30')
        assert.equal(snapshot.pendingBuys.length, 1)
        assert.equal(snapshot.pendingBuys[0].symbol, '2330')
        assert.deepEqual(snapshot.pendingBuys[0].debate_turns, turns)
      },
      { registry: overlayRegistry },
    )
  })
})
