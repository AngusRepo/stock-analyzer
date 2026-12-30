import assert from 'node:assert/strict'
import test from 'node:test'
import { adminReadRoutes } from '../routes/adminReadRoutes'
import { STRATEGY_ROUTE_CHALLENGER_VERSION } from './strategyRouteCalibration'
import type { Bindings } from '../types'

const AUTH_HEADERS = { Authorization: 'Bearer service-token' }

class MemoryKV {
  private readonly map = new Map<string, string>()
  throwOnGet: Error | null = null

  constructor(initial?: Record<string, string>) {
    if (initial) {
      for (const [k, v] of Object.entries(initial)) this.map.set(k, v)
    }
  }

  async get(key: string, type?: 'text' | 'json') {
    if (this.throwOnGet) throw this.throwOnGet
    const raw = this.map.get(key)
    if (raw == null) return null
    return type === 'json' ? JSON.parse(raw) : raw
  }

  async put(key: string, value: string) {
    this.map.set(key, value)
  }

  async delete(key: string) {
    this.map.delete(key)
  }
}

function makeFakeDb(handlers: {
  first?: (sql: string, binds: unknown[]) => unknown
  all?: (sql: string, binds: unknown[]) => { results: unknown[]; success: true }
  throwOnPrepare?: Error
}) {
  return {
    prepare(sql: string) {
      if (handlers.throwOnPrepare) throw handlers.throwOnPrepare
      let binds: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          binds = values
          return stmt
        },
        async first() {
          return handlers.first ? handlers.first(sql, binds) : null
        },
        async all() {
          return handlers.all ? handlers.all(sql, binds) : { results: [], success: true }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

function makeFixtureEnv(opts: {
  kv?: MemoryKV
  executionDbError?: Error
} = {}) {
  const kv = opts.kv ?? new MemoryKV({ 'db:routing:v1:execution': JSON.stringify({ mode: 'd1_only' }) })

  const learningDb = makeFakeDb({
    first(sql) {
      if (sql.includes('strategy_route_calibration_runs_v1') && sql.includes('candidate_route_version=?')) {
        return {
          run_id: 'run-2026-12-29',
          artifact_version: 'v1',
          candidate_route_version: STRATEGY_ROUTE_CHALLENGER_VERSION,
          as_of_date: '2026-12-29',
          status: 'pending_maturity',
          sample_count: 10,
          date_count: 5,
          train_start_date: '2026-12-01',
          train_end_date: '2026-12-20',
          oos_start_date: '2026-12-21',
          oos_end_date: '2026-12-29',
          paired_sample_count: 8,
          paired_date_count: 4,
          challenger_incumbent_delta: 0.012,
          challenger_incumbent_delta_lcb90: 0.002,
          gate_json: JSON.stringify({ supported_regimes: ['bull'] }),
          evidence_artifact_id: 'art-1',
        }
      }
      if (sql.includes('strategy_route_calibration_runs_v1') && sql.includes('candidate_route_version<>?')) {
        return null
      }
      if (sql.includes('FROM rfs_sparse_comparisons_v1') && sql.includes('ORDER BY observed_at DESC')) {
        return {
          plan_id: 'plan-2026-12-29',
          policy_identity: 'rfs-v1',
          signal_date: '2026-12-29',
          status: 'compared',
          packet_checksum: 'chk-rfs-1',
          model_checksum: 'mdl-1',
          blockers: '[]',
          candidate_count: 12,
        }
      }
      if (sql.includes('FROM rfs_sparse_comparisons_v1') && sql.includes('AS samples')) {
        return { samples: 6, dates: 4, blocked: 0 }
      }
      return null
    },
    all(sql) {
      if (sql.includes('FROM rfs_sparse_outcomes_v1')) {
        return { results: [], success: true }
      }
      return { results: [], success: true }
    },
  })

  const paperDb = makeFakeDb({
    first(sql) {
      if (sql.includes('FROM l4_portfolio_head_v1')) return { plan_id: 'plan-2026-12-29' }
      return null
    },
    all(sql) {
      if (sql.includes('FROM paper_order_intents')) {
        return {
          results: [{ trade_date: '2026-12-29', symbol: '2330', side: 'buy', status: 'filled' }],
          success: true,
        }
      }
      return { results: [], success: true }
    },
  })

  const executionDb = makeFakeDb({
    throwOnPrepare: opts.executionDbError,
    all(sql) {
      if (sql.includes('FROM broker_execution_intents')) {
        return { results: [], success: true }
      }
      return { results: [], success: true }
    },
  })

  const env = {
    DB: learningDb,
    CORE_DB: learningDb,
    LEARNING_DB: learningDb,
    PAPER_DB: paperDb,
    EXECUTION_DB: executionDb,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    MULTI_D1_STRICT: 'true',
    KV: kv,
    JWT_SECRET: 'test-secret',
    STOCKVISION_AUTH_TOKEN: 'service-token',
  } as unknown as Bindings

  return { env, kv }
}

function clockByMechanism(body: any) {
  return Object.fromEntries((body.clocks as any[]).map((c) => [c.mechanism, c]))
}

function assertOtherClocksHealthy(clocks: Record<string, any>) {
  assert.equal(clocks.shadow_a.status, 'pending_maturity', 'shadow_a must stay served normally')
  assert.equal(clocks.shadow_a.distinct_dates, 4)
  assert.equal(clocks.rfs_allocator.latest_evidence_date, '2026-12-29', 'rfs_allocator must stay served normally')
  assert.equal(clocks.rfs_allocator.distinct_dates, 4)
  assert.notEqual(clocks.rfs_allocator.status, 'owner_read_unavailable')
}

function assertExecutionParityUnavailable(clock: any, expectedBlockerSubstring: string) {
  assert.equal(clock.status, 'owner_read_unavailable', 'must report owner_read_unavailable, never normal/not_applicable')
  assert.notEqual(clock.status, 'not_applicable_no_real_intents')
  assert.equal(clock.sample_count, null, 'must NOT report 0 samples when execution source is unreadable')
  assert.equal(clock.distinct_dates, null, 'must NOT report 0 distinct_dates when execution source is unreadable')
  assert.equal(clock.details?.unavailable, true)
  assert.equal(clock.details?.display_status, '讀不到')
  assert.ok(
    Array.isArray(clock.blockers) && clock.blockers.some((b: string) => b.includes(expectedBlockerSubstring)),
    `expected blocker containing ${expectedBlockerSubstring}, got ${JSON.stringify(clock.blockers)}`,
  )
}

test('/api/admin/observability/evidence-clocks: healthy routing KV serves all 3 clocks normally', async () => {
  const { env } = makeFixtureEnv()
  const res = await adminReadRoutes.request('/api/admin/observability/evidence-clocks', { headers: AUTH_HEADERS }, env)
  assert.equal(res.status, 200)
  const clocks = clockByMechanism(await res.json())
  assertOtherClocksHealthy(clocks)
  assert.equal(clocks.execution_parity.status, 'not_applicable_no_real_intents')
  assert.equal(clocks.execution_parity.sample_count, 0)
  assert.equal(clocks.execution_parity.distinct_dates, 0)
})

test('/api/admin/observability/evidence-clocks: missing db:routing:v1:execution KV degrades ONLY execution_parity (HTTP 200, never 500 or 0)', async () => {
  const { env } = makeFixtureEnv({ kv: new MemoryKV() })
  const res = await adminReadRoutes.request('/api/admin/observability/evidence-clocks', { headers: AUTH_HEADERS }, env)
  assert.equal(res.status, 200, 'missing execution routing KV must NOT return HTTP 500 for the whole page')
  const clocks = clockByMechanism(await res.json())
  assertOtherClocksHealthy(clocks)
  assertExecutionParityUnavailable(clocks.execution_parity, 'routing_config_missing:execution')
})

test('/api/admin/observability/evidence-clocks: corrupt/invalid/throwing db:routing:v1:execution KV degrades ONLY execution_parity (HTTP 200)', async () => {
  const brokenCases: Array<{ name: string; kv: MemoryKV; expected: string }> = [
    { name: 'malformed JSON', kv: new MemoryKV({ 'db:routing:v1:execution': '{not-valid-json' }), expected: 'routing_config_invalid_json:execution' },
    { name: 'invalid routing mode', kv: new MemoryKV({ 'db:routing:v1:execution': JSON.stringify({ mode: 'bogus_mode' }) }), expected: 'routing_config_invalid_mode:execution' },
    {
      name: 'KV read failure',
      kv: (() => {
        const kv = new MemoryKV()
        kv.throwOnGet = new Error('kv_outage')
        return kv
      })(),
      expected: 'routing_config_unreadable:execution',
    },
  ]

  for (const tc of brokenCases) {
    const { env } = makeFixtureEnv({ kv: tc.kv })
    const res = await adminReadRoutes.request('/api/admin/observability/evidence-clocks', { headers: AUTH_HEADERS }, env)
    assert.equal(res.status, 200, `${tc.name}: must NOT return HTTP 500 for the whole page`)
    const clocks = clockByMechanism(await res.json())
    assertOtherClocksHealthy(clocks)
    assertExecutionParityUnavailable(clocks.execution_parity, tc.expected)
  }
})

test('/api/admin/observability/evidence-clocks: disconnected EXECUTION_DB (or unconfigured PG) degrades ONLY execution_parity (HTTP 200)', async () => {
  // Case A: D1 execution DB throws on prepare
  {
    const { env } = makeFixtureEnv({ executionDbError: new Error('execution_db_disconnected') })
    const res = await adminReadRoutes.request('/api/admin/observability/evidence-clocks', { headers: AUTH_HEADERS }, env)
    assert.equal(res.status, 200, 'D1 execution DB disconnect must NOT return HTTP 500 for the whole page')
    const clocks = clockByMechanism(await res.json())
    assertOtherClocksHealthy(clocks)
    assertExecutionParityUnavailable(clocks.execution_parity, 'execution_db_disconnected')
  }

  // Case B: PG mode active but PG transport unavailable (disconnected)
  {
    const { env } = makeFixtureEnv({ kv: new MemoryKV({ 'db:routing:v1:execution': JSON.stringify({ mode: 'pg_only' }) }) })
    const res = await adminReadRoutes.request('/api/admin/observability/evidence-clocks', { headers: AUTH_HEADERS }, env)
    assert.equal(res.status, 200, 'PG transport disconnect must NOT return HTTP 500 for the whole page')
    const clocks = clockByMechanism(await res.json())
    assertOtherClocksHealthy(clocks)
    assertExecutionParityUnavailable(clocks.execution_parity, 'pg_transport_not_configured:execution')
  }
})
