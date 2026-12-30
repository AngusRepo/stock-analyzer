import assert from 'node:assert/strict'
import { test } from 'node:test'
import { app } from '../index'
import { signJWT } from './auth'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'

function makeEnv() {
  const seenSql: Array<{ sql: string; binds: unknown[] }> = []
  const prices60 = Array.from({ length: 65 }, (_, idx) => {
    const day = String((idx % 28) + 1).padStart(2, '0')
    const month = String(Math.floor(idx / 28) + 1).padStart(2, '0')
    return {
      date: `2026-${month}-${day}`,
      close: 100 + idx * 0.5,
      high: 101 + idx * 0.5,
      low: 99 + idx * 0.5,
      open: 100 + idx * 0.5,
      volume: 1000,
    }
  })

  const db = {
    prepare(sql: string) {
      let binds: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          binds = values
          return stmt
        },
        async first() {
          seenSql.push({ sql, binds })
          if (/model_accuracy/i.test(sql)) {
            throw new Error(`retired model_accuracy table must not be queried: ${sql}`)
          }
          if (/FROM users WHERE id\s*=/i.test(sql)) {
            return {
              id: 1,
              email: 'wei@example.com',
              name: 'Wei',
              avatar: null,
              role: 'admin',
              approval_status: 'approved',
              created_at: '2026-01-01T00:00:00.000Z',
            }
          }
          if (/FROM stocks WHERE id\s*=/i.test(sql)) {
            return { id: 1, symbol: '2330', name: 'TSMC', market: 'TWSE', sector: '半導體' }
          }
          if (/FROM market_risk/i.test(sql)) {
            return { risk_level: 'yellow', risk_score: 42, twii_bias_20d: 0.01, twii_close: 22000 }
          }
          return null
        },
        async all() {
          seenSql.push({ sql, binds })
          if (/model_accuracy/i.test(sql)) {
            throw new Error(`retired model_accuracy table must not be queried: ${sql}`)
          }
          if (/FROM stock_prices/i.test(sql)) {
            return { results: prices60 }
          }
          if (/FROM trade_performance/i.test(sql)) {
            return {
              results: [
                { stock_id: 1, model_name: 'LightGBM', period: '30d', total_trades: 12, profit_factor: 1.8 },
              ],
            }
          }
          return { results: [] }
        },
        async run() {
          seenSql.push({ sql, binds })
          return { success: true, meta: { changes: 1 } }
        },
      }
      return stmt
    },
    async batch() {
      return []
    },
  } as unknown as D1Database

  const kvStore = new Map<string, string>([
    ['ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      computed_at: '2026-10-07T15:10:00+08:00',
      provenance: {
        ...DEFAULT_ADAPTIVE_PARAMS.provenance,
        source: 'ml-controller',
        fallback: false,
      },
    })],
    ['trading:config', JSON.stringify({
      ...DEFAULT_TRADING_CONFIG,
      exit: {
        ...DEFAULT_TRADING_CONFIG.exit,
        swingHardStopPct: -0.07,
        swingMaxHoldSessions: 10,
      },
    })],
  ])
  const kv = {
    async get(key: string, type?: string) {
      const value = kvStore.get(key)
      if (value == null) return null
      return type === 'json' ? JSON.parse(value) : value
    },
    async put(key: string, value: string) {
      kvStore.set(key, value)
    },
    async delete(key: string) {
      kvStore.delete(key)
    },
  } as unknown as KVNamespace

  const env = {
    DB: db,
    CORE_DB: db,
    MARKET_DB: db,
    LEARNING_DB: db,
    OPS_DB: db,
    EXECUTION_DB: db,
    PAPER_DB: db,
    RESEARCH_DB: db,
    KV: kv,
    ML_SERVICE_URL: 'https://ml-service.example.com',
    ML_SERVICE_SECRET: 'ml-secret',
    STOCKVISION_AUTH_TOKEN: 'service-token',
    JWT_SECRET: 'jwt-secret',
    ADMIN_EMAIL: 'wei@example.com',
    ENVIRONMENT: 'production',
    MULTI_D1_ACTIVE_DOMAINS: '',
  } as any

  return { env, seenSql }
}

async function adminHeaders(secret: string, contentTypeJson = false): Promise<Record<string, string>> {
  const exp = Math.floor(Date.now() / 1000) + 3600
  const token = await signJWT({ sub: '1', email: 'wei@example.com', name: 'Wei', role: 'admin', exp }, secret)
  return contentTypeJson
    ? { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }
    : { Authorization: `Bearer ${token}` }
}

test('Card #233 Part A: POST /api/ml/predict/:stockId omits real_accuracies, never queries model_accuracy, and returns stubbed ML response unchanged', async () => {
  const { env, seenSql } = makeEnv()
  const headers = await adminHeaders(env.JWT_SECRET, true)
  const stubResponse = {
    signal: 'BUY',
    confidence: 0.72,
    entry_price: 132.5,
    stop_loss: 123.0,
    target1: 145.0,
    target2: 155.0,
    forecasts: [{ day: 1, price: 134 }],
  }

  let sentPayload: Record<string, unknown> | null = null
  const originalFetch = globalThis.fetch
  globalThis.fetch = (async (_input: RequestInfo | URL, init?: RequestInit) => {
    sentPayload = JSON.parse(String(init?.body ?? '{}'))
    return new Response(JSON.stringify(stubResponse), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    const res = await app.request('/api/ml/predict/1', {
      method: 'POST',
      headers,
      body: '{}',
    }, env)
    assert.equal(res.status, 200)
    assert.deepEqual(await res.json(), stubResponse)
    assert.ok(sentPayload != null, 'ML service must be called')
    assert.equal('real_accuracies' in sentPayload!, false, 'payload must omit retired real_accuracies')
    assert.deepEqual(
      Object.keys(sentPayload!).sort(),
      [
        'adaptive_params',
        'chips',
        'horizon',
        'indicators',
        'market_env',
        'prices',
        'sentiment_scores',
        'stock_id',
        'symbol',
        'trading_config',
      ],
    )
    assert.equal(seenSql.filter((entry) => /model_accuracy/i.test(entry.sql)).length, 0)
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('Card #233 Part A: GET /api/ml/trade-performance/:stockId drops model_accuracy JOIN while keeping columns and sort order', async () => {
  const { env, seenSql } = makeEnv()
  const headers = await adminHeaders(env.JWT_SECRET)
  const res = await app.request('/api/ml/trade-performance/1', { headers }, env)
  assert.equal(res.status, 200)
  const rows = await res.json() as Array<Record<string, unknown>>
  assert.equal(rows.length, 1)
  assert.equal('accuracy' in rows[0], false)
  assert.equal('acc_profit_factor' in rows[0], false)
  const perfQuery = seenSql.find((entry) => /FROM trade_performance/i.test(entry.sql))
  assert.ok(perfQuery, 'must query trade_performance')
  assert.equal(/model_accuracy/i.test(perfQuery!.sql), false, 'must not join model_accuracy')
  assert.match(perfQuery!.sql, /ORDER BY tp\.period, tp\.profit_factor DESC NULLS LAST/i)
})

test('Card #233 Part A: retired /api/ml/accuracy/* endpoints return 404 for admin', async () => {
  const { env } = makeEnv()
  const headers = await adminHeaders(env.JWT_SECRET)
  assert.equal((await app.request('/api/ml/accuracy/1', { headers }, env)).status, 404)
  assert.equal((await app.request('/api/ml/accuracy/global', { headers }, env)).status, 404)
})
