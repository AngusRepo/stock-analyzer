import test from 'node:test'
import assert from 'node:assert/strict'
import { market } from '../routes/other'
import { finalizeCreditSpreadHomepage } from './creditSpreadFree'

// SA #1 (12/28) through the real GET /risk handler: a prior official HY OAS must never look like today's value.
const NOW_MS = Date.parse('2026-12-09T02:00:00Z') // 10:00 TW on 2026-12-09
const NOTICE = '今天沒更新，資料日 2026-12-04'

function oasRecord(fetchedAt: string, observationDate: string) {
  return JSON.stringify({
    schema_version: 'credit-hy-oas-v1', series: 'BAMLH0A0HYM2', value: 3.63, prev_value: 3.55, change: 0.08,
    observation_date: observationDate, source: 'fred:api', fetched_at: fetchedAt,
  })
}

function usRow(date: string, hySpread: number | null) {
  return {
    date, sox_return: 0.01, gspc_return: 0.005, dxy_return: -0.002,
    hy_spread: hySpread, hy_spread_chg: hySpread == null ? null : 0.08, vix_close: 18, sentiment: 'neutral',
  }
}

function makeEnv(usRows: ReturnType<typeof usRow>[], kvInit: Record<string, string>) {
  const kv = new Map(Object.entries(kvInit))
  const statement = (sql: string, params: unknown[] = []): any => ({
    bind: (...next: unknown[]) => statement(sql, next),
    first: async () => {
      if (/FROM market_risk ORDER BY date DESC/.test(sql)) {
        return { date: '2026-12-08', twii_bias: 1.5, vix: 18.2, twii_vol20: 19.5, risk_score: 30, risk_level: 'low' }
      }
      if (/FROM us_market_signals/.test(sql)) {
        const rows = /hy_spread IS NOT NULL/.test(sql)
          ? usRows.filter((r) => r.hy_spread != null && r.date >= String(params[0]))
          : usRows
        return rows[0] ?? null
      }
      return null
    },
    all: async () => ({ results: [] }),
    run: async () => ({}),
  })
  const db = { prepare: (sql: string) => statement(sql), batch: async () => [] }
  const KV = {
    get: async (key: string, type?: unknown) => {
      const value = kv.get(key) ?? null
      return value && type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { kv.set(key, value) },
    delete: async (key: string) => { kv.delete(key) },
  }
  const env = new Proxy({ KV } as Record<string, unknown>, {
    get: (target, key) => (typeof key === 'string' && key in target
      ? target[key]
      : typeof key === 'string' && key.includes('DB') ? db : undefined),
  })
  return { env: env as any, KV: KV as any }
}

async function readHomepage(env: any) {
  const res = await market.request('/risk', {}, env)
  assert.equal(res.status, 200)
  const body: any = await res.json()
  return {
    credit: body.fearGreedIndex.factors.find((f: any) => f.id === 'credit_stress'),
    missing: body.fearGreedIndex.missingFactors as string[],
    hedgeScore: body.hedgeSentiment.score as number,
    hedgeHy: body.hedgeSentimentFactors.find((f: any) => f.id === 'hy_spread'),
  }
}

const YESTERDAY_KV = { 'market:credit:hy_oas:latest': oasRecord('2026-12-07T22:30:00.000Z', '2026-12-04') }

function assertStale(view: Awaited<ReturnType<typeof readHomepage>>, noCreditHedgeScore: number) {
  assert.equal(view.credit.value, `高收益債利差 3.63%（${NOTICE}）`)
  assert.equal(view.credit.status, 'missing')
  assert.equal(view.credit.score, null)
  assert.ok(view.missing.includes('credit_stress'))
  assert.equal(view.hedgeHy.value, `3.63%（${NOTICE}）`)
  assert.equal(view.hedgeScore, noCreditHedgeScore, 'the prior value must not enter the hedge score')
}

test('GET /risk: prior official HY OAS is labelled and unscored on a FRED failure day', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: NOW_MS })

  const fresh = await readHomepage(makeEnv(
    [usRow('2026-12-09', 3.63)],
    { 'market:credit:hy_oas:latest': oasRecord('2026-12-08T22:30:00.000Z', '2026-12-07') },
  ).env)
  assert.equal(fresh.credit.value, '高收益債利差 3.63%')
  assert.equal(fresh.credit.status, 'ok')
  const noCredit = await readHomepage(makeEnv([usRow('2026-12-09', null)], {}).env)
  assert.notEqual(noCredit.hedgeScore, fresh.hedgeScore)

  // US quotes arrived, FRED failed: today's row has a null hy_spread and there is no marker.
  assertStale(await readHomepage(makeEnv([usRow('2026-12-09', null), usRow('2026-12-08', 3.63)], YESTERDAY_KV).env), noCredit.hedgeScore)

  // US quotes missing too: today has no row, so only the failure marker tells the homepage, sent alert or not.
  for (const delivered of [true, false]) {
    const { env, KV } = makeEnv([usRow('2026-12-08', 3.63)], YESTERDAY_KV)
    const result = await finalizeCreditSpreadHomepage(
      { KV },
      {
        todayTw: '2026-12-09',
        fred: { data: null, source: 'none', reason: 'fred_http_503', attempts: 3 },
        proxy: { status: 'failed', reason: 'yahoo_hyg_http_429' },
      },
      { now: () => NOW_MS, sendDiscord: async () => delivered },
    )
    assert.equal(result.fredAlert, delivered ? 'sent' : 'send_failed')
    assertStale(await readHomepage(env), noCredit.hedgeScore)
  }
})
