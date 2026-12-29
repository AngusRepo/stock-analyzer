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

function makeEnv(
  usRows: ReturnType<typeof usRow>[],
  kvInit: Record<string, string>,
  marketRiskDate = '2026-12-08',
) {
  const kv = new Map(Object.entries(kvInit))
  const statement = (sql: string, params: unknown[] = []): any => ({
    bind: (...next: unknown[]) => statement(sql, next),
    first: async () => {
      if (/FROM market_risk ORDER BY date DESC/.test(sql)) {
        return { date: marketRiskDate, twii_bias: 1.5, vix: 18.2, twii_vol20: 19.5, risk_score: 30, risk_level: 'low' }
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
    fgScore: body.fearGreedIndex.score as number,
    credit: body.fearGreedIndex.factors.find((f: any) => f.id === 'credit_stress'),
    missing: body.fearGreedIndex.missingFactors as string[],
    hedgeScore: body.hedgeSentiment.score as number,
    hedgeHy: body.hedgeSentimentFactors.find((f: any) => f.id === 'hy_spread'),
  }
}

const YESTERDAY_KV = { 'market:credit:hy_oas:latest': oasRecord('2026-12-07T22:30:00.000Z', '2026-12-04') }

function assertStale(view: Awaited<ReturnType<typeof readHomepage>>, noCredit: Awaited<ReturnType<typeof readHomepage>>, notice = NOTICE) {
  assert.equal(view.credit.value, `高收益債利差 3.63%（${notice}）`)
  assert.equal(view.credit.status, 'missing')
  assert.equal(view.credit.score, null)
  assert.ok(view.missing.includes('credit_stress'))
  assert.equal(view.fgScore, noCredit.fgScore, 'the prior value must not enter the Fear & Greed score')
  assert.equal(view.hedgeHy.value, `3.63%（${notice}）`)
  assert.equal(view.hedgeScore, noCredit.hedgeScore, 'the prior value must not enter the hedge score')
}

function assertFresh(view: Awaited<ReturnType<typeof readHomepage>>) {
  assert.equal(view.credit.value, '高收益債利差 3.63%')
  assert.equal(view.credit.status, 'ok')
  assert.equal(typeof view.credit.score, 'number')
  assert.ok(!view.missing.includes('credit_stress'))
  assert.equal(view.hedgeHy.value, '3.63%')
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
  assertStale(await readHomepage(makeEnv([usRow('2026-12-09', null), usRow('2026-12-08', 3.63)], YESTERDAY_KV).env), noCredit)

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
    assert.equal(await KV.get('credit:fred_failed:2026-12-09'), 'fred_http_503', 'the failure marker must not depend on the alert')
    assertStale(await readHomepage(env), noCredit)
  }
})

test('SA #2 (GET /risk): missed 06:30 run on a trading day is stale & unscored even with zero failure markers', async (t) => {
  // Wed 2026-12-09 10:00 TW: 06:30 us-leading never ran at all (no today us_market_signals row,
  // no credit:fred_failed marker, market_risk still 2026-12-08).
  t.mock.timers.enable({ apis: ['Date'], now: NOW_MS })
  const noCredit = await readHomepage(makeEnv([usRow('2026-12-08', null)], {}).env)

  // KV has yesterday's official OAS (fetched 2026-12-08 06:30 TW, obs 2026-12-04), zero failure markers
  const missedWithKv = await readHomepage(makeEnv([usRow('2026-12-08', 3.63)], YESTERDAY_KV).env)
  assertStale(missedWithKv, noCredit, '今天沒更新，資料日 2026-12-04')

  // KV absent, only D1 yesterday row (2026-12-08), zero failure markers
  const missedD1Only = await readHomepage(makeEnv([usRow('2026-12-08', 3.63)], {}).env)
  assertStale(missedD1Only, noCredit, '今天沒更新，資料日 2026-12-08')

  // Exact 06:30 TW boundary on trading day when job has not updated yet -> stale
  t.mock.timers.setTime(Date.parse('2026-12-08T22:30:00Z')) // 2026-12-09 06:30 TW
  const at0630Missed = await readHomepage(makeEnv([usRow('2026-12-08', 3.63)], YESTERDAY_KV).env)
  assertStale(at0630Missed, noCredit, '今天沒更新，資料日 2026-12-04')
})

test('SA #2 (GET /risk): pre-06:30 window, weekends, TW holidays, and US holidays stay fresh when latest trading day succeeded', async (t) => {
  // 1. Pre-06:30 morning window on trading day (Wed 2026-12-09 06:29 TW) -> Tue 2026-12-08 update is still fresh
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-08T22:29:00Z') })
  assertFresh(await readHomepage(makeEnv([usRow('2026-12-08', 3.63)], YESTERDAY_KV, '2026-12-08').env))

  // Pre-06:30 manual failure marker MUST still trigger stale (proves credit:fred_failed marker works independently)
  const noCreditPre = await readHomepage(makeEnv([usRow('2026-12-08', null)], {}, '2026-12-08').env)
  const earlyFail = await readHomepage(makeEnv(
    [usRow('2026-12-08', 3.63)],
    { ...YESTERDAY_KV, 'credit:fred_failed:2026-12-09': 'fred_http_503' },
    '2026-12-08',
  ).env)
  assertStale(earlyFail, noCreditPre, '今天沒更新，資料日 2026-12-04')

  // 2. TW weekday holiday (Wed 2026-12-09 closed via holiday:2026-12-09) at 10:00 TW -> Tue 2026-12-08 stays fresh
  t.mock.timers.setTime(NOW_MS)
  assertFresh(await readHomepage(makeEnv(
    [usRow('2026-12-08', 3.63)],
    { ...YESTERDAY_KV, 'holiday:2026-12-09': '國定假日' },
    '2026-12-08',
  ).env))

  // Also works via cached TWSE annual schedule (market:twse_holiday_schedule:v2:2026)
  assertFresh(await readHomepage(makeEnv(
    [usRow('2026-12-08', 3.63)],
    {
      ...YESTERDAY_KV,
      'market:twse_holiday_schedule:v2:2026': JSON.stringify({
        schemaVersion: 'twse-holiday-schedule-v2',
        dates: ['2026-12-09'],
        loadedAt: '2026-12-01T00:00:00Z',
        source: 'twse.rwd.holidaySchedule',
      }),
    },
    '2026-12-08',
  ).env))

  // 3. Weekend (Sat 2026-12-12 10:00 TW & Sun 2026-12-13 20:00 TW) after Fri 2026-12-11 success -> fresh
  const fridayKv = { 'market:credit:hy_oas:latest': oasRecord('2026-12-10T22:30:00.000Z', '2026-12-09') }
  t.mock.timers.setTime(Date.parse('2026-12-12T02:00:00Z')) // Sat 2026-12-12 10:00 TW
  assertFresh(await readHomepage(makeEnv([usRow('2026-12-11', 3.63)], fridayKv, '2026-12-11').env))
  t.mock.timers.setTime(Date.parse('2026-12-13T12:00:00Z')) // Sun 2026-12-13 20:00 TW
  assertFresh(await readHomepage(makeEnv([usRow('2026-12-11', 3.63)], fridayKv, '2026-12-11').env))

  // Monday 2026-12-14 06:00 TW (before 06:30) after Fri 2026-12-11 success -> still fresh!
  t.mock.timers.setTime(Date.parse('2026-12-13T22:00:00Z')) // Mon 2026-12-14 06:00 TW
  assertFresh(await readHomepage(makeEnv([usRow('2026-12-11', 3.63)], fridayKv, '2026-12-11').env))

  // Weekend when Friday 06:30 NEVER RAN (only Thu 2026-12-10 data) -> stale!
  const thuKv = { 'market:credit:hy_oas:latest': oasRecord('2026-12-09T22:30:00.000Z', '2026-12-08') }
  t.mock.timers.setTime(Date.parse('2026-12-12T02:00:00Z')) // Sat 2026-12-12 10:00 TW
  const noCreditSat = await readHomepage(makeEnv([usRow('2026-12-10', null)], {}, '2026-12-10').env)
  assertStale(
    await readHomepage(makeEnv([usRow('2026-12-10', 3.63)], thuKv, '2026-12-10').env),
    noCreditSat,
    '今天沒更新，資料日 2026-12-08',
  )

  // 4. US holiday on a TW trading day (Mon 2026-12-14 10:00 TW): Mon 06:30 FRED API succeeded
  //    (fetched_at TW date = 2026-12-14, observation_date still Thu 2026-12-10) -> fresh!
  const usHolidayMonKv = { 'market:credit:hy_oas:latest': oasRecord('2026-12-13T22:30:00.000Z', '2026-12-10') }
  t.mock.timers.setTime(Date.parse('2026-12-14T02:00:00Z')) // Mon 2026-12-14 10:00 TW
  assertFresh(await readHomepage(makeEnv([usRow('2026-12-14', 3.63)], usHolidayMonKv, '2026-12-11').env))
})
