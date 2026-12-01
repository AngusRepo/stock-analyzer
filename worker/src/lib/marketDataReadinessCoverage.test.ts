import assert from 'node:assert/strict'
import { test } from 'node:test'
import { assertMarketDataReady, evaluateMarketDataReadiness, type MarketDataReadinessStats } from './marketDataReadiness'

const READY: MarketDataReadinessStats = {
  targetDate: '2026-10-28',
  priceLatestDate: '2026-10-28',
  priceRowsOnLatest: 2203,
  priceTwseRowsOnLatest: 1100,
  priceOtcRowsOnLatest: 1000,
  priceBaselineDate: '2026-10-27',
  priceRowsOnBaseline: 2204,
  chipLatestDate: '2026-10-28',
  chipRowsOnLatest: 2300,
  marginLatestDate: '2026-10-28',
  marginRowsOnLatest: 2102,
}

test('HL1-4#c: partial price ingestion above the row floors passes but is reported', () => {
  const full = evaluateMarketDataReadiness(READY, { requireIndicators: false, requireMargin: true })
  assert.equal(full.ok, true)
  assert.deepEqual(full.warnings, [])
  assert.doesNotMatch(full.summary, /coverage_warn/)

  const partial = evaluateMarketDataReadiness(
    { ...READY, priceRowsOnLatest: 1700, priceTwseRowsOnLatest: 950, priceOtcRowsOnLatest: 750 },
    { requireIndicators: false, requireMargin: true },
  )
  assert.equal(partial.ok, true, 'coverage is warn-only and never blocks the chain')
  assert.deepEqual(partial.errors, [])
  assert.equal(partial.warnings.length, 1)
  assert.match(partial.summary, /coverage_warn: price coverage=1700\/2204 \(0\.771 < 0\.98\) 2026-10-28 vs 2026-10-27/)

  // The threshold is an option, not a constant.
  assert.deepEqual(evaluateMarketDataReadiness(
    { ...READY, priceRowsOnLatest: 1700, priceTwseRowsOnLatest: 950, priceOtcRowsOnLatest: 750 },
    { requireIndicators: false, minPriceCoverageRatio: 0.7 },
  ).warnings, [])
  // No baseline session: nothing to compare.
  assert.deepEqual(evaluateMarketDataReadiness({ ...READY, priceRowsOnLatest: 1700, priceRowsOnBaseline: 0 },
    { requireIndicators: false }).warnings, [])
  assert.deepEqual(evaluateMarketDataReadiness({ ...READY, priceRowsOnLatest: 1700, priceBaselineDate: undefined },
    { requireIndicators: false }).warnings, [])
})

test('HL1-4#c: a not-ready summary keeps its exact failure text', () => {
  const stale = evaluateMarketDataReadiness(
    { ...READY, priceRowsOnLatest: 900, priceTwseRowsOnLatest: 900, priceOtcRowsOnLatest: 0 },
    { requireIndicators: false },
  )
  assert.equal(stale.ok, false)
  assert.equal(stale.summary, 'market data not ready: price rows=900/1000; OTC price rows=0/700')
  assert.equal(stale.warnings.length, 1, 'the warning is still returned to callers')
})

type Counts = { prices: Record<string, number>; margin: Record<string, number> }

function fakeEnv(counts: Counts, extra: Record<string, unknown> = {}, failBaseline = false, failLog = false) {
  const store = new Map<string, string>()
  const logs: { level: string; cron: string; message: string; meta: any }[] = []
  const notSent: string[] = []
  const tableCounts = (sql: string) => /margin_data/.test(sql) ? counts.margin : /stock_prices/.test(sql) ? counts.prices : {}
  const db = {
    prepare(sql: string) {
      let binds: unknown[] = []
      const statement = {
        bind(...values: unknown[]) { binds = values; return statement },
        async run() {
          if (!/INSERT INTO system_logs/.test(sql)) throw new Error(`unexpected run(): ${sql}`)
          if (failLog) throw new Error('D1_ERROR: system_logs insert')
          if (String(binds[1]) === 'operator-alert') { notSent.push(String(binds[2])); return { success: true } }
          logs.push({ level: String(binds[0]), cron: String(binds[1]), message: String(binds[2]), meta: JSON.parse(String(binds[3])) })
          return { success: true }
        },
        async first() {
          const rows = tableCounts(sql)
          if (/WHERE date IN \(SELECT DISTINCT date/.test(sql)) {
            if (failBaseline) throw new Error('D1_ERROR: baseline lookup')
            const window = Object.keys(rows).filter((date) => date < String(binds[0])).sort().slice(-Number(binds[1]))
            const best = window.sort((a, b) => rows[b] - rows[a] || b.localeCompare(a))[0]
            return best ? { date: best, count: rows[best] } : null
          }
          if (/SELECT MAX\(date\)/.test(sql)) return { latest_date: Object.keys(rows).sort().at(-1) ?? null }
          if (/COUNT\(\*\)/.test(sql)) return { count: rows[String(binds[0])] ?? (/chip_data|technical/.test(sql) ? 2300 : 0) }
          throw new Error(`unexpected first(): ${sql}`)
        },
        async all() {
          if (/FROM stock_prices/.test(sql)) {
            const n = counts.prices[String(binds[0])] ?? 0
            return { results: Array.from({ length: n }, (_, i) => ({ stock_id: i + 1 })) }
          }
          if (/FROM stocks/.test(sql)) {
            return { results: binds.map((id) => ({ id, symbol: String(id), market: Number(id) % 2 ? 'TWSE' : 'OTC' })) }
          }
          throw new Error(`unexpected all(): ${sql}`)
        },
      }
      return statement
    },
  }
  return {
    store,
    logs,
    notSent,
    env: {
      DB: db,
      KV: { get: async (k: string) => store.get(k) ?? null, put: async (k: string, v: string) => { store.set(k, v) } },
      ...extra,
    } as any,
  }
}

test('HL1-4#c: readiness alerts a shrunken price session once per date and never blocks', async (t) => {
  const fetchMock = t.mock.method(globalThis, 'fetch', async () => new Response(null, { status: 204 }))
  const { env, store, logs } = fakeEnv({ prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: { '2026-10-28': 2102 } })
  const first = await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  assert.equal(first.ok, true)
  assert.equal(first.stats.priceRowsOnBaseline, 2204)
  assert.match(first.summary, /coverage_warn: price coverage=1900\/2204/)
  await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  assert.equal(logs.length, 1, 'evening readiness, bulk fetch and ML trigger share one alert per date')
  assert.match(logs[0].message, /price coverage=1900\/2204/)
  assert.equal(store.has('cron:alert:market-data-coverage:2026-10-28:price'), true)
  assert.equal(fetchMock.mock.callCount(), 0, 'no notify channel is called')

  const { env: tuned } = fakeEnv({ prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} },
    { MARKET_DATA_PRICE_COVERAGE_MIN_RATIO: '0.7' })
  assert.deepEqual((await assertMarketDataReady(tuned, '2026-10-28', { requireIndicators: false })).warnings, [])

  // A failed system_logs insert never blocks readiness.
  const { env: down } = fakeEnv({ prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} }, {}, false, true)
  assert.equal((await assertMarketDataReady(down, '2026-10-28', { requireIndicators: false })).ok, true)
})

test('HL3-4#a: late-published margin that lands partially on the target date is reported', async (t) => {
  const partial = evaluateMarketDataReadiness(
    { ...READY, marginRowsOnLatest: 1600, marginBaselineDate: '2026-10-27', marginRowsOnBaseline: 2102 },
    { requireIndicators: false, requireMargin: true },
  )
  assert.equal(partial.ok, true, 'above the 1500-row floor the chain is not blocked')
  assert.match(partial.summary, /coverage_warn: margin coverage=1600\/2102 \(0\.761 < 0\.98\) 2026-10-28 vs 2026-10-27/)
  // Margin not yet on the target date is the FinLab late lane's wait, not a coverage warning.
  assert.deepEqual(evaluateMarketDataReadiness(
    { ...READY, marginLatestDate: '2026-10-27', marginRowsOnLatest: 2102, marginBaselineDate: '2026-10-24', marginRowsOnBaseline: 2102 },
    { requireIndicators: false },
  ).warnings, [])
  assert.deepEqual(evaluateMarketDataReadiness(
    { ...READY, marginRowsOnLatest: 1600, marginBaselineDate: '2026-10-27', marginRowsOnBaseline: 2102 },
    { requireIndicators: false, minMarginCoverageRatio: 0.7 },
  ).warnings, [])

  const fetchMock = t.mock.method(globalThis, 'fetch', async () => new Response(null, { status: 204 }))
  const { env, store, logs } = fakeEnv({
    prices: { '2026-10-27': 2204, '2026-10-28': 2203 },
    margin: { '2026-10-27': 2102, '2026-10-28': 1600 },
  })
  const result = await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false, requireMargin: true })
  assert.equal(result.stats.marginRowsOnBaseline, 2102)
  assert.deepEqual(result.warnings, ['margin coverage=1600/2102 (0.761 < 0.98) 2026-10-28 vs 2026-10-27'])
  assert.equal(store.has('cron:alert:market-data-coverage:2026-10-28:margin'), true)
  assert.deepEqual(logs.map((log) => [log.level, log.cron]), [['warn', 'market-data-coverage']])
  assert.equal(fetchMock.mock.callCount(), 0, 'no notify channel is called')
  const { env: tuned } = fakeEnv({ prices: { '2026-10-27': 2204, '2026-10-28': 2203 }, margin: { '2026-10-27': 2102, '2026-10-28': 1600 } },
    { MARKET_DATA_MARGIN_COVERAGE_MIN_RATIO: '0.7' })
  assert.deepEqual((await assertMarketDataReady(tuned, '2026-10-28', { requireIndicators: false })).warnings, [])
})

test('DQ alerts leave a system_logs record and, with no channel configured, call no notify channel', async (t) => {
  const fetchMock = t.mock.method(globalThis, 'fetch', async () => new Response(null, { status: 204 }))
  const { env, logs, store, notSent } = fakeEnv(
    { prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: { '2026-10-28': 2102 } },
  )
  const result = await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false, requireMargin: true })
  assert.equal(result.ok, true)
  assert.equal(fetchMock.mock.callCount(), 0, 'nothing is sent anywhere')
  assert.equal(logs.length, 1)
  assert.equal(logs[0].level, 'warn')
  assert.equal(logs[0].cron, 'market-data-coverage')
  assert.match(logs[0].message, /price coverage=1900\/2204/)
  assert.deepEqual(logs[0].meta, { target_date: '2026-10-28', warnings: result.warnings, blocking: false })
  assert.equal(store.has('cron:alert:market-data-coverage:2026-10-28:price'), true)
  await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false, requireMargin: true })
  assert.equal(logs.length, 1, 'repeat readiness calls of the same date and kind are not re-recorded')
  assert.deepEqual(notSent, ['operator alert not sent (not_sent:no_channel_configured) source=market-data-coverage'],
    'ALERT-CH: no configured channel is recorded once, not on every readiness call')
  // Without KV there is no dedup, so every trigger is recorded.
  const { env: noKv, logs: noKvLogs } = fakeEnv(
    { prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} }, { KV: undefined })
  await assertMarketDataReady(noKv, '2026-10-28', { requireIndicators: false })
  await assertMarketDataReady(noKv, '2026-10-28', { requireIndicators: false })
  assert.equal(noKvLogs.length, 2)
  // A failing KV read, rejected or thrown synchronously, still leaves the record and never blocks.
  for (const get of [async () => { throw new Error('KV down') }, () => { throw new Error('KV down') }]) {
    const { env: kvDown, logs: kvDownLogs } = fakeEnv({ prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} },
      { KV: { get, put: () => { throw new Error('KV down') } } })
    assert.equal((await assertMarketDataReady(kvDown, '2026-10-28', { requireIndicators: false })).ok, true)
    assert.equal(kvDownLogs.length, 1)
  }
})

test('ALERT-CH: a configured operator channel gets one coverage alert per date and kind, only with a working dedup', async (t) => {
  const paged: string[] = []
  t.mock.method(globalThis, 'fetch', async (url: unknown, init?: RequestInit) => {
    paged.push(`${String(url)} ${JSON.parse(String(init?.body)).content}`)
    return new Response(null, { status: 204 })
  })
  const data = { prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} }
  const { env } = fakeEnv(data, { DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook' })
  await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  assert.equal(paged.length, 1)
  assert.match(paged[0], /^https:\/\/discord\.invalid\/webhook \[market-data-coverage\] market data coverage below the recent baseline for 2026-10-28: price coverage=1900\/2204/)
  // Without KV every readiness call would page, so it records only.
  const { env: noKv, logs } = fakeEnv(data, { KV: undefined, DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook' })
  await assertMarketDataReady(noKv, '2026-10-28', { requireIndicators: false })
  assert.equal(logs.length, 1)
  assert.equal(paged.length, 1)
})

test('R4-3: coverage: a dedup key that cannot be written sends nothing (bounded); a failed read never re-pages a sent alert', async (t) => {
  let sends = 0
  t.mock.method(globalThis, 'fetch', async () => { sends += 1; return new Response(null, { status: 204 }) })
  t.mock.method(console, 'warn', () => {})
  const data = { prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} }
  const hook = { DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook' }
  // KV writes keep failing: every readiness call records, none pages.
  const failingPut = fakeEnv(data, hook)
  failingPut.env.KV.put = async () => { throw new Error('KV PUT failed: 429') }
  for (let i = 0; i < 4; i++) await assertMarketDataReady(failingPut.env, '2026-10-28', { requireIndicators: false })
  assert.equal(failingPut.logs.length, 4)
  assert.equal(sends, 0)
  // Delivered once; then the dedup read fails: the call records again but does not page or touch the marker.
  const { env, store, logs } = fakeEnv(data, hook)
  await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  assert.equal(sends, 1)
  const markerKey = 'operator-alert:cron:alert:market-data-coverage:2026-10-28:price'
  const sent = store.get(markerKey)
  assert.equal(JSON.parse(sent!).state, 'sent')
  const get = env.KV.get
  env.KV.get = async (key: string) => { if (key.startsWith('cron:alert:')) throw new Error('KV down'); return get(key) }
  await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  assert.equal(logs.length, 2, 'a failed read still records')
  assert.equal(sends, 1)
  assert.equal(store.get(markerKey), sent)
})

test('HL1-4#c: a loss that persists keeps warning against the fullest recent session', async () => {
  const prices = { '2026-10-22': 2191, '2026-10-27': 2204, '2026-10-28': 1900, '2026-10-29': 1902 }
  const { env } = fakeEnv({ prices, margin: {} })
  const second = await assertMarketDataReady(env, '2026-10-29', { requireIndicators: false })
  assert.equal(second.stats.priceBaselineDate, '2026-10-27', 'the shrunken day before is not the baseline')
  assert.match(second.summary, /price coverage=1902\/2204/)
  // The window is configurable: with one session the shrunken day becomes the baseline.
  const { env: oneSession } = fakeEnv({ prices, margin: {} },
    { MARKET_DATA_COVERAGE_BASELINE_SESSIONS: '1' })
  assert.deepEqual((await assertMarketDataReady(oneSession, '2026-10-29', { requireIndicators: false })).warnings, [])
})

test('HL1-4#c: a failed baseline lookup gives no warning and never blocks readiness', async () => {
  const { env, logs } = fakeEnv({ prices: { '2026-10-27': 2204, '2026-10-28': 1900 }, margin: {} }, {}, true)
  const result = await assertMarketDataReady(env, '2026-10-28', { requireIndicators: false })
  assert.equal(result.ok, true)
  assert.deepEqual(result.warnings, [])
  assert.equal(result.stats.priceRowsOnBaseline, 0)
  assert.equal(logs.length, 0)
})
