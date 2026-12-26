import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import {
  CREDIT_D1_LOOKBACK_DAYS,
  CREDIT_HY_OAS_KV_KEY,
  CREDIT_HY_OAS_SCHEMA_VERSION,
  CREDIT_HY_OAS_SERIES,
  CREDIT_HY_OAS_SOURCE_FRED_CSV,
  CREDIT_KV_TTL_SECONDS,
  CREDIT_PROXY_KV_KEY,
  CREDIT_PROXY_SCHEMA_VERSION,
  CREDIT_PROXY_SOURCE_YAHOO,
  computeHygIeiProxy,
  formatCreditProxyText,
  parseFredHyOasCsv,
  readCreditHyOas,
  readCreditProxy,
  refreshCreditSpreadFree,
  resolveCreditStress,
  sanitizeCreditFreeReasonCode,
  shiftIsoDate,
  summarizeCreditFreeResult,
  type CreditHyOasRecord,
  type CreditProxyRecord,
} from './creditSpreadFree'
import { buildAdminWorkerDomainTaskMap } from './adminTriggerWorkerDomainTasks'
import type { TriggerDeps } from './adminTriggerTaskMap'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { classifySchedulerSummary, schedulerRunLogSummary } from './schedulerRunLogger'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import {
  buildEffectiveUsSignal,
  buildFearGreedIndex,
  buildHedgeSentiment,
  buildHedgeSentimentFactors,
  loadRecentUsHySpread,
} from '../routes/other'

interface PutCall {
  key: string
  value: string
  options?: { expirationTtl?: number }
}

function createMemoryKv(initial?: Record<string, string>) {
  const store = new Map<string, string>(Object.entries(initial ?? {}))
  const puts: PutCall[] = []
  return {
    store,
    puts,
    async get(key: string): Promise<string | null> {
      return store.get(key) ?? null
    },
    async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
      puts.push({ key, value, options })
      store.set(key, value)
    },
  }
}

// Tail of real 2026-12-09 FRED BAMLH0A0HYM2 CSV fixture (12/04=3.55, 12/07=3.63).
const FRED_CSV_FIXTURE = [
  'observation_date,BAMLH0A0HYM2',
  '2026-11-27,3.68',
  '2026-11-30,3.60',
  '2026-12-01,3.51',
  '2026-12-02,3.48',
  '2026-12-03,3.48',
  '2026-12-04,3.55',
  '2026-12-07,3.63',
].join('\n')

function buildYahooEtfFixture(args: {
  symbol: 'HYG' | 'IEI'
  dates: string[]
  adjCloses: number[]
  rawCloses?: number[]
}) {
  const timestamps = args.dates.map((d) => Math.floor(Date.parse(`${d}T14:30:00.000Z`) / 1000))
  return {
    chart: {
      result: [
        {
          meta: { symbol: args.symbol, currency: 'USD', instrumentType: 'ETF' },
          timestamp: timestamps,
          indicators: {
            quote: [{ close: args.rawCloses ?? args.adjCloses }],
            adjclose: [{ adjclose: args.adjCloses }],
          },
        },
      ],
      error: null,
    },
  }
}

function makeTradingDates(count: number, startIso = '2026-11-02'): string[] {
  const out: string[] = []
  let cur = startIso
  while (out.length < count) {
    const day = new Date(`${cur}T00:00:00Z`).getUTCDay()
    if (day !== 0 && day !== 6) out.push(cur)
    cur = shiftIsoDate(cur, 1)
  }
  return out
}

const VALID_OAS_RECORD: CreditHyOasRecord = {
  schema_version: CREDIT_HY_OAS_SCHEMA_VERSION,
  series: CREDIT_HY_OAS_SERIES,
  value: 3.63,
  prev_value: 3.55,
  change: 0.08,
  observation_date: '2026-12-07',
  source: CREDIT_HY_OAS_SOURCE_FRED_CSV,
  fetched_at: '2026-12-08T22:30:04.000Z',
}

const VALID_PROXY_RECORD: CreditProxyRecord = {
  schema_version: CREDIT_PROXY_SCHEMA_VERSION,
  proxy_5d_pct: 0.25,
  proxy_20d_pct: 0.42,
  observation_date: '2026-12-08',
  source: CREDIT_PROXY_SOURCE_YAHOO,
  fetched_at: '2026-12-08T22:30:04.000Z',
}

// ─── 3.1 FRED CSV parsing & refresh ──────────────────────────────────────────

test('3.1 FRED CSV: normal fixture, legacy DATE header, and dot-missing rows parse cleanly without User-Agent', async () => {
  const dates25 = makeTradingDates(25)
  const hygPrices = dates25.map((_, i) => 76 + i * 0.05)
  const ieiPrices = dates25.map((_, i) => 114 + i * 0.02)

  const kv = createMemoryKv()
  const requests: Array<{ url: string; init?: RequestInit }> = []
  const fakeFetch: typeof fetch = async (input, init) => {
    const url = String(input)
    requests.push({ url, init })
    if (url.includes('fredgraph.csv')) {
      return new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/csv' } })
    }
    if (url.includes('/HYG?')) {
      return Response.json(buildYahooEtfFixture({ symbol: 'HYG', dates: dates25, adjCloses: hygPrices }))
    }
    if (url.includes('/IEI?')) {
      return Response.json(buildYahooEtfFixture({ symbol: 'IEI', dates: dates25, adjCloses: ieiPrices }))
    }
    return new Response('unexpected', { status: 404 })
  }

  const fixedNow = Date.parse('2026-12-08T22:30:04.000Z')
  const res = await refreshCreditSpreadFree({ KV: kv }, { fetch: fakeFetch, now: () => fixedNow })

  assert.equal(res.oas, 'ok')
  assert.equal(res.proxy, 'ok')
  assert.deepEqual(res.reasons, [])
  assert.equal(requests.length, 3)

  // Claude C1: ZERO spoofed User-Agent on BOTH FRED and Yahoo!
  for (const req of requests) {
    assert.ok(req.init?.signal instanceof AbortSignal, `timeout signal required for ${req.url}`)
    const hdrs = new Headers(req.init?.headers)
    assert.equal(hdrs.get('user-agent'), null, `must NOT send spoofed User-Agent to ${req.url}`)
    assert.equal(hdrs.get('cookie'), null, `must NOT send Cookie to ${req.url}`)
  }

  const fredReq = requests.find((r) => r.url.includes('fredgraph.csv'))!
  assert.ok(fredReq.url.includes('id=BAMLH0A0HYM2&cosd=2026-11-08'))

  const storedOas = await readCreditHyOas(kv)
  assert.deepEqual(storedOas, {
    schema_version: 'credit-hy-oas-v1',
    series: 'BAMLH0A0HYM2',
    value: 3.63,
    prev_value: 3.55,
    change: 0.08,
    observation_date: '2026-12-07',
    source: 'fred:fredgraph_csv',
    fetched_at: '2026-12-08T22:30:04.000Z',
  })
  const oasPut = kv.puts.find((p) => p.key === CREDIT_HY_OAS_KV_KEY)!
  assert.equal(oasPut.options?.expirationTtl, CREDIT_KV_TTL_SECONDS)
  assert.equal(CREDIT_KV_TTL_SECONDS, 14 * 86400)

  // Legacy DATE header + '.' missing observations skipped
  const legacyParsed = parseFredHyOasCsv([
    '\uFEFFDATE,BAMLH0A0HYM2',
    '2026-12-04,3.55',
    '2026-12-05,.',
    '2026-12-06,.',
    '2026-12-07,3.63',
  ].join('\r\n'))
  assert.deepEqual(legacyParsed, {
    ok: true,
    value: 3.63,
    prev_value: 3.55,
    change: 0.08,
    observation_date: '2026-12-07',
  })
})

test('3.1 FRED CSV failure modes: HTML challenge, text/html, 403, 1 row, out-of-range preserve KV without retry', async () => {
  const existingJson = JSON.stringify(VALID_OAS_RECORD)
  const cases: Array<{ name: string; respond: () => Response }> = [
    { name: 'HTML challenge body', respond: () => new Response('<!DOCTYPE html><html>challenge</html>', { status: 200, headers: { 'content-type': 'text/plain' } }) },
    { name: 'BOM + HTML', respond: () => new Response('\uFEFF<html>blocked</html>', { status: 200, headers: { 'content-type': 'text/csv' } }) },
    { name: 'content-type text/html', respond: () => new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/html; charset=utf-8' } }) },
    { name: 'HTTP 403', respond: () => new Response('forbidden', { status: 403 }) },
    { name: 'wrong header series', respond: () => new Response('observation_date,OTHER\n2026-12-04,3.55\n2026-12-07,3.63', { status: 200 }) },
    { name: 'only 1 valid row', respond: () => new Response('observation_date,BAMLH0A0HYM2\n2026-12-04,.\n2026-12-07,3.63', { status: 200 }) },
    { name: 'value out of range (<0.5)', respond: () => new Response('observation_date,BAMLH0A0HYM2\n2026-12-04,0.40\n2026-12-07,0.45', { status: 200 }) },
    { name: 'value out of range (>25)', respond: () => new Response('observation_date,BAMLH0A0HYM2\n2026-12-04,24.5\n2026-12-07,26.0', { status: 200 }) },
    { name: 'change out of range (|change|>3)', respond: () => new Response('observation_date,BAMLH0A0HYM2\n2026-12-04,3.50\n2026-12-07,7.00', { status: 200 }) },
  ]

  for (const tc of cases) {
    const kv = createMemoryKv({ [CREDIT_HY_OAS_KV_KEY]: existingJson })
    let fredCalls = 0
    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) {
        fredCalls += 1
        return tc.respond()
      }
      return new Response('down', { status: 503 })
    }
    const res = await refreshCreditSpreadFree({ KV: kv }, { fetch: fakeFetch })
    assert.equal(res.oas, 'failed', `case ${tc.name} must fail OAS`)
    assert.equal(fredCalls, 1, `case ${tc.name} must NOT retry FRED`)
    assert.equal(kv.puts.filter((p) => p.key === CREDIT_HY_OAS_KV_KEY).length, 0, `case ${tc.name} must not overwrite OAS KV`)
    assert.equal(kv.store.get(CREDIT_HY_OAS_KV_KEY), existingJson, `case ${tc.name} must retain previous OAS KV`)
  }
})

// ─── 3.2 Yahoo HYG/IEI proxy ─────────────────────────────────────────────────

test('3.2 HYG/IEI proxy: uses adjclose (not close), handles <21d, <6d, and misaligned dates', () => {
  const dates21 = makeTradingDates(21)
  // Construct adjclose where HYG drops -2% relative to IEI over 20d (proxy_20d > 0),
  // while raw close moves OPPOSITE (+5%, simulating dividend distortion).
  const hygAdj = dates21.map((_, i) => (i === 20 ? 78.4 : 80.0))
  const ieiAdj = dates21.map(() => 110.0)
  const hygRawClose = dates21.map((_, i) => (i === 20 ? 84.0 : 80.0))
  const ieiRawClose = dates21.map(() => 110.0)

  const res = computeHygIeiProxy(
    buildYahooEtfFixture({ symbol: 'HYG', dates: dates21, adjCloses: hygAdj, rawCloses: hygRawClose }),
    buildYahooEtfFixture({ symbol: 'IEI', dates: dates21, adjCloses: ieiAdj, rawCloses: ieiRawClose }),
  )
  assert.equal(res.ok, true)
  if (res.ok) {
    // Expected: -ln(78.4/80.0) * 100 = +2.02027... -> +2.02% (positive; raw close would be -4.88%)
    assert.equal(res.proxy_20d_pct, 2.02)
    assert.equal(res.proxy_5d_pct, 2.02)
    assert.equal(res.observation_date, dates21[20])
  }

  // < 21 common days (e.g. 10 common days): proxy_20d_pct = null, proxy_5d_pct computed
  const dates10 = makeTradingDates(10)
  const res10 = computeHygIeiProxy(
    buildYahooEtfFixture({ symbol: 'HYG', dates: dates10, adjCloses: dates10.map((_, i) => 80 - i * 0.2) }),
    buildYahooEtfFixture({ symbol: 'IEI', dates: dates10, adjCloses: dates10.map(() => 110) }),
  )
  assert.equal(res10.ok, true)
  if (res10.ok) {
    assert.equal(res10.proxy_20d_pct, null)
    assert.ok(typeof res10.proxy_5d_pct === 'number' && res10.proxy_5d_pct > 0)
  }

  // < 6 common days -> fail
  const dates5 = makeTradingDates(5)
  const res5 = computeHygIeiProxy(
    buildYahooEtfFixture({ symbol: 'HYG', dates: dates5, adjCloses: [80, 80, 80, 80, 80] }),
    buildYahooEtfFixture({ symbol: 'IEI', dates: dates5, adjCloses: [110, 110, 110, 110, 110] }),
  )
  assert.equal(res5.ok, false)

  // Misaligned dates: HYG has an extra date that IEI lacks -> only common dates used
  const hygDates = [...dates10, '2026-12-31']
  const hygVals = [...dates10.map(() => 80), 50] // outlier on non-common date must be ignored
  const ieiVals = dates10.map(() => 110)
  const resAligned = computeHygIeiProxy(
    buildYahooEtfFixture({ symbol: 'HYG', dates: hygDates, adjCloses: hygVals }),
    buildYahooEtfFixture({ symbol: 'IEI', dates: dates10, adjCloses: ieiVals }),
  )
  assert.equal(resAligned.ok, true)
  if (resAligned.ok) {
    assert.equal(resAligned.observation_date, dates10[9])
    assert.equal(resAligned.proxy_5d_pct, 0)
  }
})

// ─── 3.3 resolveCreditStress priority ────────────────────────────────────────

test('3.3 resolveCreditStress covers every priority branch', () => {
  const today = '2026-12-11'
  const d1SameDay = { date: '2026-12-07', hySpread: 3.63, hySpreadChange: 0.08, source: 'us_market_signals.hy_spread' }
  const d1Newer = { date: '2026-12-09', hySpread: 3.70, hySpreadChange: 0.07, source: 'us_market_signals.hy_spread' }
  const d1Older = { date: '2026-12-04', hySpread: 3.55, hySpreadChange: 0.07, source: 'us_market_signals.hy_spread' }
  const staleOas: CreditHyOasRecord = { ...VALID_OAS_RECORD, observation_date: '2026-12-01' } // 10d old (>7d)
  const staleProxy: CreditProxyRecord = { ...VALID_PROXY_RECORD, observation_date: '2026-12-01' } // 10d old (>7d)

  // 1. Fresh CSV alone
  assert.deepEqual(resolveCreditStress(VALID_OAS_RECORD, null, VALID_PROXY_RECORD, today), {
    mode: 'oas',
    hySpread: 3.63,
    hySpreadChange: 0.08,
    proxy20dPct: null,
    proxy5dPct: null,
    source: 'fred:fredgraph_csv',
    sourceDate: '2026-12-07',
  })

  // 2. Both CSV and D1 on same date -> keyless CSV wins
  assert.equal(resolveCreditStress(VALID_OAS_RECORD, d1SameDay, VALID_PROXY_RECORD, today).source, 'fred:fredgraph_csv')

  // 3. Claude SPEC 更正 (D3 S1): D1 `date` is Taipei pre-open date, not FRED observation date -> fresh CSV still wins!
  const csvOverD1 = resolveCreditStress(VALID_OAS_RECORD, d1Newer, VALID_PROXY_RECORD, today)
  assert.equal(csvOverD1.source, 'fred:fredgraph_csv')
  assert.equal(csvOverD1.hySpread, 3.63)
  assert.equal(csvOverD1.sourceDate, '2026-12-07')

  // 4. Both CSV and D1, CSV newer -> CSV wins
  assert.equal(resolveCreditStress(VALID_OAS_RECORD, d1Older, VALID_PROXY_RECORD, today).source, 'fred:fredgraph_csv')

  // 5. Stale CSV + D1 present -> D1 fallback
  const staleFallback = resolveCreditStress(staleOas, d1Older, VALID_PROXY_RECORD, today)
  assert.equal(staleFallback.mode, 'oas')
  assert.equal(staleFallback.source, 'us_market_signals.hy_spread')
  assert.equal(staleFallback.hySpread, 3.55)

  // 6. Proxy only (fresh) -> proxy mode, hySpread & hySpreadChange MUST remain null
  assert.deepEqual(resolveCreditStress(null, null, VALID_PROXY_RECORD, today), {
    mode: 'proxy',
    hySpread: null,
    hySpreadChange: null,
    proxy20dPct: 0.42,
    proxy5dPct: 0.25,
    source: 'yahoo:HYG/IEI',
    sourceDate: '2026-12-08',
  })

  // 7. Proxy expired (>7d) -> all null
  assert.deepEqual(resolveCreditStress(staleOas, null, staleProxy, today), {
    mode: null,
    hySpread: null,
    hySpreadChange: null,
    proxy20dPct: null,
    proxy5dPct: null,
    source: null,
    sourceDate: null,
  })

  // 8. All missing -> all null
  assert.deepEqual(resolveCreditStress(null, null, null, today), {
    mode: null,
    hySpread: null,
    hySpreadChange: null,
    proxy20dPct: null,
    proxy5dPct: null,
    source: null,
    sourceDate: null,
  })
})

// ─── 3.4 & 3.5 Route/Builder integration + C2 10d D1 lookback + W2 no-score ─

function makeSqliteD1Adapter(db: DatabaseSync): D1Database {
  return {
    prepare(sql: string) {
      return {
        bind(...params: any[]) {
          return {
            async first() {
              const row = db.prepare(sql).get(...params)
              return row ?? null
            },
          }
        },
        async first() {
          const row = db.prepare(sql).get()
          return row ?? null
        },
      }
    },
  } as unknown as D1Database
}

test('3.4 + C2: 10-day us_market_signals lookback uses indexed SEARCH (0 SCAN) and respects 10-day cutoff', async () => {
  const db = new DatabaseSync(':memory:')
  const marketSql = readFileSync('domain-schemas/market.sql', 'utf8')
  db.exec(marketSql)

  // Verify EXPLAIN QUERY PLAN uses index SEARCH (0 SCAN)
  const planRows = db.prepare(
    `EXPLAIN QUERY PLAN
     SELECT date, hy_spread, hy_spread_chg
     FROM us_market_signals
     WHERE date >= ? AND hy_spread IS NOT NULL
     ORDER BY date DESC
     LIMIT 1`,
  ).all('2026-12-01') as Array<{ detail: string }>
  const details = planRows.map((r) => r.detail).join(' | ')
  assert.ok(details.includes('SEARCH us_market_signals USING INDEX'), `expected indexed SEARCH, got: ${details}`)
  assert.ok(!details.includes('SCAN us_market_signals'), `must NOT full-scan us_market_signals, got: ${details}`)

  // Insert: old row (>10d), recent non-null row (3d ago), and today's key-failed row (hy_spread=NULL)
  db.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-11-20', 3.40, -0.02)
  db.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-12-08', 3.61, 0.05)
  db.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-12-11', null, null)

  const adapter = makeSqliteD1Adapter(db)
  const found = await loadRecentUsHySpread(adapter, shiftIsoDate('2026-12-11', -CREDIT_D1_LOOKBACK_DAYS))
  assert.deepEqual(found, {
    date: '2026-12-08',
    hySpread: 3.61,
    hySpreadChange: 0.05,
    source: 'us_market_signals.hy_spread',
  })

  // If only >10d rows have hy_spread, returns null (falls through to proxy)
  const dbOldOnly = new DatabaseSync(':memory:')
  dbOldOnly.exec(marketSql)
  dbOldOnly.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-11-20', 3.40, -0.02)
  dbOldOnly.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-12-11', null, null)
  const notFound = await loadRecentUsHySpread(makeSqliteD1Adapter(dbOldOnly), shiftIsoDate('2026-12-11', -CREDIT_D1_LOOKBACK_DAYS))
  assert.equal(notFound, null)
  db.close()
  dbOldOnly.close()
})

test('3.4 + 3.5 + W2: FRED_API_KEY failure -> CSV -> proxy (display-only, zero score impact) -> missing', () => {
  const row = { date: '2026-12-11', twii_bias: 1.5, vix: 18.2, twii_vol20: 19.5, foreign_net_5d: 120 }
  const regimeContext = { putCallRatio: 0.95, largeTraderNet: 1200, usdTwd: 32.5, usdTwdChangePct: 0.1 }
  // Simulate FRED_API_KEY failed: latest D1 row has hySpread = null
  const rawUsMarketSignal = {
    date: '2026-12-11',
    soxReturn: 0.01,
    gspcReturn: 0.005,
    dxyReturn: -0.002,
    hySpread: null as number | null,
    hySpreadChange: null as number | null,
    vixClose: 18.2,
    sentiment: 'neutral',
    source: 'us_market_signals',
  }

  function runBuilders(
    oas: CreditHyOasRecord | null,
    proxy: CreditProxyRecord | null,
    d1: { date: string; hySpread: number; hySpreadChange: number | null; source: string } | null = null,
  ) {
    const credit = resolveCreditStress(oas, d1, proxy, '2026-12-11')
    const effectiveUsSignal = buildEffectiveUsSignal(rawUsMarketSignal, credit)
    const fg = buildFearGreedIndex({ row, canonicalOverview: null, regimeContext, usSignal: effectiveUsSignal })
    const hf = buildHedgeSentimentFactors({ row, regimeContext, usSignal: effectiveUsSignal })
    const hs = buildHedgeSentiment({ row, regimeContext, usSignal: effectiveUsSignal, factors: hf })
    return { fg, hf, hs, credit }
  }

  // Scenario 1: FRED key failed, KV has fresh CSV -> shows OAS from fred:fredgraph_csv
  const withCsv = runBuilders(VALID_OAS_RECORD, VALID_PROXY_RECORD)
  const fgCreditCsv = withCsv.fg.factors.find((f) => f.id === 'credit_stress')!
  const hfHyCsv = withCsv.hf.find((f) => f.id === 'hy_spread')!
  assert.equal(fgCreditCsv.value, '高收益債利差 3.63%')
  assert.equal(fgCreditCsv.source, 'fred:fredgraph_csv')
  assert.equal(fgCreditCsv.status, 'ok')
  assert.ok(typeof fgCreditCsv.score === 'number')
  assert.ok(fgCreditCsv.detail.includes('FRED 免金鑰 CSV，2026-12-07'))
  assert.equal(hfHyCsv.value, '3.63%')
  assert.equal(hfHyCsv.raw_value, 3.63)
  assert.equal(hfHyCsv.source, 'fred:fredgraph_csv')
  assert.equal(rawUsMarketSignal.hySpread, null, 'raw D1 usMarketSignal must stay unmutated')

  // Scenario 1b (Claude SPEC 更正 D3 S1): CSV missing, D1 fallback labels sourceDate as Taipei pre-open date
  const withD1 = runBuilders(null, VALID_PROXY_RECORD, {
    date: '2026-12-09',
    hySpread: 3.63,
    hySpreadChange: 0.08,
    source: 'us_market_signals.hy_spread',
  })
  const fgCreditD1 = withD1.fg.factors.find((f) => f.id === 'credit_stress')!
  const hfHyD1 = withD1.hf.find((f) => f.id === 'hy_spread')!
  assert.equal(fgCreditD1.source, 'us_market_signals.hy_spread')
  assert.ok(fgCreditD1.detail.includes('台北 2026-12-09 盤前'), `expected Taipei pre-open label, got: ${fgCreditD1.detail}`)
  assert.ok(hfHyD1.detail.includes('台北 2026-12-09 盤前'), `expected Taipei pre-open label, got: ${hfHyD1.detail}`)

  // Scenario 2: CSV missing, KV has fresh proxy -> displays proxy text, MUST NOT enter scores (W2), raw_value === null
  const withProxy = runBuilders(null, VALID_PROXY_RECORD)
  const withNothing = runBuilders(null, null)

  const fgCreditProxy = withProxy.fg.factors.find((f) => f.id === 'credit_stress')!
  const hfHyProxy = withProxy.hf.find((f) => f.id === 'hy_spread')!
  assert.equal(fgCreditProxy.value, '信用代理（HYG/IEI 20 日）+0.42%')
  assert.notEqual(fgCreditProxy.value, '待匯入')
  assert.equal(fgCreditProxy.source, 'yahoo:HYG/IEI')
  assert.equal(fgCreditProxy.status, 'info')
  assert.equal(fgCreditProxy.score, null, 'W2: proxy must NOT produce a Fear & Greed factor score')
  assert.equal(hfHyProxy.value, '信用代理（HYG/IEI 20 日）+0.42%')
  assert.equal(hfHyProxy.raw_value, null, 'proxy value must NEVER appear in hy_spread.raw_value')
  assert.equal(hfHyProxy.source, 'yahoo:HYG/IEI')
  assert.equal(rawUsMarketSignal.hySpread, null, 'proxy must NEVER mutate usMarketSignal.hySpread')

  // W2 strict numerical invariant: proxy mode scores MUST match missing-credit scores identically!
  assert.equal(withProxy.fg.score, withNothing.fg.score, 'W2: proxy must NOT alter fearGreedIndex.score')
  assert.equal(withProxy.hs.score, withNothing.hs.score, 'W2: proxy must NOT alter hedgeSentiment.score')

  // Scenario 3: All 3 missing -> 待匯入 + missing status
  const fgCreditNone = withNothing.fg.factors.find((f) => f.id === 'credit_stress')!
  const hfHyNone = withNothing.hf.find((f) => f.id === 'hy_spread')!
  assert.equal(fgCreditNone.value, '待匯入')
  assert.equal(fgCreditNone.status, 'missing')
  assert.equal(fgCreditNone.score, null)
  assert.equal(hfHyNone.value, '待匯入')
  assert.equal(hfHyNone.raw_value, null)

  // formatCreditProxyText 5d fallback check
  assert.equal(formatCreditProxyText(null, -0.18), '信用代理（HYG/IEI 5 日）-0.18%')
  assert.equal(formatCreditProxyText(null, null), null)
})

// ─── 3.5 & 3.6 Source isolation & wiring contracts ───────────────────────────

test('3.5 + 3.6 + 12/24 SA isolation & wiring contracts: no native imports, no fake UA, credit-free awaited after premarket chain', () => {
  const creditSrc = readFileSync('src/lib/creditSpreadFree.ts', 'utf8')
  assert.ok(!creditSrc.includes("from './usLeading'"), 'creditSpreadFree.ts must not import usLeading')
  assert.ok(!creditSrc.includes("from './paperExecutionScope'"), 'creditSpreadFree.ts must not import paperExecutionScope')
  assert.ok(!creditSrc.includes('us:leading'), 'creditSpreadFree.ts must not reference us:leading')
  assert.ok(!creditSrc.includes('us_market_signals'), 'creditSpreadFree.ts must not reference us_market_signals')
  assert.ok(!creditSrc.includes('Mozilla'), 'Claude C1: creditSpreadFree.ts must not send spoofed Mozilla User-Agent')
  assert.ok(!creditSrc.includes("'User-Agent'") && !creditSrc.includes('"User-Agent"'), 'Claude C1: creditSpreadFree.ts must not set User-Agent header')

  const adminTriggerSrc = readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
  const handlerStart = adminTriggerSrc.indexOf("'us-leading': async () => {")
  const handlerEnd = adminTriggerSrc.indexOf('    adapt: async () => {', handlerStart)
  assert.ok(handlerStart >= 0 && handlerEnd > handlerStart)
  const handler = adminTriggerSrc.slice(handlerStart, handlerEnd)
  assert.ok(handler.includes('refreshCreditSpreadFree'), "'us-leading' handler must invoke refreshCreditSpreadFree")
  assert.ok(handler.includes("console.warn('[credit-free] refresh:'"), "'us-leading' handler must warn on credit-free failure")
  assert.ok(!handler.includes('await c.executionCtx.waitUntil'), 'waitUntil must not be awaited')
  assert.equal((handler.match(/c\.executionCtx\.waitUntil/g) ?? []).length, 1, 'only usdTwdRate stays in waitUntil; credit-free must be awaited')
  assert.ok(handler.includes('credit_free'), "'us-leading' handler must attach credit_free to summary")
  assert.ok(
    handler.indexOf('ensurePremarketEventChain') < handler.indexOf('await creditFreePromise'),
    'credit-free await must not block ensurePremarketEventChain',
  )
  assert.ok(handler.includes('return signal'), "'us-leading' handler must preserve original return value")

  const otherSrc = readFileSync('src/routes/other.ts', 'utf8')
  const packetStart = otherSrc.indexOf('async function loadMarketRiskPacket')
  const packetEnd = otherSrc.indexOf('// GET /api/market/risk/history', packetStart)
  assert.ok(packetStart >= 0 && packetEnd > packetStart)
  const packetSection = otherSrc.slice(packetStart, packetEnd)
  assert.ok(packetSection.includes('readCreditHyOas'), 'loadMarketRiskPacket must call readCreditHyOas')
  assert.ok(packetSection.includes('readCreditProxy'), 'loadMarketRiskPacket must call readCreditProxy')
  assert.ok(packetSection.includes('loadRecentUsHySpread'), 'loadMarketRiskPacket must support C2 10d D1 hy_spread lookback')
  assert.ok(packetSection.includes('resolveCreditStress'), 'loadMarketRiskPacket must call resolveCreditStress')
})

test('readCreditHyOas & readCreditProxy reject malformed KV payloads', async () => {
  assert.equal(await readCreditHyOas(null), null)
  assert.equal(await readCreditProxy(null), null)
  const badOasKv = createMemoryKv({ [CREDIT_HY_OAS_KV_KEY]: JSON.stringify({ ...VALID_OAS_RECORD, value: 99 }) })
  assert.equal(await readCreditHyOas(badOasKv), null)
  const badProxyKv = createMemoryKv({ [CREDIT_PROXY_KV_KEY]: '{not-json' })
  assert.equal(await readCreditProxy(badProxyKv), null)
})

// ─── 12/24 SA appendix: reason code sanitization, timeout & us-leading summary ─

test('12/24 SA: failure reasons contain ONLY reason codes (zero URLs or response body) and support real timeout abort', async () => {
  const kv = createMemoryKv()
  // Fetch throws error embedding URL + secret + HTML body
  const errFetch: typeof fetch = async (input) => {
    throw new Error(`network down for ${String(input)} body=<html>secret-token-123</html>`)
  }
  const errRes = await refreshCreditSpreadFree({ KV: kv }, { fetch: errFetch })
  assert.deepEqual(summarizeCreditFreeResult(errRes), {
    oas: 'failed',
    proxy: 'failed',
    reasons: ['fred_fetch_error', 'yahoo_hyg_fetch_error'],
  })

  // Invalid header + symbol mismatch must NOT echo response body snippets
  const badBodyFetch: typeof fetch = async (input) => {
    const url = String(input)
    if (url.includes('fredgraph.csv')) {
      return new Response('SECRET_HEADER_LEAK,OTHER\n2026-12-04,3.55\n2026-12-07,3.63', { status: 200 })
    }
    return Response.json({ chart: { result: [{ meta: { symbol: 'EVIL_BODY_LEAK' }, timestamp: [1], indicators: { adjclose: [{ adjclose: [1] }] } }] } })
  }
  const badBodyRes = await refreshCreditSpreadFree({ KV: kv }, { fetch: badBodyFetch })
  assert.deepEqual(summarizeCreditFreeResult(badBodyRes), {
    oas: 'failed',
    proxy: 'failed',
    reasons: ['fred_invalid_header', 'yahoo_hyg_symbol_mismatch'],
  })
  for (const r of badBodyRes.reasons) {
    assert.match(r, /^[a-z0-9_]+$/)
    assert.ok(!r.includes('SECRET_HEADER_LEAK') && !r.includes('EVIL_BODY_LEAK') && !r.includes('http'))
  }

  // Real AbortSignal.timeout fires on hanging fetch -> fred_timeout / yahoo_hyg_timeout
  // Note: Node's AbortSignal.timeout uses an unref'd timer, so keep the loop ref'd until abort fires.
  const hangingFetch: typeof fetch = (_input, init) => new Promise<Response>((_resolve, reject) => {
    const keepAlive = setTimeout(() => {}, 5_000)
    init?.signal?.addEventListener('abort', () => {
      clearTimeout(keepAlive)
      reject(init.signal?.reason ?? new DOMException('timed out', 'TimeoutError'))
    }, { once: true })
  })
  const timeoutRes = await refreshCreditSpreadFree({ KV: kv }, { fetch: hangingFetch, timeoutMs: 25 })
  assert.deepEqual(summarizeCreditFreeResult(timeoutRes), {
    oas: 'failed',
    proxy: 'failed',
    reasons: ['fred_timeout', 'yahoo_hyg_timeout'],
  })

  // Sanitizer strips unexpected payloads/URLs defensively
  assert.equal(sanitizeCreditFreeReasonCode('fred_fetch_error:https://fred.stlouisfed.org/secret'), 'fred_fetch_error')
  assert.equal(sanitizeCreditFreeReasonCode('https://evil.example/<html>'), 'credit_free_unknown_error')
})

const MARKET_MIGRATION_0014 = readFileSync(
  new URL('../../domain-migrations/market/0014_us_market_signals_session_date.sql', import.meta.url),
  'utf8',
)

const FRED_API_FIXTURE = {
  observations: [
    { date: '2026-12-07', value: '3.63' },
    { date: '2026-12-05', value: '.' },
    { date: '2026-12-04', value: '3.55' },
  ],
}

function usLeadingChart(times: string[], closes: number[]) {
  return { chart: { result: [{ timestamp: times.map((t) => Date.parse(t) / 1000), indicators: { quote: [{ close: closes }] } }] } }
}

function makeUsLeadingBars(hour: string) {
  return ['2026-12-03', '2026-12-04', '2026-12-07'].map((d) => `${d}T${hour}:00Z`)
}

async function runUsLeadingHandlerScenario(opts: {
  fredApiKey?: string
  creditFredRespond: (url: string, init?: RequestInit) => Promise<Response> | Response
  creditYahooRespond: (url: string, init?: RequestInit) => Promise<Response> | Response
  usLeadingFredCsvRespond?: (url: string) => Promise<Response> | Response
  usLeadingFredApiRespond?: (url: string) => Promise<Response> | Response
  throwOnCreditKvPut?: boolean
  onPremarketChainAccess?: () => void
  seedCreditKv?: boolean
}) {
  const f = l4NativeFixture()
  const originalFetch = globalThis.fetch
  const waitUntilPromises: Promise<unknown>[] = []
  try {
    f.sqls.market.exec(MARKET_MIGRATION_0014)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    ;(f.env as any).FRED_API_KEY = opts.fredApiKey

    if (opts.seedCreditKv) {
      f.kvs.set(CREDIT_HY_OAS_KV_KEY, JSON.stringify(VALID_OAS_RECORD))
      f.kvs.set(CREDIT_PROXY_KV_KEY, JSON.stringify(VALID_PROXY_RECORD))
    }

    if (opts.throwOnCreditKvPut) {
      const origPut = f.env.KV.put.bind(f.env.KV)
      f.env.KV.put = async (key: string, value: string, putOpts?: any) => {
        if (key === CREDIT_HY_OAS_KV_KEY || key === CREDIT_PROXY_KV_KEY) {
          throw new Error(`KV write boom for https://api.cloudflare.com/kv/${key} token=secret999`)
        }
        return origPut(key, value, putOpts)
      }
    }

    if (opts.onPremarketChainAccess) {
      Object.defineProperty(f.env, 'PAPER_DAILY_PLAN_OWNER', {
        configurable: true,
        enumerable: true,
        get() {
          opts.onPremarketChainAccess?.()
          return 'premarket_once_v1'
        },
      })
    }

    // usLeading uses paperExecutionFetch (f.ports.fetchFrozen)
    f.ports.fetchFrozen = async (input: any) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) {
        return opts.usLeadingFredCsvRespond
          ? opts.usLeadingFredCsvRespond(url)
          : new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/csv' } })
      }
      let parsedHostname = ''
      try { parsedHostname = new URL(url).hostname } catch { /* relative or non-URL */ }
      if (parsedHostname === 'api.stlouisfed.org') {
        return opts.usLeadingFredApiRespond
          ? opts.usLeadingFredApiRespond(url)
          : Response.json(FRED_API_FIXTURE)
      }
      if (url.includes('%5EVIX')) return Response.json(usLeadingChart(makeUsLeadingBars('08:00'), [18, 19, 21]))
      return Response.json(usLeadingChart(makeUsLeadingBars('14:30'), [100, 101, 102]))
    }

    // refreshCreditSpreadFree (and waitUntil refreshUsdTwdRate) use globalThis.fetch
    const creditRequests: Array<{ url: string; init?: RequestInit }> = []
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) {
        creditRequests.push({ url, init })
        return opts.creditFredRespond(url, init)
      }
      if (url.includes('/HYG?') || url.includes('/IEI?')) {
        creditRequests.push({ url, init })
        return opts.creditYahooRespond(url, init)
      }
      // usdTwdRate waitUntil background fetch
      return new Response('ignored', { status: 503 })
    }) as typeof fetch

    const c = {
      env: f.env,
      req: { query: () => undefined, header: () => undefined },
      executionCtx: {
        waitUntil(p: Promise<unknown>) {
          waitUntilPromises.push(Promise.resolve(p).catch(() => {}))
        },
      },
    }
    const taskMap = buildAdminWorkerDomainTaskMap(c, {} as TriggerDeps)
    const result = (await withPaperExecutionScope(f.ports, () => taskMap['us-leading']())).result
    await Promise.all(waitUntilPromises)
    return {
      result,
      creditRequests,
      oasKvRaw: f.kvs.get(CREDIT_HY_OAS_KV_KEY) ?? null,
      proxyKvRaw: f.kvs.get(CREDIT_PROXY_KV_KEY) ?? null,
      usLeadingKvRaw: f.kvs.get('us:leading:2026-12-08') ?? null,
      env: f.env,
    }
  } finally {
    globalThis.fetch = originalFetch
    f.close()
  }
}

test('12/24 SA: us-leading handler records credit_free & hy_source across single-source fail, both fail, KV throw, and non-blocking timeout', async () => {
  const dates25 = makeTradingDates(25)
  const yahooOk = (url: string) => {
    const symbol = url.includes('/HYG?') ? 'HYG' : 'IEI'
    const prices = dates25.map((_, i) => (symbol === 'HYG' ? 76 + i * 0.05 : 114 + i * 0.02))
    return Response.json(buildYahooEtfFixture({ symbol, dates: dates25, adjCloses: prices }))
  }
  const fredOk = () => new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/csv' } })

  // 1. OAS fails (HTTP 403), proxy succeeds; usLeading CSV fails -> falls back to FRED API
  const s1 = await runUsLeadingHandlerScenario({
    fredApiKey: 'test-key-1',
    seedCreditKv: true,
    creditFredRespond: () => new Response('forbidden', { status: 403 }),
    creditYahooRespond: yahooOk,
    usLeadingFredCsvRespond: () => new Response('forbidden', { status: 403 }),
  })
  assert.equal(s1.result.hy_source, 'fred_api')
  assert.deepEqual(s1.result.credit_free, { oas: 'failed', proxy: 'ok', reasons: ['fred_http_403'] })
  assert.equal(s1.oasKvRaw, JSON.stringify(VALID_OAS_RECORD), 'existing OAS KV must be preserved on failure')
  assert.notEqual(s1.proxyKvRaw, JSON.stringify(VALID_PROXY_RECORD), 'proxy KV must update on success')
  assert.equal(s1.creditRequests.filter((r) => r.url.includes('fredgraph.csv')).length, 1, 'must not retry FRED')
  for (const req of s1.creditRequests) {
    assert.equal(new Headers(req.init?.headers).get('user-agent'), null, 'must not spoof User-Agent')
  }

  // 2. OAS succeeds, proxy fails (Yahoo 429); usLeading CSV succeeds
  const s2 = await runUsLeadingHandlerScenario({
    fredApiKey: 'test-key-2',
    seedCreditKv: true,
    creditFredRespond: fredOk,
    creditYahooRespond: () => new Response('rate limited', { status: 429 }),
  })
  assert.equal(s2.result.hy_source, 'fred_csv')
  assert.deepEqual(s2.result.credit_free, { oas: 'ok', proxy: 'failed', reasons: ['yahoo_hyg_http_429'] })
  assert.equal(s2.proxyKvRaw, JSON.stringify(VALID_PROXY_RECORD), 'existing proxy KV must be preserved on failure')

  // 3. Both fail (HTML challenge bodies); usLeading has no key -> hy_source='none'
  const s3 = await runUsLeadingHandlerScenario({
    fredApiKey: undefined,
    seedCreditKv: true,
    creditFredRespond: () => new Response('<!DOCTYPE html><html>https://fred.stlouisfed.org/blocked</html>', { status: 200 }),
    creditYahooRespond: () => new Response('<html>https://query1.finance.yahoo.com/consent</html>', { status: 200 }),
    usLeadingFredCsvRespond: () => new Response('<html>blocked</html>', { status: 200 }),
  })
  assert.equal(s3.result.hy_source, 'none')
  assert.deepEqual(s3.result.credit_free, {
    oas: 'failed',
    proxy: 'failed',
    reasons: ['fred_body_html', 'yahoo_hyg_body_html'],
  })
  assert.equal(s3.oasKvRaw, JSON.stringify(VALID_OAS_RECORD))
  assert.equal(s3.proxyKvRaw, JSON.stringify(VALID_PROXY_RECORD))
  const s3Log = schedulerRunLogSummary(s3.result, s3.env)
  assert.equal(classifySchedulerSummary(JSON.stringify(s3.result).slice(0, 200)), 'success')
  assert.ok(!s3Log.includes('https://') && !s3Log.includes('<html>'), 'summary must never leak URLs or HTML body')
  assert.equal(JSON.parse(s3Log).hy_source, 'none')
  assert.deepEqual(JSON.parse(s3Log).credit_free, s3.result.credit_free)
  assert.ok(schedulerSummaryZh('us-leading', s3Log)?.includes('美股領先指標（2026-12-08）'))

  // 4. KV.put throws exception -> us-leading still succeeds & summary records pure KV reason codes
  const s4 = await runUsLeadingHandlerScenario({
    fredApiKey: undefined,
    creditFredRespond: fredOk,
    creditYahooRespond: yahooOk,
    throwOnCreditKvPut: true,
  })
  assert.equal(s4.result.hy_source, 'fred_csv')
  assert.deepEqual(s4.result.credit_free, {
    oas: 'failed',
    proxy: 'failed',
    reasons: ['fred_kv_put_error', 'proxy_kv_put_error'],
  })
  const s4Log = schedulerRunLogSummary(s4.result, s4.env)
  assert.ok(!s4Log.includes('https://') && !s4Log.includes('secret999'))

  // 5. Timeout + non-blocking ensurePremarketEventChain ordering proof
  const events: string[] = []
  let releaseCredit!: () => void
  const creditGate = new Promise<void>((resolve) => { releaseCredit = resolve })
  const s5 = await runUsLeadingHandlerScenario({
    fredApiKey: undefined,
    creditFredRespond: async () => {
      events.push('credit_fred_started')
      await creditGate
      events.push('credit_fred_timeout')
      throw new DOMException('The operation was aborted due to timeout', 'TimeoutError')
    },
    creditYahooRespond: async () => {
      await creditGate
      throw new DOMException('The operation was aborted due to timeout', 'TimeoutError')
    },
    onPremarketChainAccess: () => {
      events.push('premarket_chain_invoked')
      releaseCredit()
    },
  })
  assert.equal(s5.result.hy_source, 'fred_csv')
  assert.deepEqual(s5.result.credit_free, {
    oas: 'failed',
    proxy: 'failed',
    reasons: ['fred_timeout', 'yahoo_hyg_timeout'],
  })
  assert.ok(
    events.indexOf('premarket_chain_invoked') >= 0 && events.indexOf('premarket_chain_invoked') < events.indexOf('credit_fred_timeout'),
    `ensurePremarketEventChain must run before slow credit-free finishes; got events=${events.join(',')}`,
  )
  // us:leading KV must keep hy_source and stay isolated from credit_free
  const storedUsLeading = JSON.parse(s5.usLeadingKvRaw!)
  assert.equal(storedUsLeading.hy_source, 'fred_csv')
  assert.equal(storedUsLeading.credit_free, undefined)
})
