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
  shiftIsoDate,
  type CreditHyOasRecord,
  type CreditProxyRecord,
} from './creditSpreadFree'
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

test('3.5 + 3.6 isolation & wiring contracts: no native imports, no us:leading/us_market_signals, no fake UA, waitUntil wired', () => {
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
