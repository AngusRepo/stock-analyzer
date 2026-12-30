import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import {
  CREDIT_D1_LOOKBACK_DAYS,
  CREDIT_FRED_ALERT_DEDUP_PREFIX,
  CREDIT_HY_OAS_KV_KEY,
  CREDIT_HY_OAS_SCHEMA_VERSION,
  CREDIT_HY_OAS_SERIES,
  CREDIT_HY_OAS_SOURCE_FRED_API,
  CREDIT_KV_TTL_SECONDS,
  CREDIT_PROXY_KV_KEY,
  CREDIT_PROXY_SCHEMA_VERSION,
  CREDIT_PROXY_SOURCE_YAHOO,
  CREDIT_YAHOO_STREAK_KV_KEY,
  computeHygIeiProxy,
  finalizeCreditSpreadHomepage,
  formatCreditProxyText,
  parseRetryAfterSeconds,
  readCreditHyOas,
  readCreditProxy,
  recordYahooProxyOutcomeAndMaybeAlert,
  refreshHygIeiProxy,
  resolveCreditStress,
  resolveLatestDueCreditTradingDate,
  sanitizeCreditFreeReasonCode,
  scrubCreditLogText,
  setYahooCreditSleepForTest,
  shiftIsoDate,
  summarizeCreditFreeResult,
  type CreditHyOasRecord,
  type CreditProxyRecord,
} from './creditSpreadFree'
import { STOCKVISION_BOT_USER_AGENT } from './httpUserAgent'
import { setFredApiSleepForTest } from './usLeading'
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
    async get(key: string, type?: string): Promise<any> {
      const value = store.get(key) ?? null
      return value && type === 'json' ? JSON.parse(value) : value
    },
    async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
      puts.push({ key, value, options })
      store.set(key, value)
    },
  }
}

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
  source: CREDIT_HY_OAS_SOURCE_FRED_API,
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

// ─── 12/28 #5: Yahoo HYG/IEI User-Agent, retry once, 429 Retry-After ────────

test('12/28 #5: Yahoo HYG/IEI sends StockVisionBot/1.0 (never Mozilla), retries once on failure, and honors 429 Retry-After <=20s / aborts >20s', async () => {
  const dates25 = makeTradingDates(25)
  const hygPrices = dates25.map((_, i) => 76 + i * 0.05)
  const ieiPrices = dates25.map((_, i) => 114 + i * 0.02)

  // 1. Normal + transient failure retry once (attempt 1 fails 503, attempt 2 succeeds)
  {
    const kv = createMemoryKv()
    const requests: Array<{ url: string; ua: string | null; cookie: string | null }> = []
    const sleeps: number[] = []
    let hygCalls = 0
    const fakeFetch: typeof fetch = async (input, init) => {
      const url = String(input)
      const hdrs = new Headers(init?.headers)
      requests.push({ url, ua: hdrs.get('user-agent'), cookie: hdrs.get('cookie') })
      assert.ok(init?.signal instanceof AbortSignal)
      if (url.includes('/HYG?')) {
        hygCalls += 1
        if (hygCalls === 1) return new Response('temp error', { status: 503 })
        return Response.json(buildYahooEtfFixture({ symbol: 'HYG', dates: dates25, adjCloses: hygPrices }))
      }
      if (url.includes('/IEI?')) {
        return Response.json(buildYahooEtfFixture({ symbol: 'IEI', dates: dates25, adjCloses: ieiPrices }))
      }
      return new Response('unexpected', { status: 404 })
    }

    const fixedNow = Date.parse('2026-12-08T22:30:04.000Z')
    const res = await refreshHygIeiProxy({ KV: kv }, {
      fetch: fakeFetch,
      now: () => fixedNow,
      sleep: async (ms) => { sleeps.push(ms) },
    })

    assert.equal(res.status, 'ok')
    assert.equal(hygCalls, 2)
    assert.deepEqual(sleeps, [1000])
    for (const req of requests) {
      assert.equal(req.ua, STOCKVISION_BOT_USER_AGENT)
      assert.equal(req.ua, 'StockVisionBot/1.0')
      assert.equal(req.cookie, null)
    }
    const storedProxy = await readCreditProxy(kv)
    assert.ok(storedProxy && storedProxy.source === CREDIT_PROXY_SOURCE_YAHOO)
  }

  // 2. HTTP 429 with Retry-After <= 20s (e.g. 7s and boundary 20s) -> sleeps Retry-After and retries once
  for (const retrySec of [7, 20]) {
    const kv = createMemoryKv()
    const sleeps: number[] = []
    let hygCalls = 0
    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input)
      if (url.includes('/HYG?')) {
        hygCalls += 1
        if (hygCalls === 1) {
          return new Response('rate limited', { status: 429, headers: { 'retry-after': String(retrySec) } })
        }
        return Response.json(buildYahooEtfFixture({ symbol: 'HYG', dates: dates25, adjCloses: hygPrices }))
      }
      return Response.json(buildYahooEtfFixture({ symbol: 'IEI', dates: dates25, adjCloses: ieiPrices }))
    }
    const res = await refreshHygIeiProxy({ KV: kv }, {
      fetch: fakeFetch,
      sleep: async (ms) => { sleeps.push(ms) },
    })
    assert.equal(res.status, 'ok')
    assert.equal(hygCalls, 2)
    assert.deepEqual(sleeps, [retrySec * 1000])
  }

  // 3. HTTP 429 with Retry-After > 20s (e.g. 21s) -> gives up immediately (1 attempt, 0 sleep, preserves existing KV)
  {
    const existingProxy = JSON.stringify(VALID_PROXY_RECORD)
    const kv = createMemoryKv({ [CREDIT_PROXY_KV_KEY]: existingProxy })
    const sleeps: number[] = []
    let hygCalls = 0
    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input)
      if (url.includes('/HYG?')) {
        hygCalls += 1
        return new Response('rate limited', { status: 429, headers: { 'retry-after': '21' } })
      }
      return Response.json(buildYahooEtfFixture({ symbol: 'IEI', dates: dates25, adjCloses: ieiPrices }))
    }
    const res = await refreshHygIeiProxy({ KV: kv }, {
      fetch: fakeFetch,
      sleep: async (ms) => { sleeps.push(ms) },
    })
    assert.deepEqual(res, { status: 'failed', reason: 'yahoo_hyg_http_429' })
    assert.equal(hygCalls, 1, 'Retry-After > 20s must abort immediately without retry')
    assert.deepEqual(sleeps, [])
    assert.equal(kv.store.get(CREDIT_PROXY_KV_KEY), existingProxy)
  }

  // 4. HTTP-date Retry-After helper
  const baseMs = Date.parse('2026-12-28T03:00:00Z')
  assert.equal(parseRetryAfterSeconds('12', baseMs), 12)
  assert.equal(parseRetryAfterSeconds('Mon, 28 Dec 2026 03:00:15 GMT', baseMs), 15)
  assert.equal(parseRetryAfterSeconds('Mon, 28 Dec 2026 03:01:00 GMT', baseMs), 60)
  assert.equal(parseRetryAfterSeconds(null, baseMs), null)
})

// ─── 3.2 Yahoo HYG/IEI proxy math ────────────────────────────────────────────

test('3.2 HYG/IEI proxy: uses adjclose (not close), handles <21d, <6d, and misaligned dates', () => {
  const dates21 = makeTradingDates(21)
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
    assert.equal(res.proxy_20d_pct, 2.02)
    assert.equal(res.proxy_5d_pct, 2.02)
    assert.equal(res.observation_date, dates21[20])
  }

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

  const dates5 = makeTradingDates(5)
  const res5 = computeHygIeiProxy(
    buildYahooEtfFixture({ symbol: 'HYG', dates: dates5, adjCloses: [80, 80, 80, 80, 80] }),
    buildYahooEtfFixture({ symbol: 'IEI', dates: dates5, adjCloses: [110, 110, 110, 110, 110] }),
  )
  assert.equal(res5.ok, false)

  const hygDates = [...dates10, '2026-12-31']
  const hygVals = [...dates10.map(() => 80), 50]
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

// ─── 12/28 #4 + #6: resolveCreditStress priority & fred:api readers ─────────

test('12/28 #4 + #6: resolveCreditStress uses fred:api, rejects fred:fredgraph_csv, and keeps proxy display-only', () => {
  const today = '2026-12-11'
  const d1SameDay = { date: '2026-12-07', hySpread: 3.63, hySpreadChange: 0.08, source: 'us_market_signals.hy_spread' }
  const d1Newer = { date: '2026-12-09', hySpread: 3.70, hySpreadChange: 0.07, source: 'us_market_signals.hy_spread' }
  const d1Older = { date: '2026-12-04', hySpread: 3.55, hySpreadChange: 0.07, source: 'us_market_signals.hy_spread' }
  const staleOas: CreditHyOasRecord = { ...VALID_OAS_RECORD, observation_date: '2026-12-01' }
  const staleProxy: CreditProxyRecord = { ...VALID_PROXY_RECORD, observation_date: '2026-12-01' }
  const legacyCsvOas = { ...VALID_OAS_RECORD, source: 'fred:fredgraph_csv' } as unknown as CreditHyOasRecord

  // 1. Fresh fred:api alone
  assert.deepEqual(resolveCreditStress(VALID_OAS_RECORD, null, VALID_PROXY_RECORD, today), {
    mode: 'oas',
    hySpread: 3.63,
    hySpreadChange: 0.08,
    proxy20dPct: null,
    proxy5dPct: null,
    source: 'fred:api',
    sourceDate: '2026-12-07',
    isStalePriorOfficial: false,
  })

  // 2. Legacy fred:fredgraph_csv is rejected -> falls back to D1 / proxy
  assert.equal(resolveCreditStress(legacyCsvOas, d1SameDay, VALID_PROXY_RECORD, today).source, 'us_market_signals.hy_spread')
  assert.equal(resolveCreditStress(legacyCsvOas, null, VALID_PROXY_RECORD, today).source, 'yahoo:HYG/IEI')

  // 3. Fresh fred:api takes priority over D1
  assert.equal(resolveCreditStress(VALID_OAS_RECORD, d1SameDay, VALID_PROXY_RECORD, today).source, 'fred:api')
  assert.equal(resolveCreditStress(VALID_OAS_RECORD, d1Newer, VALID_PROXY_RECORD, today).source, 'fred:api')
  assert.equal(resolveCreditStress(VALID_OAS_RECORD, d1Older, VALID_PROXY_RECORD, today).source, 'fred:api')

  // 4. Stale fred:api + D1 -> D1 fallback
  const staleFallback = resolveCreditStress(staleOas, d1Older, VALID_PROXY_RECORD, today)
  assert.equal(staleFallback.mode, 'oas')
  assert.equal(staleFallback.source, 'us_market_signals.hy_spread')
  assert.equal(staleFallback.hySpread, 3.55)

  // 5. Proxy only -> hySpread & hySpreadChange MUST remain null
  assert.deepEqual(resolveCreditStress(null, null, VALID_PROXY_RECORD, today), {
    mode: 'proxy',
    hySpread: null,
    hySpreadChange: null,
    proxy20dPct: 0.42,
    proxy5dPct: 0.25,
    source: 'yahoo:HYG/IEI',
    sourceDate: '2026-12-08',
    isStalePriorOfficial: false,
  })

  // 6. All expired / missing -> all null
  assert.equal(resolveCreditStress(staleOas, null, staleProxy, today).mode, null)
  assert.equal(resolveCreditStress(null, null, null, today).mode, null)
})

// ─── D1 10-day lookback + route builders ────────────────────────────────────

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

  db.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-11-20', 3.40, -0.02)
  db.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-12-08', 3.61, 0.05)
  db.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-12-11', null, null)

  const found = await loadRecentUsHySpread(makeSqliteD1Adapter(db), shiftIsoDate('2026-12-11', -CREDIT_D1_LOOKBACK_DAYS))
  assert.deepEqual(found, {
    date: '2026-12-08',
    hySpread: 3.61,
    hySpreadChange: 0.05,
    source: 'us_market_signals.hy_spread',
  })

  const dbOldOnly = new DatabaseSync(':memory:')
  dbOldOnly.exec(marketSql)
  dbOldOnly.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-11-20', 3.40, -0.02)
  dbOldOnly.prepare(`INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)`).run('2026-12-11', null, null)
  const notFound = await loadRecentUsHySpread(makeSqliteD1Adapter(dbOldOnly), shiftIsoDate('2026-12-11', -CREDIT_D1_LOOKBACK_DAYS))
  assert.equal(notFound, null)
  db.close()
  dbOldOnly.close()
})

test('12/28 #4 + #6 + W2: Homepage builders render fred:api label and keep proxy display-only with zero score impact', () => {
  const row = { date: '2026-12-11', twii_bias: 1.5, vix: 18.2, twii_vol20: 19.5, foreign_net_5d: 120 }
  const regimeContext = { putCallRatio: 0.95, largeTraderNet: 1200, usdTwd: 32.5, usdTwdChangePct: 0.1 }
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

  // Scenario 1: Fresh fred:api in KV
  const withApi = runBuilders(VALID_OAS_RECORD, VALID_PROXY_RECORD)
  const fgCreditApi = withApi.fg.factors.find((f) => f.id === 'credit_stress')!
  const hfHyApi = withApi.hf.find((f) => f.id === 'hy_spread')!
  assert.equal(fgCreditApi.value, '高收益債利差 3.63%')
  assert.equal(fgCreditApi.source, 'fred:api')
  assert.equal(fgCreditApi.status, 'ok')
  assert.ok(typeof fgCreditApi.score === 'number')
  assert.ok(fgCreditApi.detail.includes('FRED 官方 API，2026-12-07'))
  assert.equal(hfHyApi.value, '3.63%')
  assert.equal(hfHyApi.raw_value, 3.63)
  assert.equal(hfHyApi.source, 'fred:api')
  assert.equal(rawUsMarketSignal.hySpread, null)

  // Scenario 2: Proxy only -> display-only, zero score impact, raw_value === null
  const withProxy = runBuilders(null, VALID_PROXY_RECORD)
  const withNothing = runBuilders(null, null)
  const fgCreditProxy = withProxy.fg.factors.find((f) => f.id === 'credit_stress')!
  const hfHyProxy = withProxy.hf.find((f) => f.id === 'hy_spread')!
  assert.equal(fgCreditProxy.value, '信用代理（HYG/IEI 20 日）+0.42%')
  assert.equal(fgCreditProxy.source, 'yahoo:HYG/IEI')
  assert.equal(fgCreditProxy.status, 'info')
  assert.equal(fgCreditProxy.score, null)
  assert.equal(hfHyProxy.raw_value, null)
  assert.equal(withProxy.fg.score, withNothing.fg.score)
  assert.equal(withProxy.hs.score, withNothing.hs.score)

  assert.equal(formatCreditProxyText(null, -0.18), '信用代理（HYG/IEI 5 日）-0.18%')
  assert.equal(formatCreditProxyText(null, null), null)

  // Scenario 3 (SA #1): FRED failed today -> prior official OAS within 7d is displayed with explicit
  // 「今天沒更新，資料日 YYYY-MM-DD」 AND MUST NOT enter Fear & Greed (marked missing, scored on remaining 5,
  // missingCount=1 / missingSummary='少 1 項') or Hedge Sentiment numerical score!
  const staleCredit = resolveCreditStress(VALID_OAS_RECORD, null, VALID_PROXY_RECORD, '2026-12-11', {
    latestSessionDate: '2026-12-11',
    fredFailedToday: true,
  })
  assert.equal(staleCredit.mode, 'oas')
  assert.equal(staleCredit.hySpread, 3.63)
  assert.equal(staleCredit.sourceDate, '2026-12-07')
  assert.equal(staleCredit.isStalePriorOfficial, true)

  const staleEffectiveUs = buildEffectiveUsSignal(rawUsMarketSignal, staleCredit)
  const staleFg = buildFearGreedIndex({ row, canonicalOverview: null, regimeContext, usSignal: staleEffectiveUs })
  const staleHf = buildHedgeSentimentFactors({ row, regimeContext, usSignal: staleEffectiveUs })
  const staleHs = buildHedgeSentiment({ row, regimeContext, usSignal: staleEffectiveUs, factors: staleHf })

  const staleFgCredit = staleFg.factors.find((f) => f.id === 'credit_stress')!
  assert.equal(staleFgCredit.status, 'missing', 'SA #1: stale credit_stress must be marked missing')
  assert.equal(staleFgCredit.score, null, 'SA #1: stale HY OAS must NEVER be scored in Fear & Greed')
  assert.equal(staleFgCredit.value, '高收益債利差 3.63%（今天沒更新，資料日 2026-12-07）')
  assert.equal((staleFgCredit as any).staleNotice, '今天沒更新，資料日 2026-12-07')
  assert.ok(staleFgCredit.detail.includes('今天沒更新，資料日 2026-12-07'))
  assert.deepEqual(staleFg.missingFactors, ['credit_stress'])
  assert.equal(staleFg.missingCount, 1)
  assert.equal(staleFg.activeFactorCount, 5)
  assert.equal(staleFg.totalFactorCount, 6)
  assert.equal(staleFg.missingSummary, '少 1 項')
  assert.equal(staleFg.score, withNothing.fg.score, 'SA #1: Fear & Greed score must equal exact average of remaining 5 components')
  assert.equal(staleHs.score, withNothing.hs.score, 'SA #1: Hedge Sentiment score must exclude stale HY OAS')
  const staleHfHy = staleHf.find((f) => f.id === 'hy_spread')!
  assert.equal(staleHfHy.value, '3.63%（今天沒更新，資料日 2026-12-07）')
  assert.equal(staleHfHy.raw_value, null)

  // Scenario 4 (SA #1): Weekend/holiday when Friday FRED SUCCEEDED (fetched Friday, observation_date Friday) -> NOT stale!
  const fridayOas: CreditHyOasRecord = {
    ...VALID_OAS_RECORD,
    observation_date: '2026-12-11',
    fetched_at: '2026-12-10T22:30:00.000Z', // TW date 2026-12-11
  }
  const saturdayView = resolveCreditStress(fridayOas, null, VALID_PROXY_RECORD, '2026-12-12', {
    latestSessionDate: '2026-12-11',
    fredFailedToday: false,
  })
  assert.equal(saturdayView.isStalePriorOfficial, false, 'Weekend view of Friday successful FRED fetch must stay fresh')

  // Scenario 5 (SA #1): US holiday on Monday (FRED succeeded Monday morning, latest observation_date is Friday) -> NOT stale!
  const mondayHolidayOas: CreditHyOasRecord = {
    ...VALID_OAS_RECORD,
    observation_date: '2026-12-11',
    fetched_at: '2026-12-13T22:30:00.000Z', // TW date 2026-12-14
  }
  const mondayView = resolveCreditStress(mondayHolidayOas, null, VALID_PROXY_RECORD, '2026-12-14', {
    latestSessionDate: '2026-12-14',
    fredFailedToday: false,
  })
  assert.equal(mondayView.isStalePriorOfficial, false, 'Monday successful FRED fetch returning Friday US obs must stay fresh')

  // Scenario 6 (SA #1): D1 lookback fallback on FRED failure day -> also marked stale prior official
  const d1PriorFallback = resolveCreditStress(null, { date: '2026-12-10', hySpread: 3.55, hySpreadChange: 0.04, source: 'us_market_signals.hy_spread' }, VALID_PROXY_RECORD, '2026-12-11', {
    latestSessionDate: '2026-12-11',
    fredFailedToday: true,
  })
  assert.equal(d1PriorFallback.mode, 'oas')
  assert.equal(d1PriorFallback.isStalePriorOfficial, true)
  assert.equal(d1PriorFallback.sourceDate, '2026-12-10')
})

test('SA #2: resolveLatestDueCreditTradingDate handles 06:30 cutoff, weekends, TW holidays, and KV errors', async () => {
  const kv = createMemoryKv({
    'holiday:2026-12-09': '國定假日',
    'market:twse_adhoc_closure_check:v1:2026-12-10': 'closed',
    'market:twse_holiday_schedule:v2:2026': JSON.stringify({
      schemaVersion: 'twse-holiday-schedule-v2',
      dates: ['2026-12-15'],
      loadedAt: '2026-12-01T00:00:00Z',
      source: 'twse.rwd.holidaySchedule',
    }),
  }) as unknown as KVNamespace

  // Trading day Tue 2026-12-08: before 06:30 TW -> Mon 2026-12-07; at/after 06:30 TW -> Tue 2026-12-08
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-07T22:29:00Z')), '2026-12-07')
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-07T22:30:00Z')), '2026-12-08')
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-08T02:00:00Z')), '2026-12-08')

  // Multi-day closure (Wed 12-09 holiday key + Thu 12-10 ad-hoc closed) -> walks back to Tue 2026-12-08
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-09T02:00:00Z')), '2026-12-08')
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-10T02:00:00Z')), '2026-12-08')

  // Weekend Sat 12-12 & Sun 12-13 & Mon 12-14 before 06:30 -> Fri 2026-12-11
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-12T02:00:00Z')), '2026-12-11')
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-13T10:00:00Z')), '2026-12-11')
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-13T22:15:00Z')), '2026-12-11')

  // Cached TWSE schedule holiday Tue 2026-12-15 -> walks back to Mon 2026-12-14
  assert.equal(await resolveLatestDueCreditTradingDate(kv, Date.parse('2026-12-15T02:00:00Z')), '2026-12-14')

  // Missing or failing KV degrades safely to null without throwing
  assert.equal(await resolveLatestDueCreditTradingDate(null, Date.parse('2026-12-08T02:00:00Z')), null)
  const failingKv = { get: async () => { throw new Error('kv down') } } as unknown as KVNamespace
  assert.equal(await resolveLatestDueCreditTradingDate(failingKv, Date.parse('2026-12-08T02:00:00Z')), null)
})

// ─── 12/28 #7: Alerts (FRED daily dedup after send + Yahoo 3 consecutive trading days) ──

test('12/28 #7: Yahoo HYG/IEI failure logs only on days 1-2, alerts once on 3rd consecutive trading day, marks dedup only after send succeeds, and resets on recovery', async () => {
  const kv = createMemoryKv()
  const alerts: string[] = []
  const env = { KV: kv, DISCORD_WEBHOOK_URL: 'https://discord.invalid/credit-hook' }
  const failProxy = { status: 'failed' as const, reason: 'yahoo_hyg_http_429' }
  const okProxy = { status: 'ok' as const, record: VALID_PROXY_RECORD }

  // Day 1: log only, 0 alert
  const d1 = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-08', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(d1, { consecutiveDays: 1, alertStatus: 'logged_only' })
  assert.equal(alerts.length, 0)

  // Day 1 rerun (same trading day): MUST still count as 1 day, 0 alert
  const d1Rerun = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-08', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(d1Rerun, { consecutiveDays: 1, alertStatus: 'logged_only' })
  assert.equal(alerts.length, 0)

  // Day 2: log only, 0 alert
  const d2 = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-09', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(d2, { consecutiveDays: 2, alertStatus: 'logged_only' })
  assert.equal(alerts.length, 0)

  // Day 3 attempt 1: Discord send FAILS -> dedup NOT marked!
  const d3FailSend = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-10', proxy: failProxy }, {
    sendDiscord: async () => false,
  })
  assert.deepEqual(d3FailSend, { consecutiveDays: 3, alertStatus: 'send_failed' })
  assert.equal(alerts.length, 0)
  assert.equal(JSON.parse(kv.store.get(CREDIT_YAHOO_STREAK_KV_KEY)!).alerted, false)

  // Day 3 attempt 2: Discord send SUCCEEDS -> 1 alert sent & dedup marked!
  const d3OkSend = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-10', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(d3OkSend, { consecutiveDays: 3, alertStatus: 'sent' })
  assert.equal(alerts.length, 1)
  assert.ok(alerts[0].includes('連續 3 個交易日失敗'))
  assert.ok(alerts[0].includes('yahoo_hyg_http_429'))
  assert.equal(JSON.parse(kv.store.get(CREDIT_YAHOO_STREAK_KV_KEY)!).alerted, true)

  // Day 3 rerun & Day 4 still failing: already alerted for this streak -> deduped (0 duplicate alert)
  const d3Dup = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-10', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(d3Dup, { consecutiveDays: 3, alertStatus: 'deduped' })
  const d4Dup = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-11', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(d4Dup, { consecutiveDays: 4, alertStatus: 'deduped' })
  assert.equal(alerts.length, 1)

  // Recovery resets streak
  const recovered = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-14', proxy: okProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(recovered, { consecutiveDays: 0, alertStatus: 'none' })
  assert.deepEqual(JSON.parse(kv.store.get(CREDIT_YAHOO_STREAK_KV_KEY)!).failed_dates, [])

  // Next failure starts fresh at Day 1 (0 alert)
  const freshD1 = await recordYahooProxyOutcomeAndMaybeAlert(env, { todayTw: '2026-12-15', proxy: failProxy }, {
    sendDiscord: async (msg) => { alerts.push(msg); return true },
  })
  assert.deepEqual(freshD1, { consecutiveDays: 1, alertStatus: 'logged_only' })
  assert.equal(alerts.length, 1)
})

test('12/28 #7: FRED API failure alert marks dedup ONLY after Discord send succeeds and reports homepage fallback status', async () => {
  const kv = createMemoryKv()
  const env = { KV: kv, DISCORD_WEBHOOK_URL: 'https://discord.invalid/fred-hook', FRED_API_KEY: 'SECRET_KEY_TEST_123' }
  const fredFail = { data: null, source: 'none' as const, reason: 'fred_http_500', attempts: 3 }
  const proxyOk = { status: 'ok' as const, record: VALID_PROXY_RECORD }
  const proxyFail = { status: 'failed' as const, reason: 'yahoo_hyg_http_429' }

  // 1. First attempt: Discord fails -> dedup NOT written
  const r1 = await finalizeCreditSpreadHomepage(env, { todayTw: '2026-12-08', fred: fredFail, proxy: proxyOk }, {
    now: () => Date.parse('2026-12-07T22:30:00Z'),
    sendDiscord: async () => false,
  })
  assert.equal(r1.fredAlert, 'send_failed')
  assert.equal(kv.store.get(`${CREDIT_FRED_ALERT_DEDUP_PREFIX}2026-12-08`), undefined)

  // 2. Second attempt same day: Discord succeeds -> dedup written, message includes reason + phrase + fallback status
  const sentMessages: string[] = []
  const r2 = await finalizeCreditSpreadHomepage(env, { todayTw: '2026-12-08', fred: fredFail, proxy: proxyOk }, {
    now: () => Date.parse('2026-12-07T22:35:00Z'),
    sendDiscord: async (msg) => { sentMessages.push(msg); return true },
  })
  assert.equal(r2.fredAlert, 'sent')
  assert.equal(sentMessages.length, 1)
  assert.ok(sentMessages[0].includes('fred_http_500'))
  assert.ok(sentMessages[0].includes('今天盤前的利差是空的'))
  assert.ok(sentMessages[0].includes('首頁備援（Yahoo HYG/IEI）：成功'))
  assert.ok(kv.store.get(`${CREDIT_FRED_ALERT_DEDUP_PREFIX}2026-12-08`))

  // 3. Third attempt same day: deduped -> 0 additional Discord message
  const r3 = await finalizeCreditSpreadHomepage(env, { todayTw: '2026-12-08', fred: fredFail, proxy: proxyFail }, {
    now: () => Date.parse('2026-12-07T22:40:00Z'),
    sendDiscord: async (msg) => { sentMessages.push(msg); return true },
  })
  assert.equal(r3.fredAlert, 'deduped')
  assert.equal(sentMessages.length, 1)

  // 4. Next day with Yahoo fallback ALSO failing -> sends new alert reporting fallback failure
  const r4 = await finalizeCreditSpreadHomepage(env, { todayTw: '2026-12-09', fred: fredFail, proxy: proxyFail }, {
    now: () => Date.parse('2026-12-08T22:30:00Z'),
    sendDiscord: async (msg) => { sentMessages.push(msg); return true },
  })
  assert.equal(r4.fredAlert, 'sent')
  assert.equal(sentMessages.length, 2)
  assert.ok(sentMessages[1].includes('今天盤前的利差是空的'))
  assert.ok(sentMessages[1].includes('首頁備援（Yahoo HYG/IEI）：失敗（yahoo_hyg_http_429）'))
})

// ─── Isolation, shared UA constant & KV validation contracts ────────────────

test('12/28 contracts: zero FRED CSV, shared StockVisionBot/1.0 UA, no Mozilla, premarket non-blocking', () => {
  const creditSrc = readFileSync('src/lib/creditSpreadFree.ts', 'utf8')
  const marketRiskSrc = readFileSync('src/lib/marketRisk.ts', 'utf8')
  const otherSrc = readFileSync('src/routes/other.ts', 'utf8')

  assert.ok(!creditSrc.includes('fredgraph.csv'), 'FRED CSV must be deleted from creditSpreadFree.ts')
  assert.ok(!creditSrc.includes('fred_csv'), 'fred_csv must be deleted from creditSpreadFree.ts')
  assert.ok(!creditSrc.includes('parseFredHyOasCsv'), 'parseFredHyOasCsv must be deleted from creditSpreadFree.ts')
  assert.ok(!creditSrc.includes("from './usLeading'"), 'creditSpreadFree.ts must not import usLeading')
  assert.ok(!creditSrc.includes("from './paperExecutionScope'"), 'creditSpreadFree.ts must not import paperExecutionScope')
  assert.ok(!creditSrc.includes('us:leading'), 'creditSpreadFree.ts must not reference us:leading')
  assert.ok(!creditSrc.includes('us_market_signals'), 'creditSpreadFree.ts must not reference us_market_signals')
  assert.ok(!creditSrc.includes('Mozilla'), 'creditSpreadFree.ts must NEVER pretend to be a browser')
  assert.ok(creditSrc.includes('STOCKVISION_BOT_USER_AGENT'), 'creditSpreadFree.ts must use shared STOCKVISION_BOT_USER_AGENT')
  assert.ok(marketRiskSrc.includes('STOCKVISION_BOT_USER_AGENT'), 'marketRisk.ts must use shared STOCKVISION_BOT_USER_AGENT')
  assert.ok(!otherSrc.includes('fredgraph_csv') && !otherSrc.includes('FRED 免金鑰 CSV'), 'other.ts must not reference FRED CSV')

  const adminTriggerSrc = readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
  const handlerStart = adminTriggerSrc.indexOf("'us-leading': async () => {")
  const handlerEnd = adminTriggerSrc.indexOf('    adapt: async () => {', handlerStart)
  assert.ok(handlerStart >= 0 && handlerEnd > handlerStart)
  const handler = adminTriggerSrc.slice(handlerStart, handlerEnd)
  assert.ok(handler.includes('refreshHygIeiProxy'), "'us-leading' handler must start Yahoo proxy refresh in parallel")
  assert.ok(handler.includes('finalizeCreditSpreadHomepage'), "'us-leading' handler must finalize homepage KV & alerts from single FRED result")
  assert.ok(!handler.includes('await c.executionCtx.waitUntil'), 'waitUntil must not be awaited')
  assert.equal((handler.match(/c\.executionCtx\.waitUntil/g) ?? []).length, 1)
  assert.ok(
    handler.indexOf('ensurePremarketEventChain') < handler.indexOf('finalizeCreditSpreadHomepage'),
    'homepage credit sync must not block ensurePremarketEventChain',
  )
})

test('readCreditHyOas & readCreditProxy reject malformed or legacy fred:fredgraph_csv KV payloads', async () => {
  assert.equal(await readCreditHyOas(null), null)
  assert.equal(await readCreditProxy(null), null)
  const badOasKv = createMemoryKv({ [CREDIT_HY_OAS_KV_KEY]: JSON.stringify({ ...VALID_OAS_RECORD, value: 99 }) })
  assert.equal(await readCreditHyOas(badOasKv), null)
  const legacyCsvKv = createMemoryKv({ [CREDIT_HY_OAS_KV_KEY]: JSON.stringify({ ...VALID_OAS_RECORD, source: 'fred:fredgraph_csv' }) })
  assert.equal(await readCreditHyOas(legacyCsvKv), null)
  const badProxyKv = createMemoryKv({ [CREDIT_PROXY_KV_KEY]: '{not-json' })
  assert.equal(await readCreditProxy(badProxyKv), null)
})

test('12/28 #8: sanitizeCreditFreeReasonCode & scrubCreditLogText strip URLs and API keys', () => {
  assert.equal(sanitizeCreditFreeReasonCode('fred_fetch_error:https://api.stlouisfed.org/fred?api_key=abc'), 'fred_fetch_error')
  assert.equal(sanitizeCreditFreeReasonCode('https://evil.example/<html>'), 'credit_free_unknown_error')
  const scrubbed = scrubCreditLogText(
    'failed GET https://api.stlouisfed.org/fred/series/observations?api_key=MY_SECRET_99 with MY_SECRET_99',
    'MY_SECRET_99',
  )
  assert.ok(!scrubbed.includes('MY_SECRET_99'))
  assert.ok(!scrubbed.includes('https://'))
  assert.ok(!/stlouisfed/i.test(scrubbed))
})

// ─── End-to-end us-leading handler integration tests ────────────────────────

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
  discordWebhookUrl?: string
  creditYahooRespond: (url: string, init?: RequestInit) => Promise<Response> | Response
  usLeadingFredApiRespond?: (url: string, init?: RequestInit) => Promise<Response> | Response
  discordRespond?: (url: string, init?: RequestInit) => Promise<Response> | Response
  throwOnCreditKvPut?: boolean
  onPremarketChainAccess?: () => void
  seedCreditKv?: boolean
  quotesDown?: boolean
  runs?: number
}) {
  const f = l4NativeFixture()
  const originalFetch = globalThis.fetch
  const waitUntilPromises: Promise<unknown>[] = []
  setFredApiSleepForTest(async () => {})
  setYahooCreditSleepForTest(async () => {})
  try {
    f.sqls.market.exec(MARKET_MIGRATION_0014)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    ;(f.env as any).FRED_API_KEY = opts.fredApiKey
    ;(f.env as any).DISCORD_WEBHOOK_URL = opts.discordWebhookUrl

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

    let fredApiFetchCount = 0
    f.ports.fetchFrozen = async (input: any, init?: RequestInit) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) {
        throw new Error('FRED CSV must NEVER be fetched')
      }
      let parsedHostname = ''
      try { parsedHostname = new URL(url).hostname } catch { /* ignore */ }
      if (parsedHostname === 'api.stlouisfed.org') {
        fredApiFetchCount += 1
        return opts.usLeadingFredApiRespond
          ? opts.usLeadingFredApiRespond(url, init)
          : Response.json(FRED_API_FIXTURE)
      }
      if (opts.quotesDown) return new Response('rate limited', { status: 429 })
      if (url.includes('%5EVIX')) return Response.json(usLeadingChart(makeUsLeadingBars('08:00'), [18, 19, 21]))
      return Response.json(usLeadingChart(makeUsLeadingBars('14:30'), [100, 101, 102]))
    }

    const creditYahooRequests: Array<{ url: string; init?: RequestInit }> = []
    const discordBodies: string[] = []
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (/stlouisfed|fredgraph/i.test(url)) {
        throw new Error(`creditSpreadFree must NEVER fetch FRED directly: ${url}`)
      }
      if (opts.discordWebhookUrl && url === opts.discordWebhookUrl) {
        const parsed = JSON.parse(String(init?.body ?? '{}'))
        discordBodies.push(String(parsed.content ?? ''))
        return opts.discordRespond
          ? opts.discordRespond(url, init)
          : new Response(null, { status: 204 })
      }
      if (url.includes('/HYG?') || url.includes('/IEI?')) {
        creditYahooRequests.push({ url, init })
        return opts.creditYahooRespond(url, init)
      }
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
    let result: any
    let error: unknown = null
    for (let run = 0; run < (opts.runs ?? 1); run++) {
      try {
        result = (await withPaperExecutionScope(f.ports, () => taskMap['us-leading']())).result
      } catch (e) {
        if (!opts.quotesDown) throw e
        error = e
      }
    }
    await Promise.all(waitUntilPromises)
    return {
      result,
      error,
      fredApiFetchCount,
      creditYahooRequests,
      discordBodies,
      oasKvRaw: f.kvs.get(CREDIT_HY_OAS_KV_KEY) ?? null,
      proxyKvRaw: f.kvs.get(CREDIT_PROXY_KV_KEY) ?? null,
      usLeadingKvRaw: f.kvs.get('us:leading:2026-12-08') ?? null,
      d1Row: f.sqls.market.prepare('SELECT hy_spread, hy_spread_chg, source_times FROM us_market_signals').get() as any,
      env: f.env,
    }
  } finally {
    setFredApiSleepForTest(null)
    setYahooCreditSleepForTest(null)
    globalThis.fetch = originalFetch
    f.close()
  }
}

test('12/28 E2E: single FRED API fetch writes both us:leading + D1 + homepage KV (source=fred:api), Yahoo sends StockVisionBot/1.0, and failures alert safely with zero secret/URL leak', async () => {
  const dates25 = makeTradingDates(25)
  const yahooOk = (url: string) => {
    const symbol = url.includes('/HYG?') ? 'HYG' : 'IEI'
    const prices = dates25.map((_, i) => (symbol === 'HYG' ? 76 + i * 0.05 : 114 + i * 0.02))
    return Response.json(buildYahooEtfFixture({ symbol, dates: dates25, adjCloses: prices }))
  }

  // 1. All normal: FRED fetched ONCE -> writes us:leading, D1, AND market:credit:hy_oas:latest with source='fred:api'; 0 Discord alert!
  const sNormal = await runUsLeadingHandlerScenario({
    fredApiKey: 'valid-fred-key-1',
    discordWebhookUrl: 'https://discord.invalid/hook-normal',
    creditYahooRespond: yahooOk,
  })
  assert.equal(sNormal.fredApiFetchCount, 1, 'FRED API must be fetched ONLY ONCE (shared with homepage KV)')
  assert.equal(sNormal.result.hy_spread, 3.63)
  assert.equal(Math.round(sNormal.result.hy_spread_chg * 100) / 100, 0.08)
  assert.equal(sNormal.result.hy_source, 'fred_api')
  assert.deepEqual(sNormal.result.credit_free, { oas: 'ok', proxy: 'ok', reasons: [] })
  assert.equal(sNormal.discordBodies.length, 0, '0 Discord alert when normal')
  assert.equal(sNormal.d1Row.hy_spread, 3.63)
  assert.equal(Math.round(sNormal.d1Row.hy_spread_chg * 100) / 100, 0.08)

  const oasStored = JSON.parse(sNormal.oasKvRaw!)
  assert.deepEqual(oasStored, {
    schema_version: CREDIT_HY_OAS_SCHEMA_VERSION,
    series: CREDIT_HY_OAS_SERIES,
    value: 3.63,
    prev_value: 3.55,
    change: 0.08,
    observation_date: '2026-12-07',
    source: 'fred:api',
    fetched_at: '2026-12-07T22:30:00.000Z',
  })
  for (const req of sNormal.creditYahooRequests) {
    assert.equal(new Headers(req.init?.headers).get('user-agent'), STOCKVISION_BOT_USER_AGENT)
  }

  // 2. FRED fails 1st & 2nd, succeeds on 3rd -> uses 3rd value, 0 Discord alert!
  let attempt = 0
  const sRetry3 = await runUsLeadingHandlerScenario({
    fredApiKey: 'valid-fred-key-retry3',
    discordWebhookUrl: 'https://discord.invalid/hook-retry3',
    usLeadingFredApiRespond: () => {
      attempt += 1
      if (attempt < 3) return new Response('err', { status: 502 })
      return Response.json({
        observations: [
          { date: '2026-12-07', value: '4.12' },
          { date: '2026-12-04', value: '3.90' },
        ],
      })
    },
    creditYahooRespond: yahooOk,
  })
  assert.equal(sRetry3.fredApiFetchCount, 3)
  assert.equal(sRetry3.result.hy_spread, 4.12)
  assert.equal(sRetry3.result.hy_source, 'fred_api')
  assert.equal(sRetry3.discordBodies.length, 0, '0 alert when attempt 3 succeeds')
  assert.equal(JSON.parse(sRetry3.oasKvRaw!).value, 4.12)
  assert.equal(JSON.parse(sRetry3.oasKvRaw!).source, 'fred:api')

  // 3. FRED fails all 3x (error echoes URL + secret key!), Yahoo succeeds ->
  //    hy_spread is NULL (proxy NEVER populates hy_spread!), hy_source='none', premarket succeeds,
  //    1 Discord alert stating reason + 「今天盤前的利差是空的」 + Yahoo fallback succeeded,
  //    AND ZERO API key / URL in logs, alerts, or summary!
  const secretKey = 'SUPER_SECRET_FRED_KEY_99887766'
  const capturedLogs: string[] = []
  const origLog = console.log
  const origWarn = console.warn
  const origError = console.error
  console.log = (...args: unknown[]) => { capturedLogs.push(args.map(String).join(' ')) }
  console.warn = (...args: unknown[]) => { capturedLogs.push(args.map(String).join(' ')) }
  console.error = (...args: unknown[]) => { capturedLogs.push(args.map(String).join(' ')) }
  let sFailAll: Awaited<ReturnType<typeof runUsLeadingHandlerScenario>>
  try {
    sFailAll = await runUsLeadingHandlerScenario({
      fredApiKey: secretKey,
      discordWebhookUrl: 'https://discord.invalid/hook-fail',
      seedCreditKv: true,
      usLeadingFredApiRespond: (url) => new Response(`server error for ${url}`, { status: 500 }),
      creditYahooRespond: yahooOk,
    })
  } finally {
    console.log = origLog
    console.warn = origWarn
    console.error = origError
  }

  assert.equal(sFailAll.fredApiFetchCount, 3)
  assert.equal(sFailAll.result.hy_spread, null, 'Yahoo fallback must NEVER populate hy_spread')
  assert.equal(sFailAll.result.hy_spread_chg, null)
  assert.equal(sFailAll.result.hy_source, 'none')
  assert.equal(sFailAll.d1Row.hy_spread, null)
  assert.deepEqual(sFailAll.result.credit_free, {
    oas: 'failed',
    proxy: 'ok',
    reasons: ['fred_http_500'],
  })
  assert.equal(sFailAll.oasKvRaw, JSON.stringify(VALID_OAS_RECORD), 'existing OAS KV must be preserved on FRED failure')
  assert.equal(sFailAll.discordBodies.length, 1, 'exactly 1 Discord alert on FRED 3x failure')
  assert.ok(sFailAll.discordBodies[0].includes('fred_http_500'))
  assert.ok(sFailAll.discordBodies[0].includes('今天盤前的利差是空的'))
  assert.ok(sFailAll.discordBodies[0].includes('首頁備援（Yahoo HYG/IEI）：成功'))

  const logSummary = schedulerRunLogSummary(sFailAll.result, sFailAll.env)
  assert.equal(classifySchedulerSummary(JSON.stringify(sFailAll.result).slice(0, 200)), 'success')
  assert.ok(schedulerSummaryZh('us-leading', logSummary)?.includes('美股領先指標（2026-12-08）'))

  // Requirement #8: ZERO API key or URL leakage across ALL logs, alerts, and run summaries!
  const allOutputs = [
    ...capturedLogs,
    ...sFailAll.discordBodies,
    logSummary,
    JSON.stringify(sFailAll.result),
  ].join('\n')
  assert.ok(!allOutputs.includes(secretKey), `FRED API key leaked: ${allOutputs}`)
  assert.ok(!allOutputs.includes('api_key='), `api_key param leaked: ${allOutputs}`)
  assert.ok(!/stlouisfed/i.test(allOutputs), `FRED URL leaked: ${allOutputs}`)
  assert.ok(!allOutputs.includes('https://'), `URL leaked: ${allOutputs}`)

  // 4. Slow Yahoo proxy must NOT block ensurePremarketEventChain
  const events: string[] = []
  let releaseYahoo!: () => void
  const yahooGate = new Promise<void>((resolve) => { releaseYahoo = resolve })
  const sNonBlocking = await runUsLeadingHandlerScenario({
    fredApiKey: 'valid-key-order',
    creditYahooRespond: async () => {
      events.push('yahoo_started')
      await yahooGate
      events.push('yahoo_timeout')
      throw new DOMException('timed out', 'TimeoutError')
    },
    onPremarketChainAccess: () => {
      events.push('premarket_chain_invoked')
      releaseYahoo()
    },
  })
  assert.equal(sNonBlocking.result.hy_source, 'fred_api')
  assert.deepEqual(sNonBlocking.result.credit_free, {
    oas: 'ok',
    proxy: 'failed',
    reasons: ['yahoo_hyg_timeout'],
  })
  assert.ok(
    events.indexOf('premarket_chain_invoked') >= 0
    && events.indexOf('premarket_chain_invoked') < events.indexOf('yahoo_timeout'),
    `ensurePremarketEventChain must run before slow Yahoo proxy finishes; got events=${events.join(',')}`,
  )
  const storedUsLeading = JSON.parse(sNonBlocking.usLeadingKvRaw!)
  assert.equal(storedUsLeading.hy_source, 'fred_api')
  assert.equal(storedUsLeading.credit_free, undefined)
})

test('12/28 #4 + #7: missing US quotes still fail the task, but never hide the FRED alert or the homepage OAS record', async () => {
  const dates25 = makeTradingDates(25)
  const creditYahooRespond = (url: string) => Response.json(buildYahooEtfFixture({
    symbol: url.includes('/HYG?') ? 'HYG' : 'IEI', dates: dates25, adjCloses: dates25.map((_, i) => 80 + i * 0.05),
  }))
  const base = { fredApiKey: 'key-quotes-down', discordWebhookUrl: 'https://discord.invalid/hook-quotes', creditYahooRespond, quotesDown: true }

  const fredDown = await runUsLeadingHandlerScenario({
    ...base, usLeadingFredApiRespond: () => new Response('down', { status: 503 }),
  })
  assert.match(String(fredDown.error), /premarket_wait:us-leading_missing_or_stale/)
  assert.equal(fredDown.fredApiFetchCount, 3)
  assert.equal(fredDown.discordBodies.length, 1)
  assert.match(fredDown.discordBodies[0], /fred_http_503，嘗試 3 次.*今天盤前的利差是空的/)
  assert.equal(fredDown.usLeadingKvRaw, null)

  const fredOk = await runUsLeadingHandlerScenario(base)
  assert.match(String(fredOk.error), /premarket_wait:us-leading_missing_or_stale/)
  assert.equal(fredOk.discordBodies.length, 0)
  assert.equal(JSON.parse(fredOk.oasKvRaw!).value, 3.63)
  assert.equal(fredOk.usLeadingKvRaw, null)
})

test('12/28 #7: rerunning us-leading the same day after a FRED failure sends one alert and does not refetch FRED', async () => {
  const s = await runUsLeadingHandlerScenario({
    fredApiKey: 'key-rerun', discordWebhookUrl: 'https://discord.invalid/hook-rerun', runs: 3,
    creditYahooRespond: () => new Response('limited', { status: 503 }),
    usLeadingFredApiRespond: () => new Response('limited', { status: 429 }),
  })
  assert.equal(s.fredApiFetchCount, 3)
  assert.equal(s.discordBodies.length, 1)
})

test('SA #3: 06:30 FRED succeeded (even if quotes failed), later retry FRED fails -> 0 alert and morning data is NEVER overwritten', async () => {
  const dates25 = makeTradingDates(25)
  const yahooOk = (url: string) => Response.json(buildYahooEtfFixture({
    symbol: url.includes('/HYG?') ? 'HYG' : 'IEI',
    dates: dates25,
    adjCloses: dates25.map((_, i) => (url.includes('/HYG?') ? 76 + i * 0.05 : 114 + i * 0.02)),
  }))

  const f = l4NativeFixture()
  const originalFetch = globalThis.fetch
  const waitUntilPromises: Promise<unknown>[] = []
  setFredApiSleepForTest(async () => {})
  setYahooCreditSleepForTest(async () => {})
  try {
    f.sqls.market.exec(MARKET_MIGRATION_0014)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z') // 06:30 TW on 2026-12-08
    ;(f.env as any).FRED_API_KEY = 'key-sa3-morning-ok'
    ;(f.env as any).DISCORD_WEBHOOK_URL = 'https://discord.invalid/hook-sa3'

    let phase: 'morning_quotes_down_fred_ok' | 'retry_quotes_up_fred_fail' = 'morning_quotes_down_fred_ok'
    const discordBodies: string[] = []

    f.ports.fetchFrozen = async (input: any) => {
      const url = String(input)
      let host = ''
      try { host = new URL(url).hostname } catch { /* ignore */ }
      if (host === 'api.stlouisfed.org') {
        if (phase === 'morning_quotes_down_fred_ok') return Response.json(FRED_API_FIXTURE)
        return new Response('fred down on retry', { status: 503 })
      }
      if (phase === 'morning_quotes_down_fred_ok') return new Response('rate limited', { status: 429 })
      if (url.includes('%5EVIX')) return Response.json(usLeadingChart(makeUsLeadingBars('08:00'), [18, 19, 21]))
      return Response.json(usLeadingChart(makeUsLeadingBars('14:30'), [100, 101, 102]))
    }

    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (url === 'https://discord.invalid/hook-sa3') {
        discordBodies.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
        return new Response(null, { status: 204 })
      }
      if (url.includes('/HYG?') || url.includes('/IEI?')) return yahooOk(url)
      return new Response('ignored', { status: 503 })
    }) as typeof fetch

    const c = {
      env: f.env,
      req: { query: () => undefined, header: () => undefined },
      executionCtx: {
        waitUntil(p: Promise<unknown>) { waitUntilPromises.push(Promise.resolve(p).catch(() => {})) },
      },
    }
    const taskMap = buildAdminWorkerDomainTaskMap(c, {} as TriggerDeps)

    // 1. 06:30 TW: quotes down (task throws), FRED succeeds -> morning OAS KV persisted, 0 Discord alert
    await assert.rejects(
      () => withPaperExecutionScope(f.ports, () => taskMap['us-leading']()),
      /premarket_wait:us-leading_missing_or_stale/,
    )
    const morningOasRaw = f.kvs.get(CREDIT_HY_OAS_KV_KEY)
    assert.ok(morningOasRaw, '06:30 FRED success must persist homepage OAS KV')
    assert.equal(JSON.parse(morningOasRaw).value, 3.63)
    assert.equal(discordBodies.length, 0)

    // Expire stage lease so retry can execute (simulates 06:45 retry after 10-min cooldown)
    f.sqls.ops.prepare(`UPDATE pipeline_stage_runs SET lease_expires_at = '2026-12-07 22:00:00'`).run()
    f.ports.nowMs = Date.parse('2026-12-07T22:45:00Z') // 06:45 TW on 2026-12-08
    phase = 'retry_quotes_up_fred_fail'

    // 2. 06:45 TW retry: quotes recover, FRED fails 3x ->
    //    morning OAS KV is NOT overwritten, 0 Discord alerts, AND us:leading + D1 preserve morning's 3.63!
    const retryResult: any = (await withPaperExecutionScope(f.ports, () => taskMap['us-leading']())).result
    await Promise.all(waitUntilPromises)

    assert.equal(f.kvs.get(CREDIT_HY_OAS_KV_KEY), morningOasRaw, 'SA #3: morning OAS KV must NOT be overwritten by retry failure')
    assert.equal(discordBodies.length, 0, 'SA #3: 0 Discord alerts when 06:30 already fetched today')
    assert.equal(retryResult.hy_spread, 3.63, 'SA #3: us:leading must preserve morning FRED value instead of null')
    assert.equal(retryResult.hy_source, 'fred_api')
    assert.equal(retryResult.credit_free.oas, 'ok')
    const d1Row: any = f.sqls.market.prepare('SELECT hy_spread, hy_spread_chg FROM us_market_signals WHERE date = ?').get('2026-12-08')
    assert.equal(d1Row.hy_spread, 3.63)
    assert.equal(Math.round(d1Row.hy_spread_chg * 100) / 100, 0.08)

    // 3. Subsequent rerun after full success also does NOT overwrite or alert when FRED is down
    const rerunResult: any = (await withPaperExecutionScope(f.ports, () => taskMap['us-leading']())).result
    assert.equal(rerunResult.hy_spread, 3.63)
    assert.equal(f.kvs.get(CREDIT_HY_OAS_KV_KEY), morningOasRaw)
    assert.equal(discordBodies.length, 0)
  } finally {
    setFredApiSleepForTest(null)
    setYahooCreditSleepForTest(null)
    globalThis.fetch = originalFetch
    f.close()
  }
})
