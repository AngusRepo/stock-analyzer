import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  batchGetIntradayOHLC,
  batchGetIntradayPrices,
  parseYahooChartQuote,
  resolveYahooSymbolSuffixes,
  type YahooQuoteFailure,
} from './paperIntradayData'
import {
  getPostClosePriceMap,
  putPostClosePrice,
  refreshOpenPositionPostClosePriceCache,
} from './paperIntradayPriceCache'
import { sessionMarkDateIssues } from './paperValuationDate'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { persistDailyReview, sealDailyReview } from './paperDailyPlan'
import { withPaperExecutionScope } from './paperExecutionScope'
import { runDailySnapshot } from './paperWorkerTasks'

const SESSION = '2026-11-27'
const SAME_DAY_CLOSE = Date.parse('2026-11-27T13:30:00+08:00') / 1000
const PREVIOUS_DAY_CLOSE = Date.parse('2026-11-26T13:30:00+08:00') / 1000

class FakeKV {
  store = new Map<string, string>()
  async put(key: string, value: string): Promise<void> { this.store.set(key, value) }
  async get(key: string): Promise<string | null> { return this.store.get(key) ?? null }
}

const fakeDb = {
  prepare(sql: string) {
    assert.ok(sql.includes('paper_positions'), 'post-close refresh reads open positions')
    return { bind: () => ({ all: async () => ({ results: [{ symbol: '2072' }] }) }) }
  },
}

const isYahoo = (url: string) => new URL(url).hostname === 'query1.finance.yahoo.com'

function yahooSymbolFromUrl(url: string): string {
  const pathname = new URL(url).pathname
  return decodeURIComponent(pathname.split('/').pop() ?? '')
}

function yahooBody(regularMarketTime: unknown, regularMarketPrice = 72.6) {
  const meta: Record<string, unknown> = { regularMarketPrice }
  if (regularMarketTime !== undefined) meta.regularMarketTime = regularMarketTime
  return { chart: { result: [{ meta }] } }
}

async function withMockFetch<T>(
  handler: (url: string, init?: RequestInit) => Promise<Response> | Response,
  run: () => Promise<T>,
): Promise<{ result: T; urls: string[] }> {
  const originalFetch = globalThis.fetch
  const urls: string[] = []
  globalThis.fetch = (async (input: any, init?: RequestInit) => {
    const url = String(input?.url ?? input)
    urls.push(url)
    return handler(url, init)
  }) as typeof fetch
  try {
    return { result: await run(), urls }
  } finally {
    globalThis.fetch = originalFetch
  }
}

/** Cold Shioaji proxy after the close: both endpoints answer 200 with no data, so Yahoo is the fallback. */
async function withFetch<T>(regularMarketTime: unknown, run: () => Promise<T>): Promise<{ result: T; urls: string[] }> {
  return withMockFetch(async (url) => {
    if (isYahoo(url)) return new Response(JSON.stringify(yahooBody(regularMarketTime)), { status: 200 })
    return new Response(JSON.stringify({ data: {} }), { status: 200 })
  }, run)
}

async function postCloseIssues(regularMarketTime: unknown) {
  const kv = new FakeKV()
  const { result: refresh, urls } = await withFetch(regularMarketTime, () => refreshOpenPositionPostClosePriceCache(
    { DB: fakeDb, KV: kv, SHIOAJI_PROXY_URL: 'https://proxy.test' } as any, { tradeDate: SESSION }))
  assert.ok(urls.some((url) => isYahoo(url)), 'empty Shioaji answers must fall back to Yahoo')
  const quote = refresh.prices.get('2072')
  // Same evidence shape paperWorkerTasks builds for the daily snapshot.
  const evidence = quote
    ? { '2072': { price: quote.price, price_date: quote.trade_date, source: quote.source, quote_time: quote.quote_time } }
    : {}
  return { refresh, kv, issues: sessionMarkDateIssues(['2072'], evidence, SESSION, refresh.rejected) }
}

function snapshotFixture() {
  const f = l4NativeFixture()
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.kvs.set('trading:config', JSON.stringify({ l4Distribution: {} }))
  ;(f.env as any).SHIOAJI_PROXY_URL = 'https://proxy.invalid'
  return f
}

test('parseYahooChartQuote and O04 mark-date check keep dated quotes and refuse stale/undated quotes', async () => {
  const parsed = parseYahooChartQuote(yahooBody(SAME_DAY_CLOSE))
  assert.equal(parsed?.price, 72.6)
  assert.equal(parsed?.quoteTime, '2026-11-27T05:30:00.000Z')
  assert.equal(parseYahooChartQuote(yahooBody(undefined))?.quoteTime, undefined)
  assert.equal(parseYahooChartQuote(yahooBody('1764221400'))?.quoteTime, undefined)
  assert.equal(parseYahooChartQuote(yahooBody(0))?.quoteTime, undefined)
  assert.equal(parseYahooChartQuote(yahooBody(Number.NaN))?.quoteTime, undefined)
  assert.equal(parseYahooChartQuote(yahooBody(1e15))?.quoteTime, undefined)
  assert.equal(parseYahooChartQuote({ chart: { result: [{ meta: { regularMarketPrice: 0 } }] } }), null)
  assert.equal(parseYahooChartQuote({}), null)

  {
    const { refresh, kv, issues } = await postCloseIssues(SAME_DAY_CLOSE)
    assert.equal(issues.length, 0)
    assert.equal(refresh.rejected.size, 0)
    assert.equal(refresh.failures.size, 0)
    assert.equal(refresh.prices.get('2072')?.source, 'post_close_yahoo')
    assert.equal(refresh.prices.get('2072')?.quote_time, '2026-11-27T05:30:00.000Z')
    assert.ok(kv.store.has('postclose:price:2072'))
    // Round-trip through getPostClosePriceMap preserves quote_time.
    const cached = await getPostClosePriceMap(kv as unknown as KVNamespace, ['2072'], SESSION)
    assert.equal(cached.get('2072')?.quote_time, '2026-11-27T05:30:00.000Z')
  }

  {
    const { refresh, issues } = await postCloseIssues(PREVIOUS_DAY_CLOSE)
    assert.equal(refresh.prices.size, 0)
    assert.equal(refresh.failures.get('2072')?.reason, 'stale_quote')
    assert.match(refresh.summary, /\bfailures=2072:stale_quote\b/)
    assert.equal(issues.length, 1)
    assert.equal(issues[0].issue, 'stale')
    assert.equal(issues[0].price_date, '2026-11-26')
  }

  {
    const { refresh, issues } = await postCloseIssues(undefined)
    assert.equal(refresh.prices.size, 0)
    assert.equal(refresh.rejected.get('2072')?.quote_time, null)
    assert.equal(refresh.failures.get('2072')?.reason, 'undated_quote')
    assert.match(refresh.summary, /\bfailures=2072:undated_quote\b/)
    assert.equal(issues.length, 1)
    assert.equal(issues[0].issue, 'undated')
  }

  {
    const { result: noProxy } = await withFetch(SAME_DAY_CLOSE, () => batchGetIntradayOHLC(['2072']))
    assert.equal(noProxy.get('2072')?.quoteTime, '2026-11-27T05:30:00.000Z')
    assert.equal(noProxy.get('2072')?.source, 'yahoo')
    assert.equal(noProxy.get('2072')?.bid, undefined)
    const { result: broker, urls } = await withFetch(SAME_DAY_CLOSE, () => batchGetIntradayOHLC(['2072'], { requireBrokerQuote: true }))
    assert.equal(broker.size, 0)
    assert.ok(!urls.some((url) => isYahoo(url)))
  }
})

test('Yahoo suffix routing: TWSE only hits .TW, OTC only hits .TWO, unknown falls back to .TWO only on 404 across all 3 callers', async () => {
  assert.deepEqual(resolveYahooSymbolSuffixes('TWSE'), ['.TW'])
  assert.deepEqual(resolveYahooSymbolSuffixes('OTC'), ['.TWO'])
  assert.deepEqual(resolveYahooSymbolSuffixes('twse'), ['.TW'])
  assert.deepEqual(resolveYahooSymbolSuffixes('otc'), ['.TWO'])
  assert.deepEqual(resolveYahooSymbolSuffixes(null), ['.TW', '.TWO'])
  assert.deepEqual(resolveYahooSymbolSuffixes(undefined), ['.TW', '.TWO'])
  assert.deepEqual(resolveYahooSymbolSuffixes(''), ['.TW', '.TWO'])

  const marketMap = new Map<string, string | null>([
    ['1216', 'TWSE'],
    ['6199', 'OTC'],
    ['3293', null],
  ])

  const yahooHandler = (url: string) => {
    if (!isYahoo(url)) return new Response(JSON.stringify({ data: {} }), { status: 200 })
    const ySym = yahooSymbolFromUrl(url)
    if (ySym === '1216.TW') return Response.json(yahooBody(SAME_DAY_CLOSE, 80.5))
    if (ySym === '6199.TWO') return Response.json(yahooBody(SAME_DAY_CLOSE, 45.2))
    if (ySym === '3293.TWO') return Response.json(yahooBody(SAME_DAY_CLOSE, 890))
    return new Response('Not Found', { status: 404 })
  }

  // Caller 1: batchGetIntradayOHLC without proxyUrl
  {
    const { result, urls } = await withMockFetch(yahooHandler, () =>
      batchGetIntradayOHLC(['1216', '6199', '3293'], { symbolMarkets: marketMap, yahooOptions: { retryDelayMs: 0 } }),
    )
    assert.equal(result.get('1216')?.last, 80.5)
    assert.equal(result.get('6199')?.last, 45.2)
    assert.equal(result.get('3293')?.last, 890)
    const ySyms = urls.filter(isYahoo).map(yahooSymbolFromUrl)
    assert.deepEqual(ySyms.filter((s) => s.startsWith('1216.')), ['1216.TW'])
    assert.deepEqual(ySyms.filter((s) => s.startsWith('6199.')), ['6199.TWO'])
    assert.deepEqual(ySyms.filter((s) => s.startsWith('3293.')), ['3293.TW', '3293.TWO'])
  }

  // Caller 2: batchGetIntradayOHLC after Shioaji /snapshots + /quotes return empty
  {
    const { result, urls } = await withMockFetch(yahooHandler, () =>
      batchGetIntradayOHLC(['1216', '6199', '3293'], {
        SHIOAJI_PROXY_URL: 'https://proxy.test',
        symbolMarkets: marketMap,
        yahooOptions: { retryDelayMs: 0 },
      }),
    )
    assert.equal(result.get('1216')?.last, 80.5)
    assert.equal(result.get('6199')?.last, 45.2)
    assert.equal(result.get('3293')?.last, 890)
    const ySyms = urls.filter(isYahoo).map(yahooSymbolFromUrl)
    assert.deepEqual(ySyms.filter((s) => s.startsWith('6199.')), ['6199.TWO'])
    assert.deepEqual(ySyms.filter((s) => s.startsWith('3293.')), ['3293.TW', '3293.TWO'])
  }

  // Caller 3: batchGetIntradayPrices fallback
  {
    const { result, urls } = await withMockFetch(yahooHandler, () =>
      batchGetIntradayPrices(['1216', '6199', '3293'], { symbolMarkets: marketMap, yahooOptions: { retryDelayMs: 0 } }),
    )
    assert.equal(result.get('1216'), 80.5)
    assert.equal(result.get('6199'), 45.2)
    assert.equal(result.get('3293'), 890)
    const ySyms = urls.filter(isYahoo).map(yahooSymbolFromUrl)
    assert.deepEqual(ySyms.filter((s) => s.startsWith('1216.')), ['1216.TW'])
    assert.deepEqual(ySyms.filter((s) => s.startsWith('6199.')), ['6199.TWO'])
    assert.deepEqual(ySyms.filter((s) => s.startsWith('3293.')), ['3293.TW', '3293.TWO'])
  }

  // Known TWSE or OTC returning 404 NEVER tries the other suffix and NEVER retries.
  {
    const failures: YahooQuoteFailure[] = []
    const { result, urls } = await withMockFetch(
      () => new Response('Not Found', { status: 404 }),
      () => batchGetIntradayOHLC(['1216', '6199'], {
        symbolMarkets: { '1216': 'TWSE', '6199': 'OTC' },
        onYahooQuoteFailure: (f) => failures.push(f),
        yahooOptions: { retryDelayMs: 0 },
      }),
    )
    assert.equal(result.size, 0)
    assert.deepEqual(urls.map(yahooSymbolFromUrl), ['1216.TW', '6199.TWO'])
    assert.deepEqual(
      failures.sort((a, b) => a.symbol.localeCompare(b.symbol)),
      [
        { symbol: '1216', yahooSymbol: '1216.TW', reason: 'http_404', status: 404 },
        { symbol: '6199', yahooSymbol: '6199.TWO', reason: 'http_404', status: 404 },
      ],
    )
  }

  // Unknown market: non-404 error (429 / 503 / malformed) does NOT fall through to .TWO.
  {
    const failures: YahooQuoteFailure[] = []
    const { urls } = await withMockFetch(
      (url) => {
        const ySym = yahooSymbolFromUrl(url)
        if (ySym === '9001.TW') return new Response('', { status: 429 })
        if (ySym === '9002.TW') return new Response('', { status: 503 })
        if (ySym === '9003.TW') return new Response('not-json', { status: 200 })
        throw new Error(`unexpected fallback request: ${ySym}`)
      },
      () => batchGetIntradayOHLC(['9001', '9002', '9003'], {
        onYahooQuoteFailure: (f) => failures.push(f),
        yahooOptions: { retryDelayMs: 0 },
      }),
    )
    assert.ok(!urls.some((u) => yahooSymbolFromUrl(u).endsWith('.TWO')), 'non-404 errors must never trigger .TWO fallback')
    const bySymbol = Object.fromEntries(failures.map((f) => [f.symbol, f.reason]))
    assert.deepEqual(bySymbol, { '9001': 'http_429', '9002': 'http_503', '9003': 'malformed' })
  }
})

test('Yahoo retry and timeout policy: 429/5xx/timeout retry at most once within budget; 404 and malformed never retry', async () => {
  // 429 -> 200 recovers on single retry; 503 -> 200 recovers on single retry.
  {
    const counts = new Map<string, number>()
    const { result } = await withMockFetch(
      (url) => {
        const ySym = yahooSymbolFromUrl(url)
        const n = (counts.get(ySym) ?? 0) + 1
        counts.set(ySym, n)
        if (ySym === '6199.TWO' && n === 1) return new Response('', { status: 429 })
        if (ySym === '3293.TWO' && n === 1) return new Response('', { status: 503 })
        return Response.json(yahooBody(SAME_DAY_CLOSE, ySym === '6199.TWO' ? 45 : 880))
      },
      () => batchGetIntradayOHLC(['6199', '3293'], {
        symbolMarkets: { '6199': 'OTC', '3293': 'OTC' },
        yahooOptions: { retryDelayMs: 0 },
      }),
    )
    assert.equal(counts.get('6199.TWO'), 2)
    assert.equal(counts.get('3293.TWO'), 2)
    assert.equal(result.get('6199')?.last, 45)
    assert.equal(result.get('3293')?.last, 880)
  }

  // Persistent 429 and 502 each stop after 1 retry (2 total requests); 404 and malformed stop after 1 request.
  {
    const counts = new Map<string, number>()
    const failures: YahooQuoteFailure[] = []
    const { result } = await withMockFetch(
      (url) => {
        const ySym = yahooSymbolFromUrl(url)
        counts.set(ySym, (counts.get(ySym) ?? 0) + 1)
        if (ySym === '1101.TW') return new Response('', { status: 429 })
        if (ySym === '1102.TW') return new Response('', { status: 502 })
        if (ySym === '1103.TW') return new Response('', { status: 404 })
        return Response.json({ chart: { result: [{ meta: { regularMarketPrice: 0 } }] } })
      },
      () => batchGetIntradayOHLC(['1101', '1102', '1103', '1104'], {
        symbolMarkets: { '1101': 'TWSE', '1102': 'TWSE', '1103': 'TWSE', '1104': 'TWSE' },
        onYahooQuoteFailure: (f) => failures.push(f),
        yahooOptions: { retryDelayMs: 0 },
      }),
    )
    assert.equal(result.size, 0)
    assert.equal(counts.get('1101.TW'), 2)
    assert.equal(counts.get('1102.TW'), 2)
    assert.equal(counts.get('1103.TW'), 1)
    assert.equal(counts.get('1104.TW'), 1)
    const reasons = Object.fromEntries(failures.map((f) => [f.symbol, f.reason]))
    assert.deepEqual(reasons, {
      '1101': 'http_429',
      '1102': 'http_502',
      '1103': 'http_404',
      '1104': 'malformed',
    })
  }

  // Timeout retries at most once within totalBudgetMs and reports 'timeout' if both attempts exceed budget.
  {
    let attempts = 0
    const failures: YahooQuoteFailure[] = []
    const started = Date.now()
    const { result } = await withMockFetch(
      async (_url, init) => {
        attempts += 1
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => reject(init.signal?.reason ?? new Error('aborted')), { once: true })
        })
      },
      () => batchGetIntradayOHLC(['6199'], {
        symbolMarkets: { '6199': 'OTC' },
        onYahooQuoteFailure: (f) => failures.push(f),
        yahooOptions: { requestTimeoutMs: 30, retryDelayMs: 5, totalBudgetMs: 120 },
      }),
    )
    const elapsedMs = Date.now() - started
    assert.equal(result.size, 0)
    assert.equal(attempts, 2, 'timeout should retry at most once')
    assert.equal(failures[0]?.reason, 'timeout')
    assert.ok(elapsedMs < 1000, `bounded timeout budget must finish promptly, took ${elapsedMs}ms`)
  }

  // Timeout on attempt 1 -> fast 200 on retry succeeds.
  {
    let attempts = 0
    const { result } = await withMockFetch(
      async (_url, init) => {
        attempts += 1
        if (attempts === 1) {
          return new Promise<Response>((_resolve, reject) => {
            init?.signal?.addEventListener('abort', () => reject(init.signal?.reason ?? new Error('aborted')), { once: true })
          })
        }
        return Response.json(yahooBody(SAME_DAY_CLOSE, 51.5))
      },
      () => batchGetIntradayOHLC(['6199'], {
        symbolMarkets: { '6199': 'OTC' },
        yahooOptions: { requestTimeoutMs: 30, retryDelayMs: 0, totalBudgetMs: 500 },
      }),
    )
    assert.equal(attempts, 2)
    assert.equal(result.get('6199')?.last, 51.5)
  }
})

test('core-db market lookup uses COALESCE(listing_market, market) and degrades gracefully on DB error', async () => {
  const session = '2026-12-21'
  const closeTime = Date.parse(`${session}T13:30:00+08:00`) / 1000
  const kv = new FakeKV()
  const paperDb = {
    prepare() {
      return { bind: () => ({ all: async () => ({ results: [{ symbol: '6199' }, { symbol: '1216' }] }) }) }
    },
  }
  const failingCoreDb = {
    prepare() {
      throw new Error('core_d1_transient_error')
    },
  }
  const env = {
    DB: paperDb,
    CORE_DB: failingCoreDb,
    PAPER_DB: paperDb,
    KV: kv,
    MULTI_D1_ACTIVE_DOMAINS: 'core,paper',
    MULTI_D1_STRICT: 'true',
  } as any

  const { result, urls } = await withMockFetch(
    (url) => {
      const ySym = yahooSymbolFromUrl(url)
      if (ySym === '1216.TW') return Response.json(yahooBody(closeTime, 78))
      if (ySym === '6199.TW') return new Response('Not Found', { status: 404 })
      if (ySym === '6199.TWO') return Response.json(yahooBody(closeTime, 46))
      return new Response('Not Found', { status: 404 })
    },
    () => refreshOpenPositionPostClosePriceCache(env, { tradeDate: session, yahooOptions: { retryDelayMs: 0 } }),
  )

  assert.equal(result.refreshed, 2)
  assert.equal(result.failed, 0)
  assert.equal(result.prices.get('1216')?.price, 78)
  assert.equal(result.prices.get('6199')?.price, 46)
  assert.deepEqual(urls.map(yahooSymbolFromUrl).filter((s) => s.startsWith('6199.')), ['6199.TW', '6199.TWO'])
})

test('snapshot replay 12/18 (4 holdings incl. OTC 6199) and 12/21 (5 holdings incl. OTC 3293, 6199) verify at 14:20 with 0 proxy calls', async () => {
  const cases = [
    {
      date: '2026-12-18',
      holdings: [
        { id: 1, symbol: '1216', market: 'TWSE', listing_market: 'TWSE', price: 82.0 },
        { id: 2, symbol: '2412', market: 'TWSE', listing_market: 'TWSE', price: 125.0 },
        { id: 3, symbol: '4763', market: 'TWSE', listing_market: 'TWSE', price: 960.0 },
        { id: 4, symbol: '6199', market: 'OTC', listing_market: 'OTC', price: 42.5 },
      ],
    },
    {
      date: '2026-12-21',
      holdings: [
        { id: 1, symbol: '1216', market: 'TWSE', listing_market: 'TWSE', price: 82.5 },
        { id: 2, symbol: '2412', market: 'TWSE', listing_market: 'TWSE', price: 124.5 },
        { id: 3, symbol: '3293', market: 'OTC', listing_market: 'OTC', price: 915.0 },
        { id: 4, symbol: '4763', market: 'TWSE', listing_market: 'TWSE', price: 965.0 },
        { id: 5, symbol: '6199', market: 'OTC', listing_market: null, price: 43.0 }, // tests COALESCE(listing_market, market)
      ],
    },
  ]

  for (const tc of cases) {
    const f = snapshotFixture()
    try {
      const yahooCloseTime = Date.parse(`${tc.date}T13:30:00+08:00`) / 1000
      f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(99,'0050','etf','TWSE','TWSE')")
      f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,23000,10,'green')").run(tc.date)
      f.sqls.market.prepare(
        'INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(99,?,190,190,190,190,190,1000)',
      ).run(tc.date)

      const priceByYahooSym = new Map<string, number>()
      for (const h of tc.holdings) {
        f.sqls.core.prepare(
          'INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(?,?,?,?,?)',
        ).run(h.id, h.symbol, h.symbol, h.market, h.listing_market)
        f.sqls.paper.prepare(
          'INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date) VALUES(1,?,?,1000,?,?,?)',
        ).run(h.symbol, h.symbol, h.price, h.price, tc.date)
        const expectedSuffix = (h.listing_market ?? h.market) === 'OTC' ? '.TWO' : '.TW'
        priceByYahooSym.set(`${h.symbol}${expectedSuffix}`, h.price)
      }

      let proxyCalls = 0
      const yahooRequested: string[] = []
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input?.url ?? input)
        const host = new URL(url).hostname
        if (host === 'proxy.invalid') {
          proxyCalls += 1
          throw new Error(`unexpected post-close proxy call: ${url}`)
        }
        if (host === 'query1.finance.yahoo.com') {
          const ySym = yahooSymbolFromUrl(url)
          yahooRequested.push(ySym)
          const p = priceByYahooSym.get(ySym)
          if (p == null) return new Response('Not Found', { status: 404 })
          return Response.json(yahooBody(yahooCloseTime, p))
        }
        return new Response('', { status: 404 })
      }

      // 13:40 post-close cache refresh
      f.ports.nowMs = Date.parse(`${tc.date}T13:40:00+08:00`)
      const refreshRun = await withPaperExecutionScope(f.ports, () =>
        refreshOpenPositionPostClosePriceCache(f.env, { tradeDate: tc.date }),
      )
      assert.equal(refreshRun.result.refreshed, tc.holdings.length, `${tc.date}: 13:40 must refresh all holdings`)
      assert.equal(refreshRun.result.failed, 0, `${tc.date}: 13:40 failed must be 0`)
      assert.equal(proxyCalls, 0, `${tc.date}: 13:40 proxy calls must be 0`)

      // 14:20 daily snapshot -> verified directly without waiting for 18:25 FinLab close
      f.ports.nowMs = Date.parse(`${tc.date}T14:20:00+08:00`)
      const snapRun = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: tc.date }))
      assert.equal(proxyCalls, 0, `${tc.date}: 14:20 proxy calls must be 0`)
      assert.equal(Object.keys(snapRun.result.valuation.marks).length, tc.holdings.length)
      for (const h of tc.holdings) {
        assert.equal(snapRun.result.valuation.marks[h.symbol], h.price)
        assert.equal(snapRun.result.valuation.mark_evidence[h.symbol].price_date, tc.date)
        assert.equal(snapRun.result.valuation.mark_evidence[h.symbol].source, 'post_close_yahoo')
      }
      const verifiedEvents = f.sqls.paper.prepare(
        "SELECT status, reason FROM paper_execution_events WHERE event_type='snapshot_audit' AND trade_date=?",
      ).all(tc.date) as any[]
      assert.equal(verifiedEvents.some((e) => e.status === 'verified' && e.reason === 'dated_marks_complete'), true)
      assert.equal(verifiedEvents.some((e) => e.status === 'pending_valuation'), false)

      // TWSE symbols only ever hit .TW; OTC symbols only ever hit .TWO.
      assert.ok(!yahooRequested.includes('6199.TW'), 'OTC 6199 must never request .TW')
      assert.ok(!yahooRequested.includes('3293.TW'), 'OTC 3293 must never request .TW')
      assert.ok(yahooRequested.includes('6199.TWO'), 'OTC 6199 must request .TWO')
      if (tc.date === '2026-12-21') {
        assert.ok(yahooRequested.includes('3293.TWO'), 'OTC 3293 must request .TWO')
      }
      assert.ok(!yahooRequested.some((s) => s.startsWith('1216.') && s !== '1216.TW'))
    } finally {
      f.close()
    }
  }
})

test('14:20 snapshot falls back to same-day 13:40 postclose:price:<symbol> cache, refuses stale/undated cache, and logs quote_failures on pending_valuation', async () => {
  const session = '2026-12-21'
  const closeTime = Date.parse(`${session}T13:30:00+08:00`) / 1000

  // Case A: 13:40 cached valid same-day price for OTC 6199; 14:20 Yahoo fails with 429 -> 14:20 uses 13:40 cache and verifies!
  {
    const f = snapshotFixture()
    try {
      f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(1,'1216','u','TWSE','TWSE'),(2,'6199','o','OTC','OTC'),(3,'0050','e','TWSE','TWSE')")
      f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,23000,10,'green')").run(session)
      f.sqls.market.prepare(
        'INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,190,190,190,190,190,1000)',
      ).run(session)
      f.sqls.paper.exec(`
        INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date)
        VALUES (1,'1216','u',1000,80,80,'2026-12-21'), (1,'6199','o',1000,40,40,'2026-12-21')
      `)

      let fail6199 = false
      let proxyCalls = 0
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input?.url ?? input)
        if (new URL(url).hostname === 'proxy.invalid') { proxyCalls += 1; throw new Error('no proxy') }
        const ySym = yahooSymbolFromUrl(url)
        if (ySym === '1216.TW') return Response.json(yahooBody(closeTime, 82))
        if (ySym === '6199.TWO') {
          if (fail6199) return new Response('', { status: 429 })
          return Response.json(yahooBody(closeTime, 43.5))
        }
        return new Response('Not Found', { status: 404 })
      }

      // 13:40 writes postclose:price:1216 and postclose:price:6199
      f.ports.nowMs = Date.parse(`${session}T13:40:00+08:00`)
      const r1340 = await withPaperExecutionScope(f.ports, () =>
        refreshOpenPositionPostClosePriceCache(f.env, { tradeDate: session }),
      )
      assert.equal(r1340.result.refreshed, 2)
      assert.equal(r1340.result.failed, 0)

      // 14:20: Yahoo 6199.TWO fails with 429 -> reuses 13:40 same-day cache
      fail6199 = true
      f.ports.nowMs = Date.parse(`${session}T14:20:00+08:00`)
      const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: session }))
      assert.equal(proxyCalls, 0)
      assert.equal(snap.result.valuation.marks['1216'], 82)
      assert.equal(snap.result.valuation.marks['6199'], 43.5)
      assert.equal(snap.result.valuation.mark_evidence['6199'].source, 'post_close_yahoo_cache')
      assert.equal(snap.result.valuation.mark_evidence['6199'].price_date, session)
      assert.equal(snap.result.valuation.mark_evidence['6199'].quote_time, '2026-12-21T05:30:00.000Z')
    } finally {
      f.close()
    }
  }

  // Case B: stale trade_date cache (yesterday) & undated cache are NEVER used; pending_valuation detail carries quote_failures.
  {
    const f = snapshotFixture()
    try {
      f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(1,'6199','o','OTC','OTC'),(2,'3293','o2','OTC','OTC')")
      f.sqls.paper.exec(`
        INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date)
        VALUES (1,'6199','o',1000,40,40,'2026-12-21'), (1,'3293','o2',1000,900,900,'2026-12-21')
      `)
      // Seed yesterday's cache for 6199 and undated same-day cache for 3293: both must be rejected.
      await putPostClosePrice(f.env.KV, {
        symbol: '6199',
        price: 41,
        source: 'post_close_yahoo',
        trade_date: '2026-12-18',
        quote_time: '2026-12-18T05:30:00.000Z',
        updated_at: '2026-12-18T05:40:00.000Z',
      })
      await putPostClosePrice(f.env.KV, {
        symbol: '3293',
        price: 905,
        source: 'post_close_yahoo',
        trade_date: session,
        updated_at: `${session}T05:40:00.000Z`,
      })

      f.ports.nowMs = Date.parse(`${session}T14:20:00+08:00`)
      f.ports.fetchFrozen = async (input: any) => {
        const ySym = yahooSymbolFromUrl(String(input?.url ?? input))
        if (ySym === '6199.TWO') return new Response('', { status: 429 })
        if (ySym === '3293.TWO') return new Response('Not Found', { status: 404 })
        return new Response('', { status: 503 })
      }

      await assert.rejects(
        withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: session })),
        /paper_snapshot_held_marks_missing/,
      )
      const pending = f.sqls.paper.prepare(
        "SELECT status, detail_json FROM paper_execution_events WHERE event_type='snapshot_audit' AND status='pending_valuation'",
      ).all() as any[]
      assert.equal(pending.length, 1)
      const pointer = JSON.parse(pending[0].detail_json).evidence_pointer
      const detail = JSON.parse(f.artifacts.get(pointer.r2_key) ?? '{}').payload.detail
      assert.deepEqual(detail.marks, {})
      assert.equal(detail.quote_failures['6199']?.reason, 'http_429')
      assert.equal(detail.quote_failures['6199']?.yahoo_symbol, '6199.TWO')
      assert.equal(detail.quote_failures['3293']?.reason, 'http_404')
      assert.equal(detail.quote_failures['3293']?.yahoo_symbol, '3293.TWO')
    } finally {
      f.close()
    }
  }
})

async function seedPreOpenL4Plan(f: ReturnType<typeof snapshotFixture>, session: string, prevSession: string) {
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  const plan: any = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: prevSession,
    plan_id: 'a'.repeat(64),
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 1e6,
    account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '1216': 0.5, '6199': 0.5 },
    targets: {
      '1216': { weight: 0.5, current_weight: 0.5, locked: false, expected_return_gross: 0 },
      '6199': { weight: 0.5, current_weight: 0.5, locked: false, expected_return_gross: 0 },
    },
    constraints: { name_cap: 0.5, min_weight: 0, max_positions: 5, exposure_cap: 1 },
    proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2 },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  f.sqls.paper.prepare(
    'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,?,1,?,?,?)',
  ).run(plan.plan_id, plan.signal_date, plan.policy_identity, 'd'.repeat(64), JSON.stringify(plan), `${session} 00:00:00`)
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(plan.plan_id)
  const sealNowMs = Date.parse(`${session}T08:10:00+08:00`)
  const review = await sealDailyReview({ plan, tradeDate: session, contextHash: 'e'.repeat(64), nowMs: sealNowMs, restrictions: [] })
  await persistDailyReview(f.env.PAPER_DB, plan, review, sealNowMs)
}

test('14:20 fallback rejects pre-close same-day cache (13:20, 10:00, 13:29:59 TW) without writing L4 reward and accepts >= 13:30:00 TW (13:30:00, 13:30:05)', async () => {
  const session = '2026-12-21'
  const prevSession = '2026-12-18'
  const closeUnix = Date.parse(`${session}T13:30:00+08:00`) / 1000

  // Rejected pre-close cases: 13:20 (via 13:40 Yahoo delayed refresh), 10:00 (+08:00), and 13:29:59 boundary.
  const preCloseCases: Array<{
    label: string
    seedVia1340Refresh?: boolean
    quoteTimeUnix?: number
    quoteTimeIso?: string
  }> = [
    { label: '13:20 TW via 13:40 delayed Yahoo cache', seedVia1340Refresh: true, quoteTimeUnix: Date.parse(`${session}T13:20:00+08:00`) / 1000 },
    { label: '10:00 TW cached quote (+08:00 offset)', quoteTimeIso: `${session}T10:00:00+08:00` },
    { label: '13:29:59 TW boundary (1s before close)', quoteTimeIso: `${session}T05:29:59.000Z` },
  ]

  for (const tc of preCloseCases) {
    const f = snapshotFixture()
    try {
      await seedPreOpenL4Plan(f, session, prevSession)
      f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(1,'1216','u','TWSE','TWSE'),(2,'6199','o','OTC','OTC'),(3,'0050','e','TWSE','TWSE')")
      f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,23000,10,'green')").run(session)
      f.sqls.market.prepare(
        'INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,190,190,190,190,190,1000)',
      ).run(session)
      f.sqls.paper.exec(`
        INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date)
        VALUES (1,'1216','u',1000,80,80,'2026-12-21'), (1,'6199','o',1000,40,40,'2026-12-21')
      `)

      let fail6199 = false
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input?.url ?? input)
        if (new URL(url).hostname === 'proxy.invalid') throw new Error('no proxy')
        const ySym = yahooSymbolFromUrl(url)
        if (ySym === '1216.TW') return Response.json(yahooBody(closeUnix, 82))
        if (ySym === '6199.TWO') {
          if (fail6199) return new Response('', { status: 429 })
          return Response.json(yahooBody(tc.quoteTimeUnix!, 41.2))
        }
        return new Response('Not Found', { status: 404 })
      }

      if (tc.seedVia1340Refresh) {
        f.ports.nowMs = Date.parse(`${session}T13:40:00+08:00`)
        const r1340 = await withPaperExecutionScope(f.ports, () =>
          refreshOpenPositionPostClosePriceCache(f.env, { tradeDate: session }),
        )
        assert.equal(r1340.result.refreshed, 2, `${tc.label}: 13:40 refresh caches quote`)
      } else {
        await putPostClosePrice(f.env.KV, {
          symbol: '6199',
          price: 41.2,
          source: 'post_close_yahoo',
          trade_date: session,
          quote_time: tc.quoteTimeIso!,
          updated_at: `${session}T05:40:00.000Z`,
        })
      }

      fail6199 = true
      f.ports.nowMs = Date.parse(`${session}T14:20:00+08:00`)
      await assert.rejects(
        withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: session })),
        /paper_snapshot_held_marks_missing/,
        `${tc.label}: pre-close cache must be rejected`,
      )

      const events = f.sqls.paper.prepare(
        "SELECT status, detail_json FROM paper_execution_events WHERE event_type='snapshot_audit' AND trade_date=?",
      ).all(session) as any[]
      assert.equal(events.some((e) => e.status === 'verified'), false, `${tc.label}: must NOT mark verified`)
      const pending = events.filter((e) => e.status === 'pending_valuation')
      assert.equal(pending.length, 1, `${tc.label}: must record pending_valuation`)
      const pointer = JSON.parse(pending[0].detail_json).evidence_pointer
      const detail = JSON.parse(f.artifacts.get(pointer.r2_key) ?? '{}').payload.detail
      assert.equal(detail.marks['6199'], undefined, `${tc.label}: 6199 must remain unpriced`)
      assert.equal(detail.quote_failures['6199']?.reason, 'cache_before_close', `${tc.label}: quote_failures must record cache_before_close`)
      assert.equal(
        f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_daily_snapshots').get()?.n,
        0,
        `${tc.label}: must NOT write paper_daily_snapshots`,
      )
      assert.equal(
        f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM l4_policy_account_rewards_v1').get()?.n,
        0,
        `${tc.label}: must NOT write L4 account reward`,
      )
    } finally {
      f.close()
    }
  }

  // Accepted at-or-after-close cases: 13:30:00 boundary, 13:30:05 UTC Z (via 13:40 refresh), and 13:30:05 +08:00.
  const postCloseCases: Array<{
    label: string
    seedVia1340Refresh?: boolean
    quoteTimeUnix?: number
    quoteTimeIso?: string
    expectedQuoteTime: string
  }> = [
    {
      label: '13:30:00 TW exact close boundary',
      quoteTimeIso: `${session}T05:30:00.000Z`,
      expectedQuoteTime: `${session}T05:30:00.000Z`,
    },
    {
      label: '13:30:05 TW via 13:40 Yahoo refresh (UTC Z)',
      seedVia1340Refresh: true,
      quoteTimeUnix: Date.parse(`${session}T13:30:05+08:00`) / 1000,
      expectedQuoteTime: `${session}T05:30:05.000Z`,
    },
    {
      label: '13:30:05 TW explicit +08:00 offset',
      quoteTimeIso: `${session}T13:30:05+08:00`,
      expectedQuoteTime: `${session}T13:30:05+08:00`,
    },
  ]

  for (const tc of postCloseCases) {
    const f = snapshotFixture()
    try {
      await seedPreOpenL4Plan(f, session, prevSession)
      f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES(1,'1216','u','TWSE','TWSE'),(2,'6199','o','OTC','OTC'),(3,'0050','e','TWSE','TWSE')")
      f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,23000,10,'green')").run(session)
      f.sqls.market.prepare(
        'INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,190,190,190,190,190,1000)',
      ).run(session)
      f.sqls.paper.exec(`
        INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date)
        VALUES (1,'1216','u',1000,80,80,'2026-12-21'), (1,'6199','o',1000,40,40,'2026-12-21')
      `)

      let fail6199 = false
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input?.url ?? input)
        if (new URL(url).hostname === 'proxy.invalid') throw new Error('no proxy')
        const ySym = yahooSymbolFromUrl(url)
        if (ySym === '1216.TW') return Response.json(yahooBody(closeUnix, 82))
        if (ySym === '6199.TWO') {
          if (fail6199) return new Response('', { status: 429 })
          return Response.json(yahooBody(tc.quoteTimeUnix!, 43.5))
        }
        return new Response('Not Found', { status: 404 })
      }

      if (tc.seedVia1340Refresh) {
        f.ports.nowMs = Date.parse(`${session}T13:40:00+08:00`)
        const r1340 = await withPaperExecutionScope(f.ports, () =>
          refreshOpenPositionPostClosePriceCache(f.env, { tradeDate: session }),
        )
        assert.equal(r1340.result.refreshed, 2)
      } else {
        await putPostClosePrice(f.env.KV, {
          symbol: '6199',
          price: 43.5,
          source: 'post_close_yahoo',
          trade_date: session,
          quote_time: tc.quoteTimeIso!,
          updated_at: `${session}T05:40:00.000Z`,
        })
      }

      fail6199 = true
      f.ports.nowMs = Date.parse(`${session}T14:20:00+08:00`)
      const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: session }))
      assert.equal(snap.result.valuation.marks['6199'], 43.5, `${tc.label}: post-close cache must be accepted`)
      assert.equal(snap.result.valuation.mark_evidence['6199'].source, 'post_close_yahoo_cache')
      assert.equal(snap.result.valuation.mark_evidence['6199'].quote_time, tc.expectedQuoteTime)
      assert.equal(snap.result.l4Reward?.status, 'recorded', `${tc.label}: L4 reward recorded for valid post-close snapshot`)
      assert.equal(snap.result.l4Reward?.learning_eligible, true)
      assert.equal(
        f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM l4_policy_account_rewards_v1').get()?.n,
        1,
        `${tc.label}: L4 reward table has 1 row`,
      )
      const events = f.sqls.paper.prepare(
        "SELECT status, reason FROM paper_execution_events WHERE event_type='snapshot_audit' AND trade_date=?",
      ).all(session) as any[]
      assert.equal(events.some((e) => e.status === 'verified' && e.reason === 'dated_marks_complete'), true)
      assert.equal(events.some((e) => e.status === 'pending_valuation'), false)
    } finally {
      f.close()
    }
  }
})
