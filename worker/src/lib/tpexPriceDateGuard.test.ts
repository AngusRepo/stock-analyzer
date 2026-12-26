import assert from 'node:assert/strict'
import test from 'node:test'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  assertBulkPriceSourceReady,
  bulkFetchAndStorePrices,
  fetchTpexDateSpecificStockDayAll,
  fetchTpexMargin,
  fetchTpexStockDayAll,
  fetchTpexStockDayAllViaController,
  fetchTwseStockDayAllViaController,
  MIN_TPEX_BULK_PRICE_ROWS,
  MIN_TWSE_BULK_PRICE_ROWS,
} from './twseApi'

const TARGET_DATE = '2026-12-24'
const PREV_DATE = '2026-12-23'

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function makeTwseBody(dateCompact: string | null, count = MIN_TWSE_BULK_PRICE_ROWS + 5, close = 100.5) {
  const data = Array.from({ length: count }, (_, idx) => [
    String(1100 + idx),
    `Listed ${idx}`,
    '10,000',
    '1,000,000',
    '99.0',
    '101.0',
    '98.5',
    String(close),
    '+1.0',
    '100',
  ])
  return {
    stat: 'OK',
    ...(dateCompact !== null ? { date: dateCompact } : {}),
    data,
  }
}

function makeTpexOpenApiBody(rocDate: string | null, count = MIN_TPEX_BULK_PRICE_ROWS + 5, close = 55.5) {
  return Array.from({ length: count }, (_, idx) => ({
    ...(rocDate !== null ? { Date: rocDate } : {}),
    SecuritiesCompanyCode: String(3000 + idx),
    Open: '54.0',
    High: '56.0',
    Low: '53.5',
    Close: String(close),
    TradingShares: '5,000',
  }))
}

function makeTpexDateSpecificBody(dateCompact: string | null, count = MIN_TPEX_BULK_PRICE_ROWS + 5, close = 66.6) {
  const data = Array.from({ length: count }, (_, idx) => [
    String(3000 + idx),
    `OTC ${idx}`,
    String(close),
    '+0.5',
    '66.0',
    '67.0',
    '65.5',
    '66.2',
    '8,000',
  ])
  return {
    ...(dateCompact !== null ? { date: dateCompact } : {}),
    tables: [{ data }],
  }
}

function makeControllerPriceRows(prefixStart: number, count: number, close: number) {
  return Array.from({ length: count }, (_, idx) => ({
    symbol: String(prefixStart + idx),
    open: close - 1,
    high: close + 1,
    low: close - 2,
    close,
    volume: 1000,
    avg_price: close,
  }))
}

function makeFakeDbs() {
  const writtenRows: Array<{ stock_id: number; date: string; close: number | null }> = []
  let batchCalls = 0

  const marketDb = {
    prepare(_sql: string) {
      return {
        bind(...args: any[]) {
          return { args }
        },
      }
    },
    async batch(stmts: Array<{ args: any[] }>) {
      batchCalls += 1
      for (const stmt of stmts) {
        writtenRows.push({
          stock_id: Number(stmt.args[0]),
          date: String(stmt.args[1]),
          close: stmt.args[5] as number | null,
        })
      }
      return stmts.map(() => ({ success: true }))
    },
  } as unknown as D1Database

  const stockRows = [
    ...Array.from({ length: MIN_TWSE_BULK_PRICE_ROWS + 5 }, (_, idx) => ({
      id: idx + 1,
      symbol: String(1100 + idx),
    })),
    ...Array.from({ length: MIN_TPEX_BULK_PRICE_ROWS + 5 }, (_, idx) => ({
      id: 5000 + idx,
      symbol: String(3000 + idx),
    })),
  ]

  const identityDb = {
    prepare(_sql: string) {
      return {
        async all() {
          return { results: stockRows }
        },
      }
    },
  } as unknown as D1Database

  return {
    marketDb,
    identityDb,
    writtenRows,
    getBatchCalls: () => batchCalls,
  }
}

async function runScoped<T>(
  fetchFrozen: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>,
  fn: () => Promise<T>,
): Promise<T> {
  const { result } = await withPaperExecutionScope(
    {
      environment: {} as any,
      accountId: 1,
      nowMs: Date.parse('2026-12-24T10:10:00Z'),
      databases: {},
      fetchFrozen,
    },
    fn,
  )
  return result
}

// ── 1. SPEC §1 Case 1: 上市今天、上櫃昨天 → 整批不寫並丟錯（列兩邊日期） ──

test('SPEC §1.1: TWSE today + TPEX yesterday refuses write and throws with both report dates', async () => {
  const { marketDb, identityDb, writtenRows, getBatchCalls } = makeFakeDbs()

  await assert.rejects(
    () => runScoped(async (input) => {
      const url = String(input)
      if (url.includes('STOCK_DAY_ALL')) return jsonResponse(makeTwseBody('20261224'))
      if (url.includes('tpex_mainboard_daily_close_quotes')) return jsonResponse(makeTpexOpenApiBody('1151223'))
      if (url.includes('afterTrading/dailyQuotes')) return jsonResponse(makeTpexDateSpecificBody('20261223'))
      if (url.endsWith('/tpex-prices')) {
        return jsonResponse({
          date: TARGET_DATE,
          report_date: PREV_DATE,
          prices: makeControllerPriceRows(3000, MIN_TPEX_BULK_PRICE_ROWS + 5, 55.5),
        })
      }
      throw new Error(`unexpected url: ${url}`)
    }, () => bulkFetchAndStorePrices(marketDb, identityDb, TARGET_DATE, 'https://controller.test', 'secret')),
    (err: unknown) => {
      assert(err instanceof Error)
      assert.match(err.message, /Bulk price source incomplete/)
      assert.match(err.message, /twse_report_date=2026-12-24/)
      assert.match(err.message, /tpex_report_date=2026-12-23/)
      return true
    },
  )

  assert.equal(getBatchCalls(), 0, 'no D1 batch writes allowed when TPEX is stale')
  assert.equal(writtenRows.length, 0)
})

// ── 2. SPEC §1 Case 2: 上市昨天、上櫃今天 → 不得改寫到昨天，整批不寫並丟錯 ──

test('SPEC §1.2: TWSE yesterday + TPEX today refuses redirect to yesterday and throws with both report dates', async () => {
  const { marketDb, identityDb, writtenRows, getBatchCalls } = makeFakeDbs()

  await assert.rejects(
    () => runScoped(async (input) => {
      const url = String(input)
      if (url.includes('STOCK_DAY_ALL')) return jsonResponse(makeTwseBody('20261223'))
      if (url.endsWith('/twse-prices')) {
        return jsonResponse({
          date: TARGET_DATE,
          report_date: PREV_DATE,
          prices: makeControllerPriceRows(1100, MIN_TWSE_BULK_PRICE_ROWS + 5, 100.5),
        })
      }
      if (url.includes('tpex_mainboard_daily_close_quotes')) return jsonResponse(makeTpexOpenApiBody('1151224'))
      throw new Error(`unexpected url: ${url}`)
    }, () => bulkFetchAndStorePrices(marketDb, identityDb, TARGET_DATE, 'https://controller.test', 'secret')),
    (err: unknown) => {
      assert(err instanceof Error)
      assert.match(err.message, /Bulk price source incomplete/)
      assert.match(err.message, /twse_report_date=2026-12-23/)
      assert.match(err.message, /tpex_report_date=2026-12-24/)
      return true
    },
  )

  assert.equal(getBatchCalls(), 0, 'must not redirect and overwrite yesterday stock_prices')
  assert.equal(writtenRows.length, 0)
})

// ── 3. SPEC §5: 兩邊同日 → 寫入 requested date ──

test('SPEC §5: TWSE and TPEX on the same requested date writes all rows to requested date', async () => {
  const { marketDb, identityDb, writtenRows, getBatchCalls } = makeFakeDbs()

  const count = await runScoped(async (input) => {
    const url = String(input)
    if (url.includes('STOCK_DAY_ALL')) return jsonResponse(makeTwseBody('20261224', MIN_TWSE_BULK_PRICE_ROWS + 5, 108.5))
    if (url.includes('tpex_mainboard_daily_close_quotes')) return jsonResponse(makeTpexOpenApiBody('1151224', MIN_TPEX_BULK_PRICE_ROWS + 5, 77.2))
    throw new Error(`unexpected url: ${url}`)
  }, () => bulkFetchAndStorePrices(marketDb, identityDb, TARGET_DATE))

  assert.equal(count, MIN_TWSE_BULK_PRICE_ROWS + MIN_TPEX_BULK_PRICE_ROWS + 10)
  assert.ok(getBatchCalls() > 0)
  assert.ok(writtenRows.every(r => r.date === TARGET_DATE))
  assert.equal(writtenRows.find(r => r.stock_id === 1)?.close, 108.5)
  assert.equal(writtenRows.find(r => r.stock_id === 5000)?.close, 77.2)
})

// ── 4. SPEC §5: 備援也是別天 → fetchTpexStockDayAll 回空，不殘留 lastRows ──

test('SPEC §5: fetchTpexStockDayAll returns empty rows when both latest and date-specific fallback are another day', async () => {
  let latestCalls = 0
  let fallbackCalls = 0

  const result = await fetchTpexStockDayAll({
    date: TARGET_DATE,
    minRows: MIN_TPEX_BULK_PRICE_ROWS,
    maxReadinessAttempts: 1,
    readinessDelayMs: 0,
    fetcher: async () => {
      latestCalls += 1
      return jsonResponse(makeTpexOpenApiBody('1151223'))
    },
    fallbackFetcher: async () => {
      fallbackCalls += 1
      return jsonResponse(makeTpexDateSpecificBody('20261223'))
    },
  })

  assert.equal(latestCalls, 1)
  assert.equal(fallbackCalls, 1)
  assert.equal(result.reportDate, PREV_DATE)
  assert.equal(result.rows.length, 0, 'stale latest rows must never leak when fallback is also stale')

  const directStaleFallback = await fetchTpexDateSpecificStockDayAll(
    TARGET_DATE,
    async () => jsonResponse(makeTpexDateSpecificBody('20261223')),
  )
  assert.equal(directStaleFallback.reportDate, PREV_DATE)
  assert.equal(directStaleFallback.rows.length, 0, 'date-specific fallback must reject mismatched date directly')

  const directUndatedFallback = await fetchTpexDateSpecificStockDayAll(
    TARGET_DATE,
    async () => jsonResponse(makeTpexDateSpecificBody(null)),
  )
  assert.equal(directUndatedFallback.reportDate, null)
  assert.equal(directUndatedFallback.rows.length, 0, 'date-specific fallback must reject missing date directly')
})

test('SPEC §5: fetchTpexStockDayAll returns empty rows when latest is stale and fallback fails (no lastRows leak)', async () => {
  const result = await fetchTpexStockDayAll({
    date: TARGET_DATE,
    minRows: MIN_TPEX_BULK_PRICE_ROWS,
    maxReadinessAttempts: 1,
    readinessDelayMs: 0,
    fetcher: async () => jsonResponse(makeTpexOpenApiBody('1151223')),
    fallbackFetcher: async () => new Response('upstream error', { status: 503 }),
  })

  assert.equal(result.reportDate, PREV_DATE)
  assert.equal(result.rows.length, 0)
})

// ── 5. SPEC §5: 代理別天 → Worker 端核對 report_date，不符或缺少回空 ──

test('SPEC §5: controller /tpex-prices returning another day or missing report_date is rejected by Worker', async () => {
  const stale = await runScoped(
    async () => jsonResponse({
      date: TARGET_DATE,
      report_date: PREV_DATE,
      prices: makeControllerPriceRows(3000, MIN_TPEX_BULK_PRICE_ROWS + 5, 55.5),
    }),
    () => fetchTpexStockDayAllViaController(TARGET_DATE, 'https://controller.test', 'secret'),
  )
  assert.equal(stale.reportDate, PREV_DATE)
  assert.equal(stale.rows.length, 0, 'controller proxy stale date must return empty rows')

  const undated = await runScoped(
    async () => jsonResponse({
      date: TARGET_DATE,
      prices: makeControllerPriceRows(3000, MIN_TPEX_BULK_PRICE_ROWS + 5, 55.5),
    }),
    () => fetchTpexStockDayAllViaController(TARGET_DATE, 'https://controller.test', 'secret'),
  )
  assert.equal(undated.reportDate, null)
  assert.equal(undated.rows.length, 0, 'controller proxy missing report_date must return empty rows')

  const valid = await runScoped(
    async () => jsonResponse({
      date: TARGET_DATE,
      report_date: TARGET_DATE,
      prices: makeControllerPriceRows(3000, MIN_TPEX_BULK_PRICE_ROWS + 5, 88.8),
    }),
    () => fetchTpexStockDayAllViaController(TARGET_DATE, 'https://controller.test', 'secret'),
  )
  assert.equal(valid.reportDate, TARGET_DATE)
  assert.equal(valid.rows.length, MIN_TPEX_BULK_PRICE_ROWS + 5)
  assert.equal(valid.rows[0]?.close, 88.8)

  const twseProxyStale = await runScoped(
    async () => jsonResponse({
      date: TARGET_DATE,
      report_date: PREV_DATE,
      prices: makeControllerPriceRows(1100, MIN_TWSE_BULK_PRICE_ROWS + 5, 100.5),
    }),
    () => fetchTwseStockDayAllViaController(TARGET_DATE, 'https://controller.test', 'secret'),
  )
  assert.equal(twseProxyStale.reportDate, PREV_DATE)
  assert.equal(twseProxyStale.rows.length, 0, 'controller /twse-prices stale date must return empty rows')

  const twseProxyUndated = await runScoped(
    async () => jsonResponse({
      date: TARGET_DATE,
      prices: makeControllerPriceRows(1100, MIN_TWSE_BULK_PRICE_ROWS + 5, 100.5),
    }),
    () => fetchTwseStockDayAllViaController(TARGET_DATE, 'https://controller.test', 'secret'),
  )
  assert.equal(twseProxyUndated.reportDate, null)
  assert.equal(twseProxyUndated.rows.length, 0, 'controller /twse-prices missing report_date must return empty rows')
})

test('SPEC §5: bulkFetchAndStorePrices recovers when direct TPEX is stale but controller proxy has target date', async () => {
  const { marketDb, identityDb, writtenRows } = makeFakeDbs()

  const count = await runScoped(async (input) => {
    const url = String(input)
    if (url.includes('STOCK_DAY_ALL')) return jsonResponse(makeTwseBody('20261224', MIN_TWSE_BULK_PRICE_ROWS + 5, 111.0))
    if (url.includes('tpex_mainboard_daily_close_quotes')) return jsonResponse(makeTpexOpenApiBody('1151223'))
    if (url.includes('afterTrading/dailyQuotes')) return jsonResponse(makeTpexDateSpecificBody('20261223'))
    if (url.endsWith('/tpex-prices')) {
      return jsonResponse({
        date: TARGET_DATE,
        report_date: TARGET_DATE,
        prices: makeControllerPriceRows(3000, MIN_TPEX_BULK_PRICE_ROWS + 5, 99.9),
      })
    }
    throw new Error(`unexpected url: ${url}`)
  }, () => bulkFetchAndStorePrices(marketDb, identityDb, TARGET_DATE, 'https://controller.test', 'secret'))

  assert.equal(count, MIN_TWSE_BULK_PRICE_ROWS + MIN_TPEX_BULK_PRICE_ROWS + 10)
  assert.equal(writtenRows.find(r => r.stock_id === 5000)?.close, 99.9)
})

// ── 6. SPEC §5: 讀不到日期（最新來源、日期備援、bulk 兩側） ──

test('SPEC §5: fetchTpexStockDayAll rejects undated latest feed and undated date-specific fallback', async () => {
  let fallbackCalls = 0
  const bothUndated = await fetchTpexStockDayAll({
    date: TARGET_DATE,
    minRows: MIN_TPEX_BULK_PRICE_ROWS,
    maxReadinessAttempts: 1,
    readinessDelayMs: 0,
    fetcher: async () => jsonResponse(makeTpexOpenApiBody(null)),
    fallbackFetcher: async () => {
      fallbackCalls += 1
      return jsonResponse(makeTpexDateSpecificBody(null))
    },
  })
  assert.equal(fallbackCalls, 1, 'undated latest feed must switch to date-specific fallback')
  assert.equal(bothUndated.reportDate, null)
  assert.equal(bothUndated.rows.length, 0, 'undated fallback must also return empty rows')

  const fallbackRecovers = await fetchTpexStockDayAll({
    date: TARGET_DATE,
    minRows: MIN_TPEX_BULK_PRICE_ROWS,
    maxReadinessAttempts: 1,
    readinessDelayMs: 0,
    fetcher: async () => jsonResponse(makeTpexOpenApiBody(null)),
    fallbackFetcher: async () => jsonResponse(makeTpexDateSpecificBody('20261224', MIN_TPEX_BULK_PRICE_ROWS + 5, 71.5)),
  })
  assert.equal(fallbackRecovers.reportDate, TARGET_DATE)
  assert.equal(fallbackRecovers.rows.length, MIN_TPEX_BULK_PRICE_ROWS + 5)
  assert.equal(fallbackRecovers.rows[0]?.close, 71.5)

  const undatedWithoutTarget = await fetchTpexStockDayAll({
    minRows: MIN_TPEX_BULK_PRICE_ROWS,
    maxReadinessAttempts: 1,
    readinessDelayMs: 0,
    fetcher: async () => jsonResponse(makeTpexOpenApiBody(null)),
  })
  assert.equal(undatedWithoutTarget.reportDate, null)
  assert.equal(undatedWithoutTarget.rows.length, 0)
})

test('SPEC §5: bulkFetchAndStorePrices rejects when TWSE or TPEX date is unreadable and writes 0 rows', async () => {
  const twseUndatedDb = makeFakeDbs()
  await assert.rejects(
    () => runScoped(async (input) => {
      const url = String(input)
      if (url.includes('STOCK_DAY_ALL')) return jsonResponse(makeTwseBody(null))
      if (url.includes('tpex_mainboard_daily_close_quotes')) return jsonResponse(makeTpexOpenApiBody('1151224'))
      throw new Error(`unexpected url: ${url}`)
    }, () => bulkFetchAndStorePrices(twseUndatedDb.marketDb, twseUndatedDb.identityDb, TARGET_DATE)),
    /twse_report_date=none.*tpex_report_date=2026-12-24/,
  )
  assert.equal(twseUndatedDb.getBatchCalls(), 0)

  const tpexUndatedDb = makeFakeDbs()
  await assert.rejects(
    () => runScoped(async (input) => {
      const url = String(input)
      if (url.includes('STOCK_DAY_ALL')) return jsonResponse(makeTwseBody('20261224'))
      if (url.includes('tpex_mainboard_daily_close_quotes')) return jsonResponse(makeTpexOpenApiBody(null))
      if (url.includes('afterTrading/dailyQuotes')) return jsonResponse(makeTpexDateSpecificBody(null))
      throw new Error(`unexpected url: ${url}`)
    }, () => bulkFetchAndStorePrices(tpexUndatedDb.marketDb, tpexUndatedDb.identityDb, TARGET_DATE)),
    /twse_report_date=2026-12-24.*tpex_report_date=none/,
  )
  assert.equal(tpexUndatedDb.getBatchCalls(), 0)
})

// ── 7. Defense-in-depth gate: assertBulkPriceSourceReady ──

test('assertBulkPriceSourceReady rejects date mismatch even when row counts satisfy floors', () => {
  assert.throws(
    () => assertBulkPriceSourceReady({
      date: TARGET_DATE,
      twseRows: MIN_TWSE_BULK_PRICE_ROWS + 10,
      tpexRows: MIN_TPEX_BULK_PRICE_ROWS + 10,
      twseOk: true,
      tpexOk: true,
      twseReportDate: TARGET_DATE,
      tpexReportDate: PREV_DATE,
    }),
    /twse_report_date=2026-12-24, tpex_report_date=2026-12-23/,
  )

  assert.throws(
    () => assertBulkPriceSourceReady({
      date: TARGET_DATE,
      twseRows: MIN_TWSE_BULK_PRICE_ROWS + 10,
      tpexRows: MIN_TPEX_BULK_PRICE_ROWS + 10,
      twseOk: true,
      tpexOk: true,
      twseReportDate: PREV_DATE,
      tpexReportDate: TARGET_DATE,
    }),
    /twse_report_date=2026-12-23, tpex_report_date=2026-12-24/,
  )

  assert.throws(
    () => assertBulkPriceSourceReady({
      date: TARGET_DATE,
      twseRows: MIN_TWSE_BULK_PRICE_ROWS + 10,
      tpexRows: MIN_TPEX_BULK_PRICE_ROWS + 10,
      twseOk: true,
      tpexOk: true,
      twseReportDate: TARGET_DATE,
      tpexReportDate: null,
    }),
    /tpex_report_date=none/,
  )

  assert.doesNotThrow(() => assertBulkPriceSourceReady({
    date: TARGET_DATE,
    twseRows: MIN_TWSE_BULK_PRICE_ROWS,
    tpexRows: MIN_TPEX_BULK_PRICE_ROWS,
    twseOk: true,
    tpexOk: true,
    twseReportDate: TARGET_DATE,
    tpexReportDate: TARGET_DATE,
  }))
})

// ── 8. SPEC §2.4: Worker fetchTpexMargin date guard ──

test('SPEC §2.4: fetchTpexMargin checks Date field and returns empty on stale, missing, or mixed dates', async () => {
  const row = (rocDate?: string) => ({
    ...(rocDate !== undefined ? { Date: rocDate } : {}),
    SecuritiesCompanyCode: '6488',
    MarginPurchase: '12',
    MarginSales: '3',
    MarginPurchaseBalance: '1,234',
    ShortBuy: '2',
    ShortSale: '5',
    ShortSaleBalance: '89',
  })

  const matched = await runScoped(
    async () => jsonResponse([row('1151224')]),
    () => fetchTpexMargin(TARGET_DATE),
  )
  assert.equal(matched.length, 1)
  assert.equal(matched[0]?.symbol, '6488')
  assert.equal(matched[0]?.margin_balance, 1234)

  const stale = await runScoped(
    async () => jsonResponse([row('1151223')]),
    () => fetchTpexMargin(TARGET_DATE),
  )
  assert.equal(stale.length, 0)

  const undated = await runScoped(
    async () => jsonResponse([row(undefined)]),
    () => fetchTpexMargin(TARGET_DATE),
  )
  assert.equal(undated.length, 0)

  const mixed = await runScoped(
    async () => jsonResponse([row('1151224'), row('1151223')]),
    () => fetchTpexMargin(TARGET_DATE),
  )
  assert.equal(mixed.length, 0)
})
