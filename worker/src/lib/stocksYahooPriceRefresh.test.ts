import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Hono } from 'hono'
import { fetchAndStoreStockData, stocks } from '../routes/stocks'

// 12/3 legacy 還原價事故：Yahoo chart quote 是分割／配股調整價（volume 也被調整），還會產生停牌、
// 上市前假 K 棒。台股 stock_prices 只由 FinLab canonical／交易所原始價寫入，Yahoo 不得覆寫或補回。
function sqliteD1(sql: DatabaseSync): D1Database {
  return {
    prepare(query: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) { args = values; return stmt },
        async all() { return { results: sql.prepare(query).all(...(args as any[])) } },
        async first() { return sql.prepare(query).get(...(args as any[])) ?? null },
        async run() { sql.prepare(query).run(...(args as any[])); return { success: true } },
      }
      return stmt
    },
    async batch(stmts: Array<{ run(): Promise<unknown> }>) {
      const out = []
      for (const stmt of stmts) out.push(await stmt.run())
      return out
    },
  } as unknown as D1Database
}

function openDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
  db.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
  return db
}

const FINLAB_ROW = { date: '2026-03-02', open: 185, high: 188, low: 184, close: 187, adj_close: 183.1, volume: 25_000_000 }

function seedCanonicalRow(db: DatabaseSync, stockId: number) {
  db.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,adj_close,volume) VALUES (?,?,?,?,?,?,?,?)')
    .run(stockId, FINLAB_ROW.date, FINLAB_ROW.open, FINLAB_ROW.high, FINLAB_ROW.low, FINLAB_ROW.close, FINLAB_ROW.adj_close, FINLAB_ROW.volume)
}

function yahooChart(symbol: string) {
  // Same date as the FinLab row with split-adjusted prices/volume, plus one date the table lacks.
  const ts = [Date.parse('2026-03-02T01:00:00Z') / 1000, Date.parse('2026-03-03T01:00:00Z') / 1000]
  return {
    chart: { result: [{
      meta: { symbol },
      timestamp: ts,
      indicators: { quote: [{ open: [46.25, 47], high: [47, 48], low: [46, 46.5], close: [46.75, 47.5], volume: [90_000_000, 80_000_000] }] },
    }] },
  }
}

function withFetch(handler: (url: string) => unknown) {
  const original = globalThis.fetch
  const calls: string[] = []
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input)
    calls.push(url)
    return new Response(JSON.stringify(handler(url)), { status: 200 })
  }) as typeof fetch
  return { calls, restore: () => { globalThis.fetch = original } }
}

function priceRows(db: DatabaseSync, stockId: number) {
  return db.prepare('SELECT date, open, high, low, close, adj_close, volume FROM stock_prices WHERE stock_id=? ORDER BY date')
    .all(stockId).map((row) => ({ ...row }))
}

for (const market of ['TWSE', 'OTC', 'TW', 'TWO', 'EMERGING', 'ROTC', null]) {
  test(`Taiwan market ${market} never fetches or writes Yahoo prices`, async () => {
    const db = openDb()
    seedCanonicalRow(db, 7)
    const fetchMock = withFetch((url) => yahooChart(url.includes('.TWO') ? '0050.TWO' : '0050.TW'))
    try {
      const result = await fetchAndStoreStockData(sqliteD1(db), {} as KVNamespace, { id: 7, symbol: '0050', market })
      assert.deepEqual(result, { status: 'skipped', reason: 'legacy_prices_owned_by_finlab_canonical' })
      assert.equal(fetchMock.calls.length, 0)
      assert.deepEqual(priceRows(db, 7), [FINLAB_ROW])
    } finally {
      fetchMock.restore()
    }
  })
}

test('US Yahoo refresh only fills missing dates and never overwrites an existing row', async () => {
  const db = openDb()
  seedCanonicalRow(db, 9)
  const fetchMock = withFetch(() => yahooChart('AAPL'))
  try {
    const result = await fetchAndStoreStockData(sqliteD1(db), {} as KVNamespace, { id: 9, symbol: 'AAPL', market: 'US' })
    assert.deepEqual(result, { status: 'filled_missing_dates', yahooRows: 2 })
    assert.equal(fetchMock.calls.length, 1)
    assert.match(fetchMock.calls[0], /\/v8\/finance\/chart\/AAPL\?/)
    assert.deepEqual(priceRows(db, 9), [
      FINLAB_ROW,
      { date: '2026-03-03', open: 47, high: 48, low: 46.5, close: 47.5, adj_close: null, volume: 80_000_000 },
    ])
  } finally {
    fetchMock.restore()
  }
})

test('admin refresh of a Taiwan stock answers 409 and leaves stock_prices untouched', async () => {
  const db = openDb()
  db.prepare("INSERT INTO stocks(id, symbol, name, market) VALUES (7, '0050', 'ETF', 'TWSE')").run()
  seedCanonicalRow(db, 7)
  const fetchMock = withFetch(() => yahooChart('0050.TW'))
  try {
    const env = { DB: sqliteD1(db) } as any
    // Hono registers auth, admin and the handler as separate entries; call the last (the handler)
    // directly, since the auth/admin middleware have their own tests.
    const handlers = (stocks as any).routes.filter((r: any) => r.method === 'POST' && r.path === '/:id/refresh')
    assert.equal(handlers.length, 3, 'refresh keeps auth + admin middleware in front of the handler')
    const res = await new Hono().post('/stocks/:id/refresh', handlers.at(-1).handler).request('/stocks/7/refresh', { method: 'POST' }, env)
    assert.equal(res.status, 409)
    const body = await res.json() as { success: boolean; skipped: boolean; reason: string }
    assert.equal(body.success, false)
    assert.equal(body.skipped, true)
    assert.equal(body.reason, 'legacy_prices_owned_by_finlab_canonical')
    assert.equal(fetchMock.calls.length, 0)
    assert.deepEqual(priceRows(db, 7), [FINLAB_ROW])
  } finally {
    fetchMock.restore()
  }
})

test('Yahoo price writer has no upsert path left', () => {
  const source = readFileSync('src/routes/stocks.ts', 'utf8')
  const writer = source.slice(source.indexOf('async function fetchAndStoreYahoo'))
  assert.match(writer, /ON CONFLICT\(stock_id, date\) DO NOTHING/)
  assert.doesNotMatch(writer.slice(0, writer.indexOf('\n}\n')), /DO UPDATE/)
})
