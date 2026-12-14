import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  batchGetIntradayTechnicalBaselines,
  buildIntradayTechnicalBaselineSql,
  INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE,
  type IntradayTechnicalBaseline,
} from './paperEntryTasks'
import { buildIntradayTechnicalSnapshot } from './intradayTechnicalSnapshot'

const marketSchema = readFileSync('domain-schemas/market.sql', 'utf8')
const coreSchema = readFileSync('domain-schemas/core.sql', 'utf8')
const paperEntrySource = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')

function createTechnicalIndicatorsDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const tableMatch = marketSchema.match(/CREATE TABLE IF NOT EXISTS technical_indicators \([\s\S]*?\n\);/)
  assert.ok(tableMatch, 'technical_indicators DDL missing from domain-schemas/market.sql')
  db.exec(tableMatch[0])
  for (const idx of marketSchema.matchAll(/CREATE INDEX IF NOT EXISTS \w+\s+ON technical_indicators\([^;]*\);/g)) {
    db.exec(idx[0])
  }
  const stocksMatch = coreSchema.match(/CREATE TABLE IF NOT EXISTS stocks \([\s\S]*?\n\);/)
  assert.ok(stocksMatch, 'stocks DDL missing from domain-schemas/core.sql')
  db.exec(stocksMatch[0])
  return db
}

function makeD1Adapter(
  sql: DatabaseSync,
  recordedQueries: Array<{ query: string; args: any[]; rowCount: number }>,
): D1Database {
  const prepare = (query: string, args: any[] = []): any => ({
    bind: (...values: any[]) => prepare(query, values),
    first: async () => sql.prepare(query).get(...args) ?? null,
    all: async () => {
      const results = sql.prepare(query).all(...args)
      recordedQueries.push({ query, args, rowCount: results.length })
      return { success: true, results, meta: {} }
    },
    run: async () => {
      const info = sql.prepare(query).run(...args)
      return { success: true, results: [], meta: { changes: Number(info.changes) } }
    },
  })
  return { prepare } as unknown as D1Database
}

function nullableFiniteNumber(value: unknown): number | null {
  if (value == null) return null
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

test('Card #658 PR-A: EXPLAIN QUERY PLAN uses indexed per-stock correlated LIMIT 1 with no table SCAN and no TEMP B-TREE', () => {
  const db = createTechnicalIndicatorsDb()
  try {
    const query = buildIntradayTechnicalBaselineSql(3)
    const plan = db
      .prepare(`EXPLAIN QUERY PLAN ${query}`)
      .all(101, 102, 103, '2026-12-11')
      .map((row: any) => String(row.detail))
    const summary = plan.join(' | ')

    assert.ok(
      plan.some((line) => /SEARCH ti USING INDEX sqlite_autoindex_technical_indicators_1 \(stock_id=\? AND date=\?\)/.test(line)),
      `outer join must seek technical_indicators by (stock_id=?, date=?): ${summary}`,
    )
    assert.ok(
      plan.some((line) => /CORRELATED SCALAR SUBQUERY/.test(line)),
      `must use correlated scalar subquery for latest date: ${summary}`,
    )
    assert.ok(
      plan.some((line) => /SEARCH t2 USING COVERING INDEX sqlite_autoindex_technical_indicators_1 \(stock_id=\? AND date<\?\)/.test(line)),
      `inner subquery must seek covering index by (stock_id=?, date<?): ${summary}`,
    )
    assert.ok(
      !plan.some((line) => /\bSCAN\s+(?:ti|t2|technical_indicators)\b/i.test(line)),
      `must never full-scan technical_indicators: ${summary}`,
    )
    assert.ok(
      !plan.some((line) => /TEMP B-TREE/i.test(line)),
      `must not use TEMP B-TREE for sorting: ${summary}`,
    )

    // Guard against reintroducing a hardcoded lookback cutoff constant (e.g. -14 days)
    assert.doesNotMatch(paperEntrySource, /date\(\s*\?\s*,\s*['"]-14 days['"]\s*\)/i)
    assert.ok(INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE <= 90)
  } finally {
    db.close()
  }
})

test('Card #658 PR-A: Query F matches legacy SQL semantics exactly, including 30-day-old TI rows, while returning <=1 row/stock', async () => {
  const db = createTechnicalIndicatorsDb()
  try {
    const insertStock = db.prepare('INSERT INTO stocks(id, symbol, name, market) VALUES (?,?,?,?)')
    const insertTi = db.prepare(
      'INSERT INTO technical_indicators(stock_id, date, obv_temperature_60, adaptive_rsi_upper_50) VALUES (?,?,?,?)',
    )
    const stocks = [
      { id: 101, symbol: '2330' },
      { id: 102, symbol: '2317' },
      { id: 103, symbol: '2454' },
      { id: 104, symbol: '2308' },
      { id: 105, symbol: '2881' },
    ]
    for (const s of stocks) insertStock.run(s.id, s.symbol, s.symbol, 'TWSE')

    // 101 (2330): 155 historical days ending 2026-12-10 + same-day 2026-12-11 (must pick 2026-12-10, not 2026-12-11)
    const start101 = new Date('2026-07-09T00:00:00Z')
    for (let i = 0; i < 155; i++) {
      const dt = new Date(start101.getTime() + i * 86_400_000).toISOString().slice(0, 10)
      insertTi.run(101, dt, 40 + i * 0.25, 65 + (i % 10) * 0.5)
    }
    insertTi.run(101, '2026-12-11', 99.9, 88.8)

    // 102 (2317): latest TI row is 30 days before beforeDate ('2026-11-11' vs '2026-12-11') — guards against 14-day cutoff drift
    insertTi.run(102, '2026-10-15', 31.5, 62.0)
    insertTi.run(102, '2026-11-11', 58.25, 73.75)

    // 103 (2454): latest TI row has NULL obv_temperature_60 while older row had non-null — must preserve latest row's NULL
    insertTi.run(103, '2026-12-09', 55.0, 69.0)
    insertTi.run(103, '2026-12-10', null, 68.5)

    // 104 (2308): only has same-day row on beforeDate (no row < beforeDate) -> must be omitted
    insertTi.run(104, '2026-12-11', 48.0, 71.0)
    // 105 (2881): 0 rows -> must be omitted

    const beforeDate = '2026-12-11'
    const symbols = stocks.map((s) => s.symbol)
    const byId = new Map(stocks.map((s) => [s.id, s.symbol]))

    // Reference legacy SQL (old unbounded IN + ORDER BY + JS first-row dedupe)
    const legacyRows = db.prepare(`
      SELECT ti.stock_id,
             ti.obv_temperature_60 AS obvTemperature60,
             ti.adaptive_rsi_upper_50 AS adaptiveRsiUpper50
        FROM technical_indicators ti
       WHERE ti.stock_id IN (?,?,?,?,?)
         AND ti.date < ?
       ORDER BY ti.stock_id, ti.date DESC
    `).all(101, 102, 103, 104, 105, beforeDate) as any[]
    const legacyOut = new Map<string, IntradayTechnicalBaseline>()
    for (const row of legacyRows) {
      const symbol = byId.get(Number(row.stock_id))
      if (!symbol || legacyOut.has(symbol)) continue
      legacyOut.set(symbol, {
        obvTemperature60: nullableFiniteNumber(row.obvTemperature60),
        adaptiveRsiUpper50: nullableFiniteNumber(row.adaptiveRsiUpper50),
      })
    }

    const marketQueries: Array<{ query: string; args: unknown[]; rowCount: number }> = []
    const coreQueries: Array<{ query: string; args: unknown[]; rowCount: number }> = []
    const env = {
      DB: makeD1Adapter(db, coreQueries),
      MARKET_DB: makeD1Adapter(db, marketQueries),
      MULTI_D1_ACTIVE_DOMAINS: 'market',
      MULTI_D1_STRICT: 'true',
    } as any

    const actualOut = await batchGetIntradayTechnicalBaselines(env, symbols, beforeDate)

    // Exact equivalence with legacy SQL across all 5 stocks
    assert.deepEqual(actualOut, legacyOut)
    // Explicit 30-day-old TI assertion (would be dropped by a 14-day cutoff)
    assert.deepEqual(actualOut.get('2317'), { obvTemperature60: 58.25, adaptiveRsiUpper50: 73.75 })
    // Latest row on 2026-12-10 is picked (adaptiveRsiUpper50=68.5, not older 69.0; NULL obv_temperature_60 stays null)
    assert.deepEqual(actualOut.get('2454'), { obvTemperature60: null, adaptiveRsiUpper50: 68.5 })
    assert.equal(actualOut.has('2308'), false)
    assert.equal(actualOut.has('2881'), false)

    // Query F returns 3 rows (1 per stock with history) vs 159 rows under legacy SQL
    assert.equal(legacyRows.length, 159)
    assert.equal(marketQueries.length, 1)
    assert.equal(marketQueries[0].rowCount, 3)
  } finally {
    db.close()
  }
})

test('Card #658 PR-A: chunks >90 stock IDs into <=90 ID batches so bound params stay under D1 100-param limit', async () => {
  const db = createTechnicalIndicatorsDb()
  try {
    const insertStock = db.prepare('INSERT INTO stocks(id, symbol, name, market) VALUES (?,?,?,?)')
    const insertTi = db.prepare(
      'INSERT INTO technical_indicators(stock_id, date, obv_temperature_60, adaptive_rsi_upper_50) VALUES (?,?,?,?)',
    )
    const symbols: string[] = []
    for (let id = 1; id <= 195; id++) {
      const symbol = String(3000 + id)
      symbols.push(symbol)
      insertStock.run(id, symbol, `Stock${id}`, 'TWSE')
      insertTi.run(id, '2026-12-09', 40 + (id % 20), 65 + (id % 10))
      insertTi.run(id, '2026-12-10', 50 + (id % 30), 70 + (id % 15))
    }

    const marketQueries: Array<{ query: string; args: unknown[]; rowCount: number }> = []
    const coreQueries: Array<{ query: string; args: unknown[]; rowCount: number }> = []
    const env = {
      DB: makeD1Adapter(db, coreQueries),
      MARKET_DB: makeD1Adapter(db, marketQueries),
      MULTI_D1_ACTIVE_DOMAINS: 'market',
      MULTI_D1_STRICT: 'true',
    } as any

    const actual = await batchGetIntradayTechnicalBaselines(env, symbols, '2026-12-11')

    assert.equal(actual.size, 195)
    assert.equal(marketQueries.length, Math.ceil(195 / INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE))
    for (const q of marketQueries) {
      assert.ok(q.args.length <= 91, `bound params must stay <=91 (<100 D1 cap), got ${q.args.length}`)
      assert.ok(q.rowCount <= INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE)
    }
    assert.deepEqual(actual.get('3001'), { obvTemperature60: 51, adaptiveRsiUpper50: 71 })
    assert.deepEqual(actual.get('3195'), { obvTemperature60: 65, adaptiveRsiUpper50: 70 })
  } finally {
    db.close()
  }
})

test('Card #670: NULL TI baseline columns map to null (fallback 50/70 in buildIntradayTechnicalSnapshot) while explicit 0 is preserved', async () => {
  const db = createTechnicalIndicatorsDb()
  try {
    const insertStock = db.prepare('INSERT INTO stocks(id, symbol, name, market) VALUES (?,?,?,?)')
    const insertTi = db.prepare(
      'INSERT INTO technical_indicators(stock_id, date, obv_temperature_60, adaptive_rsi_upper_50) VALUES (?,?,?,?)',
    )
    insertStock.run(201, '2357', 'ASUS', 'TWSE')
    insertStock.run(202, '2382', 'Quanta', 'TWSE')
    insertStock.run(203, '2412', 'CHT', 'TWSE')

    // 201: both NULL -> must return null/null so snapshot falls back to 50/70
    insertTi.run(201, '2026-12-10', null, null)
    // 202: explicit real 0 -> must preserve 0/0 (NOT converted to null)
    insertTi.run(202, '2026-12-10', 0, 0)
    // 203: mixed NULL and finite value
    insertTi.run(203, '2026-12-10', null, 72)

    const marketQueries: Array<{ query: string; args: any[]; rowCount: number }> = []
    const coreQueries: Array<{ query: string; args: any[]; rowCount: number }> = []
    const env = {
      DB: makeD1Adapter(db, coreQueries),
      MARKET_DB: makeD1Adapter(db, marketQueries),
      MULTI_D1_ACTIVE_DOMAINS: 'market',
      MULTI_D1_STRICT: 'true',
    } as any

    const baselines = await batchGetIntradayTechnicalBaselines(env, ['2357', '2382', '2412'], '2026-12-11')
    assert.deepEqual(baselines.get('2357'), { obvTemperature60: null, adaptiveRsiUpper50: null })
    assert.deepEqual(baselines.get('2382'), { obvTemperature60: 0, adaptiveRsiUpper50: 0 })
    assert.deepEqual(baselines.get('2412'), { obvTemperature60: null, adaptiveRsiUpper50: 72 })

    const bar = { startMs: Date.parse('2026-12-11T09:05:00+08:00'), open: 100, high: 102, low: 100, close: 102, volume: 100 }
    const nullSnap = buildIntradayTechnicalSnapshot({
      symbol: '2357',
      previousClose: 100,
      previousAtr14: 2,
      rollingBars: [bar],
      previousObvTemperature60: baselines.get('2357')!.obvTemperature60,
      previousAdaptiveRsiUpper50: baselines.get('2357')!.adaptiveRsiUpper50,
    })
    assert.equal(nullSnap.obvTemperature60, 53)
    assert.equal(nullSnap.obvTemperatureDelta, null)
    assert.equal(nullSnap.adaptiveRsiState, 'constructive')

    const zeroSnap = buildIntradayTechnicalSnapshot({
      symbol: '2382',
      previousClose: 100,
      previousAtr14: 2,
      rollingBars: [bar],
      previousObvTemperature60: baselines.get('2382')!.obvTemperature60,
      previousAdaptiveRsiUpper50: baselines.get('2382')!.adaptiveRsiUpper50,
    })
    assert.equal(zeroSnap.obvTemperature60, 3)
    assert.equal(zeroSnap.obvTemperatureDelta, 3)
    assert.equal(zeroSnap.adaptiveRsiState, 'overbought')
  } finally {
    db.close()
  }
})
