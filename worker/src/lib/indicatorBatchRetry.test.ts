import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  computeAndStoreIndicators,
  INDICATOR_RECENT_PRICES_AS_OF_SQL,
  INDICATOR_RECENT_PRICES_SQL,
  prepareIndicatorUpsert,
} from './technicalIndicators'
import {
  loadThinWatchlistStockIds,
  processUpdateBatch,
  WATCHLIST_PRICE_DEPTH_PROBE_SQL,
} from './updateOrchestrator'

const DATE = '2026-12-09'
const RUN_ID = `${DATE}-ti-retry-batch`

type FaultHooks = {
  failPriceReadForStockId?: number | null
  failWriteBatch?: Error | null
  shortWriteBatchAck?: boolean
  failWriteBatchAckFalse?: boolean
  shortProbeBatchAck?: boolean
}

type PreparedRecord = {
  query: string
  args: any[]
  bind: (...values: any[]) => PreparedRecord
  first: () => Promise<any>
  all: () => Promise<{ success: boolean; results: any[]; meta: Record<string, unknown> }>
  run: () => Promise<{ success: boolean; results: any[]; meta: { changes: number } }>
}

function sliceSql(source: string, startMarker: string, endMarker: string): string {
  const start = source.indexOf(startMarker)
  assert.notEqual(start, -1, `missing DDL start marker: ${startMarker}`)
  const endPos = source.indexOf(endMarker, start)
  assert.notEqual(endPos, -1, `missing DDL end marker: ${endMarker}`)
  const semi = source.indexOf(';', endPos)
  assert.notEqual(semi, -1, `missing semicolon after: ${endMarker}`)
  return source.slice(start, semi + 1)
}

function createMarketSqlite(): DatabaseSync {
  const sql = new DatabaseSync(':memory:')
  const marketDdl = readFileSync('domain-schemas/market.sql', 'utf8')
  const opsDdl = readFileSync('domain-migrations/ops/0001_ops_baseline.sql', 'utf8')

  sql.exec(sliceSql(marketDdl, 'CREATE TABLE IF NOT EXISTS stock_prices', 'UNIQUE(stock_id, date)'))
  sql.exec(sliceSql(marketDdl, 'CREATE TABLE IF NOT EXISTS technical_indicators', 'UNIQUE(stock_id, date)'))
  sql.exec(sliceSql(marketDdl, 'CREATE INDEX IF NOT EXISTS idx_ti_date_stock', 'idx_ti_date_stock'))
  sql.exec(sliceSql(opsDdl, 'CREATE TABLE IF NOT EXISTS scheduler_locks', 'CREATE INDEX IF NOT EXISTS idx_scheduler_locks_owner_date'))
  sql.exec('CREATE TABLE stocks(id INTEGER PRIMARY KEY, symbol TEXT, market TEXT, name TEXT, in_current_watchlist INTEGER)')
  return sql
}

function seedPrices(sql: DatabaseSync, stockId: number, count: number, baseClose: number): void {
  const insert = sql.prepare(
    'INSERT INTO stock_prices(stock_id, date, open, high, low, close, adj_close, volume) VALUES (?,?,?,?,?,?,?,?)',
  )
  const start = new Date('2026-09-01T00:00:00Z')
  for (let i = 0; i < count; i++) {
    const dt = new Date(start.getTime() + i * 86_400_000).toISOString().slice(0, 10)
    const close = Number((baseClose + i * 0.6 + Math.sin(i / 4) * 1.8).toFixed(2))
    const high = Number((close + 1.5).toFixed(2))
    const low = Number((close - 1.2).toFixed(2))
    const open = Number((close - 0.3).toFixed(2))
    const volume = 10_000 + stockId * 10 + i * 150
    insert.run(stockId, dt, open, high, low, close, close, volume)
  }
}

function seedBatchStocks(sql: DatabaseSync, options: { includeWatchlist?: boolean } = {}): void {
  const includeWatchlist = options.includeWatchlist ?? true
  const stocks = [
    { id: 101, symbol: '2330', market: 'TWSE', name: 'TSMC', watchlist: includeWatchlist ? 1 : 0, prices: 75, base: 900 },
    { id: 102, symbol: '2317', market: 'TWSE', name: 'HonHai', watchlist: includeWatchlist ? 1 : 0, prices: 10, base: 180 },
    { id: 103, symbol: '2454', market: 'TWSE', name: 'MediaTek', watchlist: 0, prices: 75, base: 1200 },
    { id: 104, symbol: '2308', market: 'TWSE', name: 'Delta', watchlist: 0, prices: 75, base: 380 },
    { id: 105, symbol: '2881', market: 'TWSE', name: 'Fubon', watchlist: 0, prices: 75, base: 85 },
    { id: 106, symbol: '2882', market: 'TWSE', name: 'Cathay', watchlist: 0, prices: 75, base: 65 },
  ]
  const insertStock = sql.prepare(
    'INSERT INTO stocks(id, symbol, market, name, in_current_watchlist) VALUES (?,?,?,?,?)',
  )
  for (const s of stocks) {
    insertStock.run(s.id, s.symbol, s.market, s.name, s.watchlist)
    seedPrices(sql, s.id, s.prices, s.base)
  }
}

function createFixture(options: { includeWatchlist?: boolean } = {}) {
  const sql = createMarketSqlite()
  seedBatchStocks(sql, options)

  const faults: FaultHooks = {}
  const singleQueries: Array<{ op: 'first' | 'all' | 'run'; query: string; args: any[] }> = []
  const batches: Array<{ queries: string[]; args: any[][] }> = []
  const values = new Map<string, string>()
  const sentUpdate: any[] = []
  const sentNews: any[] = []

  // Mark already finalized so markShardComplete does not pull in full downstream readiness/ML chain.
  values.set(`cron:indicator-queue:${DATE}:${RUN_ID}:finalized`, '1')

  const makeStmt = (query: string, args: any[] = []): PreparedRecord => ({
    query,
    args,
    bind: (...valuesIn: any[]) => makeStmt(query, valuesIn),
    first: async () => {
      singleQueries.push({ op: 'first', query, args })
      return sql.prepare(query).get(...args) ?? null
    },
    all: async () => {
      singleQueries.push({ op: 'all', query, args })
      if (
        faults.failPriceReadForStockId != null
        && query.includes('FROM stock_prices')
        && Number(args[0]) === faults.failPriceReadForStockId
      ) {
        throw new Error(`D1_ERROR: simulated price read failure for stock_id=${args[0]}`)
      }
      return { success: true, results: sql.prepare(query).all(...args), meta: {} }
    },
    run: async () => {
      singleQueries.push({ op: 'run', query, args })
      const info = sql.prepare(query).run(...args)
      return { success: true, results: [], meta: { changes: Number(info.changes) } }
    },
  })

  const db = {
    prepare: (query: string) => makeStmt(query),
    batch: async (stmts: PreparedRecord[]) => {
      batches.push({
        queries: stmts.map((s) => s.query),
        args: stmts.map((s) => s.args),
      })
      const isTiWriteBatch = stmts.some((s) => s.query.includes('INSERT INTO technical_indicators'))
      const isProbeBatch = stmts.some((s) => s.query.includes('OFFSET 19'))

      sql.exec('BEGIN')
      try {
        if (isTiWriteBatch && faults.failWriteBatch) {
          throw faults.failWriteBatch
        }
        const results = stmts.map((stmt) => {
          if (/^\s*SELECT\b/i.test(stmt.query)) {
            if (
              faults.failPriceReadForStockId != null
              && stmt.query.includes('FROM stock_prices')
              && Number(stmt.args[0]) === faults.failPriceReadForStockId
            ) {
              throw new Error(`D1_ERROR: simulated price read failure for stock_id=${stmt.args[0]}`)
            }
            return { success: true, results: sql.prepare(stmt.query).all(...stmt.args), meta: {} }
          }
          const info = sql.prepare(stmt.query).run(...stmt.args)
          return { success: true, results: [], meta: { changes: Number(info.changes) } }
        })
        sql.exec('COMMIT')

        if (isTiWriteBatch && faults.shortWriteBatchAck) {
          return results.slice(0, Math.max(0, results.length - 1))
        }
        if (isTiWriteBatch && faults.failWriteBatchAckFalse && results.length > 0) {
          return results.map((r, idx) => (idx === results.length - 1 ? { ...r, success: false } : r))
        }
        if (isProbeBatch && faults.shortProbeBatchAck) {
          return results.slice(0, Math.max(0, results.length - 1))
        }
        return results
      } catch (err) {
        sql.exec('ROLLBACK')
        throw err
      }
    },
  } as unknown as D1Database

  const kv = {
    get: async (key: string, type?: string) => {
      const val = values.get(key)
      return val == null ? null : type === 'json' ? JSON.parse(val) : val
    },
    put: async (key: string, val: string) => { values.set(key, val) },
    delete: async (key: string) => { values.delete(key) },
  }

  const env = {
    DB: db,
    KV: kv,
    UPDATE_QUEUE: { send: async (msg: any) => { sentUpdate.push(msg) } },
    NEWS_QUEUE: { send: async (msg: any) => { sentNews.push(msg) } },
  } as any

  const message = {
    type: 'update_batch' as const,
    cursor: 0,
    triggerTime: DATE,
    runId: RUN_ID,
    shardIndex: 0,
    shardCount: 1,
  }

  return { sql, db, env, faults, singleQueries, batches, values, sentUpdate, sentNews, message }
}

function stripAutoColumns(rows: Record<string, unknown>[]): Record<string, unknown>[] {
  return rows.map((row) => {
    const copy: Record<string, unknown> = {}
    for (const [key, value] of Object.entries(row)) {
      if (key === 'id' || key === 'created_at') continue
      copy[key] = value
    }
    return copy
  })
}

test('(a) read failure rejects without advancing cursor while preserving partial batch writes', async () => {
  const f = createFixture()
  f.faults.failPriceReadForStockId = 103

  await assert.rejects(
    processUpdateBatch(f.message, f.env, {} as any),
    { message: /^indicator_batch_failed:1:stock_ids=103$/ },
  )
  assert.equal(f.sentUpdate.length, 0, 'UPDATE_QUEUE.send must not be called on read failure')
  assert.equal(
    f.values.has(`cron:indicator-queue:${DATE}:${RUN_ID}:cursor:0`),
    false,
    'durable shard cursor must not advance on failure',
  )

  const writtenIds = (f.sql.prepare('SELECT stock_id FROM technical_indicators ORDER BY stock_id').all() as Array<{ stock_id: number }>)
    .map((r) => Number(r.stock_id))
  assert.deepEqual(
    writtenIds,
    [101, 104, 105, 106],
    'other eligible stocks must keep partial write progress while thin (102) and failed (103) are absent',
  )
})

test('(b) batch write failure rolls back all writes, preserves cause, and rejects short/failed ack', async () => {
  // Case 1: batch() throws D1_ERROR: overloaded
  const f1 = createFixture()
  const rootCause = new Error('D1_ERROR: overloaded')
  f1.faults.failWriteBatch = rootCause

  let caught: any = null
  try {
    await processUpdateBatch(f1.message, f1.env, {} as any)
  } catch (err) {
    caught = err
  }
  assert.ok(caught instanceof Error, 'processUpdateBatch must reject on batch write failure')
  assert.match(caught.message, /^indicator_batch_write_failed:5:stock_ids=101,103,104,105,106$/)
  assert.equal(caught.cause, rootCause, 'error cause must retain original D1 error')
  assert.equal(
    Number((f1.sql.prepare('SELECT COUNT(*) AS cnt FROM technical_indicators').get() as any).cnt),
    0,
    'transaction rollback must leave 0 technical_indicators rows',
  )
  assert.equal(f1.sentUpdate.length, 0)
  assert.equal(f1.values.has(`cron:indicator-queue:${DATE}:${RUN_ID}:cursor:0`), false)

  // Case 2: batch() returns fewer results than statements
  const f2 = createFixture()
  f2.faults.shortWriteBatchAck = true
  let shortErr: any = null
  try {
    await processUpdateBatch(f2.message, f2.env, {} as any)
  } catch (err) {
    shortErr = err
  }
  assert.ok(shortErr instanceof Error)
  assert.match(shortErr.message, /^indicator_batch_write_failed:/)
  assert.ok(shortErr.cause instanceof Error)
  assert.equal(f2.sentUpdate.length, 0)
  assert.equal(f2.values.has(`cron:indicator-queue:${DATE}:${RUN_ID}:cursor:0`), false)

  // Case 3: batch() returns a result with success !== true
  const f3 = createFixture()
  f3.faults.failWriteBatchAckFalse = true
  let ackFalseErr: any = null
  try {
    await processUpdateBatch(f3.message, f3.env, {} as any)
  } catch (err) {
    ackFalseErr = err
  }
  assert.ok(ackFalseErr instanceof Error)
  assert.match(ackFalseErr.message, /^indicator_batch_write_failed:/)
  assert.ok(ackFalseErr.cause instanceof Error)
  assert.equal(f3.values.has(`cron:indicator-queue:${DATE}:${RUN_ID}:cursor:0`), false)
})

test('(c)+(d) redelivery succeeds idempotently in one batch and matches per-stock computeAndStoreIndicators column-for-column', async () => {
  const f = createFixture()
  f.faults.failWriteBatch = new Error('D1_ERROR: overloaded')
  await assert.rejects(
    processUpdateBatch(f.message, f.env, {} as any),
    { message: /^indicator_batch_write_failed:/ },
  )

  // Clear fault and reset call logs to inspect the clean retry delivery.
  f.faults.failWriteBatch = null
  f.singleQueries.length = 0
  f.batches.length = 0

  await processUpdateBatch(f.message, f.env, {} as any)

  assert.equal(
    f.values.get(`cron:indicator-queue:${DATE}:${RUN_ID}:cursor:0`),
    '106',
    'cursor must advance to the last stock id after clean retry',
  )

  // (d) Single batch write, zero single-row INSERT runs
  const tiWriteBatches = f.batches.filter((b) =>
    b.queries.some((q) => q.includes('INSERT INTO technical_indicators')),
  )
  assert.equal(tiWriteBatches.length, 1, 'technical_indicators writes must occur in exactly 1 batch()')
  assert.equal(tiWriteBatches[0].queries.length, 5, 'batch() must carry all 5 eligible stock upserts')
  const singleTiRuns = f.singleQueries.filter(
    (q) => q.op === 'run' && q.query.includes('INSERT INTO technical_indicators'),
  )
  assert.equal(singleTiRuns.length, 0, 'no single-statement run() may write technical_indicators')

  // (c) Equivalence with per-stock computeAndStoreIndicators on an independent DB with identical prices
  const singleFixture = createFixture()
  for (const stockId of [101, 102, 103, 104, 105, 106]) {
    await computeAndStoreIndicators(singleFixture.db, stockId)
  }

  const batchRows = stripAutoColumns(
    f.sql.prepare('SELECT * FROM technical_indicators ORDER BY stock_id, date').all() as Record<string, unknown>[],
  )
  const singleRows = stripAutoColumns(
    singleFixture.sql.prepare('SELECT * FROM technical_indicators ORDER BY stock_id, date').all() as Record<string, unknown>[],
  )
  assert.equal(batchRows.length, 5)
  assert.deepEqual(batchRows, singleRows, 'batched and per-stock indicator rows must be identical across all columns')
})

test('(e) price depth probe queries only watchlist stocks and never runs COUNT(*) on stock_prices', async () => {
  const f = createFixture({ includeWatchlist: true })
  await processUpdateBatch(f.message, f.env, {} as any)

  const allExecutedSql = [
    ...f.singleQueries.map((q) => q.query),
    ...f.batches.flatMap((b) => b.queries),
  ]
  assert.equal(
    allExecutedSql.some((q) => /COUNT\(\*\)/i.test(q) && /FROM\s+stock_prices/i.test(q)),
    false,
    'must never execute COUNT(*) FROM stock_prices',
  )

  const probeBatches = f.batches.filter((b) => b.queries.some((q) => q.includes('OFFSET 19')))
  assert.equal(probeBatches.length, 1, 'watchlist probes must be grouped in a single batch()')
  assert.equal(probeBatches[0].queries.length, 2, 'probe count must match watchlist stock count (2)')
  assert.deepEqual(probeBatches[0].args, [[101], [102]])

  // Batch with 0 watchlist stocks: 0 probes and 0 probe batch() calls
  const noWl = createFixture({ includeWatchlist: false })
  await processUpdateBatch(noWl.message, noWl.env, {} as any)
  const noWlProbeBatches = noWl.batches.filter((b) => b.queries.some((q) => q.includes('OFFSET 19')))
  assert.equal(noWlProbeBatches.length, 0, 'non-watchlist batch must make 0 probe batch() calls')

  // Incomplete probe ack must throw rather than treat stocks as thin
  const shortProbe = createFixture({ includeWatchlist: true })
  shortProbe.faults.shortProbeBatchAck = true
  await assert.rejects(
    processUpdateBatch(shortProbe.message, shortProbe.env, {} as any),
    /indicator_price_probe_incomplete/,
  )
})

test('(f) thin watchlist detection matches <20 boundary and handles TWSE thin watchlist without failing batch', async () => {
  const f = createFixture({ includeWatchlist: true })
  // Add exact boundary stocks: 19 rows (thin) and 20 rows (not thin)
  f.sql.prepare('INSERT INTO stocks(id, symbol, market, name, in_current_watchlist) VALUES (?,?,?,?,?)')
    .run(107, '2303', 'TWSE', 'UMC', 1)
  f.sql.prepare('INSERT INTO stocks(id, symbol, market, name, in_current_watchlist) VALUES (?,?,?,?,?)')
    .run(108, '2412', 'TWSE', 'CHT', 1)
  seedPrices(f.sql, 107, 19, 50)
  seedPrices(f.sql, 108, 20, 120)

  const stocks = f.sql.prepare('SELECT id, in_current_watchlist FROM stocks ORDER BY id').all() as Array<{
    id: number
    in_current_watchlist: number
  }>
  const thin = await loadThinWatchlistStockIds(f.db, stocks)
  assert.deepEqual([...thin].sort((a, b) => a - b), [102, 107], 'only watchlist stocks with <20 prices are thin')

  // Full processUpdateBatch completes cleanly with thin TWSE watchlist stocks (fetchAndStoreStockData returns skipped)
  await processUpdateBatch(f.message, f.env, {} as any)
  const writtenIds = (f.sql.prepare('SELECT stock_id FROM technical_indicators ORDER BY stock_id').all() as Array<{ stock_id: number }>)
    .map((r) => Number(r.stock_id))
  assert.deepEqual(writtenIds, [101, 103, 104, 105, 106, 108])
})

test('(g) EXPLAIN QUERY PLAN for probe and price-read SQL uses index without SCAN or TEMP B-TREE (with and without idx_prices_stock_date)', () => {
  const sql = createMarketSqlite()
  seedBatchStocks(sql)

  const queries: Array<{ name: string; statement: string; params: any[] }> = [
    { name: 'watchlist_probe', statement: WATCHLIST_PRICE_DEPTH_PROBE_SQL, params: [101] },
    { name: 'recent_prices', statement: INDICATOR_RECENT_PRICES_SQL, params: [101] },
    { name: 'recent_prices_as_of', statement: INDICATOR_RECENT_PRICES_AS_OF_SQL, params: [101, DATE] },
  ]

  const indexRe = /SEARCH stock_prices USING (COVERING )?INDEX (idx_prices_stock_date|sqlite_autoindex_stock_prices_1) \(stock_id=\?/

  const verifyPlans = (phase: string) => {
    for (const q of queries) {
      const plan = sql.prepare(`EXPLAIN QUERY PLAN ${q.statement}`)
        .all(...q.params)
        .map((row: any) => String(row.detail))
        .join(' | ')
      assert.match(plan, indexRe, `${phase} ${q.name} must use indexed lookup: ${plan}`)
      assert.doesNotMatch(plan, /\bSCAN\b|TEMP B-TREE/, `${phase} ${q.name} must not scan or sort in temp b-tree: ${plan}`)
    }
  }

  verifyPlans('without idx_prices_stock_date (post-0018)')
  sql.exec('CREATE INDEX IF NOT EXISTS idx_prices_stock_date ON stock_prices(stock_id, date)')
  verifyPlans('with idx_prices_stock_date (rollback)')
})

test('(h) computeAndStoreIndicators and prepareIndicatorUpsert rethrow D1 errors and treat <20 rows as null/no-op', async () => {
  const f = createFixture()
  f.faults.failPriceReadForStockId = 101

  await assert.rejects(
    prepareIndicatorUpsert(f.db, 101),
    /simulated price read failure/,
    'prepareIndicatorUpsert must rethrow D1 read errors',
  )
  await assert.rejects(
    computeAndStoreIndicators(f.db, 101),
    /simulated price read failure/,
    'computeAndStoreIndicators must rethrow D1 read errors',
  )

  // Thin stock (102 has 10 prices < 20): returns null / resolves with 0 writes
  f.faults.failPriceReadForStockId = null
  f.singleQueries.length = 0
  const stmt = await prepareIndicatorUpsert(f.db, 102)
  assert.equal(stmt, null, 'prepareIndicatorUpsert must return null when close>0 rows < 20')

  await computeAndStoreIndicators(f.db, 102)
  const writeRuns = f.singleQueries.filter((q) => q.op === 'run' && q.query.includes('technical_indicators'))
  assert.equal(writeRuns.length, 0, 'computeAndStoreIndicators must perform 0 writes when prices < 20')
})

test('(i) Card #658 Item 3: processUpdateBatch batches AS_OF price reads with triggerTime so later prices do not shift indicator date or blow up rows_read', async () => {
  const f = createFixture({ includeWatchlist: false })
  // Append prices ON triggerTime (2026-12-09) and AFTER triggerTime (2026-12-10, 2026-12-11)
  // to simulate a historical backfill / watchdog rerun after newer prices have already landed.
  const insertPrice = f.sql.prepare(
    'INSERT INTO stock_prices(stock_id, date, open, high, low, close, adj_close, volume) VALUES (?,?,?,?,?,?,?,?)',
  )
  for (const stockId of [101, 103, 104, 105, 106]) {
    insertPrice.run(stockId, '2026-12-09', 500, 505, 498, 502, 502, 20_000)
    insertPrice.run(stockId, '2026-12-10', 600, 610, 595, 605, 605, 25_000)
    insertPrice.run(stockId, '2026-12-11', 700, 715, 690, 710, 710, 30_000)
  }

  f.singleQueries.length = 0
  f.batches.length = 0
  await processUpdateBatch(f.message, f.env, {} as any)

  // 1. Written technical_indicators.date must equal msg.triggerTime ('2026-12-09'), never latest stock_prices date ('2026-12-11')
  const written = f.sql.prepare('SELECT stock_id, date, ma5, rsi14 FROM technical_indicators ORDER BY stock_id').all() as Array<{
    stock_id: number
    date: string
    ma5: number
    rsi14: number
  }>
  assert.equal(written.length, 5)
  for (const row of written) {
    assert.equal(row.date, DATE, `stock ${row.stock_id} must write triggerTime=${DATE}, got ${row.date}`)
  }

  // 2. Column-for-column parity with per-stock computeAndStoreIndicators(..., DATE)
  const ref = createFixture({ includeWatchlist: false })
  const refInsert = ref.sql.prepare(
    'INSERT INTO stock_prices(stock_id, date, open, high, low, close, adj_close, volume) VALUES (?,?,?,?,?,?,?,?)',
  )
  for (const stockId of [101, 103, 104, 105, 106]) {
    refInsert.run(stockId, '2026-12-09', 500, 505, 498, 502, 502, 20_000)
    refInsert.run(stockId, '2026-12-10', 600, 610, 595, 605, 605, 25_000)
    refInsert.run(stockId, '2026-12-11', 700, 715, 690, 710, 710, 30_000)
    await computeAndStoreIndicators(ref.db, stockId, DATE)
  }
  assert.deepEqual(
    stripAutoColumns(f.sql.prepare('SELECT * FROM technical_indicators ORDER BY stock_id, date').all() as Record<string, unknown>[]),
    stripAutoColumns(ref.sql.prepare('SELECT * FROM technical_indicators ORDER BY stock_id, date').all() as Record<string, unknown>[]),
  )

  // 3. Price reads executed in exactly 1 batch() round-trip with 0 single-query reads on stock_prices,
  //    every statement bound to [stockId, DATE], and total rows read <= 70 * stockCount (baseline cap).
  const priceReadBatches = f.batches.filter((b) =>
    b.queries.some((q) => q.includes('FROM stock_prices') && q.includes('date<=?')),
  )
  assert.equal(priceReadBatches.length, 1, 'all stock price reads in a batch must run in 1 marketDb.batch() call')
  assert.equal(priceReadBatches[0].queries.length, 6, '1 AS_OF statement per stock in currentBatch')
  for (const args of priceReadBatches[0].args) {
    assert.equal(args.length, 2, 'each AS_OF query binds [stockId, asOfDate]')
    assert.equal(args[1], DATE, 'asOfDate must equal msg.triggerTime')
  }
  const singlePriceReads = f.singleQueries.filter((q) => q.query.includes('FROM stock_prices'))
  assert.equal(singlePriceReads.length, 0, 'happy-path batch must issue 0 single-statement stock_prices reads')

  let totalRowsRead = 0
  for (let i = 0; i < priceReadBatches[0].queries.length; i++) {
    const rows = f.sql.prepare(priceReadBatches[0].queries[i]).all(...priceReadBatches[0].args[i])
    assert.ok(rows.length <= 70, `per-stock read must stay <= 70 rows (got ${rows.length})`)
    totalRowsRead += rows.length
  }
  assert.ok(totalRowsRead <= 6 * 70, `batch total rows read (${totalRowsRead}) must not exceed per-stock baseline (${6 * 70})`)
})
