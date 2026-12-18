import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import {
  loadProjectionStatuses,
  PRICE_HORIZON_STATUS_DATE_CHUNK_SIZE,
} from './priceHorizonProjection'
import {
  enrichPendingBuyContext,
  PENDING_BUY_KEY_CHUNK_SIZE,
  PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE,
} from '../routes/paper'

const D1_MAX_SQL_VARIABLES = 100

type RecordedBind = { sql: string; argCount: number }

function makeStrictBindD1(sqlite: DatabaseSync, log: RecordedBind[]): D1Database {
  return {
    prepare(sql: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          if (values.length >= D1_MAX_SQL_VARIABLES) {
            throw new Error(`D1_ERROR: too many SQL variables (${values.length} >= ${D1_MAX_SQL_VARIABLES})`)
          }
          args = values
          log.push({ sql, argCount: values.length })
          return stmt
        },
        async first() {
          return sqlite.prepare(sql).get(...(args as any[])) ?? null
        },
        async all() {
          return { success: true, results: sqlite.prepare(sql).all(...(args as any[])), meta: {} }
        },
        async run() {
          const info = sqlite.prepare(sql).run(...(args as any[]))
          return { success: true, results: [], meta: { changes: Number(info.changes) } }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

test('Card #655 HC-13(2): loadProjectionStatuses chunks 101 signal dates into <=40-param queries and merges all rows', async () => {
  assert.equal(PRICE_HORIZON_STATUS_DATE_CHUNK_SIZE, 40)
  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec(`
    CREATE TABLE price_horizon_projection_status (
      signal_date TEXT PRIMARY KEY,
      entry_date TEXT,
      exit_date TEXT,
      status TEXT NOT NULL,
      projection_version TEXT NOT NULL,
      updated_at TEXT
    );
  `)
  try {
    const horizons = Array.from({ length: 101 }, (_, idx) => {
      const date = new Date(Date.UTC(2026, 0, 1 + idx)).toISOString().slice(0, 10)
      opsSql.prepare(`
        INSERT INTO price_horizon_projection_status(signal_date, entry_date, exit_date, status, projection_version, updated_at)
        VALUES (?, ?, ?, 'complete', 'v4', '2026-12-14 00:00:00')
      `).run(date, date, date)
      return { signal_date: date, entry_date: date, exit_date: date }
    })

    const log: RecordedBind[] = []
    const opsDb = makeStrictBindD1(opsSql, log)
    const rows = await loadProjectionStatuses(opsDb, horizons)

    assert.equal(rows.length, 101, 'all 101 signal_date statuses must be returned across chunks')
    assert.deepEqual(log.map((entry) => entry.argCount), [40, 40, 21])
    assert.ok(log.every((entry) => entry.argCount <= 40))
    const returnedDates = new Set(rows.map((r) => r.signal_date))
    assert.equal(returnedDates.size, 101)
  } finally {
    opsSql.close()
  }
})

test('Card #655 HC-13(2) + Wei AQ Q1: enrichPendingBuyContext chunks all 6 queries <=40 groups (<100 binds) for 101 symbols and preserves full card data', async () => {
  assert.equal(PENDING_BUY_KEY_CHUNK_SIZE, 40)
  assert.equal(PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE, 40)

  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(`
    CREATE TABLE stocks (id INTEGER PRIMARY KEY, symbol TEXT NOT NULL);
    CREATE TABLE daily_recommendations (
      date TEXT NOT NULL,
      symbol TEXT NOT NULL,
      rank INTEGER NOT NULL DEFAULT 1,
      score_components TEXT,
      ml_vote_summary TEXT,
      alpha_context TEXT,
      alpha_allocation TEXT,
      market_segment TEXT,
      recommendation_lane TEXT
    );
  `)

  const learningSql = new DatabaseSync(':memory:')
  learningSql.exec(readFileSync('domain-schemas/learning.sql', 'utf8'))

  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(`
    CREATE TABLE chip_data (
      symbol TEXT NOT NULL,
      date TEXT NOT NULL,
      foreign_buy REAL, foreign_sell REAL, foreign_net REAL,
      trust_buy REAL, trust_sell REAL, trust_net REAL,
      dealer_buy REAL, dealer_sell REAL, dealer_net REAL
    );
    CREATE TABLE canonical_broker_rank_daily (
      stock_id TEXT NOT NULL,
      date TEXT NOT NULL,
      market_segment TEXT,
      rank_side TEXT NOT NULL,
      rank_no INTEGER NOT NULL,
      broker_code TEXT,
      broker_name TEXT,
      buy_lots REAL,
      sell_lots REAL,
      net_lots REAL,
      source TEXT
    );
    CREATE TABLE canonical_broker_flow_daily (
      stock_id TEXT NOT NULL,
      date TEXT NOT NULL,
      market_segment TEXT,
      buy_shares REAL,
      sell_shares REAL,
      net_shares REAL,
      dominant_net_shares REAL,
      gross_imbalance_shares REAL,
      estimated_amount REAL,
      broker_count INTEGER,
      concentration REAL,
      source TEXT
    );
  `)

  try {
    const recoDate = '2026-12-10'
    const insertStock = coreSql.prepare('INSERT INTO stocks(id, symbol) VALUES (?, ?)')
    const insertReco = coreSql.prepare(`
      INSERT INTO daily_recommendations(date, symbol, rank, market_segment, recommendation_lane)
      VALUES (?, ?, ?, 'LISTED', 'tradable')
    `)
    const insertPred = learningSql.prepare(`
      INSERT INTO predictions(stock_id, model_name, prediction_date, generated_at, signal_raw, direction_accuracy, forecast_data)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    `)
    const insertChip = marketSql.prepare(`
      INSERT INTO chip_data(symbol, date, foreign_buy, foreign_sell, foreign_net, trust_buy, trust_sell, trust_net, dealer_buy, dealer_sell, dealer_net)
      VALUES (?, ?, 100, 20, 80, 50, 10, 40, 10, 5, 5)
    `)
    const insertRank = marketSql.prepare(`
      INSERT INTO canonical_broker_rank_daily(stock_id, date, market_segment, rank_side, rank_no, broker_code, broker_name, buy_lots, sell_lots, net_lots, source)
      VALUES (?, ?, 'LISTED', 'buy', 1, '9800', 'TestBroker', 200, 10, 190, 'finlab')
    `)
    const insertFlow = marketSql.prepare(`
      INSERT INTO canonical_broker_flow_daily(stock_id, date, market_segment, buy_shares, sell_shares, net_shares, dominant_net_shares, gross_imbalance_shares, estimated_amount, broker_count, concentration, source)
      VALUES (?, ?, 'LISTED', 500, 100, 400, 250, 400, 1000000, 12, 0.35, 'finlab')
    `)

    const pendingBuys: any[] = []
    for (let i = 1; i <= 101; i++) {
      const symbol = String(2000 + i)
      insertStock.run(i, symbol)
      insertReco.run(recoDate, symbol, i)
      insertPred.run(
        i,
        'ensemble',
        recoDate,
        `${recoDate} 00:00:00`,
        'BUY',
        0.65,
        JSON.stringify({
          ensemble_v2: {
            model_order: ['ExtraTrees'],
            weights: { ExtraTrees: 1.0 },
            forecast_pct: 0.02 + i * 0.0001,
          },
        }),
      )
      insertPred.run(i, 'ExtraTrees', recoDate, `${recoDate} 00:00:00`, 'BUY', 0.62, JSON.stringify({ rank_score: 0.8 }))
      insertChip.run(symbol, recoDate)
      insertRank.run(symbol, recoDate)
      insertFlow.run(symbol, recoDate)
      pendingBuys.push({ id: i, symbol, name: `Stock${i}`, status: 'pending', score: 80 })
    }

    const coreLog: RecordedBind[] = []
    const learningLog: RecordedBind[] = []
    const marketLog: RecordedBind[] = []
    const coreDb = makeStrictBindD1(coreSql, coreLog)
    const learningDb = makeStrictBindD1(learningSql, learningLog)
    const marketDb = makeStrictBindD1(marketSql, marketLog)

    const enriched = await enrichPendingBuyContext(coreDb, learningDb, marketDb, pendingBuys, recoDate, {} as any)
    assert.equal(enriched.length, 101)

    // Verify all 6 queries ran in 3 chunks (40, 40, 21) with every bind < 100
    const chipBinds = marketLog.filter((e) => e.sql.includes('FROM chip_data')).map((e) => e.argCount)
    const rankBinds = marketLog.filter((e) => e.sql.includes('FROM canonical_broker_rank_daily')).map((e) => e.argCount)
    const flowBinds = marketLog.filter((e) => e.sql.includes('FROM canonical_broker_flow_daily')).map((e) => e.argCount)
    const recoBinds = coreLog.filter((e) => e.sql.includes('FROM daily_recommendations')).map((e) => e.argCount)
    const ensBinds = learningLog.filter((e) => e.sql.includes("model_name = 'ensemble'")).map((e) => e.argCount)
    const modelBinds = learningLog.filter((e) => e.sql.includes("model_name != 'ensemble'")).map((e) => e.argCount)

    assert.deepEqual(chipBinds, [41, 41, 22])
    assert.deepEqual(rankBinds, [41, 41, 22])
    assert.deepEqual(flowBinds, [41, 41, 22])
    assert.deepEqual(recoBinds, [41, 41, 22])
    assert.deepEqual(ensBinds, [80, 80, 42])
    assert.deepEqual(modelBinds, [80, 80, 42])

    for (const item of enriched) {
      assert.equal(item.recommendation_date, recoDate, `${item.symbol} must have recommendation_date`)
      assert.ok(item.institutional_raw_today, `${item.symbol} must have institutional_raw_today`)
      assert.ok(item.broker_top_flows_today, `${item.symbol} must have broker_top_flows_today`)
      assert.equal(item.broker_top_flows_today.top_buy?.length, 1, `${item.symbol} must have broker rank row`)
      assert.equal(item.ml_vote_summary?.total, 1, `${item.symbol} must have ensemble roster total=1`)
      assert.equal(item.ml_vote_summary?.reported, 1, `${item.symbol} must have ExtraTrees reported=1`)
      assert.equal(item.ml_vote_summary?.missing, 0, `${item.symbol} must have missing=0`)
      assert.equal(item.ml_vote_summary?.bullish, 1, `${item.symbol} must have bullish=1`)
    }
  } finally {
    coreSql.close()
    learningSql.close()
    marketSql.close()
  }
})
