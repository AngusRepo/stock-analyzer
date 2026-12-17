import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import {
  enrichPendingBuyContext,
  PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE,
} from '../routes/paper'

type RecordedQuery = { query: string; args: unknown[] }

function makeD1(sqlite: DatabaseSync, recorded?: RecordedQuery[]): D1Database {
  return {
    prepare(query: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          args = values
          return stmt
        },
        async first() {
          recorded?.push({ query, args })
          return sqlite.prepare(query).get(...(args as any[])) ?? null
        },
        async all() {
          recorded?.push({ query, args })
          return { success: true, results: sqlite.prepare(query).all(...(args as any[])), meta: {} }
        },
        async run() {
          recorded?.push({ query, args })
          const info = sqlite.prepare(query).run(...(args as any[]))
          return { success: true, results: [], meta: { changes: Number(info.changes) } }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

function makeFixtureDbs() {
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
      symbol TEXT, date TEXT, foreign_net REAL, trust_net REAL, dealer_net REAL
    );
    CREATE TABLE canonical_broker_flow_daily (
      symbol TEXT, date TEXT, side TEXT, broker_name TEXT, net_shares REAL
    );
  `)

  return { coreSql, learningSql, marketSql }
}

test('Card #658 Item 2: enrichPendingBuyContext per-model query seeks idx_pred_date_stock_model_generated, binds each stock to its own recommendation_date, and never pulls stale earlier-date models', async () => {
  const { coreSql, learningSql, marketSql } = makeFixtureDbs()
  try {
    assert.ok(PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE * 2 <= 90, 'chunk size must stay safely under D1 100-param limit')
    coreSql.prepare('INSERT INTO stocks(id, symbol) VALUES (?, ?), (?, ?)').run(101, '2330', 202, '2317')

    // 2330 has recommendation_date = 2026-12-10 (same as sourceRecoDate)
    // 2317 has recommendation_date = 2026-12-09 (older than sourceRecoDate = 2026-12-10)
    const insertReco = coreSql.prepare(`
      INSERT INTO daily_recommendations(date, symbol, rank, market_segment, recommendation_lane)
      VALUES (?, ?, ?, 'LISTED', 'tradable')
    `)
    insertReco.run('2026-12-10', '2330', 1)
    insertReco.run('2026-12-09', '2317', 2)

    const insertPred = learningSql.prepare(`
      INSERT INTO predictions(stock_id, model_name, prediction_date, generated_at, signal_raw, direction_accuracy, forecast_data)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    `)

    // 2330 ensemble expects 3 roster models on 2026-12-10: ExtraTrees, LightGBM_MKT0, TabM_MKT9
    insertPred.run(
      101,
      'ensemble',
      '2026-12-10',
      '2026-12-10 00:00:00',
      'BUY',
      0.62,
      JSON.stringify({
        ensemble_v2: {
          model_order: ['ExtraTrees', 'LightGBM_MKT0', 'TabM_MKT9'],
          weights: { ExtraTrees: 0.4, LightGBM_MKT0: 0.3, TabM_MKT9: 0.3 },
          forecast_pct: 0.025,
        },
      }),
    )
    // Only 2 of the 3 roster models have rows on 2026-12-10; TabM_MKT9 is missing on 2026-12-10.
    insertPred.run(101, 'ExtraTrees', '2026-12-10', '2026-12-10 00:00:00', 'BUY', 0.6, JSON.stringify({ rank_score: 0.85 }))
    insertPred.run(101, 'LightGBM_MKT0', '2026-12-10', '2026-12-10 00:00:00', 'BUY', 0.58, JSON.stringify({ rank_score: 0.78 }))
    // Stale earlier-date TabM_MKT9 row (2026-12-09), retired model (2026-11-18), and challenger row must NEVER be pulled!
    insertPred.run(101, 'TabM_MKT9', '2026-12-09', '2026-12-09 00:00:00', 'SELL', 0.55, JSON.stringify({ rank_score: 0.12 }))
    insertPred.run(101, 'XGBoost', '2026-11-18', '2026-11-18 00:00:00', 'SELL', 0.5, JSON.stringify({ rank_score: 0.1 }))
    insertPred.run(101, 'TabM_MKT9::challenger', '2026-12-10', '2026-12-10 00:00:00', 'SELL', 0.5, JSON.stringify({ rank_score: 0.1 }))

    // 2317 ensemble is on 2026-12-09 (its own recommendation_date, NOT sourceRecoDate 2026-12-10)
    insertPred.run(
      202,
      'ensemble',
      '2026-12-09',
      '2026-12-09 00:00:00',
      'BUY',
      0.61,
      JSON.stringify({
        ensemble_v2: {
          model_order: ['ExtraTrees', 'LightGBM_MKT0'],
          weights: { ExtraTrees: 0.5, LightGBM_MKT0: 0.5 },
          forecast_pct: 0.018,
        },
      }),
    )
    // Exact 2026-12-09 per-model rows are bullish; 2026-12-10 and 2026-12-08 rows are bearish and must be ignored for 2317!
    insertPred.run(202, 'ExtraTrees', '2026-12-09', '2026-12-09 00:00:00', 'BUY', 0.6, JSON.stringify({ rank_score: 0.8 }))
    insertPred.run(202, 'LightGBM_MKT0', '2026-12-09', '2026-12-09 00:00:00', 'BUY', 0.6, JSON.stringify({ rank_score: 0.75 }))
    insertPred.run(202, 'ExtraTrees', '2026-12-10', '2026-12-10 00:00:00', 'SELL', 0.6, JSON.stringify({ rank_score: 0.1 }))
    insertPred.run(202, 'LightGBM_MKT0', '2026-12-08', '2026-12-08 00:00:00', 'SELL', 0.6, JSON.stringify({ rank_score: 0.1 }))

    const learningQueries: RecordedQuery[] = []
    const learningDb = makeD1(learningSql, learningQueries)
    const enriched = await enrichPendingBuyContext(
      makeD1(coreSql),
      learningDb,
      makeD1(marketSql),
      [{ symbol: '2330' }, { symbol: '2317' }],
      '2026-12-10',
      { LEARNING_DB: learningDb, DB: learningDb } as any,
    )

    // 1. Verify the exact live per-model SQL and its EXPLAIN QUERY PLAN against domain-schemas/learning.sql
    const perModelCall = learningQueries.find((q) => q.query.includes("model_name != 'ensemble'"))
    assert.ok(perModelCall, 'expected per-model query on learningDb')
    assert.doesNotMatch(perModelCall.query, /prediction_date\s*<=/i, 'per-model SQL must bind exact prediction_date, never <=')
    assert.match(perModelCall.query, /WITH\s+keys\s*\(\s*prediction_date\s*,\s*stock_id\s*\)\s+AS\s*\(\s*VALUES/i)

    const plan = learningSql
      .prepare(`EXPLAIN QUERY PLAN ${perModelCall.query}`)
      .all(...(perModelCall.args as any[]))
      .map((row: any) => String(row.detail))
    const planText = plan.join('\n')
    assert.match(
      planText,
      /SEARCH p USING INDEX idx_pred_date_stock_model_generated \(prediction_date=\? AND stock_id=\?\)/,
      `expected idx_pred_date_stock_model_generated seek:\n${planText}`,
    )
    assert.doesNotMatch(planText, /idx_pred_stock/, `must not fall back to idx_pred_stock:\n${planText}`)
    assert.doesNotMatch(planText, /\bSCAN\s+p\b|\bSCAN\s+predictions\b/i, `must not full-scan predictions:\n${planText}`)

    // 2. Verify behavioural assertions
    const tsmc = enriched.find((item) => item.symbol === '2330')
    const honhai = enriched.find((item) => item.symbol === '2317')
    assert.ok(tsmc && honhai)

    // 2330: TabM_MKT9 missing on 2026-12-10 -> reported=2, missing=1, bearish=0 (stale 12/09 TabM_MKT9 NOT pulled!)
    assert.equal(tsmc.recommendation_date, '2026-12-10')
    assert.equal(tsmc.ml_vote_summary.total, 3)
    assert.equal(tsmc.ml_vote_summary.reported, 2)
    assert.equal(tsmc.ml_vote_summary.missing, 1)
    assert.equal(tsmc.ml_vote_summary.bullish, 2)
    assert.equal(tsmc.ml_vote_summary.bearish, 0)

    // 2317: bound to its own recommendation_date=2026-12-09 -> reported=2, missing=0, bullish=2 (neither 12/10 nor 12/08 leaked!)
    assert.equal(honhai.recommendation_date, '2026-12-09')
    assert.equal(honhai.ml_vote_summary.total, 2)
    assert.equal(honhai.ml_vote_summary.reported, 2)
    assert.equal(honhai.ml_vote_summary.missing, 0)
    assert.equal(honhai.ml_vote_summary.bullish, 2)
    assert.equal(honhai.ml_vote_summary.bearish, 0)
  } finally {
    coreSql.close()
    learningSql.close()
    marketSql.close()
  }
})
