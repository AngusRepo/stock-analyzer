import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import type { Bindings } from '../types'
import {
  ROTC_LISTED_AUDIT_ALERT_SOURCE,
  ROTC_LISTED_AUDIT_RECEIPT_KEY,
  ROTC_LISTED_AUDIT_SCHEMA,
  auditRotcToListedDrift,
  formatRotcToListedDriftMessage,
  type RotcToListedAuditReceipt,
} from './rotcToListedAudit'

class FakeKV {
  store = new Map<string, string>()
  async get(key: string, type?: string) {
    const value = this.store.get(key)
    return value == null ? null : type === 'json' ? JSON.parse(value) : value
  }
  async put(key: string, value: string) { this.store.set(key, value) }
  async delete(key: string) { this.store.delete(key) }
  async list() { return { keys: [], list_complete: true } }
}

/** Minimal D1 wrapper over in-memory node:sqlite that records every SQL + binds and enforces read-only checks. */
function wrapSqlite(db: DatabaseSync, executed: Array<{ sql: string; params: unknown[] }>) {
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) { params = values; return stmt },
        async all<T = Record<string, unknown>>() {
          executed.push({ sql, params: [...params] })
          const rows = db.prepare(sql).all(...(params as any[])) as T[]
          return { results: rows }
        },
        async first<T = Record<string, unknown>>() {
          executed.push({ sql, params: [...params] })
          const row = db.prepare(sql).get(...(params as any[])) as T | undefined
          return row ?? null
        },
        async run() {
          executed.push({ sql, params: [...params] })
          db.prepare(sql).run(...(params as any[]))
          return { success: true, results: [], meta: { changes: 1 } }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

function createMarketDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const marketSql = readFileSync(new URL('../../domain-schemas/market.sql', import.meta.url), 'utf8')
  const extract = (pattern: RegExp) => {
    const match = marketSql.match(pattern)
    assert.ok(match, `DDL pattern not found in market.sql: ${pattern}`)
    return match[0]
  }
  db.exec(extract(/CREATE TABLE IF NOT EXISTS canonical_market_daily \([\s\S]*?\n\);/))
  db.exec(extract(/CREATE INDEX IF NOT EXISTS idx_canonical_market_date_stock[\s\S]*?;/))
  db.exec(extract(/CREATE TABLE IF NOT EXISTS finlab_source_sessions_v1 \([\s\S]*?\n\);/))
  db.exec(extract(/CREATE INDEX IF NOT EXISTS idx_finlab_source_sessions_date[\s\S]*?;/))
  return db
}

function createCoreDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const coreSql = readFileSync(new URL('../../domain-schemas/core.sql', import.meta.url), 'utf8')
  const match = coreSql.match(/CREATE TABLE IF NOT EXISTS stocks \([\s\S]*?\n\);/)
  assert.ok(match, 'stocks DDL not found in core.sql')
  db.exec(match[0])
  return db
}

function seedSessions(market: DatabaseSync, dates: string[]) {
  const ins = market.prepare(
    `INSERT INTO finlab_source_sessions_v1 (session_date, source_run_id, positive_close_count, source_checksum, observed_at)
     VALUES (?, 'run-1', 1800, 'chk', '2026-12-23T15:00:00Z')`,
  )
  for (const d of dates) ins.run(d)
}

function seedPrice(
  market: DatabaseSync,
  stockId: string,
  date: string,
  opts: { source?: string; close?: number; volume?: number } = {},
) {
  market.prepare(
    `INSERT INTO canonical_market_daily (stock_id, date, close, volume, source, lineage_json, as_of_date)
     VALUES (?, ?, ?, ?, ?, '{}', ?)`,
  ).run(stockId, date, opts.close ?? 50, opts.volume ?? 10000, opts.source ?? 'finlab.price', date)
}

test('ROTC-to-listed audit: zero drift writes receipt to KV + ops log, sends 0 alerts, and performs 0 mutations', async () => {
  const core = createCoreDb()
  const market = createMarketDb()
  try {
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('7000', '興櫃甲', 'OTC', 'ROTC')`).run()
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('2330', '台積電', 'TWSE', 'TWSE')`).run()
    seedSessions(market, ['2026-12-16', '2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22', '2026-12-23'])
    // 7000 trades only on finlab.rotc_price; 2330 trades on finlab.price (already TWSE).
    seedPrice(market, '7000', '2026-12-23', { source: 'finlab.rotc_price', close: 30, volume: 5000 })
    seedPrice(market, '2330', '2026-12-23', { source: 'finlab.price', close: 1000, volume: 30000 })

    const coreExec: Array<{ sql: string; params: unknown[] }> = []
    const marketExec: Array<{ sql: string; params: unknown[] }> = []
    const kv = new FakeKV()
    const alerts: Array<{ key: string; source: string; msg: string }> = []
    const logs: Array<{ level: string; source: string; msg: string }> = []

    const env = {
      KV: kv,
      DB: wrapSqlite(core, coreExec),
      CORE_DB: wrapSqlite(core, coreExec),
      MARKET_DB: wrapSqlite(market, marketExec),
      OPS_DB: wrapSqlite(core, []),
      MULTI_D1_ACTIVE_DOMAINS: 'core,market,ops',
    } as unknown as Bindings

    const outcome = await auditRotcToListedDrift(env, {
      runId: 'finlab-v4-taxonomy-weekly-20261227-1',
      runDate: '2026-12-27',
      deps: {
        now: () => '2026-12-27T07:05:00.000Z',
        sendOnce: async (_env, key, source, msg) => { alerts.push({ key, source, msg }); return 'discord' },
        writeLog: async (_db, level, source, msg) => { logs.push({ level, source, msg }) },
      },
    })

    assert.equal(outcome.receipt.schema, ROTC_LISTED_AUDIT_SCHEMA)
    assert.equal(outcome.receipt.status, 'ok')
    assert.equal(outcome.receipt.read_only, true)
    assert.equal(outcome.receipt.rotc_checked_count, 1)
    assert.equal(outcome.receipt.drift_count, 0)
    assert.deepEqual(outcome.receipt.symbols, [])
    assert.deepEqual(outcome.receipt.window_sessions, ['2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22', '2026-12-23'])
    assert.equal(outcome.alertResult, 'skipped')
    assert.equal(alerts.length, 0)
    assert.equal(logs.length, 1)
    assert.equal(logs[0].level, 'info')

    // Receipt stored in KV matches returned receipt.
    const stored = await kv.get(ROTC_LISTED_AUDIT_RECEIPT_KEY, 'json') as RotcToListedAuditReceipt
    assert.deepEqual(stored, outcome.receipt)

    // Strictly read-only on stocks and canonical_market_daily.
    assert.ok(coreExec.every((q) => /^\s*SELECT\b/i.test(q.sql)), 'core queries must be read-only SELECT')
    assert.ok(marketExec.every((q) => /^\s*SELECT\b/i.test(q.sql)), 'market queries must be read-only SELECT')

    // EXPLAIN QUERY PLAN: 0 table SCAN on market queries!
    for (const q of marketExec) {
      const plan = market.prepare('EXPLAIN QUERY PLAN ' + q.sql).all(...(q.params as any[]))
        .map((r: any) => String(r.detail)).join('\n')
      assert.doesNotMatch(plan, /\bSCAN\b/, `market query must not SCAN: ${plan}`)
      assert.match(plan, /\bSEARCH\b/, `market query must use index SEARCH: ${plan}`)
    }
  } finally {
    core.close()
    market.close()
  }
})

test('ROTC-to-listed audit: detects drifted ROTC symbols in last 5 sessions, writes receipt, fires alert, and does not mutate stocks', async () => {
  const core = createCoreDb()
  const market = createMarketDb()
  try {
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('8058', '轉上市', 'OTC', 'ROTC')`).run()
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('7869', '轉上櫃', 'OTC', 'ROTC')`).run()
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('7001', '純興櫃', 'OTC', 'ROTC')`).run()
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('7002', '零量股', 'OTC', 'ROTC')`).run()
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market) VALUES ('7003', '舊日股', 'OTC', 'ROTC')`).run()
    core.prepare(`INSERT INTO stocks (symbol, name, market, listing_market, delisted_date) VALUES ('7004', '下市股', 'OTC', 'ROTC', '2026-10-01')`).run()

    seedSessions(market, ['2026-12-16', '2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22', '2026-12-23'])
    // Drifted: 8058 (2 days in window) and 7869 (5 days in window)
    seedPrice(market, '8058', '2026-12-17', { close: 62, volume: 300000 })
    seedPrice(market, '8058', '2026-12-23', { close: 65, volume: 200000 })
    for (const d of ['2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22', '2026-12-23']) {
      seedPrice(market, '7869', d, { close: 156, volume: 8768 })
    }
    // Non-drifted exclusions:
    seedPrice(market, '7001', '2026-12-23', { source: 'finlab.rotc_price', close: 20, volume: 1000 }) // ROTC price table only
    seedPrice(market, '7002', '2026-12-23', { close: 20, volume: 0 }) // zero volume (no trade)
    seedPrice(market, '7003', '2026-12-16', { close: 20, volume: 5000 }) // outside 5-session window (6th session back)
    seedPrice(market, '7004', '2026-12-23', { close: 20, volume: 5000 }) // delisted

    const coreExec: Array<{ sql: string; params: unknown[] }> = []
    const marketExec: Array<{ sql: string; params: unknown[] }> = []
    const kv = new FakeKV()
    const alerts: Array<{ key: string; source: string; msg: string }> = []
    const logs: Array<{ level: string; source: string; msg: string }> = []

    const env = {
      KV: kv,
      DB: wrapSqlite(core, coreExec),
      CORE_DB: wrapSqlite(core, coreExec),
      MARKET_DB: wrapSqlite(market, marketExec),
      OPS_DB: wrapSqlite(core, []),
      MULTI_D1_ACTIVE_DOMAINS: 'core,market,ops',
    } as unknown as Bindings

    const outcome = await auditRotcToListedDrift(env, {
      runId: 'finlab-v4-taxonomy-weekly-20261227-2',
      runDate: '2026-12-27',
      deps: {
        now: () => '2026-12-27T07:06:00.000Z',
        sendOnce: async (_env, key, source, msg) => { alerts.push({ key, source, msg }); return 'discord' },
        writeLog: async (_db, level, source, msg) => { logs.push({ level, source, msg }) },
      },
    })

    assert.equal(outcome.receipt.status, 'drift_detected')
    assert.equal(outcome.receipt.rotc_checked_count, 5) // excludes delisted 7004
    assert.equal(outcome.receipt.drift_count, 2)
    assert.deepEqual(outcome.receipt.symbols, [
      { symbol: '7869', first_recent_date: '2026-12-17', latest_date: '2026-12-23', trading_days: 5 },
      { symbol: '8058', first_recent_date: '2026-12-17', latest_date: '2026-12-23', trading_days: 2 },
    ])
    assert.equal(outcome.alertResult, 'discord')
    assert.equal(alerts.length, 1)
    assert.equal(alerts[0].source, ROTC_LISTED_AUDIT_ALERT_SOURCE)
    assert.match(alerts[0].msg, /7869/)
    assert.match(alerts[0].msg, /8058/)
    assert.match(alerts[0].msg, /唯讀/)
    assert.equal(logs.length, 1)
    assert.equal(logs[0].level, 'warn')

    // Verify stocks table was NOT mutated (read-only guarantee!).
    const rows = core.prepare(`SELECT symbol, listing_market FROM stocks WHERE symbol IN ('8058', '7869') ORDER BY symbol`)
      .all()
      .map((r: any) => ({ symbol: r.symbol, listing_market: r.listing_market }))
    assert.deepEqual(rows, [
      { symbol: '7869', listing_market: 'ROTC' },
      { symbol: '8058', listing_market: 'ROTC' },
    ])
    assert.ok(coreExec.every((q) => /^\s*SELECT\b/i.test(q.sql)))
  } finally {
    core.close()
    market.close()
  }
})

test('ROTC-to-listed audit: chunks >90 ROTC symbols under D1 100-bind limit and fails closed when sessions empty', async () => {
  const core = createCoreDb()
  const market = createMarketDb()
  try {
    seedSessions(market, ['2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22', '2026-12-23'])
    const syms = Array.from({ length: 125 }, (_, i) => String(7100 + i))
    seedPrice(market, '7220', '2026-12-23', { close: 44, volume: 9000 })

    const marketExec: Array<{ sql: string; params: unknown[] }> = []
    const kv = new FakeKV()
    const alerts: string[] = []
    const env = {
      KV: kv,
      DB: wrapSqlite(market, marketExec),
    } as unknown as Bindings

    const outcome = await auditRotcToListedDrift(env, {
      runId: 'chunk-test',
      runDate: '2026-12-27',
      rotcSymbols: syms,
      deps: {
        sendOnce: async (_env, _key, _source, msg) => { alerts.push(msg); return 'discord' },
        writeLog: async () => {},
      },
    })
    assert.equal(outcome.receipt.drift_count, 1)
    assert.equal(outcome.receipt.symbols[0].symbol, '7220')
    assert.equal(alerts.length, 1)
    // Every market query stayed well below D1's 100 bind parameter limit.
    const priceQueries = marketExec.filter((q) => q.sql.includes('canonical_market_daily'))
    assert.equal(priceQueries.length, 2)
    assert.ok(priceQueries.every((q) => q.params.length <= 92))
  } finally {
    core.close()
    market.close()
  }

  // Empty sessions with active ROTC symbols fails closed with error receipt + alert.
  const emptyMarket = createMarketDb()
  try {
    const alerts: string[] = []
    const kv = new FakeKV()
    const outcome = await auditRotcToListedDrift({ KV: kv, DB: wrapSqlite(emptyMarket, []) } as unknown as Bindings, {
      runId: 'empty-sessions',
      runDate: '2026-12-27',
      rotcSymbols: ['8058'],
      deps: {
        sendOnce: async (_env, _key, _source, msg) => { alerts.push(msg); return 'discord' },
        writeLog: async () => {},
      },
    })
    assert.equal(outcome.receipt.status, 'error')
    assert.equal(outcome.receipt.error, 'finlab_source_sessions_empty')
    assert.equal(alerts.length, 1)
    assert.match(formatRotcToListedDriftMessage(outcome.receipt), /週檢異常/)
  } finally {
    emptyMarket.close()
  }
})
