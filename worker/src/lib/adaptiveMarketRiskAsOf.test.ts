import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { MARKET_RISK_ON_OR_BEFORE_SQL, readMarketRiskOnOrBefore } from './adaptiveEngine'

const ROWS: Array<[string, number, string]> = [
  ['2026-11-03', 71, 'red'],
  ['2026-11-06', 86, 'black'],
  ['2026-11-09', 79, 'red'],
  ['2026-12-01', 51, 'orange'],
]
const LEGACY_LATEST_SQL = 'SELECT date, risk_score, risk_level FROM market_risk ORDER BY date DESC LIMIT 1'

function coreDb(rows = ROWS) {
  const sql = new DatabaseSync(':memory:')
  sql.exec(`CREATE TABLE market_risk (id INTEGER PRIMARY KEY AUTOINCREMENT, date TEXT NOT NULL UNIQUE,
    risk_score INTEGER, risk_level TEXT, calculated_at TEXT NOT NULL DEFAULT (datetime('now')));
    CREATE INDEX idx_market_risk_date ON market_risk(date);`)
  for (const row of rows) sql.prepare('INSERT INTO market_risk(date,risk_score,risk_level) VALUES(?,?,?)').run(...row)
  const db = { prepare(query: string) {
    let args: unknown[] = []
    return { bind(...next: unknown[]) { args = next; return this },
      async first() { return sql.prepare(query).get(...(args as any[])) ?? null } }
  } } as unknown as D1Database
  return { sql, db }
}

test('past asOfDate reads the as-of row, not the latest', async () => {
  const { db } = coreDb()
  assert.deepEqual({ ...await readMarketRiskOnOrBefore(db, '2026-11-04') }, { date: '2026-11-03', risk_score: 71, risk_level: 'red' })
  assert.deepEqual({ ...await readMarketRiskOnOrBefore(db, '2026-11-06') }, { date: '2026-11-06', risk_score: 86, risk_level: 'black' })
  assert.deepEqual({ ...await readMarketRiskOnOrBefore(db, '2026-11-30') }, { date: '2026-11-09', risk_score: 79, risk_level: 'red' })
})

test('no row on or before asOfDate returns null even when later rows exist', async () => {
  const { db } = coreDb()
  assert.equal(await readMarketRiskOnOrBefore(db, '2026-11-02'), null)
  assert.equal(await readMarketRiskOnOrBefore(coreDb([]).db, '2026-12-02'), null)
})

test('daily path: asOfDate at or after the newest row returns exactly the legacy latest row', async () => {
  const { sql, db } = coreDb()
  const legacy = sql.prepare(LEGACY_LATEST_SQL).get()
  for (const today of ['2026-12-01', '2026-12-02', '2026-12-07', '2027-01-04']) {
    assert.deepEqual(await readMarketRiskOnOrBefore(db, today), legacy, today)
  }
})

test('as-of read seeks the date index instead of scanning', () => {
  const { sql } = coreDb()
  const plan = sql.prepare(`EXPLAIN QUERY PLAN ${MARKET_RISK_ON_OR_BEFORE_SQL}`).all('2026-11-04')
    .map((row: any) => String(row.detail)).join(' | ')
  assert.match(plan, /SEARCH market_risk USING (COVERING )?INDEX (idx_market_risk_date|sqlite_autoindex_market_risk_1) \(date<\?\)/)
  assert.doesNotMatch(plan, /SCAN/)
})
