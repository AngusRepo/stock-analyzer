import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { MARKET_BREADTH_PAIRS_SQL } from './updateOrchestrator'

const schema = readFileSync('domain-schemas/market.sql', 'utf8')

function marketDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(schema)
  return db
}

function plan(db: DatabaseSync, sql: string, ...binds: string[]): string {
  return db.prepare('EXPLAIN QUERY PLAN ' + sql).all(...binds).map(row => String(row.detail)).join('\n')
}

// The pre-2026-12 statement: MAX(prev.date) per stock, then a stock_id-only rejoin.
const FORMER_BREADTH_SQL = `
  WITH current_prices AS (
    SELECT stock_id, date, close, source FROM canonical_market_daily
     WHERE date = ? AND source IN ('finlab.price', 'finlab.rotc_price') AND close IS NOT NULL AND close > 0
  ), prev_dates AS (
    SELECT cur.stock_id, MAX(prev.date) AS prev_date FROM current_prices cur
      JOIN canonical_market_daily prev ON prev.stock_id = cur.stock_id AND prev.date < cur.date
       AND prev.source IN ('finlab.price', 'finlab.rotc_price') AND prev.close IS NOT NULL AND prev.close > 0
     GROUP BY cur.stock_id
  )
  SELECT cur.stock_id, cur.close, cur.source, prev.close AS prev_close
    FROM current_prices cur JOIN prev_dates pd ON pd.stock_id = cur.stock_id
    JOIN canonical_market_daily prev ON prev.stock_id = pd.stock_id AND prev.date = pd.prev_date
     AND prev.source IN ('finlab.price', 'finlab.rotc_price')`

test('market breadth pairs seek each previous session and return the former pairs', () => {
  const db = marketDb()
  try {
    const put = db.prepare(`INSERT INTO canonical_market_daily(stock_id,date,close,source,lineage_json,as_of_date)
      VALUES(?,?,?,?,'{}',?)`)
    const dates = ['2026-11-20', '2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27']
    for (let s = 0; s < 60; s++) {
      const id = String(1100 + s)
      dates.forEach((date, i) => {
        if (s % 5 === 1 && i === 4) return // suspended the session before: pairs with an older close
        const close = s % 7 === 2 && i === 4 ? 0 : s % 11 === 3 && i === 3 ? null : 10 + ((s * 3 + i) % 5)
        put.run(id, date, close, s % 4 === 3 ? 'finlab.rotc_price' : 'finlab.price', date)
        if (s % 9 === 4) put.run(id, date, close == null ? null : close + 1, 'twse.other', date) // never paired
        if (s % 13 === 6) put.run(id, date, close, s % 4 === 3 ? 'finlab.price' : 'finlab.rotc_price', date) // both FinLab sources
      })
    }
    put.run('9999', '2026-11-27', 12, 'finlab.price', '2026-11-27') // listed today: no previous close
    for (const date of [...dates, '2026-11-28']) {
      const sort = (rows: any[]) => rows.map(r => JSON.stringify(r)).sort()
      assert.deepEqual(sort(db.prepare(MARKET_BREADTH_PAIRS_SQL).all(date)), sort(db.prepare(FORMER_BREADTH_SQL).all(date)), date)
    }
    assert(db.prepare(MARKET_BREADTH_PAIRS_SQL).all('2026-11-27').length > 50)
    const detail = plan(db, MARKET_BREADTH_PAIRS_SQL, '2026-11-27')
    assert.doesNotMatch(detail, /\bSCAN\b/)
    assert.match(detail, /SEARCH canonical_market_daily USING INDEX idx_canonical_market_date_stock \(date=\?\)/)
    assert.match(detail, /SEARCH prev USING INDEX sqlite_autoindex_canonical_market_daily_1 \(stock_id=\? AND date<\?\)/)
    assert.match(detail, /SEARCH prev USING INDEX sqlite_autoindex_canonical_market_daily_1 \(stock_id=\? AND date=\? AND source=\?\)/)
  } finally { db.close() }
})

test('market migration 0013 lets the monthly_revenue latest-month count seek by date', () => {
  const index = /CREATE INDEX IF NOT EXISTS idx_monthly_revenue_date_stock[^;]*;/
  assert.match(schema, index)
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(schema.replace(index, ''))
    const latestMonth = `SELECT (SELECT MAX(date) FROM monthly_revenue) AS latest_date,
      (SELECT COUNT(*) FROM monthly_revenue WHERE date = (SELECT MAX(date) FROM monthly_revenue)) AS row_count`
    assert.match(plan(db, latestMonth), /SCAN monthly_revenue/)
    db.exec(readFileSync('domain-migrations/market/0013_monthly_revenue_date_index.sql', 'utf8'))
    const detail = plan(db, latestMonth)
    assert.doesNotMatch(detail, /SCAN monthly_revenue/)
    assert.match(detail, /SEARCH monthly_revenue USING COVERING INDEX idx_monthly_revenue_date_stock \(date=\?\)/)
    assert.equal(detail.match(/SEARCH monthly_revenue USING COVERING INDEX idx_monthly_revenue_date_stock$/gm)?.length, 2)
  } finally { db.close() }
})
