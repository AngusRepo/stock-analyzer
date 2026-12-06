import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'

// GET /paper/pending-buys loads execution previews on every poll. On 2026-12-04 both branches of
// this query searched idx_paper_execution_events_account_created (account_id=1 is the whole table):
// ~337K rows and ~4.9 s per call. PAPER_DB then answered "D1 DB is overloaded" to intraday-check at
// 09:01 and 09:31. `+account_id` keeps the planner on the trade_date index (prod: 2,481 rows, 5 ms).
const schema = readFileSync('domain-schemas/paper.sql', 'utf8')
const source = readFileSync('src/lib/pendingBuyExecutionPreview.ts', 'utf8')
const DATE_INDEX = 'idx_paper_execution_events_date'

// Taken from the source so the test cannot drift from the query production runs.
const match = source.match(/prepare\(`\s*(WITH candidate_events AS[\s\S]*?ORDER BY id ASC)\s*`\)/)
assert.ok(match)
const SQL = match[1].replaceAll('${placeholders}', '?,?')
const PARAMS = [1, '2026-12-04', '2330', '2317', 1, '2026-12-04', '2330', '2317']

function openDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const table = schema.match(/CREATE TABLE IF NOT EXISTS paper_execution_events \([\s\S]*?\n\);/)
  assert.ok(table)
  db.exec(table[0])
  for (const [ddl] of schema.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS \w+\s+ON paper_execution_events\b[^;]*;/g)) db.exec(ddl)
  return db
}

test('both preview branches filter account_id without letting it pick the index', () => {
  const filters = SQL.match(/WHERE \+?account_id\s*=\s*(?:\?|CAST\(\? AS INTEGER\))/g) ?? []
  assert.equal(filters.length, 2, SQL)
  for (const filter of filters) assert.match(filter, /^WHERE \+account_id/, filter)
})

test('both preview branches search the trade_date index, never an account index', () => {
  const plan = openDb().prepare('EXPLAIN QUERY PLAN ' + SQL).all(...PARAMS)
    .map((row) => String((row as { detail: string }).detail))
  const searches = plan.filter((detail) => /paper_execution_events/.test(detail))
  assert.equal(searches.length, 2, plan.join(' | '))
  for (const detail of searches) {
    assert.match(detail, new RegExp(`SEARCH paper_execution_events USING INDEX ${DATE_INDEX} \\(trade_date=\\?`), detail)
  }
  assert.doesNotMatch(plan.join(' | '), /idx_paper_execution_events_account_|\bSCAN paper_execution_events\b/)
})

test('the preview still returns the latest blocker and OR15 rows for the account and day', () => {
  const db = openDb()
  const insert = db.prepare(`INSERT INTO paper_execution_events (account_id, trade_date, symbol, event_type, source, status, reason, detail_json)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
  insert.run(1, '2026-12-04', '2330', 'paper_order', 'intraday_check', 'blocked', 'cash_limit', '{}')
  insert.run(1, '2026-12-04', '2330', 'intraday_technical_decision', 'or15_vwap_entry_v1', 'waiting', 'or15', '{}')
  insert.run(1, '2026-12-03', '2317', 'paper_order', 'intraday_check', 'blocked', 'old_day', '{}')
  insert.run(2, '2026-12-04', '2317', 'paper_order', 'intraday_check', 'blocked', 'other_account', '{}')
  const rows = db.prepare(SQL).all(...PARAMS) as Array<{ symbol: string; kind: string; reason: string }>
  assert.deepEqual(rows.map((row) => [row.symbol, row.kind, row.reason]), [['2330', 'blocker', 'cash_limit'], ['2330', 'or15', 'or15']])
  // `+account_id` has no INTEGER affinity; the CAST keeps a string-bound account id matching.
  const stringBound = db.prepare(SQL).all('1', '2026-12-04', '2330', '2317', '1', '2026-12-04', '2330', '2317')
  assert.equal(stringBound.length, 2)
})
