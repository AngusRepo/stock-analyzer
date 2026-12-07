import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'

// The intraday exit task looks up the latest OR15 holding advisory once per OR15 holding with advice.
// On 2026-12-04 prod planned it on idx_paper_execution_events_account_created (account_id=1 is the
// whole table, ~337K rows per call). `+account_id` moves it to a symbol or trade_date index.
const schema = readFileSync('domain-schemas/paper.sql', 'utf8')
const source = readFileSync('src/lib/paperExitTasks.ts', 'utf8')

// Taken from the source so the test cannot drift from the query production runs.
const match = source.match(/prepare\(`\s*(SELECT detail_json FROM paper_execution_events[\s\S]*?source='or15_vwap_holding_v1'[\s\S]*?LIMIT 1)\s*`\)/)
assert.ok(match)
const SQL = match[1]
const PARAMS = [1, '2026-12-04', '2330']

function openDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  const table = schema.match(/CREATE TABLE IF NOT EXISTS paper_execution_events \([\s\S]*?\n\);/)
  assert.ok(table)
  db.exec(table[0])
  for (const [ddl] of schema.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS \w+\s+ON paper_execution_events\b[^;]*;/g)) db.exec(ddl)
  return db
}

test('the OR15 holding lookup filters account_id without letting it pick the index', () => {
  assert.match(SQL, /WHERE \+account_id=CAST\(\? AS INTEGER\) AND trade_date=\? AND symbol=\?/)
})

test('the OR15 holding lookup searches a symbol or trade_date index, never an account index', () => {
  const plan = openDb().prepare('EXPLAIN QUERY PLAN ' + SQL).all(...PARAMS)
    .map((row) => String((row as { detail: string }).detail))
  const search = plan.find((detail) => /paper_execution_events/.test(detail)) ?? ''
  assert.match(search, /^SEARCH paper_execution_events USING INDEX idx_paper_execution_events_(symbol \(symbol=\?|date \(trade_date=\?)/, plan.join(' | '))
  assert.doesNotMatch(plan.join(' | '), /idx_paper_execution_events_account_|\bSCAN paper_execution_events\b/)
})

test('the OR15 holding lookup still returns the latest advisory for the account, day and symbol', () => {
  const db = openDb()
  const insert = db.prepare(`INSERT INTO paper_execution_events (account_id, trade_date, symbol, event_type, source, status, reason, detail_json)
    VALUES (?, ?, ?, 'intraday_technical_decision', ?, 'advisory', 'or15', ?)`)
  insert.run(1, '2026-12-04', '2330', 'or15_vwap_holding_v1', '{"barCloseMs":1}')
  insert.run(1, '2026-12-04', '2330', 'or15_vwap_holding_v1', '{"barCloseMs":2}')
  insert.run(1, '2026-12-04', '2330', 'or15_vwap_entry_v1', '{"barCloseMs":3}')
  insert.run(1, '2026-12-03', '2330', 'or15_vwap_holding_v1', '{"barCloseMs":4}')
  insert.run(2, '2026-12-04', '2330', 'or15_vwap_holding_v1', '{"barCloseMs":5}')
  insert.run(1, '2026-12-04', '2317', 'or15_vwap_holding_v1', '{"barCloseMs":6}')
  const row = db.prepare(SQL).get(...PARAMS) as { detail_json: string }
  assert.equal(row.detail_json, '{"barCloseMs":2}')
  // `+account_id` has no INTEGER affinity; the CAST keeps a string-bound account id matching.
  const stringBound = db.prepare(SQL).get('1', '2026-12-04', '2330') as { detail_json: string }
  assert.equal(stringBound.detail_json, '{"barCloseMs":2}')
})
