import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { priceHorizonSessionsSql } from './priceHorizonProjection'

// The pre-2026-11-30 statement: a DISTINCT CTE over the PRIMARY KEY column.
const formerSql = (exitOffset: number) => `
  WITH source_sessions AS (SELECT DISTINCT session_date FROM finlab_source_sessions_v1), horizons AS (
    SELECT s.session_date AS signal_date,
           (SELECT e.session_date FROM source_sessions e
             WHERE e.session_date > s.session_date ORDER BY e.session_date LIMIT 1) AS entry_date,
           (SELECT x.session_date FROM source_sessions x
             WHERE x.session_date > s.session_date ORDER BY x.session_date LIMIT 1 OFFSET ${exitOffset}) AS exit_date
      FROM source_sessions s
     WHERE s.session_date >= ? AND s.session_date <= ?
  )
  SELECT signal_date, entry_date, exit_date
    FROM horizons
   WHERE entry_date IS NOT NULL AND exit_date IS NOT NULL AND exit_date <= ?
   ORDER BY signal_date DESC
   LIMIT ?`

test('price horizon sessions read the session index and return the former rows', () => {
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(readFileSync('domain-migrations/market/0007_finlab_source_sessions.sql', 'utf8'))
    const put = db.prepare('INSERT INTO finlab_source_sessions_v1 VALUES (?, ?, 100, ?, ?)')
    for (let i = 0; i < 300; i++) {
      if (i % 7 === 5 || i % 7 === 6) continue // weekends, plus the gaps they leave
      const day = new Date(Date.UTC(2026, 0, 1 + i)).toISOString().slice(0, 10)
      put.run(day, `run-${i}`, `sum-${i}`, day)
    }
    for (const exitOffset of [0, 4, 9, 19]) {
      for (const binds of [['2026-02-01', '2026-09-30', '2026-09-30', 500], ['2026-03-01', '2026-06-30', '2026-07-03', 7], ['2027-01-01', '2027-02-01', '2027-03-01', 10]] as const) {
        assert.deepEqual(db.prepare(priceHorizonSessionsSql(exitOffset)).all(...binds), db.prepare(formerSql(exitOffset)).all(...binds))
      }
      const plan = db.prepare('EXPLAIN QUERY PLAN ' + priceHorizonSessionsSql(exitOffset))
        .all('2026-02-01', '2026-09-30', '2026-09-30', 500).map(row => String(row.detail)).join('\n')
      assert.doesNotMatch(plan, /\bSCAN\b/)
      assert.match(plan, /SEARCH s USING COVERING INDEX \w+ \(session_date>\? AND session_date<\?\)/)
      assert.match(plan, /SEARCH x USING COVERING INDEX \w+ \(session_date>\?\)/)
    }
    assert.throws(() => priceHorizonSessionsSql(-1), /price_horizon_exit_offset_invalid/)
  } finally { db.close() }
})
