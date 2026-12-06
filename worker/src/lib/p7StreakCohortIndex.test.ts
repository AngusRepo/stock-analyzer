import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { P7_POOL_COVERAGE_SQL, P7_R33_COHORT_SQL, P7_VERIFIED_AS_OF_SQL, P7_VERIFIED_PROBE_SQL } from './riskChecks/p7Streak'
import { P7_ARTIFACT_A, P7_LABEL, r33Forecast } from './p7R33Fixture.testSupport'

// P7 runs on every intraday risk check (~270 a day). Unpinned, the planner walked
// idx_predictions_verification_label: every model's verified v4 row (~290k reads per call,
// 2026-11-12). Pinned to the model index with a verified_at lower bound it reads the verified
// ensemble rows of the lookback window only; the per-tick probe reads one index entry.
const schema = readFileSync('domain-schemas/learning.sql', 'utf8')

function openDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(schema.match(/CREATE TABLE IF NOT EXISTS predictions \([\s\S]*?\n\);/)![0])
  for (const index of schema.matchAll(/CREATE INDEX IF NOT EXISTS \w+\s+ON predictions\([^;]*\);/g)) db.exec(index[0])
  return db
}

const unpinned = (sql: string) => sql.replace(/ INDEXED BY \w+/g, '')
const binds = (since: string, now: string, today: string) => [since, now, now, today, today]
const day = (offset: number) => new Date(Date.UTC(2026, 10, 14) + offset * 86400000).toISOString().slice(0, 10)

function seed(db: DatabaseSync) {
  const insert = db.prepare(`INSERT INTO predictions(stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,
    verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data) VALUES(?,?,?,?,?,?,?,?,?,?)`)
  let seedValue = 7
  const next = () => (seedValue = (seedValue * 1103515245 + 12345) % 2147483648) / 2147483648
  for (let d = -220; d <= 2; d++) {
    if (new Date(day(d) + 'T00:00:00Z').getUTCDay() % 6 === 0) continue
    const date = day(d), end = day(d + 7), known = day(d + 7), verified = `${known} 06:21:00`
    for (let stock = 1; stock <= 8; stock++) {
      const eh = next() / 50 - 0.01, r = next() / 10 - 0.05
      insert.run(stock, 'ensemble', date, `${date} 06:00:00`, verified, r, P7_LABEL, end, known, r33Forecast({ eh }))
      // A later regeneration of the same stock/date wins; an equal generated_at falls to the higher id.
      if (stock % 3 === 0) insert.run(stock, 'ensemble', date, `${date} 07:00:00`, verified, -r, P7_LABEL, end, known, r33Forecast({ eh: -eh }))
      if (stock === 4) insert.run(stock, 'ensemble', date, `${date} 06:00:00`, verified, 0.2, P7_LABEL, end, known, r33Forecast({ eh: 0.03 }))
      // Other models with the same payload only exist on the old index path.
      insert.run(stock, 'LightGBM', date, `${date} 06:00:00`, verified, 0.3, P7_LABEL, end, known, r33Forecast({ eh: 0.03 }))
    }
    // Each filter in turn: none of these rows may count.
    const r = (stock: number, extra: Partial<Record<string, unknown>>) => {
      const row: Record<string, unknown> = { model: 'ensemble', generated: `${date} 06:00:00`, verified, ret: 0.5, label: LABEL_OK, end, known,
        forecast: r33Forecast({ eh: 0.03 }), ...extra }
      insert.run(stock, row.model as string, date, row.generated as string, row.verified as string | null, row.ret as number | null,
        row.label as string | null, row.end as string | null, row.known as string | null, row.forecast as string | null)
    }
    if (d % 5 === 0) r(10, { ret: null })
    if (d % 4 === 0) r(12, { verified: null })
    if (d % 6 === 0) r(13, { verified: '2026-11-14T03:00:00Z' }) // after "now"
    if (d % 3 === 0) r(14, { generated: '2026-11-14 03:00:00' })
    if (d % 8 === 0) r(15, { known: day(9), end: day(9) })
    if (d % 9 === 0) r(16, { end: date })
    if (d % 2 === 0) r(17, { forecast: '{not json' })
    if (d % 10 === 0) r(18, { forecast: r33Forecast({ eh: 0.03, semantic: 'active8-equal-weight' }) })
    if (d % 11 === 0) r(19, { forecast: r33Forecast({ eh: 0.03, horizon: 4 }) })
    if (d % 12 === 0) r(20, { forecast: r33Forecast({ eh: 0.03, signalSchema: 'other' }) })
    if (d % 13 === 0) r(21, { label: 'next-session-v3' })
    if (d % 14 === 0) r(22, { label: null })
    if (d % 15 === 0) r(23, { model: 'ensemble_v2' })
    if (d % 7 === 0) r(24, { forecast: r33Forecast({ eh: 0.03, role: 'held' }) })
    if (d % 16 === 0) r(25, { forecast: r33Forecast({ eh: null }) })
    if (d % 17 === 0) r(26, { forecast: r33Forecast({ eh: 0.03, cost: 0 }) })
  }
}
const LABEL_OK = P7_LABEL

test('the pinned P7 cohort read returns the same cohorts as the unpinned one', () => {
  const db = openDb()
  try {
    seed(db)
    let compared = 0
    for (const [since, now, today] of [
      ['2026-08-31', '2026-11-14T02:00:00.000Z', '2026-11-14'],
      ['2026-08-31', '2026-11-14T05:30:00.000Z', '2026-11-14'],
      ['2026-01-01', '2026-11-14T02:00:00.000Z', '2026-11-14'], // > LIMIT 100 dates: the cut-off date set is compared too
      ['2026-07-18', '2026-10-01T02:00:00.000Z', '2026-10-01'],
      ['2026-01-16', '2026-04-01T02:00:00.000Z', '2026-04-01'], // before every row
    ]) {
      const legacy = db.prepare(unpinned(P7_R33_COHORT_SQL)).all(...binds(since, now, today))
      const pinned = db.prepare(P7_R33_COHORT_SQL).all(...binds(since, now, today))
      assert.deepEqual(pinned, legacy, now)
      compared += legacy.length
      if (since === '2026-01-01') assert.equal(legacy.length, 100)
      for (const row of pinned as any[]) assert.equal(row.artifacts, P7_ARTIFACT_A)
    }
    assert.ok(compared > 200)
    for (const date of [day(-10), day(-30)])
      assert.deepEqual(db.prepare(P7_POOL_COVERAGE_SQL).get(date, '2026-11-14T02:00:00.000Z'), db.prepare(unpinned(P7_POOL_COVERAGE_SQL)).get(date, '2026-11-14T02:00:00.000Z'))
    assert.deepEqual(db.prepare(P7_VERIFIED_PROBE_SQL).get(), db.prepare(unpinned(P7_VERIFIED_PROBE_SQL)).get())
  } finally {
    db.close()
  }
})

test('every P7 read seeks an index of predictions; none scans it', () => {
  const db = openDb()
  try {
    const plan = (sql: string, ...args: unknown[]) => db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...args as any[]).map((row) => String(row.detail))
    const cohorts = plan(P7_R33_COHORT_SQL, ...binds('2026-08-31', '2026-11-14T02:00:00.000Z', '2026-11-14'))
    assert.ok(cohorts.includes('SEARCH predictions USING INDEX idx_pred_model_verified_date (model_name=? AND verified_at>?)'), cohorts.join(' | '))
    const coverage = plan(P7_POOL_COVERAGE_SQL, '2026-11-20', '2026-11-14T02:00:00.000Z')
    assert.ok(coverage.some((d) => /^SEARCH predictions USING (COVERING )?INDEX idx_pred_date_model_stock \(prediction_date=\? AND model_name=\?\)/.test(d)), coverage.join(' | '))
    const probe = plan(P7_VERIFIED_PROBE_SQL)
    assert.ok(probe.some((d) => /^SEARCH predictions USING COVERING INDEX idx_pred_model_verified_date \(model_name=\?\)/.test(d)), probe.join(' | '))
    const asOf = plan(P7_VERIFIED_AS_OF_SQL, '2026-08-31', '2026-11-14T02:00:00.000Z')
    assert.ok(asOf.some((d) => /^SEARCH predictions USING COVERING INDEX idx_pred_model_verified_date \(model_name=\? AND verified_at>\?\)/.test(d)), asOf.join(' | '))
    for (const detail of [...cohorts, ...coverage, ...probe, ...asOf])
      assert.ok(!/^SCAN predictions|idx_predictions_verification_label/.test(detail), detail)
  } finally {
    db.close()
  }
})
