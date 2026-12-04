// L-3a (Wei 2026-12-03): once the 45-day drain has released strategy_decision_log rows, every R1 reader
// and writer stops at the released-date floor: no throw, no zero reset of daily stats, no rewrite of a
// released key, no cold read. Without a floor marker the lifetime behavior is unchanged.
import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { loadReleasedDateFloor, raiseReleasedDateFloorStatement } from './learningReleasedDateFloor'
import {
  assertCanonicalStrategyDecisionGridParity,
  listHistoricalStrategyEvidenceV5Dates,
  materializeStrategyDecisionDailyStats,
  persistStrategyDecisionRows,
  rebuildHistoricalStrategyEvidenceV5,
  repairHistoricalStrategyDecisionGrid,
  type StrategyDecisionLogRow,
} from './strategyLearning'

const FLOOR = '2026-09-21'
const RELEASED = '2026-09-01'
const HOT = '2026-10-01'

function learningDb() {
  const sql = new DatabaseSync(':memory:')
  const dir = new URL('../../domain-migrations/learning/', import.meta.url)
  for (const file of readdirSync(dir).filter((name) => name.endsWith('.sql')).sort()) sql.exec(readFileSync(new URL(file, dir), 'utf8'))
  function prepare(query: string, params: unknown[] = []) {
    return { query, get params() { return params }, bind(...values: unknown[]) { return prepare(query, values) },
      async first() { return sql.prepare(query).get(...(params as any[])) ?? null },
      async all() { return { results: sql.prepare(query).all(...(params as any[])) } },
      async run() { const r = sql.prepare(query).run(...(params as any[])); return { success: true, meta: { changes: Number(r.changes) } } } }
  }
  const db = { prepare, async batch(statements: any[]) {
    sql.exec('BEGIN')
    try {
      const out = statements.map((s) => {
        const q = sql.prepare(s.query)
        return { results: q.columns().length ? q.all(...s.params) : (q.run(...s.params), []) }
      })
      sql.exec('COMMIT')
      return out
    } catch (error) { if (sql.isTransaction) sql.exec('ROLLBACK'); throw error }
  } } as unknown as D1Database
  return { sql, db }
}

function decisionRow(date: string, symbol = '2330'): StrategyDecisionLogRow {
  return { decision_id: `d-${date}-${symbol}`, date, symbol, name: null, strategy_id: 's1', strategy_version: 'v1',
    strategy_status: 'production' as StrategyDecisionLogRow['strategy_status'], alpha_bucket: 'core', evaluable: 1,
    evaluability_status: 'EVALUABLE', unavailable_reason: null, evaluation_contract_version: 'strategy-evaluation-v2',
    matched: 1, match_score: 0.5, reason_code: 'strategy_spec_matched', context_json: '{}', evidence_json: '{}',
    created_at: `${date}T13:00:00Z` }
}

function readyRun(sql: DatabaseSync, date: string) {
  sql.prepare(`INSERT INTO strategy_label_matrix_runs_v4(producer_run_id,signal_date,status,reference_candidate_count,strategy_count,
    expected_cell_count,persisted_cell_count,strategy_registry_checksum,labeler_version,reference_contract_version)
    VALUES(?,?,'ready',1,1,1,1,'c','l','selection-reference-snapshot-v3')`).run(`run-${date}`, date)
}

async function release(db: D1Database, floor = FLOOR) {
  await db.batch([raiseReleasedDateFloorStatement(db, floor, { checksum: 'sha', rowCount: 250 })])
}

test('no floor marker: decision_log readers keep their lifetime behavior', async () => {
  const { sql, db } = learningDb()
  try {
    assert.equal(await loadReleasedDateFloor(db), null)
    sql.prepare(`INSERT INTO strategy_learning_daily_stats(date,strategy_id,strategy_version,decisions,decision_contract_version)
      VALUES(?,'s1','v1',5,'strategy-evaluation-v2')`).run(RELEASED)
    // No decision rows on that date: the existing recount resets the stats (unchanged before any drain).
    assert.equal(await materializeStrategyDecisionDailyStats(db, RELEASED), 0)
    assert.equal((sql.prepare('SELECT decisions FROM strategy_learning_daily_stats WHERE date=?').get(RELEASED) as any).decisions, 0)
    await assert.rejects(repairHistoricalStrategyDecisionGrid(db, { date: RELEASED, canonicalProducerRunId: 'run' }),
      /historical_strategy_decision_source_grid_invalid/)
    readyRun(sql, RELEASED)
    readyRun(sql, HOT)
    const runs = async () => ({ [RELEASED]: `run-${RELEASED}`, [HOT]: `run-${HOT}` })
    assert.deepEqual(await listHistoricalStrategyEvidenceV5Dates(db, { asOfDate: '2026-11-05', maxDates: 5, resolveCanonicalScreenerRunIds: runs }),
      [RELEASED, HOT])
  } finally { sql.close() }
})

test('released floor: daily stats, grid repair, parity and V5 rebuild stop at the floor without throwing', async () => {
  const { sql, db } = learningDb()
  try {
    await release(db)
    assert.equal(await loadReleasedDateFloor(db), FLOOR)
    // Daily stats of a released date are the lifetime record (heads sum them): never recounted to zero.
    sql.prepare(`INSERT INTO strategy_learning_daily_stats(date,strategy_id,strategy_version,decisions,evaluable_decisions,matched,decision_contract_version)
      VALUES(?,'s1','v1',5,4,2,'strategy-evaluation-v2')`).run(RELEASED)
    assert.equal(await materializeStrategyDecisionDailyStats(db, RELEASED), 0)
    assert.deepEqual({ ...sql.prepare('SELECT decisions, evaluable_decisions, matched FROM strategy_learning_daily_stats WHERE date=?').get(RELEASED) },
      { decisions: 5, evaluable_decisions: 4, matched: 2 })
    // A hot date still recounts from the hot rows.
    await persistStrategyDecisionRows(db, [decisionRow(HOT)])
    assert.equal(await materializeStrategyDecisionDailyStats(db, HOT), 1)
    assert.equal((sql.prepare('SELECT decisions FROM strategy_learning_daily_stats WHERE date=?').get(HOT) as any).decisions, 1)

    // Repair and parity of a released date: no read of matrix-vs-log (the matrix outlives the log), no write.
    const repaired = await repairHistoricalStrategyDecisionGrid(db, { date: RELEASED, canonicalProducerRunId: 'run' })
    assert.equal(repaired.releasedBeforeHotFloor, true)
    assert.equal(repaired.persistedRows, 0)
    const parity = await assertCanonicalStrategyDecisionGridParity(db, { date: RELEASED, canonicalProducerRunId: 'run' })
    assert.equal(parity.releasedBeforeHotFloor, true)
    assert.equal(parity.mismatchRows, 0)
    // Hot dates keep the existing fail-closed checks.
    await assert.rejects(repairHistoricalStrategyDecisionGrid(db, { date: HOT, canonicalProducerRunId: 'run' }),
      /historical_strategy_decision_source_grid_invalid/)
    await assert.rejects(assertCanonicalStrategyDecisionGridParity(db, { date: HOT, canonicalProducerRunId: 'run' }),
      /strategy_decision_canonical_matrix_not_ready/)

    // V5 frontier starts at the floor; a released priority date is not rebuilt; a stale caller list is filtered.
    readyRun(sql, RELEASED)
    readyRun(sql, HOT)
    const runs = async () => ({ [RELEASED]: `run-${RELEASED}`, [HOT]: `run-${HOT}` })
    assert.deepEqual(await listHistoricalStrategyEvidenceV5Dates(db, { asOfDate: '2026-11-05', maxDates: 5, resolveCanonicalScreenerRunIds: runs }), [HOT])
    assert.deepEqual(await listHistoricalStrategyEvidenceV5Dates(db, { asOfDate: '2026-11-05', priorityOnly: true,
      priorityDate: RELEASED, resolveCanonicalScreenerRunIds: runs }), [])
    const rebuilt = await rebuildHistoricalStrategyEvidenceV5(db, { asOfDate: '2026-11-05', candidateDates: [RELEASED],
      resolveCanonicalScreenerRunIds: runs })
    assert.equal(rebuilt.attemptedDates, 0)
    assert.equal((sql.prepare('SELECT COUNT(*) n FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date=?').get(RELEASED) as any).n, 0)
  } finally { sql.close() }
})

test('released floor: the decision writer refuses released dates before any artifact or row; 0079 backs it up', async () => {
  const { sql, db } = learningDb()
  try {
    await release(db)
    await assert.rejects(persistStrategyDecisionRows(db, [decisionRow(HOT, '2317'), decisionRow(RELEASED)]),
      new RegExp(`strategy_decision_log_date_released:${RELEASED}:${FLOOR}`))
    assert.equal((sql.prepare('SELECT COUNT(*) n FROM strategy_decision_log').get() as any).n, 0)
    assert.equal(await persistStrategyDecisionRows(db, [decisionRow(FLOOR)]), 1)
    // A writer that bypasses the code guard (repair INSERT ... SELECT, manual SQL) hits the trigger.
    assert.throws(() => sql.prepare(`INSERT INTO strategy_decision_log(decision_id,date,symbol,strategy_id,strategy_version,strategy_status,
      alpha_bucket,reason_code) VALUES('x',?,'2330','s1','v1','production','core','ok')`).run(RELEASED), /retention_decision_log_released_date/)
    // The floor only rises.
    await release(db, '2026-09-10')
    assert.equal(await loadReleasedDateFloor(db), FLOOR)
    await release(db, '2026-10-02')
    assert.equal(await loadReleasedDateFloor(db), '2026-10-02')
  } finally { sql.close() }
})

test('daily stats: a drain chunk that commits between the floor check and the write leaves the stats untouched', async () => {
  const { sql, db } = learningDb()
  try {
    await persistStrategyDecisionRows(db, [decisionRow(RELEASED, '2330'), decisionRow(RELEASED, '2317'), decisionRow(HOT)])
    sql.prepare(`INSERT INTO strategy_learning_daily_stats(date,strategy_id,strategy_version,decisions,evaluable_decisions,matched,decision_contract_version)
      VALUES(?,'s1','v1',5,4,2,'strategy-evaluation-v2')`).run(RELEASED)
    // The chunk lands after the pre-check and the COUNT (which saw 2 rows), before the reset + upsert batch:
    // it deletes one row of the day and raises the floor in its own transaction, as retentionSourceRelease does.
    const batch = db.batch.bind(db)
    let raced = false
    ;(db as any).batch = async (statements: any[]) => {
      if (!raced) {
        raced = true
        sql.prepare(`DELETE FROM strategy_decision_log WHERE date=? AND symbol='2317'`).run(RELEASED)
        await batch([raiseReleasedDateFloorStatement(db, FLOOR, { checksum: 'sha', rowCount: 1 })])
      }
      return batch(statements)
    }
    assert.equal(await materializeStrategyDecisionDailyStats(db, RELEASED), 1)
    assert.ok(raced)
    assert.deepEqual({ ...sql.prepare('SELECT decisions, evaluable_decisions, matched FROM strategy_learning_daily_stats WHERE date=?').get(RELEASED) },
      { decisions: 5, evaluable_decisions: 4, matched: 2 }, 'no partial count and no reset after the floor moved')
    // A hot date under the same guarded statements still recounts.
    assert.equal(await materializeStrategyDecisionDailyStats(db, HOT), 1)
    assert.equal((sql.prepare('SELECT decisions FROM strategy_learning_daily_stats WHERE date=?').get(HOT) as any).decisions, 1)
  } finally { sql.close() }
})
