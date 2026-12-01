import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import {
  blockedWriteWindow,
  buildInsertBatches,
  insertBatchSql,
  parityMismatchDates,
  planChecksum,
  planUniverseBackfill,
  rollbackDeleteSql,
  toUniverseRow,
} from './screener_funnel_universe_backfill'

const RUN = "screener-v2-1-'x"
const DATE = '2026-11-23'
const RUN_CREATED = '2026-11-23 14:05:09'
const universe = (symbol: string, decision = 'pass', extra: Record<string, unknown> = {}) => ({
  symbol, stage: 'universe', decision, reasonCode: decision === 'pass' ? 'l0_l05_capacity_passed' : 'zero_volume',
  evidence: { close: 12.5, note: "it's 台積電", ...extra },
})
const artifactItems = [
  universe('2330'), universe('2317'), universe('0050', 'drop', { market: 'ETF' }), universe('1101'),
  { symbol: '2330', stage: 'scoring', decision: 'pass', reasonCode: 'base_score_computed', evidence: {} },
]

function opsDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync(new URL('../worker/domain-schemas/ops.sql', import.meta.url), 'utf8'))
  db.prepare(`INSERT INTO screener_funnel_runs (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, debug_log)
              VALUES (?, ?, 'success', 3, 0, 0, 0, '{}', '[]')`).run(RUN, DATE)
  return db
}

test('plan inserts only artifact universe symbols that have no universe row for the run', () => {
  const plan = planUniverseBackfill(artifactItems, new Set(['2330']), RUN, DATE, RUN_CREATED)
  assert.equal(plan.artifactUniverse.length, 4)
  assert.deepEqual(plan.missing.map((row) => row.symbol), ['2317', '0050', '1101'])
  assert.equal(plan.presentInD1, 1)
  assert.deepEqual(plan.d1SymbolsNotInArtifact, [])
  assert.equal(plan.missing[1].reason_code, 'zero_volume')
  // Same serialization as writeScreenerFunnel: JSON.stringify(item.evidence ?? {}).
  assert.equal(plan.missing[0].evidence, JSON.stringify(universe('2317').evidence))
  assert.deepEqual(planUniverseBackfill(artifactItems, new Set(['9999']), RUN, DATE, RUN_CREATED).d1SymbolsNotInArtifact, ['9999'])
})

test('duplicate artifact universe symbols plan nothing', () => {
  const plan = planUniverseBackfill([universe('2330'), universe('2330', 'drop')], new Set(), RUN, DATE, RUN_CREATED)
  assert.deepEqual(plan.duplicateArtifactSymbols, ['2330'])
  assert.equal(plan.missing.length, 0)
})

test('artifact items without reason code are refused', () => {
  assert.throws(() => toUniverseRow({ symbol: '2330', stage: 'universe', decision: 'pass' } as any, RUN, DATE, RUN_CREATED), /artifact_universe_item_invalid/)
  assert.throws(() => toUniverseRow(universe('2330') as any, RUN, DATE, ''), /run_created_at_invalid/)
  assert.throws(() => toUniverseRow(universe('2330') as any, RUN, DATE, '2026-11-23T14:05:09Z'), /run_created_at_invalid/)
})

test('INSERT is idempotent on (run_id, symbol, stage) against the ops schema and round-trips every column', () => {
  const db = opsDb()
  db.prepare(`INSERT INTO screener_funnel_items (run_id, date, symbol, stage, decision, reason_code, evidence, created_at)
              VALUES (?, ?, '2330', 'universe', 'pass', 'l0_l05_capacity_passed', '{}', '2026-11-23 14:05:10')`).run(RUN, DATE)
  // A later stage written by the original run, after its universe rows.
  db.prepare(`INSERT INTO screener_funnel_items (run_id, date, symbol, stage, decision, reason_code, evidence, created_at)
              VALUES (?, ?, '2317', 'scoring', 'pass', 'base_score_computed', '{}', '2026-11-23 14:05:12')`).run(RUN, DATE)
  const plan = planUniverseBackfill(artifactItems, new Set(['2330']), RUN, DATE, RUN_CREATED)
  const sql = insertBatchSql(plan.artifactUniverse) // includes 2330, which must be skipped
  assert.equal(Number(db.prepare(sql).run().changes), 3)
  assert.equal(Number(db.prepare(sql).run().changes), 0, 're-running must not duplicate rows')
  const rows = db.prepare(`SELECT symbol, name, decision, reason_code, score_before, rank, evidence, created_at FROM screener_funnel_items
                            WHERE run_id = ? AND stage = 'universe' ORDER BY id`).all(RUN) as any[]
  assert.deepEqual(rows.map((row) => row.symbol), ['2330', '2317', '0050', '1101'])
  assert.equal(rows[0].evidence, '{}', 'an existing row is never touched')
  assert.equal(rows[2].evidence, JSON.stringify(universe('0050', 'drop', { market: 'ETF' }).evidence))
  assert.equal(rows[1].name, null)
  assert.equal(rows[1].score_before, null)
  assert.equal(rows[1].created_at, RUN_CREATED, 'created_at is the run time, not the backfill wall clock')
  // Per-symbol timeline (other.ts: ORDER BY symbol, created_at) keeps universe ahead of later stages.
  const timeline = (db.prepare(`SELECT stage FROM screener_funnel_items WHERE run_id = ? AND symbol = '2317' ORDER BY symbol ASC, created_at ASC`).all(RUN) as any[]).map((row) => row.stage)
  assert.deepEqual(timeline, ['universe', 'scoring'])
  const planDetail = (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as any[]).map((row) => String(row.detail))
  assert(planDetail.some((detail) => detail.includes('idx_screener_funnel_items_run_symbol_stage')), planDetail.join(' | '))
  // Rollback removes exactly the backfilled symbols.
  db.exec(rollbackDeleteSql(RUN, plan.missing.map((row) => row.symbol)))
  assert.deepEqual((db.prepare(`SELECT symbol FROM screener_funnel_items WHERE run_id = ? AND stage = 'universe'`).all(RUN) as any[]).map((row) => row.symbol), ['2330'])
})

test('batches respect row and byte limits', () => {
  const rows = Array.from({ length: 250 }, (_, i) => toUniverseRow(universe(String(1000 + i)) as any, RUN, DATE, RUN_CREATED))
  const byRows = buildInsertBatches(rows, 100, 1_000_000)
  assert.deepEqual(byRows.map((batch) => batch.rows.length), [100, 100, 50])
  const byBytes = buildInsertBatches(rows, 1000, 4_000)
  assert(byBytes.length > 3)
  for (const batch of byBytes) assert(Buffer.byteLength(batch.sql, 'utf8') <= 4_000)
  assert.equal(byBytes.reduce((sum, batch) => sum + batch.rows.length, 0), 250)
  assert.throws(() => buildInsertBatches(rows.slice(0, 1), 10, 200), /row_exceeds_statement_limit/)
})

test('plan checksum binds every written column', () => {
  const plan = planUniverseBackfill(artifactItems, new Set(), RUN, DATE, RUN_CREATED)
  const changed = planUniverseBackfill([universe('2330', 'pass', { close: 13 }), ...artifactItems.slice(1)], new Set(), RUN, DATE, RUN_CREATED)
  assert.match(planChecksum(plan.missing), /^sha256:[a-f0-9]{64}$/)
  assert.notEqual(planChecksum(plan.missing), planChecksum(changed.missing))
  assert.equal(planChecksum(plan.missing), planChecksum(planUniverseBackfill(artifactItems, new Set(), RUN, DATE, RUN_CREATED).missing))
  const base = planChecksum(plan.missing)
  for (const patch of [{ name: '台積電' }, { score_before: 1.5 }, { score_after: 2 }, { rank: 3 }, { created_at: '2026-11-23 14:05:10' }]) {
    const variant = plan.missing.map((row, index) => (index === 0 ? { ...row, ...patch } : row))
    assert.notEqual(planChecksum(variant), base, `checksum must cover ${Object.keys(patch)[0]}`)
  }
})

test('execute gate: any existing-row parity mismatch is reported by date', () => {
  assert.deepEqual(parityMismatchDates([
    { date: '2026-11-23', existing_row_parity: { checked: 460, exact: 460 } },
    { date: '2026-11-24', existing_row_parity: { checked: 629, exact: 628 } },
    { date: '2026-11-25' },
    { date: '2026-11-26', existing_row_parity: { checked: 0, exact: 0 } },
  ]), ['2026-11-24', '2026-11-25'])
})

test('writes are blocked in the archive and evening-chain windows (Asia/Taipei)', () => {
  const at = (hhmm: string) => new Date(`2026-12-02T${hhmm}:00+08:00`)
  assert.equal(blockedWriteWindow(at('00:59')), null)
  assert.match(String(blockedWriteWindow(at('01:00'))), /audit_json_archive/)
  assert.match(String(blockedWriteWindow(at('06:59'))), /audit_json_archive/)
  assert.equal(blockedWriteWindow(at('07:00')), null)
  assert.equal(blockedWriteWindow(at('21:44')), null)
  assert.match(String(blockedWriteWindow(at('21:45'))), /evening_chain/)
  assert.match(String(blockedWriteWindow(at('23:24'))), /evening_chain/)
  assert.equal(blockedWriteWindow(at('23:25')), null)
})
