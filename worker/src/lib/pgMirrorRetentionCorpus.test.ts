/**
 * S1-1 (Card #785 F1): Byte-for-byte parity gate ensuring the golden corpus
 * (`scripts/cloudsql/pg_mirror_golden_corpus.json`) and captured TS SQL fixture
 * (`scripts/cloudsql/pg_mirror_retention_ts_captured.json`) match the LIVE Worker
 * TypeScript output of `buildExactRetentionDelete`, `predictionColdStatsStatement`,
 * `releaseArchivedRows`, and `raiseReleasedDateFloorStatement`.
 *
 * Lives under `worker/src/lib/` (CR r3 Suggestion 1) so edits to this test do not
 * trigger Modal `add_local_dir` deployments under `tools/`.
 */
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { captureRetentionTsSql } from '../../../scripts/cloudsql/capture_retention_ts_sql'

const __dirname = dirname(fileURLToPath(import.meta.url))
const REPO_ROOT = resolve(__dirname, '../../..')

interface CorpusCase {
  id: string
  category: string
  input_sql: string
}

interface CorpusDoc {
  cases: CorpusCase[]
}

test('S1-1 F1: live Worker TS retention SQL matches captured fixture and golden corpus byte-for-byte', async () => {
  const live = (await captureRetentionTsSql(REPO_ROOT)) as {
    learning_source_count: number
    exact_delete_sql_by_table: Record<string, string>
    prediction_cold_stats_sql: string
    meta_shadow_cold_stats_sql: string
    receipt_insert_sql: string
    released_date_floor_sql_by_table: Record<string, string>
    release_batches_by_table: Record<string, string[]>
  }

  const capturedPath = resolve(REPO_ROOT, 'scripts/cloudsql/pg_mirror_retention_ts_captured.json')
  const committedCaptured = JSON.parse(readFileSync(capturedPath, 'utf8'))
  assert.deepStrictEqual(
    live,
    committedCaptured,
    'scripts/cloudsql/pg_mirror_retention_ts_captured.json drifted from live Worker TS output; re-run scripts/cloudsql/capture_retention_ts_sql.ts and build_pg_mirror_corpus.py',
  )

  assert.equal(live.learning_source_count, 16, 'expected all 16 learning retention tables')
  assert.equal(Object.keys(live.exact_delete_sql_by_table).length, 16)
  assert.equal(Object.keys(live.release_batches_by_table).length, 15)

  const corpusPath = resolve(REPO_ROOT, 'scripts/cloudsql/pg_mirror_golden_corpus.json')
  const corpus = JSON.parse(readFileSync(corpusPath, 'utf8')) as CorpusDoc
  const byId = new Map(corpus.cases.map((c) => [c.id, c]))

  for (const [table, exactSql] of Object.entries(live.exact_delete_sql_by_table)) {
    const cid = `retention_exact_delete_${table}`
    const item = byId.get(cid)
    assert.ok(item, `missing golden corpus case ${cid}`)
    assert.strictEqual(
      item.input_sql,
      exactSql,
      `golden corpus case ${cid} input_sql diverged from live buildExactRetentionDelete(${table})`,
    )
  }

  const mismatchCase = byId.get('retention_exact_delete_count_mismatch_zero_rows')
  assert.ok(mismatchCase, 'missing retention_exact_delete_count_mismatch_zero_rows')
  assert.strictEqual(
    mismatchCase.input_sql,
    live.exact_delete_sql_by_table.strategy_decision_log,
    'count-mismatch case input_sql must match live buildExactRetentionDelete(strategy_decision_log)',
  )

  const predCold = byId.get('retention_prediction_cold_stats_rollup')
  assert.ok(predCold, 'missing retention_prediction_cold_stats_rollup')
  assert.strictEqual(
    predCold.input_sql,
    live.prediction_cold_stats_sql,
    'retention_prediction_cold_stats_rollup input_sql must match live 41-column predictionColdStatsStatement',
  )

  const metaShadow = byId.get('retention_meta_shadow_cold_stats_override')
  assert.ok(metaShadow, 'missing retention_meta_shadow_cold_stats_override')
  assert.strictEqual(
    metaShadow.input_sql,
    live.meta_shadow_cold_stats_sql,
    'retention_meta_shadow_cold_stats_override input_sql must match live metaShadowColdStatsStatement',
  )

  for (const cid of ['retention_receipt_changes_translated', 'retention_receipt_changes_missing_meta_unsupported']) {
    const rec = byId.get(cid)
    assert.ok(rec, `missing ${cid}`)
    assert.strictEqual(rec.input_sql, live.receipt_insert_sql, `${cid} input_sql must match live releaseArchivedRows receipt SQL`)
  }

  const floorCase = byId.get('retention_released_date_floor_insert')
  assert.ok(floorCase, 'missing retention_released_date_floor_insert')
  assert.strictEqual(
    floorCase.input_sql,
    live.released_date_floor_sql_by_table.strategy_decision_log,
    'retention_released_date_floor_insert input_sql must match live raiseReleasedDateFloorStatement',
  )
})
