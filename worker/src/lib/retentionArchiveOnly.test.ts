import assert from 'node:assert/strict'
import fs from 'node:fs'
import {
  RETENTION_ARCHIVE_ONLY_POLICY_IDS,
  buildRetentionArchiveOnlyQuery,
  isRetryableRetentionArchiveD1Error,
  retentionArchiveOnlyBinds,
  retentionArchiveOnlyPolicyConfig,
  retentionR2PolicyConfig,
} from './retentionArchiveOnly'

assert.equal(RETENTION_ARCHIVE_ONLY_POLICY_IDS.length, 12)
assert.equal(new Set(RETENTION_ARCHIVE_ONLY_POLICY_IDS).size, 12)

const learning = retentionArchiveOnlyPolicyConfig('learning_lineage_v1')
assert.equal(learning.store, 'r2')
if (learning.store !== 'r2') throw new Error('learning_lineage_v1 must use r2')
assert(learning.sources.some((source) => source.datasetId === 'predictions'))
assert(learning.sources.some((source) => source.datasetId === 'selection_reference_snapshots_v1'))
assert(learning.sources.some((source) => source.datasetId === 'strategy_label_matrix_v4'))

const oof = retentionArchiveOnlyPolicyConfig('oof_lineage_cold_archive_v2')
assert.equal(oof.store, 'gcs')
if (oof.store !== 'gcs') throw new Error('oof_lineage_cold_archive_v2 must use gcs')
assert.deepEqual(oof.sources.map((source) => source.datasetId), [
  'active8_oof_predictions',
  'allocator_ev_oof_snapshots',
  'l4_oof_predictions',
])

const market = retentionArchiveOnlyPolicyConfig('canonical_market_hot_v1')
if (market.store !== 'r2') throw new Error('canonical_market_hot_v1 must use r2')
const source = market.sources[0]
const firstQuery = buildRetentionArchiveOnlyQuery(source, null)
// Market pages fold the 500th-date bound into the cutoff as one index bound.
assert.match(firstQuery, /stock_prices\.date < min\(\?, \(/)
assert.match(firstQuery, /ORDER BY __archive_date ASC, __cursor_key ASC/)
assert.doesNotMatch(firstQuery, /DELETE\s+FROM/i)

const cursorQuery = buildRetentionArchiveOnlyQuery(source, {
  cursor_date: '2024-01-01',
  cursor_key: '123',
})
assert.match(cursorQuery, /\(__archive_date, __cursor_key\) > \(\?, \?\)/)

const implementation = fs.readFileSync('src/lib/retentionArchiveOnly.ts', 'utf8')
assert.doesNotMatch(implementation, /\bDELETE\s+FROM\b/i)
assert.match(implementation, /deletedRows: 0/)
assert.match(implementation, /checksum_verified_at/)
assert.match(implementation, /gcs_archive_payload_approval_required/)
assert.equal(isRetryableRetentionArchiveD1Error(new Error('D1 DB is overloaded. Requests queued for too long.')), true)
assert.equal(isRetryableRetentionArchiveD1Error(new Error('SQLITE_BUSY: database is locked')), true)
assert.equal(isRetryableRetentionArchiveD1Error(new Error('no such table: stocks')), false)
assert.match(implementation, /const maxAttempts = 4/)
assert.match(implementation, /250 \* \(2 \*\* \(attempt - 1\)\)/)

const manifest = JSON.parse(fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8'))
const scheduled = manifest.jobs.find((job: any) => job.id === 'retention-archive-only')
assert(scheduled)
assert.equal(scheduled.task, 'retention-archive-only')
assert.match(String(scheduled.description), /deleted_rows is always zero/)

console.log('retention archive-only tests passed')

// D1-RR E (2026-11-24): market cursor pages start their date index range at the cursor.
for (const sourceId of ['stock_prices', 'chip_data', 'margin_data', 'technical_indicators']) {
  const marketSource = market.sources.find((s) => s.datasetId === sourceId)!
  const cursor = { cursor_date: '2025-04-01', cursor_key: '9' }
  const sql = buildRetentionArchiveOnlyQuery(marketSource, cursor)
  assert.match(sql, new RegExp(`${sourceId}\\.date >= \\?`))
  assert.match(sql, new RegExp(`${sourceId}\\.date < min\\(\\?, \\(`))
  assert.deepEqual(retentionArchiveOnlyBinds(marketSource, '2025-07-01', cursor, 50), ['2025-07-01', '2025-04-01', '2025-04-01', '9', 50])
  assert.deepEqual(retentionArchiveOnlyBinds(marketSource, '2025-07-01', null, 50), ['2025-07-01', 50])
}

// Card #655 HC-15: research_runs_v1 keeps strategy_mining_runs archive-only (4 child FK tables deferred to #581)
// while the other 5 research sources keep their deleteTable/deleteKeyColumn intact.
{
  const research = retentionR2PolicyConfig('research_runs_v1')
  assert(research)
  const mining = research.sources.find((s) => s.datasetId === 'strategy_mining_runs')
  assert(mining, 'research_runs_v1 must include strategy_mining_runs')
  assert.equal(mining.deleteTable, undefined, 'strategy_mining_runs must be archive-only (deleteTable undefined)')
  assert.equal(mining.deleteKeyColumn, undefined, 'strategy_mining_runs must be archive-only (deleteKeyColumn undefined)')
  const otherSources = research.sources.filter((s) => s.datasetId !== 'strategy_mining_runs')
  assert.equal(otherSources.length, 5)
  for (const s of otherSources) {
    assert.equal(s.deleteTable, s.datasetId, `${s.datasetId} must retain deleteTable`)
    assert.ok(s.deleteKeyColumn, `${s.datasetId} must retain deleteKeyColumn`)
  }
}
