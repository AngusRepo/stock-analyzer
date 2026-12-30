// Cold predictions market-risk re-stamp, end to end on SQLite with the real learning/ops schemas:
// synthetic rows shaped like the 2026-12-01 pilot chunks are drained by the real hot-window drain,
// then re-stamped from core market_risk as of each prediction date.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE, runRetentionHotWindowDrain } from './retentionHotWindowDrain'
import { readArchivedPredictions } from './retentionPredictionsReader'
import { reconcileRetentionReleases } from './retentionReleaseReconciliation'
import { retentionR2PolicyConfig } from './retentionArchiveOnly'
import { PREDICTION_COLD_STATS_COLUMNS, predictionColdStatsStatement } from './retentionPredictionColdStats'
import { RETENTION_COLD_RESTAMP_CONFIRM_PHRASE, coldStatsDelta, loadMarketRiskAsOf, runRetentionColdRestamp, summarizeRetentionColdRestamp } from './retentionColdRestamp'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { buildAdminWorkerDomainTaskMap } from './adminTriggerWorkerDomainTasks'
import { sha256Text } from './datasetSnapshots'
import type { Bindings } from '../types'

const BUSINESS_DATE = '2026-12-01' // the pilot drain day; cutoff 2026-07-27 as in the real chunks
const clockBase = Date.parse(`${BUSINESS_DATE}T04:00:00.000Z`)
let clockTicks = 0
Date.now = () => clockBase + clockTicks++
const NOW = '2026-12-03T05:00:00.000Z'
const FIXTURE = JSON.parse(readFileSync('src/lib/fixtures/retentionColdRestamp.synthetic.json', 'utf8'))
const STALE_IDS = (FIXTURE.stale_chunk_rows as any[]).map((row) => row.id)
type Stmt = { query: string; params: unknown[] }

async function fixture() {
  const sql = new DatabaseSync(':memory:')
  sql.exec(readFileSync('domain-schemas/learning.sql', 'utf8'))
  sql.exec(readFileSync('domain-schemas/ops.sql', 'utf8'))
  const core = readFileSync('domain-schemas/core.sql', 'utf8').match(/CREATE TABLE IF NOT EXISTS market_risk \([\s\S]*?\n\);/)
  assert.ok(core)
  sql.exec(core[0])
  sql.exec('CREATE INDEX IF NOT EXISTS idx_market_risk_date ON market_risk(date)')
  for (const risk of FIXTURE.market_risk) sql.prepare('INSERT INTO market_risk(date, risk_level, risk_score) VALUES(?,?,?)')
    .run(risk.date, risk.risk_level, risk.risk_score)
  sql.prepare(`INSERT OR REPLACE INTO data_retention_policies(
    policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days,
    archive_store, action, hard_reference_protected, version, status, approved_reason
  ) VALUES ('learning_lineage_v1', 'learning', 'predictions', 120, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'fixture')`).run()
  for (const row of [...FIXTURE.stale_chunk_rows, ...FIXTURE.clean_chunk_rows]) {
    const clean = Object.fromEntries(Object.entries(row).filter(([name]) => !name.startsWith('__')))
    sql.prepare(`INSERT INTO predictions(${Object.keys(clean).join(',')}) VALUES(${Object.keys(clean).map(() => '?').join(',')})`)
      .run(...Object.values(clean) as any[])
  }
  const queries: Stmt[] = []
  const batches: string[][] = []
  // fault(statements) may throw before the commit ('before') or after it ('after', a lost reply).
  let fault: ((statements: Stmt[]) => 'before' | 'after' | null) | null = null
  function prepare(query: string, params: unknown[] = []) {
    return {
      query, params,
      bind(...values: unknown[]) { return prepare(query, values) },
      async first() { queries.push({ query, params }); const row = sql.prepare(query).get(...params as any[]); return row ? { ...row } : null },
      async all() { queries.push({ query, params }); return { results: sql.prepare(query).all(...params as any[]).map((row) => ({ ...row })) } },
      async run() {
        queries.push({ query, params })
        return { success: true, meta: { changes: Number(sql.prepare(query).run(...params as any[]).changes) } }
      },
    }
  }
  const db = { prepare, async batch(statements: Stmt[]) {
    const when = fault?.(statements) ?? null
    if (when === 'before') throw new Error('injected_batch_failure')
    batches.push(statements.map((statement) => statement.query))
    sql.exec('BEGIN')
    try {
      const results = statements.map((statement) => {
        queries.push(statement)
        const q = sql.prepare(statement.query)
        return { results: q.columns().length ? q.all(...statement.params as any[]) : (q.run(...statement.params as any[]), []) }
      })
      sql.exec('COMMIT')
      if (when === 'after') throw new Error('injected_lost_reply')
      return results
    } catch (error) { if (sql.isTransaction) sql.exec('ROLLBACK'); throw error }
  } }
  const objects = new Map<string, string>()
  const puts: string[] = []
  let corrupt: ((key: string, body: string) => string) | null = null
  const artifacts = {
    async put(key: string, body: string, opts?: { onlyIf?: { etagDoesNotMatch?: string } }) {
      if (opts?.onlyIf?.etagDoesNotMatch === '*' && objects.has(key)) throw new Error('precondition_failed')
      puts.push(key)
      objects.set(key, body)
    },
    async get(key: string) {
      const raw = objects.get(key)
      if (raw === undefined) return null
      const body = corrupt ? corrupt(key, raw) : raw
      return { size: Buffer.byteLength(body), text: async () => body }
    },
  }
  const env = { DB: db, ARTIFACTS: artifacts } as unknown as Bindings
  // The pilot drained one day per call: 2026-04-30 (stale stamps), then 2026-05-06 (correct stamps).
  for (let day = 0; day < 2; day++) {
    const result = await runRetentionHotWindowDrain(env, { policyIds: ['learning_lineage_v1'], businessDate: BUSINESS_DATE,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE, pilotOneDay: true, maxRounds: 1 })
    assert.notEqual(result.status, 'error', JSON.stringify(result))
  }
  assert.equal(Number((sql.prepare('SELECT COUNT(*) n FROM predictions').get() as any).n), 0)
  const manifests = () => sql.prepare(`SELECT artifact_id, retention_class, status, r2_key, checksum, row_count, metadata_json
    FROM run_artifacts WHERE domain='retention_learning_lineage_v1_predictions' ORDER BY artifact_id`).all() as any[]
  const ready = () => manifests().filter((m) => m.retention_class === 'ten_year_cold_archive' && m.status === 'ready')
  const count = (table: string) => Number((sql.prepare(`SELECT COUNT(*) n FROM ${table}`).get() as any).n)
  const stats = () => sql.prepare(`SELECT * FROM prediction_cold_stats_v1 ORDER BY stock_id, model_name`).all()
    .map((row: any) => { const { updated_at: _, ...rest } = row; return rest })
  const state = () => JSON.stringify({ objects: [...objects.entries()], manifests: manifests(), stats: stats(),
    receipts: sql.prepare('SELECT * FROM learning_retention_releases_v1 ORDER BY artifact_id').all(),
    items: sql.prepare('SELECT run_id, dataset_id, status, deleted_rows, evidence_json FROM data_retention_run_items ORDER BY run_id, dataset_id').all() })
  return { sql, env, objects, puts, queries, batches, manifests, ready, count, stats, state,
    setFault(next: typeof fault) { fault = next }, setCorrupt(next: typeof corrupt) { corrupt = next } }
}

const archived = async (env: Bindings) => (await readArchivedPredictions(env, { start: '2026-04-01', end: '2026-06-30' }))
  .sort((a, b) => Number(a.id) - Number(b.id))
const execute = { execute: true, now: NOW }

test('dry run reports the plan and writes nothing; execute re-stamps the stale chunk only', async () => {
  const f = await fixture()
  const [stale, clean] = f.ready().sort((a, b) => JSON.parse(a.metadata_json).coverage_start.localeCompare(JSON.parse(b.metadata_json).coverage_start))
  assert.equal(stale.row_count, 6)
  assert.equal(clean.row_count, 3)
  const before = f.state()
  const plan = await runRetentionColdRestamp(f.env, { now: NOW })
  assert.equal(f.state(), before, 'a dry run writes nothing')
  assert.equal(plan.status, 'dry_run')
  assert.equal(plan.done, true)
  const planned = plan.chunks.find((chunk) => chunk.artifact_id === stale.artifact_id)!
  // 4 verified rows carry 2026-05 stamps; the never-verified row keeps its NULLs and the row whose
  // verification was cleared keeps its old stamp (counted, not changed).
  assert.equal(planned.status, 'would_restamp')
  assert.deepEqual([planned.changed_rows, planned.level_rows, planned.score_rows, planned.unverified_stamped_rows], [4, 2, 4, 1])
  assert.deepEqual(planned.cold_stats_delta, []) // yellow -> green stays in the low bucket
  assert.equal(plan.chunks.find((chunk) => chunk.artifact_id === clean.artifact_id)!.status, 'unchanged')
  assert.match(summarizeRetentionColdRestamp(plan), /status=dry_run dry_run=true scanned=2 restamped=1 .* changed_rows=4 score_rows=4 level_rows=2 unverified_stamped_rows=1 /)

  const rowsBefore = await archived(f.env)
  const done = await runRetentionColdRestamp(f.env, execute)
  assert.equal(done.status, 'success')
  const result = done.chunks.find((chunk) => chunk.artifact_id === stale.artifact_id)!
  assert.equal(result.status, 'restamped')
  // Content addressed: the dry run named the key the execute run wrote.
  assert.equal(result.new_r2_key, planned.new_r2_key)
  assert.equal(result.new_artifact_id, planned.new_artifact_id)
  assert.equal(f.ready().length, 2)
  assert.ok(f.ready().some((m) => m.artifact_id === planned.new_artifact_id))
  const retired = f.manifests().find((m) => m.artifact_id === stale.artifact_id)
  assert.equal(retired.retention_class, 'superseded_run')
  assert.equal(retired.status, 'ready') // never integrity_blocked; the old bytes stay for audit
  assert.equal(JSON.parse(retired.metadata_json).superseded_by, planned.new_artifact_id)
  assert.ok(f.objects.has(stale.r2_key), 'the old object is not deleted')

  // Readers see the same rows; only the two stamps of verified stale rows differ.
  const rowsAfter = await archived(f.env)
  assert.deepEqual(rowsAfter.map((row) => row.id), rowsBefore.map((row) => row.id))
  for (const [index, row] of rowsAfter.entries()) {
    const old = rowsBefore[index]
    assert.deepEqual(Object.keys(row), Object.keys(old))
    const expected = STALE_IDS.includes(row.id) && old.verified_at != null
      ? { ...old, market_risk_level: 'green', market_risk_score: 23 } : old
    assert.deepEqual(row, expected, String(row.id))
  }
  assert.deepEqual(rowsAfter.filter((row) => row.verified_at == null).map((row) => row.market_risk_level), [null, 'yellow'])
})

test('the rebuilt chunk differs from the original only in the two stamps and row_checksum', async () => {
  const f = await fixture()
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  const done = await runRetentionColdRestamp(f.env, execute)
  const next = done.chunks.find((chunk) => chunk.artifact_id === stale.artifact_id)!
  const oldBody = JSON.parse(f.objects.get(stale.r2_key)!)
  const raw = f.objects.get(next.new_r2_key!)!
  assert.equal(await sha256Text(raw), next.new_checksum)
  assert.equal(Buffer.byteLength(raw), next.new_byte_size)
  const newBody = JSON.parse(raw)
  assert.deepEqual(Object.keys(newBody), Object.keys(oldBody))
  assert.deepEqual(Object.keys(newBody.payload), Object.keys(oldBody.payload))
  const { rows: newRows, row_checksum: newSum, ...newRest } = newBody.payload
  const { rows: oldRows, row_checksum: oldSum, ...oldRest } = oldBody.payload
  assert.deepEqual({ ...newBody, payload: newRest }, { ...oldBody, payload: oldRest })
  assert.notEqual(newSum, oldSum)
  assert.equal(newSum, await sha256Text(JSON.stringify(newRows)))
  for (const [index, row] of newRows.entries()) {
    const changed = Object.keys(row).filter((key) => row[key] !== oldRows[index][key])
    assert.ok(changed.every((key) => key === 'market_risk_level' || key === 'market_risk_score'), changed.join(','))
  }
  // The manifest keeps the drain's coverage and reader keys, and records what it superseded.
  const manifest = f.manifests().find((m) => m.artifact_id === next.new_artifact_id)
  const metadata = JSON.parse(manifest.metadata_json), oldMetadata = JSON.parse(stale.metadata_json)
  const { market_risk_restamp: restamp, ...kept } = metadata
  assert.deepEqual(kept, oldMetadata)
  assert.equal(restamp.supersedes_artifact_id, stale.artifact_id)
  assert.equal(restamp.supersedes_checksum, stale.checksum)
})

test('a corrupt object or row_checksum stops the pass before anything is written', async () => {
  for (const tamper of ['object', 'row_checksum'] as const) {
    const f = await fixture()
    const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
    if (tamper === 'object') {
      f.setCorrupt((key, body) => key === stale.r2_key ? body.replace('"model_a"', '"model_A"') : body)
    } else {
      // A self-consistent object whose rows no longer match their row_checksum.
      const body = JSON.parse(f.objects.get(stale.r2_key)!)
      body.payload.rows[0].market_risk_score = 99
      const raw = JSON.stringify(body)
      f.objects.set(stale.r2_key, raw)
      f.sql.prepare('UPDATE run_artifacts SET checksum=?, byte_size=? WHERE artifact_id=?')
        .run(await sha256Text(raw), Buffer.byteLength(raw), stale.artifact_id)
      f.sql.prepare(`UPDATE data_retention_run_items SET evidence_json=json_set(evidence_json,'$.checksum',?)
        WHERE json_extract(evidence_json,'$.artifact_id')=?`).run(await sha256Text(raw), stale.artifact_id)
    }
    const before = f.state()
    for (const options of [{ now: NOW }, execute]) {
      const result = await runRetentionColdRestamp(f.env, { ...options, limit: 25 })
      assert.equal(result.status, 'error')
      assert.match(result.error!, tamper === 'object' ? /retention_cold_restamp_checksum_mismatch/ : /retention_cold_restamp_row_checksum_mismatch/)
      assert.equal(f.state(), before)
    }
  }
})

test('ops commits before learning, and readers never see two versions of a row', async () => {
  const f = await fixture()
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  f.batches.length = 0
  await runRetentionColdRestamp(f.env, execute)
  assert.equal(f.batches.length, 2)
  assert.ok(f.batches[0].some((query) => /INSERT INTO run_artifacts/.test(query)), 'first batch: ops manifests')
  assert.ok(f.batches[0].every((query) => !/learning_retention_releases_v1|prediction_cold_stats_v1/.test(query)))
  assert.ok(f.batches[1].some((query) => /INSERT INTO learning_retention_releases_v1/.test(query)), 'second batch: learning')
  // Exactly one ready version per chunk, so the reader's conflicting-version guard never fires.
  assert.equal(f.ready().filter((m) => m.artifact_id === stale.artifact_id).length, 0)
  assert.equal((await archived(f.env)).length, 9)
  // Both manifests ready at once (writeEvidenceArtifact's insert-ready) is what the reader rejects.
  f.sql.prepare(`UPDATE run_artifacts SET retention_class='ten_year_cold_archive' WHERE artifact_id=?`).run(stale.artifact_id)
  await assert.rejects(archived(f.env), /retention_prediction_conflicting_versions/)
})

test('ops half committed, learning half failed: readers stay consistent and the rerun finishes once', async () => {
  const f = await fixture()
  f.sql.exec(`UPDATE market_risk SET risk_level='red', risk_score=72 WHERE date='2026-04-30'`) // moves rows to the high bucket
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  const statsBefore = f.stats()
  const rowsBefore = await archived(f.env)
  f.setFault((statements) => statements.some((s) => /INSERT INTO learning_retention_releases_v1/.test(s.query)) ? 'before' : null)
  const failed = await runRetentionColdRestamp(f.env, execute)
  assert.equal(failed.status, 'error')
  assert.match(failed.error!, /injected_batch_failure/)
  const planned = failed.chunks.at(-1)!
  assert.equal(planned.artifact_id, stale.artifact_id)
  assert.ok(planned.new_artifact_id)
  assert.ok(failed.next_cursor == null || failed.next_cursor < planned.new_artifact_id!, 'the resume revisits the new generation')
  assert.deepEqual(f.stats(), statsBefore, 'no cold stats delta without the receipt')
  // Between the two halves the new chunk is the only ready version and carries its ops release proof.
  const between = await archived(f.env)
  assert.deepEqual(between.map((row) => row.id), rowsBefore.map((row) => row.id))
  assert.ok(between.filter((row) => STALE_IDS.includes(row.id) && row.verified_at != null).every((row) => row.market_risk_level === 'red'))

  f.setFault(null)
  const resumed = await runRetentionColdRestamp(f.env, execute)
  assert.equal(resumed.status, 'success')
  const finished = resumed.chunks.filter((chunk) => chunk.status === 'completed_learning')
  assert.equal(finished.length, 1)
  assert.equal(resumed.chunks.filter((chunk) => chunk.status === 'restamped').length, 0)
  const delta = finished[0].cold_stats_delta!
  // 9002 (correct) and 9003 (wrong) move from yellow (low) to red (high); 9005 (wrong) from green.
  const sum = (field: string) => delta.reduce((total: number, item: any) => total + item[field], 0)
  assert.deepEqual([sum('d_low_total'), sum('d_low_correct'), sum('d_high_total'), sum('d_high_correct')], [-3, -1, 3, 1])

  // The totals equal what the drain would have written for the corrected rows.
  assert.deepEqual(projectStats(f.stats()), projectStats(await drainStatsOf(f.env)))

  // A third pass finds nothing to do and applies no delta twice.
  const statsAfter = f.stats()
  const again = await runRetentionColdRestamp(f.env, execute)
  assert.deepEqual(again.chunks.map((chunk) => chunk.status), ['unchanged', 'unchanged'])
  assert.deepEqual(f.stats(), statsAfter)
})

test('interrupted after the R2 write or with a lost ops reply: the rerun reuses the same key', async () => {
  for (const when of ['before', 'after'] as const) {
    const f = await fixture()
    f.puts.length = 0 // the drain's own archives
    f.setFault((statements) => statements.some((s) => /INSERT INTO run_artifacts/.test(s.query)) ? when : null)
    const failed = await runRetentionColdRestamp(f.env, execute)
    assert.equal(failed.status, 'error')
    const putsAfterFailure = [...f.puts]
    assert.equal(putsAfterFailure.length, 1, 'the new object was written before the ops batch')
    f.setFault(null)
    // Resume from the cursor the failed pass returned, as the operator does.
    const resumed = await runRetentionColdRestamp(f.env, { ...execute, cursor: failed.next_cursor })
    assert.equal(resumed.status, 'success')
    assert.deepEqual(f.puts, putsAfterFailure, 'the content address is reused, not rewritten')
    const statuses = resumed.chunks.map((chunk) => chunk.status).filter((status) => status !== 'unchanged')
    assert.deepEqual(statuses, [when === 'before' ? 'restamped' : 'completed_learning'])
    const newKey = when === 'before' ? resumed.chunks.find((c) => c.status === 'restamped')!.new_r2_key : null
    if (newKey) assert.equal(newKey, putsAfterFailure[0])
    assert.equal(f.count('learning_retention_releases_v1'), 3)
    assert.equal(f.ready().length, 2)
    const final = await runRetentionColdRestamp(f.env, execute)
    assert.deepEqual(final.chunks.map((chunk) => chunk.status), ['unchanged', 'unchanged'])
  }
})

test('limit and cursor page through chunks; unreleased chunks are left alone', async () => {
  const f = await fixture()
  const ids = f.ready().map((m) => m.artifact_id)
  const first = await runRetentionColdRestamp(f.env, { limit: 1, now: NOW })
  assert.equal(first.scanned, 1)
  assert.equal(first.next_cursor, ids[0])
  assert.equal(first.done, false)
  const second = await runRetentionColdRestamp(f.env, { limit: 1, cursor: first.next_cursor, now: NOW })
  assert.equal(second.chunks[0].artifact_id, ids[1])
  const third = await runRetentionColdRestamp(f.env, { limit: 1, cursor: second.next_cursor, now: NOW })
  assert.equal(third.scanned, 0)
  assert.equal(third.done, true)
  // Without its ops release item a chunk is an unreleased orphan (rows still hot): not re-stamped.
  f.sql.exec(`DELETE FROM data_retention_run_items WHERE dataset_id='hot-drain:predictions'`)
  const before = f.state()
  const skipped = await runRetentionColdRestamp(f.env, execute)
  assert.deepEqual(skipped.chunks.map((chunk) => chunk.status), ['release_unverified', 'release_unverified'])
  assert.equal(f.state(), before)
})

test('the learning receipt is accepted by reconcileRetentionReleases and the queries stay indexed', async () => {
  const f = await fixture()
  f.sql.exec(`UPDATE market_risk SET risk_level='red' WHERE date='2026-04-30'`) // exercise the cold stats statements too
  f.queries.length = 0
  await runRetentionColdRestamp(f.env, execute)
  let checkedManifestPlan = false
  for (const { query, params } of f.queries) {
    const plan = (f.sql.prepare(`EXPLAIN QUERY PLAN ${query}`).all(...params as any[]) as any[]).map((row) => row.detail).join(' | ')
    if (process.env.PRINT_PLANS) console.log(query.replace(/\s+/g, ' ').slice(0, 90), '=>', plan)
    // Only the json_each key list (k) may be scanned; every table is reached by its key.
    assert.doesNotMatch(plan, /\bSCAN (?!k\b)/, `${query}\n${plan}`)
    if (query.includes('FROM run_artifacts a')) {
      checkedManifestPlan = true
      // A1 unary '+' (=+a.artifact_id) must seek the 3-column expression index, never scan it.
      assert.match(plan, /SEARCH i USING INDEX idx_retention_item_artifact_release \(<expr>=\? AND status=\? AND deleted_rows=\?\)/, `${query}\n${plan}`)
    }
  }
  assert.ok(checkedManifestPlan, 'must verify manifest query EXPLAIN plan')
  // Receipts settle 5 seconds before reconciliation reads them; backdate this fixture's clock instead.
  f.sql.exec(`DROP TRIGGER learning_retention_releases_v1_immutable_update`)
  f.sql.exec(`UPDATE learning_retention_releases_v1 SET released_at=datetime('now','-1 minute')`)
  const source = retentionR2PolicyConfig('learning_lineage_v1')!.sources.find((item) => item.datasetId === 'predictions')!
  const result = await reconcileRetentionReleases(f.env, f.env.DB, source, 'learning_lineage_v1')
  assert.equal(result.checked, 3)
  assert.equal(result.reconciled, 0, 'every receipt, including the new one, already has its ops item')
})

test('coldStatsDelta counts only verified direction rows that change bucket', () => {
  const row = (id: number, level: string | null, correct: number | null) =>
    ({ id, stock_id: 1, model_name: 'm', direction_correct: correct, market_risk_level: level })
  const before = [row(1, 'green', 1), row(2, 'yellow', 0), row(3, 'green', null), row(4, 'orange', 1), row(5, 'red', 1)]
  const after = [row(1, 'yellow', 1), row(2, 'red', 0), row(3, 'black', null), row(4, 'black', 1), row(5, 'green', 1)]
  assert.deepEqual(coldStatsDelta(before, after), [{ stock_id: 1, model_name: 'm',
    d_low_total: -1 + 1, d_low_correct: 1, d_high_total: 1 + 1 - 1, d_high_correct: 1 - 1 }])
  assert.throws(() => coldStatsDelta(before, after.slice(1)), /stats_rows_mismatch/)
})

/** prediction_cold_stats_v1 as the drain would write it for the rows readers now return. */
async function drainStatsOf(env: Bindings) {
  const scratch = new DatabaseSync(':memory:')
  scratch.exec(readFileSync('domain-schemas/learning.sql', 'utf8'))
  const rows = await archived(env)
  for (const row of rows) scratch.prepare(`INSERT INTO predictions(${Object.keys(row).join(',')}) VALUES(${Object.keys(row).map(() => '?').join(',')})`)
    .run(...Object.values(row) as any[])
  const shim = { prepare: (query: string) => ({ bind: (...values: unknown[]) => ({ query, values }) }) } as any
  const statement = predictionColdStatsStatement(shim, rows.map((row) => ({ ...row, __cursor_key: row.id })))
  scratch.prepare((statement as any).query).run(...(statement as any).values)
  return scratch.prepare('SELECT * FROM prediction_cold_stats_v1 ORDER BY stock_id, model_name').all()
}
const projectStats = (rows: any[]) => rows.map((row) => Object.fromEntries(['stock_id', 'model_name',
  ...PREDICTION_COLD_STATS_COLUMNS.map(([name]) => name), 'archived_rows'].map((name) => [name, row[name]])))

test('market risk changes again before an interrupted run resumes: the pending delta lands before a second generation', async () => {
  const f = await fixture()
  f.sql.exec(`UPDATE market_risk SET risk_level='red', risk_score=72 WHERE date='2026-04-30'`) // low -> high
  f.setFault((statements) => statements.some((s) => /INSERT INTO learning_retention_releases_v1/.test(s.query)) ? 'before' : null)
  assert.equal((await runRetentionColdRestamp(f.env, execute)).status, 'error') // ops half only
  f.setFault(null)
  f.sql.exec(`UPDATE market_risk SET risk_level='green', risk_score=23 WHERE date='2026-04-30'`) // and back: high -> low
  const readyBefore = f.ready().map((m) => m.artifact_id)

  // The dry run plans only the missing learning half; the execute pass applies it and stops there.
  const plan = await runRetentionColdRestamp(f.env, { now: NOW })
  assert.deepEqual(plan.chunks.map((chunk) => chunk.status).sort(), ['unchanged', 'would_complete_learning'])
  const first = await runRetentionColdRestamp(f.env, execute)
  assert.deepEqual(first.chunks.map((chunk) => chunk.status).sort(), ['completed_learning', 'unchanged'])
  assert.deepEqual(f.ready().map((m) => m.artifact_id), readyBefore, 'no second generation in the same step')
  // Only then is the red chunk re-stamped back to green, with its own receipt and delta.
  const second = await runRetentionColdRestamp(f.env, execute)
  assert.deepEqual(second.chunks.map((chunk) => chunk.status).sort(), ['restamped', 'unchanged'])
  assert.equal(f.manifests().filter((m) => m.retention_class === 'superseded_run').length, 2)
  assert.equal(f.count('learning_retention_releases_v1'), 4)
  const third = await runRetentionColdRestamp(f.env, execute)
  assert.ok(third.chunks.every((chunk) => chunk.status === 'unchanged'))
  assert.deepEqual(projectStats(f.stats()), projectStats(await drainStatsOf(f.env)))
})

test('the ops batch rolls back when the old manifest left ready/ten_year after it was listed (changes()=1 guard)', async () => {
  const f = await fixture()
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  f.setFault((statements) => {
    if (statements.some((s) => /INSERT INTO run_artifacts/.test(s.query)))
      f.sql.prepare(`UPDATE run_artifacts SET status='integrity_blocked' WHERE artifact_id=?`).run(stale.artifact_id)
    return null
  })
  const result = await runRetentionColdRestamp(f.env, execute)
  assert.equal(result.status, 'error')
  assert.match(result.error!, /CHECK constraint failed/)
  // Nothing of the batch committed: no new manifest, no run item, no receipt; the old one is as the other writer left it.
  const rows = f.manifests()
  assert.equal(rows.length, 2)
  const old = rows.find((m) => m.artifact_id === stale.artifact_id)
  assert.deepEqual([old.retention_class, old.status], ['ten_year_cold_archive', 'integrity_blocked'])
  assert.equal(Number((f.sql.prepare(`SELECT COUNT(*) n FROM data_retention_run_items WHERE dataset_id='cold-restamp:predictions'`).get() as any).n), 0)
  assert.equal(f.count('learning_retention_releases_v1'), 2)
})

test('the learning batch rolls back when a cold stats total would go negative or below its correct count', async () => {
  // red moves model_a low -> high: d_low_total -3, d_low_correct -1, d_high_total +3, d_high_correct +1.
  for (const [label, preset] of [
    ['low_negative', 'd_low_total=2, d_low_correct=1'],
    ['low_correct_above_total', 'd_low_total=3, d_low_correct=3'],
    ['high_correct_above_total', 'd_high_total=0, d_high_correct=3'],
  ] as const) {
    const f = await fixture()
    f.sql.exec(`UPDATE market_risk SET risk_level='red', risk_score=72 WHERE date='2026-04-30'`)
    f.sql.exec(`UPDATE prediction_cold_stats_v1 SET ${preset} WHERE stock_id=9901 AND model_name='model_a'`)
    const statsBefore = f.stats()
    for (let attempt = 0; attempt < 2; attempt++) { // the first run and its resume both fail closed
      const result = await runRetentionColdRestamp(f.env, execute)
      assert.equal(result.status, 'error', label)
      assert.match(result.error!, /CHECK constraint failed/, label)
      assert.deepEqual(f.stats(), statsBefore, label)
      assert.equal(f.count('learning_retention_releases_v1'), 2, label)
    }
  }
})

test('a failed learning half whose new generation sorts before the cursor is revisited on resume', async () => {
  const f = await fixture()
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  // Pick a red score whose new content address sorts before the cursor this pass starts from.
  const cursor = stale.artifact_id.slice(0, -1)
  // Every payload field moves both addresses, so search widely: 40 scores missed when `source_table` was added.
  let planned: string | undefined
  for (let score = 60; score < 1000 && !planned; score++) {
    f.sql.prepare(`UPDATE market_risk SET risk_level='red', risk_score=? WHERE date='2026-04-30'`).run(score)
    const plan = await runRetentionColdRestamp(f.env, { cursor, limit: 1, now: NOW })
    const id = plan.chunks[0].new_artifact_id!
    if (id < cursor) planned = id
  }
  assert.ok(planned, 'a score with a lower content address exists')
  f.setFault((statements) => statements.some((s) => /INSERT INTO learning_retention_releases_v1/.test(s.query)) ? 'before' : null)
  const failed = await runRetentionColdRestamp(f.env, { ...execute, cursor, limit: 1 })
  assert.equal(failed.status, 'error')
  assert.equal(failed.chunks[0].new_artifact_id, planned)
  assert.ok(failed.next_cursor! < planned!, 'the cursor moves back below the new generation')
  f.setFault(null)

  // Resuming from next_cursor (not from the start) finishes the learning half and stops there.
  const resumed = await runRetentionColdRestamp(f.env, { ...execute, cursor: failed.next_cursor, limit: 25 })
  assert.equal(resumed.status, 'success')
  assert.deepEqual(resumed.chunks.map((chunk) => [chunk.artifact_id, chunk.status]), [[planned, 'completed_learning']])
  assert.equal(resumed.next_cursor, failed.next_cursor, 'the finished chunk is re-checked on the next pass')
  assert.equal(resumed.done, false)
  const next = await runRetentionColdRestamp(f.env, { ...execute, cursor: resumed.next_cursor, limit: 25 })
  assert.ok(next.chunks.length >= 1 && next.chunks.every((chunk) => chunk.status === 'unchanged'))
  assert.equal(next.chunks[0].artifact_id, planned)
  assert.deepEqual(projectStats(f.stats()), projectStats(await drainStatsOf(f.env)))
})

test('an ops batch that fails before its commit keeps the cursor below the old chunk, even when the new address sorts after it', async () => {
  const f = await fixture()
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  const cursor = stale.artifact_id.slice(0, -1)
  // Every payload field moves both addresses, so search widely: 40 scores missed when `source_table` was added.
  let planned: string | undefined
  for (let score = 60; score < 1000 && !planned; score++) {
    f.sql.prepare(`UPDATE market_risk SET risk_level='red', risk_score=? WHERE date='2026-04-30'`).run(score)
    const id = (await runRetentionColdRestamp(f.env, { cursor, limit: 1, now: NOW })).chunks[0].new_artifact_id!
    if (id > stale.artifact_id) planned = id
  }
  assert.ok(planned, 'a score with a higher content address exists')
  f.setFault((statements) => statements.some((s) => /INSERT INTO run_artifacts/.test(s.query)) ? 'before' : null)
  const failed = await runRetentionColdRestamp(f.env, { ...execute, cursor, limit: 1 })
  assert.equal(failed.status, 'error')
  assert.equal(failed.next_cursor, cursor, 'the old chunk is still ready and must be retried')
  f.setFault(null)
  const resumed = await runRetentionColdRestamp(f.env, { ...execute, cursor: failed.next_cursor, limit: 1 })
  assert.deepEqual(resumed.chunks.map((chunk) => [chunk.artifact_id, chunk.status, chunk.new_artifact_id]), [[stale.artifact_id, 'restamped', planned]])
})

test('a pending learning half whose superseded chunk no longer matches fails closed', async () => {
  const f = await fixture()
  f.sql.exec(`UPDATE market_risk SET risk_level='red', risk_score=72 WHERE date='2026-04-30'`)
  const [stale] = f.ready().filter((m) => JSON.parse(m.metadata_json).coverage_start === '2026-04-30')
  f.setFault((statements) => statements.some((s) => /INSERT INTO learning_retention_releases_v1/.test(s.query)) ? 'before' : null)
  assert.equal((await runRetentionColdRestamp(f.env, execute)).status, 'error')
  f.setFault(null)
  const pending = f.ready().find((m) => JSON.parse(m.metadata_json).market_risk_restamp)!
  const statsBefore = f.stats()
  const tamper = {
    // the new chunk names another checksum than the superseded row holds
    named_checksum: () => f.sql.prepare(`UPDATE run_artifacts SET metadata_json=json_set(metadata_json,'$.market_risk_restamp.supersedes_checksum',?) WHERE artifact_id=?`)
      .run(`sha256:${'0'.repeat(64)}`, pending.artifact_id),
    // the superseded row is gone
    missing_row: () => f.sql.prepare(`UPDATE run_artifacts SET metadata_json=json_set(metadata_json,'$.market_risk_restamp.supersedes_artifact_id',?) WHERE artifact_id=?`)
      .run('artifact:none', pending.artifact_id),
    // the superseded row lost its release proof
    release_proof: () => f.sql.prepare(`UPDATE data_retention_run_items SET status='error' WHERE json_extract(evidence_json,'$.artifact_id')=?`)
      .run(stale.artifact_id),
  }
  const original = f.sql.prepare(`SELECT metadata_json FROM run_artifacts WHERE artifact_id=?`).get(pending.artifact_id) as any
  for (const [label, apply] of Object.entries(tamper)) {
    f.sql.prepare(`UPDATE run_artifacts SET metadata_json=? WHERE artifact_id=?`).run(original.metadata_json, pending.artifact_id)
    apply()
    for (const options of [{ now: NOW }, execute]) {
      const result = await runRetentionColdRestamp(f.env, options)
      assert.equal(result.status, 'error', label)
      assert.match(result.error!, /superseded_chunk_missing$/, label)
    }
    assert.deepEqual(f.stats(), statsBefore, label)
    assert.equal(f.count('learning_retention_releases_v1'), 2, label)
    assert.equal(f.ready().length, 2, `${label}: no further generation is written`)
  }
})

test('as-of lookup: a row on the prediction date itself wins; gaps and dates before the first row resolve as verify_service does', async () => {
  const sql = new DatabaseSync(':memory:')
  sql.exec(readFileSync('domain-schemas/core.sql', 'utf8').match(/CREATE TABLE IF NOT EXISTS market_risk \([\s\S]*?\n\);/)![0])
  for (const risk of FIXTURE.market_risk) sql.prepare('INSERT INTO market_risk(date, risk_level, risk_score) VALUES(?,?,?)')
    .run(risk.date, risk.risk_level, risk.risk_score)
  const core = { prepare: (query: string) => ({ bind: (...params: unknown[]) => ({
    all: async () => ({ results: sql.prepare(query).all(...params as any[]).map((row) => ({ ...row })) }) }) }) } as unknown as D1Database
  const risk = await loadMarketRiskAsOf(core, ['2026-04-30', '2026-05-01', '2026-05-03', '2026-04-20', '2026-05-11'])
  assert.deepEqual(Object.fromEntries(risk), {
    '2026-04-20': null, // before the first row: NULL, never a later row
    '2026-04-30': { level: 'green', score: 23 }, // exact date (not 04-29's green 22)
    '2026-05-01': { level: 'yellow', score: 34 }, // exact date (not 04-30's green)
    '2026-05-03': { level: 'yellow', score: 34 }, // weekend: last row before it (05-01)
    '2026-05-11': { level: 'yellow', score: 31 }, // last row of the window, exact
  })
})

test('limit clamps to [1, 25], missing ARTIFACTS fails closed, and deletion claims block restamp before R2 put', async () => {
  const f = await fixture()
  await assert.rejects(
    () => runRetentionColdRestamp({ DB: f.env.DB } as any, { now: NOW }),
    /retention_cold_restamp_r2_binding_missing/,
  )
  f.queries.length = 0
  await runRetentionColdRestamp(f.env, { limit: 99, now: NOW })
  const hiQuery = f.queries.find((q) => q.query.includes('ORDER BY a.artifact_id LIMIT ?'))!
  assert.equal(hiQuery.params.at(-1), 25, 'limit above 25 must clamp to 25')
  f.queries.length = 0
  await runRetentionColdRestamp(f.env, { limit: 0, now: NOW })
  const loQuery = f.queries.find((q) => q.query.includes('ORDER BY a.artifact_id LIMIT ?'))!
  assert.equal(loQuery.params.at(-1), 1, 'limit below 1 must clamp to 1')

  // Deletion claim on the target new artifact/key stops restamp before writing R2.
  const plan = await runRetentionColdRestamp(f.env, { now: NOW })
  const planned = plan.chunks.find((c) => c.status === 'would_restamp')!
  const [stale] = f.ready().filter((m) => m.artifact_id === planned.artifact_id)
  // Seed a run_artifacts row for FK + a pending deletion claim matching new_r2_key.
  f.sql.prepare(`INSERT INTO run_artifacts (
    artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key,
    checksum, schema_version, row_count, byte_size, created_at, metadata_json
  ) VALUES (?, 'staging_orphan', 'ready', ?, ?, 'claim-test', ?, ?, 'd1-retention-hot-window-drain-v1', 1, 1, ?, '{}')`)
    .run('artifact:claim-conflict', stale.domain ?? 'retention_learning_lineage_v1_predictions', BUSINESS_DATE,
      planned.new_r2_key!, planned.new_checksum!, NOW)
  f.sql.prepare(`INSERT INTO artifact_deletion_claims_v1 (
    artifact_id, r2_key, checksum, status, lease_until, next_attempt_at, claimed_at
  ) VALUES ('artifact:claim-conflict', ?, ?, 'pending', ?, ?, ?)`).run(planned.new_r2_key!, planned.new_checksum!, NOW, NOW, NOW)
  f.puts.length = 0
  const blocked = await runRetentionColdRestamp(f.env, execute)
  assert.equal(blocked.status, 'error')
  assert.match(blocked.error!, /retention_cold_restamp_artifact_delete_in_progress_or_done/)
  assert.equal(f.puts.length, 0, 'must not put to R2 when deletion claim exists')
})

test('releaseProof query on interrupted-run resume also seeks idx_retention_item_artifact_release without SCAN', async () => {
  const f = await fixture()
  f.sql.exec(`UPDATE market_risk SET risk_level='red', risk_score=72 WHERE date='2026-04-30'`)
  f.setFault((statements) => statements.some((s) => /INSERT INTO learning_retention_releases_v1/.test(s.query)) ? 'before' : null)
  assert.equal((await runRetentionColdRestamp(f.env, execute)).status, 'error')
  f.setFault(null)
  f.queries.length = 0
  const resumed = await runRetentionColdRestamp(f.env, execute)
  assert.equal(resumed.status, 'success')
  assert.equal(resumed.completed_learning, 1)
  const proofQuery = f.queries.find((q) => q.query.includes('FROM run_artifacts a WHERE a.artifact_id=?'))
  assert.ok(proofQuery, 'expected releaseProof query during completed_learning resume')
  const plan = (f.sql.prepare(`EXPLAIN QUERY PLAN ${proofQuery!.query}`).all(...proofQuery!.params as any[]) as any[])
    .map((row) => row.detail).join(' | ')
  assert.doesNotMatch(plan, /\bSCAN (?!k\b)/, `${proofQuery!.query}\n${plan}`)
  assert.match(plan, /SEARCH i USING INDEX idx_retention_item_artifact_release \(<expr>=\? AND status=\? AND deleted_rows=\?\)/, plan)
})

test('admin trigger route enforces sync=1, default dry-run, confirm phrase, limit cap 25, heavy-maintenance lease, and has no scheduler job', async () => {
  const f = await fixture()
  const kvValues = new Map<string, string>()
  const routeEnv = {
    ...f.env,
    LOCAL_AUTH_BYPASS: '1',
    ENVIRONMENT: 'test',
    CF_VERSION_METADATA: { id: 'version-cold-restamp-test' },
    KV: {
      async get(key: string, type?: string) {
        const v = kvValues.get(key)
        return v == null ? null : type === 'json' ? JSON.parse(v) : v
      },
      async put(key: string, value: string) { kvValues.set(key, value) },
      async delete(key: string) { kvValues.delete(key) },
    },
  } as unknown as Bindings
  const routes = createAdminTriggerRoutes({
    buildTaskMap: (c, context) => buildAdminWorkerDomainTaskMap(c, {} as any, context),
  })

  // 1. Missing sync=1 -> rejected 409 by SYNC_REQUIRED_TASKS.
  const noSync = await routes.request('https://stockvision.invalid/api/admin/trigger/retention-cold-restamp-market-risk?force=1', { method: 'POST' }, routeEnv)
  assert.equal(noSync.status, 409)
  assert.match(await noSync.text(), /requires sync=1/)

  // 2. Default (no execute param) -> dry-run with 0 writes.
  const before = f.state()
  const dryRes = await routes.request('https://stockvision.invalid/api/admin/trigger/retention-cold-restamp-market-risk?force=1&sync=1', { method: 'POST' }, routeEnv)
  assert.equal(dryRes.status, 200, await dryRes.clone().text())
  const dryBody = await dryRes.json() as any
  assert.match(String(dryBody.result ?? JSON.stringify(dryBody)), /retention_cold_restamp_market_risk status=dry_run dry_run=true scanned=2 restamped=1/)
  assert.equal(f.state(), before, 'route dry-run must write nothing to R2/ops/learning')

  // 3. Wrong or empty execute param -> fail closed with 0 writes.
  for (const bad of ['execute=1', 'execute=', 'execute=WRONG_PHRASE']) {
    const badRes = await routes.request(`https://stockvision.invalid/api/admin/trigger/retention-cold-restamp-market-risk?force=1&sync=1&${bad}`, { method: 'POST' }, routeEnv)
    assert.notEqual(badRes.status, 200, `${bad} must be rejected`)
    assert.match(await badRes.text(), /retention_cold_restamp_execute_confirm_mismatch/)
    assert.equal(f.state(), before, `${bad} must write nothing`)
  }

  // 4. Exact confirm phrase + limit=99 -> executes restamp, clamps limit to 25, acquires d1_heavy_maintenance lease.
  f.queries.length = 0
  const execRes = await routes.request(
    `https://stockvision.invalid/api/admin/trigger/retention-cold-restamp-market-risk?force=1&sync=1&limit=99&execute=${RETENTION_COLD_RESTAMP_CONFIRM_PHRASE}`,
    { method: 'POST' },
    routeEnv,
  )
  assert.equal(execRes.status, 200, await execRes.clone().text())
  const execBody = await execRes.json() as any
  assert.match(String(execBody.result ?? JSON.stringify(execBody)), /retention_cold_restamp_market_risk status=success dry_run=false scanned=2 restamped=1/)
  const manifestQuery = f.queries.find((q) => q.query.includes('ORDER BY a.artifact_id LIMIT ?'))!
  assert.equal(manifestQuery.params.at(-1), 25, 'route limit=99 must clamp to 25')
  assert.ok(f.queries.some((q) => q.query.includes('maintenance_task_leases')), 'task must run under D1_HEAVY_MAINTENANCE_TASKS lease')

  // 5. No new scheduled job in infra/gcp-scheduler-jobs.json (SPEC #4).
  const schedulerManifest = readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')
  assert.doesNotMatch(schedulerManifest, /retention-cold-restamp-market-risk/)
})
