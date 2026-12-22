import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { Hono } from 'hono'
import { adminReadRoutes } from '../routes/adminReadRoutes'
import { listStrategySpecsForLearning, seedDefaultStrategySpecRegistry } from './strategyLearning'
import { buildStrategyProductionContributionFirewall } from './strategyProductionContributionFirewall'
import { persistStrategyProductionPolicy } from './strategyProductionPolicyStore'
import { STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION, type StrategyEvidenceMetricRow } from './strategyEvidenceMetrics'
import { METRIC_ROWS_CTE_SQL, publishMetricSnapshot } from './strategyMetricSnapshots'
import { materializeStrategyMultiHorizonOutcomes } from './strategyMultiHorizonOutcomes'
import {
  LATEST_METRIC_V1_ROWS_SQL,
  LATEST_METRIC_V1_RUNS_ALL_SQL,
  LATEST_METRIC_V1_RUNS_SINCE_SQL,
  LATEST_METRIC_V2_MAX_DATE_SQL,
  LATEST_METRIC_V2_PREV_DATE_SQL,
  LATEST_METRIC_V2_ROWS_SQL,
  LATEST_METRIC_V2_RUN_SQL,
  LATEST_METRIC_V2_RUNS_FOR_DATE_SQL,
  OUTCOME_HORIZON_COUNT_SQL,
  OUTCOME_HORIZON_PRESENCE_PROBE_SQL,
  readLatestAuthorityBridgeMetricRows,
  readOutcomeHorizonCoverage,
  readThroughWorkerCacheWithStaleFallback,
  STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY,
  STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION,
  STRATEGY_OUTCOME_HORIZON_COUNTS_TTL_SECONDS,
  workerReadCacheLastGoodKey,
  writeOutcomeHorizonCountsSnapshot,
  type StrategyEvidenceMetricApiRow,
} from './strategyEvidenceProfilesRead'
import { twToday } from './dateUtils'
import { workerErrorResponse } from './workerErrorResponse'
import { resetWorkerReadCacheMemory, workerReadCacheKey } from './workerReadCache'

const OPS_SCHEMA = readFileSync('domain-schemas/ops.sql', 'utf8')
const LEARNING_SCHEMA = readFileSync('domain-schemas/learning.sql', 'utf8')

function buildMigratedLearningSqlite(): DatabaseSync {
  const sql = new DatabaseSync(':memory:')
  const dir = 'domain-migrations/learning'
  const files = readdirSync(dir).filter((f) => f.endsWith('.sql')).sort()
  for (const file of files) {
    sql.exec(readFileSync(join(dir, file), 'utf8'))
  }
  return sql
}

type RecordedDb = {
  db: D1Database
  sql: DatabaseSync
  prepared: string[]
  clearPrepared: () => void
  setThrowPredicate: (pred: ((query: string) => Error | null) | null) => void
}

function wrapSqliteD1(sql: DatabaseSync): RecordedDb {
  const prepared: string[] = []
  let throwPred: ((query: string) => Error | null) | null = null

  const makeStmt = (query: string, args: unknown[] = []) => ({
    bind(...values: unknown[]) {
      return makeStmt(query, values)
    },
    async first(col?: string) {
      const err = throwPred?.(query)
      if (err) throw err
      const row = sql.prepare(query).get(...(args as any[])) as Record<string, unknown> | undefined
      if (!row) return null
      return col ? (row[col] ?? null) : row
    },
    async all() {
      const err = throwPred?.(query)
      if (err) throw err
      return { results: sql.prepare(query).all(...(args as any[])), success: true }
    },
    async run() {
      const err = throwPred?.(query)
      if (err) throw err
      const info = sql.prepare(query).run(...(args as any[]))
      return { success: true, meta: { changes: Number(info.changes ?? 0) } }
    },
  })

  const db = {
    prepare(query: string) {
      prepared.push(query)
      return makeStmt(query)
    },
    async batch(statements: any[]) {
      const out = []
      for (const s of statements) out.push(await s.run())
      return out
    },
    async exec(query: string) {
      sql.exec(query)
      return { count: 1, duration: 0 }
    },
  } as unknown as D1Database

  return {
    db,
    sql,
    prepared,
    clearPrepared: () => { prepared.length = 0 },
    setThrowPredicate: (pred) => { throwPred = pred },
  }
}

function makeKv() {
  const store = new Map<string, string>()
  const puts: Array<{ key: string; value: string; expirationTtl?: number }> = []
  let throwOnPut: Error | null = null
  const kv = {
    get: async (key: string) => store.get(key) ?? null,
    put: async (key: string, value: string, options?: { expirationTtl?: number }) => {
      if (throwOnPut) throw throwOnPut
      store.set(key, value)
      puts.push({ key, value, expirationTtl: options?.expirationTtl })
    },
    delete: async (key: string) => { store.delete(key) },
  }
  return {
    kv: kv as unknown as KVNamespace,
    store,
    puts,
    setThrowOnPut: (err: Error | null) => { throwOnPut = err },
  }
}

function seedOutcomeRows(sql: DatabaseSync, rows: Array<{ symbol: string; signalDate: string; horizon: number }>) {
  const stmt = sql.prepare(`
    INSERT INTO canonical_selection_outcomes_v1 (
      signal_date, symbol, producer_run_id, horizon_days, entry_date, exit_date, outcome_known_date,
      market_segment, sector, gross_return, transaction_cost_bps, absolute_return_net,
      benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
      adjustment_source, reference_contract_version
    ) VALUES (?, ?, 'run-1', ?, '2026-12-10', '2026-12-11', '2026-12-11', 'TWSE', 'tech', 0.02, 18, 0.0182, 0.005, 'sector', 0.0132, 0.8,
      'price_horizon_labels_v2:finlab_primary_canonical_mirror', 'canonical-selection-reference-v2')
  `)
  for (const r of rows) {
    stmt.run(r.signalDate, r.symbol, r.horizon)
  }
}

test('3.1 E1: valid KV snapshot reads 0 outcome rows; missing or target_db mismatch falls back to exact 3 LIMIT 1 probes', async () => {
  const learning = wrapSqliteD1(buildMigratedLearningSqlite())
  seedOutcomeRows(learning.sql, [
    { symbol: '2330', signalDate: '2026-12-09', horizon: 3 },
    { symbol: '2317', signalDate: '2026-12-09', horizon: 3 },
    { symbol: '2330', signalDate: '2026-12-09', horizon: 5 },
    { symbol: '2454', signalDate: '2026-12-09', horizon: 10 },
  ])
  const { kv, puts, store } = makeKv()

  // Writer writes 14d KV snapshot
  const snap = await writeOutcomeHorizonCountsSnapshot(kv, learning.db, {
    asOfDate: '2026-12-11',
    targetDb: 'shadow_learning',
    nowMs: () => Date.parse('2026-12-11T14:00:00.000Z'),
  })
  assert.equal(snap.schema_version, STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION)
  assert.equal(snap.target_db, 'shadow_learning')
  assert.deepEqual(snap.counts, [
    { horizon_days: 3, outcome_rows: 2 },
    { horizon_days: 5, outcome_rows: 1 },
    { horizon_days: 10, outcome_rows: 1 },
  ])
  assert.equal(puts.length, 1)
  assert.equal(puts[0].key, STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY)
  assert.equal(puts[0].expirationTtl, STRATEGY_OUTCOME_HORIZON_COUNTS_TTL_SECONDS)

  // Reader with matching target_db -> 0 D1 queries
  learning.clearPrepared()
  const hit = await readOutcomeHorizonCoverage(kv, learning.db, 'shadow_learning')
  assert.equal(learning.prepared.length, 0, 'valid snapshot must not touch D1')
  assert.equal(hit.coverageSource, 'materialized_counts')
  assert.equal(hit.coverageAsOf, '2026-12-11')
  assert.equal(hit.degraded, false)
  assert.deepEqual(hit.coverage, [
    { horizon_days: 3, outcome_rows: 2 },
    { horizon_days: 5, outcome_rows: 1 },
    { horizon_days: 10, outcome_rows: 1 },
  ])

  // Mismatched target_db -> treated as missing -> exactly 3 LIMIT 1 probes
  learning.clearPrepared()
  const mismatch = await readOutcomeHorizonCoverage(kv, learning.db, 'learning')
  assert.equal(learning.prepared.length, 3, 'target_db mismatch must run exactly 3 LIMIT 1 probes')
  for (const q of learning.prepared) assert.match(q, /LIMIT 1/)
  assert.equal(mismatch.coverageSource, 'presence_probe')
  assert.equal(mismatch.coverageAsOf, null)
  assert.equal(mismatch.degraded, false)
  assert.deepEqual(mismatch.coverage, [
    { horizon_days: 3, outcome_rows: null },
    { horizon_days: 5, outcome_rows: null },
    { horizon_days: 10, outcome_rows: null },
  ])

  // Missing snapshot -> exactly 3 LIMIT 1 probes
  store.clear()
  learning.clearPrepared()
  const missing = await readOutcomeHorizonCoverage(kv, learning.db, 'shadow_learning')
  assert.equal(learning.prepared.length, 3)
  assert.equal(missing.coverageSource, 'presence_probe')
  assert.deepEqual(missing.coverage, [
    { horizon_days: 3, outcome_rows: null },
    { horizon_days: 5, outcome_rows: null },
    { horizon_days: 10, outcome_rows: null },
  ])
})

test('3.1 E1 materializer: snapshot write failure does not change materializeStrategyMultiHorizonOutcomes return or throw', async () => {
  const learning = wrapSqliteD1(buildMigratedLearningSqlite())
  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec(OPS_SCHEMA)
  const ops = wrapSqliteD1(opsSql)
  const { kv, setThrowOnPut, store } = makeKv()

  const env = {
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
    LEARNING_DB: learning.db,
    OPS_DB: ops.db,
    DB: learning.db,
    KV: kv,
  } as any

  const okRes = await materializeStrategyMultiHorizonOutcomes(env, { asOfDate: '2026-12-11' })
  assert.ok(store.has(STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY), 'materializer should write horizon counts KV snapshot')

  store.clear()
  setThrowOnPut(new Error('KV_WRITE_FAILED'))
  const failKvRes = await materializeStrategyMultiHorizonOutcomes(env, { asOfDate: '2026-12-11' })
  assert.deepEqual(failKvRes, okRes, 'snapshot write failure must not alter materializer return value')
  assert.equal(store.has(STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY), false)
})

function makeMetricRow(opts: {
  strategyId: string
  metricName: string
  value: number
  date: string
  definition?: string
  horizon?: 3 | 5 | 10
}): StrategyEvidenceMetricRow {
  return {
    strategy_id: opts.strategyId,
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'bucket_a',
    primary_horizon_days: opts.horizon ?? 5,
    metric_name: opts.metricName,
    metric_value: opts.value,
    metric_status: 'ready' as const,
    sample_count: 40,
    mature_dates: 25,
    date_start: '2026-10-01',
    date_end: opts.date,
    outcome_as_of_date: opts.date,
    definition_version: opts.definition ?? STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
    evidence_json: JSON.stringify({ tag: `${opts.strategyId}:${opts.date}:${opts.value}` }),
  } as unknown as StrategyEvidenceMetricRow
}

async function legacyMetricQuery(db: D1Database, definitionVersion: string): Promise<StrategyEvidenceMetricApiRow[]> {
  const res = await db.prepare(`
    ${METRIC_ROWS_CTE_SQL}, revisions AS (
      SELECT *,DENSE_RANK() OVER (ORDER BY outcome_as_of_date DESC,datetime(snapshot_created_at) DESC,snapshot_run_id DESC) snapshot_rank
      FROM metric_snapshot_rows WHERE definition_version=? AND source_mode='authority_bridge'
    ) SELECT strategy_id,strategy_version,primary_horizon_days,metric_name,metric_value,metric_status,
      sample_count,mature_dates,outcome_as_of_date,definition_version,evidence_json
      FROM revisions WHERE snapshot_rank=1 ORDER BY strategy_id,strategy_version,metric_name
  `).bind(definitionVersion).all<StrategyEvidenceMetricApiRow>()
  return res.results ?? []
}

test('3.2 E2 equivalence: multi-date, same-day revisions, v1+v2 mix, empty run, wrong definition match legacy DENSE_RANK exactly', async () => {
  const learning = wrapSqliteD1(buildMigratedLearningSqlite())
  const def = STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION

  // 1) Older v1 run on 2026-12-08
  learning.sql.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_runs_v1
      (snapshot_run_id, outcome_as_of_date, definition_version, source_mode, materialization_source, status,
       profile_count, observation_count, metric_row_count, ready_row_count, payload_checksum, created_at)
    VALUES ('v1-run-08', '2026-12-08', ?, 'authority_bridge', 'fixture', 'ready', 1, 20, 1, 1, ?, '2026-12-08 15:00:00')
  `).run(def, 'a'.repeat(64))
  learning.sql.prepare(`
    INSERT INTO strategy_evidence_metrics_v1
      (strategy_id, strategy_version, strategy_status, alpha_bucket, primary_horizon_days,
       metric_name, metric_value, metric_status, sample_count, mature_dates, date_start, date_end,
       outcome_as_of_date, definition_version, evidence_json)
    VALUES ('s_old', 'v1', 'active', 'b', 5, 'avg_alpha', 0.01, 'ready', 30, 20, '2026-10-01', '2026-12-08',
            '2026-12-08', ?, '{"from":"v1-08"}')
  `).run(def)

  // 2) Two v2 revisions on same date 2026-12-10 with different created_at
  const r10a = await publishMetricSnapshot(learning.db, {
    date: '2026-12-10', definition: def, mode: 'authority_bridge', scope: 'daily:rev1',
    source: 'fixture', profiles: 1, observations: 30, readyRows: 2,
    rows: [
      makeMetricRow({ strategyId: 's_b', metricName: 'hit_rate', value: 0.11, date: '2026-12-10' }),
      makeMetricRow({ strategyId: 's_a', metricName: 'avg_cost_net_alpha', value: 0.12, date: '2026-12-10' }),
    ],
  })
  learning.sql.prepare('UPDATE strategy_evidence_metric_snapshot_runs_v2 SET created_at=? WHERE snapshot_run_id=?')
    .run('2026-12-10 15:00:00', r10a.snapshot_run_id)

  const r10b = await publishMetricSnapshot(learning.db, {
    date: '2026-12-10', definition: def, mode: 'authority_bridge', scope: 'daily:rev2',
    source: 'fixture', profiles: 1, observations: 30, readyRows: 2,
    rows: [
      makeMetricRow({ strategyId: 's_b', metricName: 'hit_rate', value: 0.21, date: '2026-12-10' }),
      makeMetricRow({ strategyId: 's_a', metricName: 'avg_cost_net_alpha', value: 0.22, date: '2026-12-10' }),
    ],
  })
  learning.sql.prepare('UPDATE strategy_evidence_metric_snapshot_runs_v2 SET created_at=? WHERE snapshot_run_id=?')
    .run('2026-12-10 16:00:00', r10b.snapshot_run_id)

  // 3) Empty v2 run on NEWER date 2026-12-11 (must be skipped via EXISTS!)
  await publishMetricSnapshot(learning.db, {
    date: '2026-12-11', definition: def, mode: 'authority_bridge', scope: 'daily:empty',
    source: 'fixture', profiles: 0, observations: 0, readyRows: 0, rows: [],
  })

  // 4) Wrong definition_version v2 run on NEWER date 2026-12-11 (must be skipped!)
  await publishMetricSnapshot(learning.db, {
    date: '2026-12-11', definition: 'other-definition-v0', mode: 'authority_bridge', scope: 'daily:other-def',
    source: 'fixture', profiles: 1, observations: 10, readyRows: 1,
    rows: [makeMetricRow({ strategyId: 's_wrong', metricName: 'hit_rate', value: 0.99, date: '2026-12-11', definition: 'other-definition-v0' })],
  })

  // 5) Non-authority_bridge v2 run on 2026-12-12 (must be skipped!)
  await publishMetricSnapshot(learning.db, {
    date: '2026-12-12', definition: def, mode: 'learning_target', scope: 'daily:target',
    source: 'fixture', profiles: 1, observations: 10, readyRows: 1,
    rows: [makeMetricRow({ strategyId: 's_target', metricName: 'hit_rate', value: 0.77, date: '2026-12-12' })],
  })

  // Case A: v2 wins (2026-12-10 rev2) and v1 metrics table is NOT even queried!
  learning.clearPrepared()
  const actualV2 = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const v1TableQueries = learning.prepared.filter((q) => q.includes('FROM strategy_evidence_metrics_v1'))
  assert.equal(v1TableQueries.length, 0, 'when v2 is newer than v1, strategy_evidence_metrics_v1 must not be queried')
  const expectedV2 = await legacyMetricQuery(learning.db, def)
  assert.equal(actualV2.degraded, false)
  assert.equal(expectedV2.length, 2)
  assert.deepEqual(actualV2.rows, expectedV2)
  assert.equal(actualV2.rows[0].metric_value, 0.22)

  // Case B: v1 wins (insert newer v1 run on 2026-12-11 + empty v1 run on 2026-12-12!)
  learning.sql.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_runs_v1
      (snapshot_run_id, outcome_as_of_date, definition_version, source_mode, materialization_source, status,
       profile_count, observation_count, metric_row_count, ready_row_count, payload_checksum, created_at)
    VALUES ('v1-empty-12', '2026-12-12', ?, 'authority_bridge', 'fixture', 'ready', 0, 0, 0, 0, ?, '2026-12-12 15:00:00'),
           ('v1-win-11', '2026-12-11', ?, 'authority_bridge', 'fixture', 'ready', 1, 30, 1, 1, ?, '2026-12-11 18:00:00')
  `).run(def, 'b'.repeat(64), def, 'c'.repeat(64))
  learning.sql.prepare(`
    INSERT INTO strategy_evidence_metrics_v1
      (strategy_id, strategy_version, strategy_status, alpha_bucket, primary_horizon_days,
       metric_name, metric_value, metric_status, sample_count, mature_dates, date_start, date_end,
       outcome_as_of_date, definition_version, evidence_json)
    VALUES ('s_v1_win', 'v1', 'active', 'b', 5, 'avg_alpha', 0.33, 'ready', 45, 30, '2026-10-01', '2026-12-11',
            '2026-12-11', ?, '{"from":"v1-11"}')
  `).run(def)

  const actualV1 = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const expectedV1 = await legacyMetricQuery(learning.db, def)
  assert.equal(actualV1.degraded, false)
  assert.equal(expectedV1.length, 1)
  assert.deepEqual(actualV1.rows, expectedV1)
  assert.equal(actualV1.rows[0].strategy_id, 's_v1_win')

  // S5-F: v1 and v2 on the SAME outcome_as_of_date with different created_at -> newer created_at wins.
  // Insert a v2 run on 2026-12-11 with EARLIER created_at (10:00:00 < v1 18:00:00) -> v1 must still win.
  const v2OlderSameDay = await publishMetricSnapshot(learning.db, {
    date: '2026-12-11',
    definition: def,
    mode: 'authority_bridge',
    scope: 'daily:v2-older',
    source: 'fixture',
    profiles: 1,
    observations: 30,
    readyRows: 1,
    rows: [makeMetricRow({ strategyId: 's_v2_old', metricName: 'avg_alpha', value: 0.11, date: '2026-12-11', definition: def })],
  })
  learning.sql.prepare('UPDATE strategy_evidence_metric_snapshot_runs_v2 SET created_at=? WHERE snapshot_run_id=?')
    .run('2026-12-11 10:00:00', v2OlderSameDay.snapshot_run_id)
  const sameDayV1Wins = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const expectedSameDayV1 = await legacyMetricQuery(learning.db, def)
  assert.deepEqual(sameDayV1Wins.rows, expectedSameDayV1)
  assert.equal(sameDayV1Wins.rows[0].strategy_id, 's_v1_win')

  // Now insert a v2 run on 2026-12-11 with NEWER created_at (20:00:00 > v1 18:00:00) -> v2 must win.
  const v2NewerSameDay = await publishMetricSnapshot(learning.db, {
    date: '2026-12-11',
    definition: def,
    mode: 'authority_bridge',
    scope: 'daily:v2-newer',
    source: 'fixture',
    profiles: 1,
    observations: 30,
    readyRows: 1,
    rows: [makeMetricRow({ strategyId: 's_v2_new', metricName: 'avg_alpha', value: 0.55, date: '2026-12-11', definition: def })],
  })
  learning.sql.prepare('UPDATE strategy_evidence_metric_snapshot_runs_v2 SET created_at=? WHERE snapshot_run_id=?')
    .run('2026-12-11 20:00:00', v2NewerSameDay.snapshot_run_id)
  const sameDayV2Wins = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const expectedSameDayV2 = await legacyMetricQuery(learning.db, def)
  assert.deepEqual(sameDayV2Wins.rows, expectedSameDayV2)
  assert.equal(sameDayV2Wins.rows[0].strategy_id, 's_v2_new')
})

test('3.3 EXPLAIN QUERY PLAN: v2 run picker & all hot SQLs verified (0 SCAN, 0 TEMP B-TREE on runs_v2/rows_v2 under both migrations and learning.sql)', () => {
  const migratedSql = buildMigratedLearningSqlite()
  const snapshotSql = new DatabaseSync(':memory:')
  snapshotSql.exec(LEARNING_SCHEMA)

  const planText = (sql: DatabaseSync, query: string, params: unknown[]) =>
    (sql.prepare(`EXPLAIN QUERY PLAN ${query}`).all(...(params as any[])) as Array<{ detail: string }>)
      .map((r) => r.detail)
      .join('\n')

  for (const [label, sql] of [['migrations', migratedSql], ['learning.sql', snapshotSql]] as const) {
    const e1Count = planText(sql, OUTCOME_HORIZON_COUNT_SQL, [5])
    assert.match(e1Count, /SEARCH canonical_selection_outcomes_v1 USING COVERING INDEX idx_canonical_selection_outcomes_v1_known \(horizon_days=\?\)/, label)
    assert.doesNotMatch(e1Count, /\bSCAN\b/, label)

    const e1Probe = planText(sql, OUTCOME_HORIZON_PRESENCE_PROBE_SQL, [5])
    assert.match(e1Probe, /SEARCH canonical_selection_outcomes_v1 USING COVERING INDEX idx_canonical_selection_outcomes_v1_known \(horizon_days=\?\)/, label)
    assert.doesNotMatch(e1Probe, /\bSCAN\b/, label)

    // Card #817: v2 run picker MUST use index seek (0 SCAN, 0 TEMP B-TREE) on runs_v2 and rows_v2.
    const e2v2Pick = planText(sql, LATEST_METRIC_V2_RUN_SQL, [
      STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
      STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
    ])
    assert.match(e2v2Pick, /SEARCH s USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v2_2 \(outcome_as_of_date=\? AND definition_version=\? AND source_mode=\?\)/, label)
    assert.match(e2v2Pick, /SEARCH r USING COVERING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v2_2/, label)
    assert.match(e2v2Pick, /SEARCH m EXISTS USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_rows_v2_1 \(snapshot_run_id=\?\)|SEARCH m USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_rows_v2_1 \(snapshot_run_id=\?\)/, label)
    assert.doesNotMatch(e2v2Pick, /\bSCAN\b/, `${label} fast-path v2 run picker must not SCAN:\n${e2v2Pick}`)
    assert.doesNotMatch(e2v2Pick, /TEMP B-TREE/, `${label} fast-path v2 run picker must not use TEMP B-TREE:\n${e2v2Pick}`)

    const e2v2MaxDate = planText(sql, LATEST_METRIC_V2_MAX_DATE_SQL, [])
    assert.match(e2v2MaxDate, /SEARCH s USING COVERING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v2_2/, label)
    assert.doesNotMatch(e2v2MaxDate, /\bSCAN\b/, `${label} max-date seek must not SCAN:\n${e2v2MaxDate}`)
    assert.doesNotMatch(e2v2MaxDate, /TEMP B-TREE/, `${label} max-date seek must not use TEMP B-TREE:\n${e2v2MaxDate}`)

    const e2v2PrevDate = planText(sql, LATEST_METRIC_V2_PREV_DATE_SQL, ['2026-12-11'])
    assert.match(e2v2PrevDate, /SEARCH s USING COVERING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v2_2 \(outcome_as_of_date<\?\)/, label)
    assert.doesNotMatch(e2v2PrevDate, /\bSCAN\b/, `${label} prev-date seek must not SCAN:\n${e2v2PrevDate}`)
    assert.doesNotMatch(e2v2PrevDate, /TEMP B-TREE/, `${label} prev-date seek must not use TEMP B-TREE:\n${e2v2PrevDate}`)

    const e2v2ForDate = planText(sql, LATEST_METRIC_V2_RUNS_FOR_DATE_SQL, [
      '2026-12-11',
      STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
      STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
    ])
    assert.match(e2v2ForDate, /SEARCH s USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v2_2 \(outcome_as_of_date=\? AND definition_version=\? AND source_mode=\?\)/, label)
    assert.match(e2v2ForDate, /SEARCH m EXISTS USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_rows_v2_1 \(snapshot_run_id=\?\)|SEARCH m USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_rows_v2_1 \(snapshot_run_id=\?\)/, label)
    assert.doesNotMatch(e2v2ForDate, /\bSCAN\b/, `${label} date-bound v2 run picker must not SCAN:\n${e2v2ForDate}`)
    assert.doesNotMatch(e2v2ForDate, /TEMP B-TREE/, `${label} date-bound v2 run picker must not use TEMP B-TREE:\n${e2v2ForDate}`)

    const e2v2Rows = planText(sql, LATEST_METRIC_V2_ROWS_SQL, ['run-1', STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION])
    assert.match(e2v2Rows, /SEARCH m USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_rows_v2_1 \(snapshot_run_id=\?\)/, label)
    assert.doesNotMatch(e2v2Rows, /\bSCAN\b/, label)

    const e2v1Range = planText(sql, LATEST_METRIC_V1_RUNS_SINCE_SQL, ['2026-12-11', STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION])
    assert.match(e2v1Range, /SEARCH s USING INDEX sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v1_2/, label)
    assert.doesNotMatch(e2v1Range, /\bSCAN\b/, label)

    // F3(a) C2 accepted fallback plans: only executed when v2 has 0 winners (v1 frozen since 2026-08-19, n=4,030).
    const e2v1RunsAll = planText(sql, LATEST_METRIC_V1_RUNS_ALL_SQL, [STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION])
    assert.match(e2v1RunsAll, /SCAN s USING INDEX idx_strategy_evidence_metric_snapshot_runs_date/, label)

    const e2v1Rows = planText(sql, LATEST_METRIC_V1_ROWS_SQL, ['2026-12-11', STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION])
    assert.match(e2v1Rows, /SCAN strategy_evidence_metrics_v1 USING INDEX idx_strategy_evidence_metrics_v1_strategy/, label)
  }
})

test('3.3b Card #817 E2 run-picker: empty table, fast-path 1-query seek, mixed timestamps, fallback step-back, and prod-scale <=1% scan cost vs legacy', async () => {
  const sql = new DatabaseSync(':memory:')
  sql.exec(LEARNING_SCHEMA)
  const learning = wrapSqliteD1(sql)
  const def = STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION

  // 1) Empty tables -> [] matching legacy
  const emptyActual = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const emptyExpected = await legacyMetricQuery(learning.db, def)
  assert.equal(emptyActual.degraded, false)
  assert.deepEqual(emptyActual.rows, emptyExpected)
  assert.equal(emptyActual.rows.length, 0)

  // 2) Prod-scale fixture: 60 old v3 runs x 260 rows (15,600 rows) + 30 v4 runs x 4 rows,
  //    plus same-day revisions with mixed ISO-Z / SQLite datetime formats and tie-breaking by snapshot_run_id.
  const insRun = sql.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_runs_v2 (
      snapshot_run_id, outcome_as_of_date, definition_version, source_mode, publication_scope,
      materialization_source, status, profile_count, observation_count, metric_row_count,
      ready_row_count, payload_checksum, created_at
    ) VALUES (?, ?, ?, ?, ?, 'fixture', 'ready', 1, 30, ?, ?, ?, ?)
  `)
  const insRow = sql.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_rows_v2 (snapshot_run_id, row_index, row_json)
    VALUES (?, ?, ?)
  `)
  sql.exec('BEGIN')
  for (let i = 0; i < 60; i++) {
    const month = 7 + Math.floor(i / 28)
    const day = (i % 28) + 1
    const date = `2026-${String(month).padStart(2, '0')}-${String(day).padStart(2, '0')}`
    const runId = `v3:${date}:daily`
    insRun.run(runId, date, 'strategy-evidence-metrics-v3', 'authority_bridge', 'daily', 260, 260, 'a'.repeat(64), `${date} 15:00:00`)
    for (let r = 0; r < 260; r++) {
      insRow.run(runId, r, JSON.stringify(makeMetricRow({
        strategyId: `s_${String(r).padStart(3, '0')}`,
        metricName: 'avg_alpha',
        value: 0.01,
        date,
        definition: 'strategy-evidence-metrics-v3',
      })))
    }
  }
  for (let i = 0; i < 30; i++) {
    const month = 11 + Math.floor(i / 28)
    const day = (i % 28) + 1
    const date = `2026-${String(month).padStart(2, '0')}-${String(day).padStart(2, '0')}`
    const runId = `v4:${date}:rev1`
    insRun.run(runId, date, def, 'authority_bridge', 'daily:rev1', 2, 2, 'b'.repeat(64), `${date} 15:00:00`)
    insRow.run(runId, 0, JSON.stringify(makeMetricRow({ strategyId: 's_b', metricName: 'hit_rate', value: 0.1 + i * 0.001, date, definition: def })))
    insRow.run(runId, 1, JSON.stringify(makeMetricRow({ strategyId: 's_a', metricName: 'avg_alpha', value: 0.2 + i * 0.001, date, definition: def })))
  }
  // Same latest date (2026-12-02): add ISO-Z timestamp revision (16:00:00Z > 15:00:00) AND identical-timestamp higher snapshot_run_id tie-breaker
  insRun.run('v4:2026-12-02:rev2a', '2026-12-02', def, 'authority_bridge', 'daily:rev2a', 2, 2, 'c'.repeat(64), '2026-12-02T16:00:00Z')
  insRow.run('v4:2026-12-02:rev2a', 0, JSON.stringify(makeMetricRow({ strategyId: 's_b', metricName: 'hit_rate', value: 0.71, date: '2026-12-02', definition: def })))
  insRow.run('v4:2026-12-02:rev2a', 1, JSON.stringify(makeMetricRow({ strategyId: 's_a', metricName: 'avg_alpha', value: 0.72, date: '2026-12-02', definition: def })))
  insRun.run('v4:2026-12-02:rev2z', '2026-12-02', def, 'authority_bridge', 'daily:rev2z', 2, 2, 'd'.repeat(64), '2026-12-02 16:00:00')
  insRow.run('v4:2026-12-02:rev2z', 0, JSON.stringify(makeMetricRow({ strategyId: 's_b', metricName: 'hit_rate', value: 0.81, date: '2026-12-02', definition: def })))
  insRow.run('v4:2026-12-02:rev2z', 1, JSON.stringify(makeMetricRow({ strategyId: 's_a', metricName: 'avg_alpha', value: 0.82, date: '2026-12-02', definition: def })))
  sql.exec('COMMIT')

  // Verify EXPLAIN stays 0 SCAN + 0 TEMP B-TREE even after ANALYZE (populated sqlite_stat1)
  sql.exec('ANALYZE')
  for (const [q, params] of [
    [LATEST_METRIC_V2_RUN_SQL, [def, def]],
    [LATEST_METRIC_V2_MAX_DATE_SQL, []],
    [LATEST_METRIC_V2_PREV_DATE_SQL, ['2026-12-02']],
    [LATEST_METRIC_V2_RUNS_FOR_DATE_SQL, ['2026-12-02', def, def]],
  ] as const) {
    const plan = (sql.prepare(`EXPLAIN QUERY PLAN ${q}`).all(...params) as Array<{ detail: string }>)
      .map((r) => r.detail)
      .join('\n')
    assert.doesNotMatch(plan, /\bSCAN\b/, `post-ANALYZE plan must not SCAN:\n${plan}`)
    assert.doesNotMatch(plan, /TEMP B-TREE/, `post-ANALYZE plan must not use TEMP B-TREE:\n${plan}`)
  }

  // Fast path: 1 single runs_v2 query, exact match with legacyMetricQuery, tie-breaker picks rev2z
  learning.clearPrepared()
  const fastActual = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const runsV2QueriesFast = learning.prepared.filter((q) => q.includes('strategy_evidence_metric_snapshot_runs_v2'))
  assert.equal(runsV2QueriesFast.length, 1, 'steady-state fast path must execute exactly 1 runs_v2 query')
  const fastExpected = await legacyMetricQuery(learning.db, def)
  assert.equal(fastActual.degraded, false)
  assert.deepEqual(fastActual.rows, fastExpected)
  assert.equal(fastActual.rows[0].metric_value, 0.82)
  assert.equal(fastActual.rows[1].metric_value, 0.81)

  // Fallback step-back path: insert newer dates that are ineligible (empty v4, other-def, learning_target)
  insRun.run('v4:2026-12-03:empty', '2026-12-03', def, 'authority_bridge', 'daily:empty', 0, 0, 'e'.repeat(64), '2026-12-03 15:00:00')
  insRun.run('v3:2026-12-04:other', '2026-12-04', 'strategy-evidence-metrics-v3', 'authority_bridge', 'daily:other', 1, 1, 'f'.repeat(64), '2026-12-04 15:00:00')
  insRow.run('v3:2026-12-04:other', 0, JSON.stringify(makeMetricRow({ strategyId: 's_x', metricName: 'hit_rate', value: 0.99, date: '2026-12-04', definition: 'strategy-evidence-metrics-v3' })))
  insRun.run('v4:2026-12-05:target', '2026-12-05', def, 'learning_target', 'daily:target', 1, 1, '1'.repeat(64), '2026-12-05 15:00:00')
  insRow.run('v4:2026-12-05:target', 0, JSON.stringify(makeMetricRow({ strategyId: 's_t', metricName: 'hit_rate', value: 0.99, date: '2026-12-05', definition: def })))

  const stepBackActual = await readLatestAuthorityBridgeMetricRows(learning.db, def)
  const stepBackExpected = await legacyMetricQuery(learning.db, def)
  assert.equal(stepBackActual.degraded, false)
  assert.deepEqual(stepBackActual.rows, stepBackExpected)
  assert.equal(stepBackActual.rows[0].outcome_as_of_date, '2026-12-02')
  assert.equal(stepBackActual.rows[0].metric_value, 0.82)

  // Exhausted v2 fallback (querying a definition_version absent from all v2 runs) -> cleanly returns [] matching legacy
  const absentDef = 'strategy-evidence-metrics-v99-nonexistent'
  const absentActual = await readLatestAuthorityBridgeMetricRows(learning.db, absentDef)
  const absentExpected = await legacyMetricQuery(learning.db, absentDef)
  assert.equal(absentActual.degraded, false)
  assert.deepEqual(absentActual.rows, absentExpected)
  assert.equal(absentActual.rows.length, 0)
})

test('3.4 stale helper unit: fresh=1 never returns stale; logs stale_fallback warn; enforces 24h TTL & cross-day key; waitUntil non-blocking', async () => {
  resetWorkerReadCacheMemory()
  const { kv, store } = makeKv()
  const keyDay1 = workerReadCacheKey('strategy:unit-test:v1', { date: '2026-12-11' })
  const fixedLastGoodKey = workerReadCacheLastGoodKey(workerReadCacheKey('strategy:unit-test:v1'))
  let now = Date.parse('2026-12-11T15:50:00.000Z') // 23:50 TW

  // Initial miss writes main cache and fixed :last-good via waitUntil (S1)
  const pendingBg: Promise<unknown>[] = []
  const first = await readThroughWorkerCacheWithStaleFallback(
    kv, keyDay1, async () => ({ ok: true, seq: 1 }),
    {
      ttlSeconds: 600,
      nowMs: () => now,
      cacheable: () => true,
      lastGoodKey: fixedLastGoodKey,
      waitUntil: (p) => pendingBg.push(p),
    },
  )
  assert.equal(first.status, 'miss')
  assert.equal(first.stale, null)
  assert.ok(pendingBg.length >= 1, 'waitUntil should receive last-good write promise')
  await Promise.all(pendingBg)
  assert.ok(store.has(keyDay1))
  assert.ok(store.has(fixedLastGoodKey))

  // Cross-day rollover (2026-12-12 00:05 TW, +15 min < 24h) -> new date key misses, fixed last-good serves stale + logs warn (F2)
  now += 15 * 60_000
  resetWorkerReadCacheMemory()
  const keyDay2 = workerReadCacheKey('strategy:unit-test:v1', { date: '2026-12-12' })
  const warns: unknown[][] = []
  const origWarn = console.warn
  console.warn = (...args: unknown[]) => { warns.push(args) }
  try {
    const staleRes = await readThroughWorkerCacheWithStaleFallback(
      kv, keyDay2, async () => { throw new Error('D1_ERROR: overloaded') },
      { ttlSeconds: 600, nowMs: () => now, cacheable: () => true, lastGoodKey: fixedLastGoodKey },
    )
    assert.deepEqual(staleRes.value, { ok: true, seq: 1 })
    assert.deepEqual(staleRes.stale, {
      as_of: '2026-12-11T15:50:00.000Z',
      reason: 'source_unavailable',
    })
  } finally {
    console.warn = origWarn
  }
  assert.ok(
    warns.some((args) => args[0] === '[strategy-read] stale_fallback' && args[1] === keyDay2 && String(args[2]).includes('overloaded')),
    `expected [strategy-read] stale_fallback warn log, got: ${JSON.stringify(warns)}`,
  )

  // fresh=1 (bypass=true) MUST NOT return stale
  await assert.rejects(
    () => readThroughWorkerCacheWithStaleFallback(
      kv, keyDay2, async () => { throw new Error('D1_ERROR: overloaded') },
      { ttlSeconds: 600, bypass: true, nowMs: () => now, cacheable: () => true, lastGoodKey: fixedLastGoodKey },
    ),
    /overloaded/,
  )

  // S5-B: Expired last-good (>= 24h) MUST NOT return stale (rethrows)
  const expiredNow = Date.parse('2026-12-11T15:50:00.000Z') + 24 * 3600_000 + 1_000
  await assert.rejects(
    () => readThroughWorkerCacheWithStaleFallback(
      kv, keyDay2, async () => { throw new Error('D1_ERROR: overloaded') },
      { ttlSeconds: 600, nowMs: () => expiredNow, cacheable: () => true, lastGoodKey: fixedLastGoodKey },
    ),
    /overloaded/,
  )

  // Missing last-good rethrows
  store.clear()
  await assert.rejects(
    () => readThroughWorkerCacheWithStaleFallback(
      kv, keyDay2, async () => { throw new Error('D1_ERROR: overloaded') },
      { ttlSeconds: 600, nowMs: () => now, cacheable: () => true, lastGoodKey: fixedLastGoodKey },
    ),
    /overloaded/,
  )
})

test('S5-C + S7: incomplete horizon snapshot rejected (falls back to 3 probes) and snapshot write enforces timeout cap', async () => {
  const learning = wrapSqliteD1(buildMigratedLearningSqlite())
  seedOutcomeRows(learning.sql, [
    { symbol: '2330', signalDate: '2026-12-09', horizon: 3 },
    { symbol: '2330', signalDate: '2026-12-09', horizon: 5 },
    { symbol: '2330', signalDate: '2026-12-09', horizon: 10 },
  ])
  const { kv, store } = makeKv()
  // S5-C: snapshot missing horizon 10 must be rejected -> falls back to 3 LIMIT 1 probes
  store.set(STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY, JSON.stringify({
    schema_version: STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION,
    counts: [
      { horizon_days: 3, outcome_rows: 1 },
      { horizon_days: 5, outcome_rows: 1 },
    ],
    as_of_date: '2026-12-11',
    computed_at: '2026-12-11T12:00:00.000Z',
    target_db: 'shadow_learning',
  }))
  learning.clearPrepared()
  const fallback = await readOutcomeHorizonCoverage(kv, learning.db, 'shadow_learning')
  assert.equal(fallback.coverageSource, 'presence_probe')
  assert.equal(fallback.coverage.length, 3)
  assert.equal(learning.prepared.length, 3)

  // S7: hung D1 COUNT query times out within timeoutMs instead of hanging materializer
  const hungDb = {
    prepare: () => ({
      bind: () => ({
        all: () => new Promise(() => {}),
      }),
    }),
  } as unknown as D1Database
  await assert.rejects(
    () => writeOutcomeHorizonCountsSnapshot(kv, hungDb, {
      asOfDate: '2026-12-11',
      targetDb: 'shadow_learning',
      timeoutMs: 25,
    }),
    /horizon_counts_snapshot_timeout_25ms/,
  )
})

test('3.4 evidence-profiles + learning routes: cache hit 0 prepare, fresh=1 bypass, degraded/policy-null not cached, stale vs 503', async () => {
  resetWorkerReadCacheMemory()
  const learning = wrapSqliteD1(buildMigratedLearningSqlite())
  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec(OPS_SCHEMA)
  const ops = wrapSqliteD1(opsSql)
  await seedDefaultStrategySpecRegistry(learning.db, { nowIso: '2026-12-10T00:00:00.000Z' })
  seedOutcomeRows(learning.sql, [
    { symbol: '2330', signalDate: '2026-12-09', horizon: 3 },
    { symbol: '2330', signalDate: '2026-12-09', horizon: 5 },
    { symbol: '2330', signalDate: '2026-12-09', horizon: 10 },
  ])
  const { kv, store, puts } = makeKv()
  await writeOutcomeHorizonCountsSnapshot(kv, learning.db, {
    asOfDate: '2026-12-11',
    targetDb: 'shadow_learning',
  })
  puts.length = 0

  const app = new Hono()
  app.onError(workerErrorResponse)
  app.route('/', adminReadRoutes as any)

  const env = {
    STOCKVISION_AUTH_TOKEN: 'service-token',
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
    LEARNING_DB: learning.db,
    OPS_DB: ops.db,
    DB: learning.db,
    KV: kv,
  }
  const req = (path: string) =>
    app.request(path, { headers: { Authorization: 'Bearer service-token' } }, env)

  // 1) No formal production policy yet -> response 200, coverage_source='materialized_counts', 0 outcomes queries, NOT cached in KV!
  learning.clearPrepared()
  const uncachedRes = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(uncachedRes.status, 200)
  const uncachedBody = await uncachedRes.json() as any
  assert.equal(uncachedBody.coverage_source, 'materialized_counts')
  assert.equal(uncachedBody.coverage_as_of, '2026-12-11')
  assert.equal(
    learning.prepared.filter((q) => q.includes('canonical_selection_outcomes_v1')).length,
    0,
    'valid KV snapshot must result in 0 canonical_selection_outcomes_v1 queries',
  )
  assert.equal(puts.length, 0, 'when servingProductionPolicyAvailable is false, KV must NOT be written')

  // 2) Seed valid production policy via real firewall + store so response becomes cacheable
  const today = twToday()
  const { specs: allSpecs } = await listStrategySpecsForLearning(learning.db)
  const runtimeSpecs = allSpecs.filter((s) => s.status !== 'retired')
  const activeSpecs = runtimeSpecs.filter((s) => s.status === 'active')
  const baseWeights: Record<string, number> = {}
  for (const s of activeSpecs) baseWeights[s.id] = 1 / activeSpecs.length
  const policyState = buildStrategyProductionContributionFirewall({
    knowledgeCutoffDate: '2026-12-10',
    strategies: runtimeSpecs.map((s) => ({ id: s.id, status: s.status })),
    gates: runtimeSpecs.map((s) => ({
      strategy_id: s.id,
      strategy_version: s.version,
      strategy_status: s.status,
      allocation_eligible: s.status === 'active',
      decision: s.status === 'active' ? 'active_monitor' as const : 'not_ready' as const,
      contribution_mode: s.status === 'active' ? 'full' : 'blocked',
      evidence: { samples: 60, mature_dates: 30 },
    })),
    base: {
      source: 'runtime_default_unit_weights',
      run_id: '2026-12-10T16:00:00Z',
      weights: baseWeights,
    },
  })
  await persistStrategyProductionPolicy(learning.db, policyState)
  // Set created_at before today's Taipei start-of-day cutoff so loadStrategyProductionPolicyBefore sees it.
  learning.sql.prepare("UPDATE strategy_production_policy_history_v1 SET created_at='2026-12-10T15:00:00.000Z'").run()

  // Degraded E2 failure -> 200 (not 500), 0 KV writes!
  puts.length = 0
  learning.setThrowPredicate((q) => q.includes('strategy_evidence_metric_snapshot_runs_v2') ? new Error('D1_ERROR: metric boom') : null)
  const degRes = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(degRes.status, 200)
  assert.equal(puts.length, 0, 'degraded E2 failure must NOT write KV cache or last-good')
  learning.setThrowPredicate(null)

  // Clean cacheable request -> writes date-keyed main cache + fixed cross-day :last-good
  const missRes = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(missRes.status, 200)
  assert.equal(missRes.headers.get('X-SV-Cache'), 'miss')
  const cacheKey = workerReadCacheKey('strategy:evidence-profiles:v1', { date: today })
  const fixedEvidenceLastGoodKey = workerReadCacheLastGoodKey(workerReadCacheKey('strategy:evidence-profiles:v1'))
  assert.ok(store.has(cacheKey), 'cacheable response must write main KV cache')
  assert.ok(store.has(fixedEvidenceLastGoodKey), 'cacheable response must write fixed cross-day :last-good')
  assert.equal(store.has(workerReadCacheLastGoodKey(cacheKey)), false, 'last-good key must not include date=')

  // Second request within 600s -> 0 D1 prepare calls, X-SV-Cache: memory
  learning.clearPrepared()
  const memHit = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(memHit.status, 200)
  assert.equal(memHit.headers.get('X-SV-Cache'), 'memory')
  assert.equal(learning.prepared.length, 0, 'memory cache hit must execute 0 D1 prepare calls')

  // Clear isolate memory -> KV hit, 0 D1 prepare calls, X-SV-Cache: kv
  resetWorkerReadCacheMemory()
  learning.clearPrepared()
  const kvHit = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(kvHit.status, 200)
  assert.equal(kvHit.headers.get('X-SV-Cache'), 'kv')
  assert.equal(learning.prepared.length, 0, 'KV cache hit must execute 0 D1 prepare calls')

  // ?fresh=1 bypasses cache
  learning.clearPrepared()
  const freshRes = await req('/api/admin/strategy/evidence-profiles?fresh=1')
  assert.equal(freshRes.status, 200)
  assert.equal(freshRes.headers.get('X-SV-Cache'), 'bypass')
  assert.ok(learning.prepared.length > 0, '?fresh=1 must hit D1')

  // Stale fallback: delete main cache, keep :last-good, fail D1 with overloaded -> 200 + X-SV-Stale: 1 + body.stale
  resetWorkerReadCacheMemory()
  store.delete(cacheKey)
  learning.setThrowPredicate(() => new Error('D1_ERROR: D1 DB is overloaded'))
  const staleRes = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(staleRes.status, 200)
  assert.equal(staleRes.headers.get('X-SV-Stale'), '1')
  const staleBody = await staleRes.json() as any
  assert.equal(staleBody.stale?.reason, 'source_unavailable')
  assert.ok(typeof staleBody.stale?.as_of === 'string' && Number.isFinite(Date.parse(staleBody.stale.as_of)))

  // ?fresh=1 with same D1 failure -> MUST NOT return stale, returns 503 JSON via onError
  const freshFailRes = await req('/api/admin/strategy/evidence-profiles?fresh=1')
  assert.equal(freshFailRes.status, 503)
  assert.equal(freshFailRes.headers.get('X-SV-Stale'), null)
  const freshFailBody = await freshFailRes.json() as any
  assert.equal(freshFailBody.success, false)

  // Without :last-good -> 503 JSON via onError
  store.delete(fixedEvidenceLastGoodKey)
  const noLastGoodRes = await req('/api/admin/strategy/evidence-profiles')
  assert.equal(noLastGoodRes.status, 503)

  // Learning route stale fallback verification (fixed cross-day key, ?fresh=1 does not return stale)
  const fixedLearningLastGoodKey = workerReadCacheLastGoodKey(workerReadCacheKey('strategy:learning:v1'))
  store.set(fixedLearningLastGoodKey, JSON.stringify({
    value: { version: 'v1', date: today, spec_source: 'registry', specs: [], promotion_gate: [] },
    captured_at: new Date().toISOString(),
  }))
  const learnStaleRes = await req('/api/admin/strategy/learning')
  assert.equal(learnStaleRes.status, 200)
  assert.equal(learnStaleRes.headers.get('X-SV-Stale'), '1')
  const learnStaleBody = await learnStaleRes.json() as any
  assert.equal(learnStaleBody.stale?.reason, 'source_unavailable')

  const learnFreshFail = await req('/api/admin/strategy/learning?fresh=1')
  assert.equal(learnFreshFail.status, 503)
  assert.equal(learnFreshFail.headers.get('X-SV-Stale'), null)
})
