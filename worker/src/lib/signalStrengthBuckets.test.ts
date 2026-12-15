import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { sha256Text } from './datasetSnapshots'
import {
  PREDICTIONS_RUN_CONTRACT_CODEC,
  PREDICTIONS_RUN_CONTRACT_DOMAIN,
  PREDICTIONS_RUN_CONTRACT_SCHEMA,
} from './predictionsRunContract'
import { buildAdminWorkerDomainTaskMap } from './adminTriggerWorkerDomainTasks'
import { capturePostVerifyOwnerEvidence, verifyPostVerifyOwnerEvidence } from './postVerifyOwnerEvidence'
import { runPostVerifyCallbackChain } from './postMarketChain'
import {
  aggregateSignalStrengthBucketsForDate,
  backfillSignalStrengthBuckets,
  buildBackfillDateDiscoverySql,
  buildPredSummaryForDatesSql,
  classifySignalStrengthBucket,
  materializeSignalStrengthBucketsForDate,
  READ_ENSEMBLE_PREDICTIONS_FOR_DATE_SQL,
  runSignalStrengthBucketsRefresh,
  SIGNAL_STRENGTH_BUCKET_SCHEME,
  SIGNAL_STRENGTH_BUCKETS,
  SIGNAL_STRENGTH_BUCKETS_FAILED_DATES_KV_KEY,
  type PredictionBucketInputRow,
} from './signalStrengthBuckets'

const readText = (relPath: string) => readFileSync(new URL(relPath, import.meta.url), 'utf8')
const LEARNING_SCHEMA = readText('../../domain-schemas/learning.sql')
const OPS_SCHEMA = readText('../../domain-schemas/ops.sql')
const MARKET_SCHEMA = readText('../../domain-schemas/market.sql')

function createSqliteD1(db: DatabaseSync): D1Database {
  return {
    prepare(sql: string) {
      let bound: unknown[] = []
      const stmt: any = {
        bind(...args: unknown[]) {
          bound = args
          return stmt
        },
        async first<T>() {
          const row = db.prepare(sql).get(...(bound as any[]))
          return (row ?? null) as T | null
        },
        async all<T>() {
          const rows = db.prepare(sql).all(...(bound as any[]))
          return { results: rows as T[], success: true, meta: { changes: 0 } }
        },
        async run() {
          const res = db.prepare(sql).run(...(bound as any[]))
          return { success: true, meta: { changes: Number(res.changes ?? 0) } }
        },
        async raw() {
          return db.prepare(sql).all(...(bound as any[]))
        },
        _exec() {
          const res = db.prepare(sql).run(...(bound as any[]))
          return { success: true, meta: { changes: Number(res.changes ?? 0) } }
        },
      }
      return stmt
    },
    async batch(stmts: any[]) {
      db.exec('BEGIN')
      try {
        const out = stmts.map((s) => s._exec())
        db.exec('COMMIT')
        return out as any
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    },
    async exec(sql: string) {
      db.exec(sql)
      return { count: 1, duration: 0 } as any
    },
    async dump() {
      return new ArrayBuffer(0)
    },
  } as unknown as D1Database
}

function createFixture() {
  const learningSql = new DatabaseSync(':memory:')
  const opsSql = new DatabaseSync(':memory:')
  const marketSql = new DatabaseSync(':memory:')
  learningSql.exec(LEARNING_SCHEMA)
  opsSql.exec(OPS_SCHEMA)
  marketSql.exec(MARKET_SCHEMA)

  const objects = new Map<string, string>()
  const env: any = {
    DB: createSqliteD1(learningSql),
    LEARNING_DB: createSqliteD1(learningSql),
    OPS_DB: createSqliteD1(opsSql),
    MARKET_DB: createSqliteD1(marketSql),
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops,market',
    MULTI_D1_STRICT: 'true',
    ARTIFACTS: {
      async get(key: string) {
        const val = objects.get(key)
        if (val === undefined) return null
        return { key, size: new TextEncoder().encode(val).length, async text() { return val } }
      },
      async put(key: string, val: string) {
        objects.set(key, String(val))
      },
    },
  }
  return { learningSql, opsSql, marketSql, objects, env }
}

const r33ForecastJson = (ehat: number | null, cost = 0.00585, buyRule = 'ehat_gt_round_trip_cost') =>
  JSON.stringify({
    signal: ehat !== null && ehat > cost ? 'BUY' : 'HOLD',
    ensemble_v2: {
      forecast_return_5bar: ehat,
      signal_policy: { buy_rule: buyRule, round_trip_cost: cost },
      r33: { score: ehat == null ? null : ehat * 10 },
    },
  })

function insertPrediction(
  learningSql: DatabaseSync,
  row: {
    stockId: number
    predictionDate: string
    forecastData: string | null
    actualReturnPct?: number | null
    labelSchemaVersion?: string | null
    labelKnownDate?: string | null
    modelName?: string
  },
) {
  learningSql.prepare(`
    INSERT INTO predictions (
      stock_id, model_name, prediction_date, forecast_data,
      actual_return_pct, verification_label_schema_version, verification_label_known_date
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
  `).run(
    row.stockId,
    row.modelName ?? 'ensemble',
    row.predictionDate,
    row.forecastData,
    row.actualReturnPct ?? null,
    row.labelSchemaVersion ?? null,
    row.labelKnownDate ?? null,
  )
}

test('classifySignalStrengthBucket enforces left-open right-closed boundaries (k=0 SELL, k=1 HOLD, k=2 BUY) and NULL -> unscored', () => {
  const cost = 0.00585
  assert.equal(classifySignalStrengthBucket(null, cost), 'unscored')
  assert.equal(classifySignalStrengthBucket(undefined, cost), 'unscored')
  assert.equal(classifySignalStrengthBucket(Number.NaN, cost), 'unscored')

  // SELL: k <= 0
  assert.equal(classifySignalStrengthBucket(-0.195 * cost, cost), 'k<=0')
  assert.equal(classifySignalStrengthBucket(0, cost), 'k<=0')

  // HOLD: 0 < k <= 1 (k = 1 MUST stay HOLD, matching r33_ensemble.py:187)
  assert.equal(classifySignalStrengthBucket(1e-9 * cost, cost), '0-0.5')
  assert.equal(classifySignalStrengthBucket(0.5 * cost, cost), '0-0.5')
  assert.equal(classifySignalStrengthBucket(0.500001 * cost, cost), '0.5-1')
  assert.equal(classifySignalStrengthBucket(1.0 * cost, cost), '0.5-1')

  // BUY: k > 1
  assert.equal(classifySignalStrengthBucket(1.000001 * cost, cost), '1-1.5')
  assert.equal(classifySignalStrengthBucket(1.5 * cost, cost), '1-1.5')
  assert.equal(classifySignalStrengthBucket(1.500001 * cost, cost), '1.5-2')
  assert.equal(classifySignalStrengthBucket(2.0 * cost, cost), '1.5-2')
  assert.equal(classifySignalStrengthBucket(2.000001 * cost, cost), '>2')
})

test('aggregateSignalStrengthBucketsForDate computes exact sums (< 1e-12), excludes non-R33 rows, and fails closed on multi-cost or bad label schema', () => {
  const cost = 0.00585
  const rows: PredictionBucketInputRow[] = [
    { stock_id: 1, forecast_data: r33ForecastJson(null, cost), actual_return_pct: 0.001, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 2, forecast_data: r33ForecastJson(-0.2 * cost, cost), actual_return_pct: -0.010, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 3, forecast_data: r33ForecastJson(0, cost), actual_return_pct: -0.005, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 4, forecast_data: r33ForecastJson(0.5 * cost, cost), actual_return_pct: 0.002, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 5, forecast_data: r33ForecastJson(1.0 * cost, cost), actual_return_pct: 0.006, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 6, forecast_data: r33ForecastJson(1.5 * cost, cost), actual_return_pct: 0.012, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 7, forecast_data: r33ForecastJson(2.0 * cost, cost), actual_return_pct: 0.018, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 8, forecast_data: r33ForecastJson(2.5 * cost, cost), actual_return_pct: 0.030, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    // Legacy non-R33 row MUST be excluded
    { stock_id: 99, forecast_data: r33ForecastJson(3.0 * cost, cost, 'conformal_lower_bound_gt_zero'), actual_return_pct: 0.50, verification_label_schema_version: 'horizon-5d-close-net-v4' },
  ]

  const res = aggregateSignalStrengthBucketsForDate('2026-11-24', rows, '2026-12-01T10:00:00Z')
  assert.equal(res.ok, true)
  assert.equal(res.status, 'ok')
  assert.equal(res.dayRows, 8)
  assert.equal(res.maturedRows, 8)
  assert.equal(res.rows.length, SIGNAL_STRENGTH_BUCKETS.length)
  assert.equal(res.rows.reduce((s, r) => s + r.n_rows, 0), res.dayRows)

  // Analytical day mean over the 8 matured R33 rows
  const dayMean = (0.001 - 0.010 - 0.005 + 0.002 + 0.006 + 0.012 + 0.018 + 0.030) / 8
  const sell = res.rows.find((r) => r.bucket === 'k<=0')!
  assert.equal(sell.n_rows, 2)
  assert.equal(sell.n_matured, 2)
  assert.ok(Math.abs((sell.sum_ehat_over_cost ?? 0) - (-0.2)) < 1e-12)
  assert.ok(Math.abs((sell.sum_net_return ?? 0) - (-0.015)) < 1e-12)
  assert.ok(Math.abs((sell.sum_net_return_sq ?? 0) - (0.0001 + 0.000025)) < 1e-12)
  assert.ok(Math.abs((sell.sum_excess_return ?? 0) - ((-0.010 - dayMean) + (-0.005 - dayMean))) < 1e-12)

  // Excess returns across all 7 buckets must sum to 0
  const totalExcess = res.rows.reduce((s, r) => s + (r.sum_excess_return ?? 0), 0)
  assert.ok(Math.abs(totalExcess) < 1e-12)

  // Unscored bucket has null sum_ehat_over_cost
  const unscored = res.rows.find((r) => r.bucket === 'unscored')!
  assert.equal(unscored.n_rows, 1)
  assert.equal(unscored.sum_ehat_over_cost, null)

  // Non-R33-only day is cleanly skipped
  const legacyOnly = aggregateSignalStrengthBucketsForDate('2026-11-18', [rows[8]])
  assert.equal(legacyOnly.ok, true)
  assert.equal(legacyOnly.status, 'skipped')
  assert.equal(legacyOnly.reason, 'no_r33_rows')

  // Fail-closed: multiple round_trip_cost values on the same day
  const multiCost = aggregateSignalStrengthBucketsForDate('2026-11-24', [
    { stock_id: 1, forecast_data: r33ForecastJson(0.01, 0.00585), actual_return_pct: 0.01, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 2, forecast_data: r33ForecastJson(0.01, 0.00400), actual_return_pct: 0.01, verification_label_schema_version: 'horizon-5d-close-net-v4' },
  ])
  assert.equal(multiCost.ok, false)
  assert.equal(multiCost.status, 'failed')
  assert.match(String(multiCost.reason), /^multiple_round_trip_costs:/)

  // Fail-closed: label_schema_version does not end with close-net-v4
  const badLabel = aggregateSignalStrengthBucketsForDate('2026-11-24', [
    { stock_id: 1, forecast_data: r33ForecastJson(0.01, 0.00585), actual_return_pct: 0.01, verification_label_schema_version: 'horizon-5d-close-gross-v3' },
  ])
  assert.equal(badLabel.ok, false)
  assert.equal(badLabel.status, 'failed')
  assert.match(String(badLabel.reason), /^label_schema_version_mismatch:/)
})

test('compact predictions row ($rc_artifact splice) hydrates to identical buckets as full row, and missing R2 contract fails closed with 0 writes', async () => {
  const f = createFixture()
  const cost = 0.00585
  const sharedPolicy = JSON.stringify({ buy_rule: 'ehat_gt_round_trip_cost', round_trip_cost: cost })
  const policyKey = (await sha256Text(sharedPolicy)).slice(7, 31)
  const spliceText = `"signal_policy": ${sharedPolicy}`
  const spliceKey = (await sha256Text(spliceText)).slice(7, 31)
  assert.equal(spliceKey.length, 24)
  assert.ok(policyKey.length === 24)

  const artifactId = `artifact:${PREDICTIONS_RUN_CONTRACT_DOMAIN}:2026-11-24:test-1`
  const r2Key = 'artifacts/predictions_run_contract/2026-11-24/test-1.json'
  const archiveBody = JSON.stringify({
    domain: PREDICTIONS_RUN_CONTRACT_DOMAIN,
    schema_version: PREDICTIONS_RUN_CONTRACT_SCHEMA,
    payload: {
      codec: PREDICTIONS_RUN_CONTRACT_CODEC,
      run_date: '2026-11-24',
      schema_version: PREDICTIONS_RUN_CONTRACT_SCHEMA,
      values: { [spliceKey]: spliceText },
    },
  })
  const archiveChecksum = await sha256Text(archiveBody)
  const archiveBytes = new TextEncoder().encode(archiveBody).length

  f.objects.set(r2Key, archiveBody)
  f.opsSql.prepare(`
    INSERT INTO run_artifacts (
      artifact_id, domain, business_date, producer_run_id, retention_class,
      schema_version, r2_key, checksum, byte_size, row_count, status, created_at, checksum_verified_at
    ) VALUES (?, ?, '2026-11-24', 'predictions:2026-11-24', 'ten_year_cold_archive',
              ?, ?, ?, ?, 1, 'ready', '2026-11-24T10:00:00Z', '2026-11-24T10:00:00Z')
  `).run(artifactId, PREDICTIONS_RUN_CONTRACT_DOMAIN, PREDICTIONS_RUN_CONTRACT_SCHEMA, r2Key, archiveChecksum, archiveBytes)

  const refObj = JSON.stringify({ artifact_id: artifactId, checksum: archiveChecksum })
  const compactForecast = (ehat: number | null) =>
    `{"signal": "BUY", "ensemble_v2": {"forecast_return_5bar": ${ehat === null ? 'null' : ehat}, "$rc0": "${spliceKey}"}, "$rc_artifact": ${refObj}}`

  // Seed date 2026-11-24 with compact rows, and date 2026-11-25 with identical full rows
  const samples: Array<[number, number | null, number]> = [
    [1, null, 0.002],
    [2, -0.195 * cost, -0.008],
    [3, 0.4 * cost, 0.001],
    [4, 1.0 * cost, 0.005],
    [5, 1.2 * cost, 0.011],
    [6, 1.8 * cost, 0.016],
    [7, 2.4 * cost, 0.025],
  ]
  for (const [stockId, ehat, ret] of samples) {
    insertPrediction(f.learningSql, {
      stockId, predictionDate: '2026-11-24', forecastData: compactForecast(ehat),
      actualReturnPct: ret, labelSchemaVersion: 'horizon-5d-close-net-v4', labelKnownDate: '2026-12-01',
    })
    insertPrediction(f.learningSql, {
      stockId, predictionDate: '2026-11-25', forecastData: r33ForecastJson(ehat, cost),
      actualReturnPct: ret, labelSchemaVersion: 'horizon-5d-close-net-v4', labelKnownDate: '2026-12-02',
    })
  }

  const compactRes = await materializeSignalStrengthBucketsForDate(f.env, '2026-11-24', { nowIso: '2026-12-02T12:00:00Z' })
  const fullRes = await materializeSignalStrengthBucketsForDate(f.env, '2026-11-25', { nowIso: '2026-12-02T12:00:00Z' })
  assert.equal(compactRes.ok, true, JSON.stringify(compactRes))
  assert.equal(fullRes.ok, true, JSON.stringify(fullRes))
  assert.equal(compactRes.writtenRows, 7)
  assert.equal(fullRes.writtenRows, 7)

  // Every bucket's counts and sums must match identically between compact and full rows
  for (const b of SIGNAL_STRENGTH_BUCKETS) {
    const c = compactRes.rows.find((r) => r.bucket === b)!
    const u = fullRes.rows.find((r) => r.bucket === b)!
    assert.equal(c.n_rows, u.n_rows)
    assert.equal(c.n_matured, u.n_matured)
    assert.equal(c.sum_ehat_over_cost, u.sum_ehat_over_cost)
    assert.equal(c.sum_net_return, u.sum_net_return)
    assert.equal(c.sum_net_return_sq, u.sum_net_return_sq)
    assert.equal(c.sum_excess_return, u.sum_excess_return)
    assert.equal(c.sum_excess_return_sq, u.sum_excess_return_sq)
  }

  // Recompute idempotency: running a second time keeps exact 7 rows for 2026-11-24
  const rerun = await materializeSignalStrengthBucketsForDate(f.env, '2026-11-24', { nowIso: '2026-12-02T13:00:00Z' })
  assert.equal(rerun.ok, true)
  const countRow = f.learningSql.prepare(
    `SELECT COUNT(*) AS n FROM signal_strength_bucket_daily_v1 WHERE prediction_date='2026-11-24' AND bucket_scheme=?`,
  ).get(SIGNAL_STRENGTH_BUCKET_SCHEME) as any
  assert.equal(countRow.n, 7)

  // Fail-closed on hydrate failure (missing R2 object -> 0 writes on new date 2026-11-26)
  const brokenRef = JSON.stringify({ artifact_id: `artifact:${PREDICTIONS_RUN_CONTRACT_DOMAIN}:2026-11-26:missing`, checksum: archiveChecksum })
  insertPrediction(f.learningSql, {
    stockId: 1, predictionDate: '2026-11-26',
    forecastData: `{"signal": "BUY", "ensemble_v2": {"forecast_return_5bar": 0.01, "$rc0": "${spliceKey}"}, "$rc_artifact": ${brokenRef}}`,
    actualReturnPct: 0.01, labelSchemaVersion: 'horizon-5d-close-net-v4', labelKnownDate: '2026-12-03',
  })
  const failed = await materializeSignalStrengthBucketsForDate(f.env, '2026-11-26')
  assert.equal(failed.ok, false)
  assert.equal(failed.status, 'failed')
  assert.match(String(failed.reason), /^hydrate_failed:/)
  const written26 = f.learningSql.prepare(
    `SELECT COUNT(*) AS n FROM signal_strength_bucket_daily_v1 WHERE prediction_date='2026-11-26'`,
  ).get() as any
  assert.equal(written26.n, 0)
})

test('runSignalStrengthBucketsRefresh caps at 1 today + 3 catch-up, uses indexed IN SQL (0 SCAN, 0 TEMP B-TREE), and backfill enforces dry_run and <= 10 dates cap', async () => {
  const f = createFixture()
  const cost = 0.00585

  // EXPLAIN check on READ_ENSEMBLE, predSummary IN (...), and backfill date discovery IN (...):
  // ALL must use idx_pred_date_model_stock with ZERO SCAN predictions and ZERO TEMP B-TREE!
  const assertIndexedNoTemp = (label: string, sql: string, args: string[]) => {
    const plan = f.learningSql.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...args) as Array<{ detail?: string }>
    const planText = plan.map((r) => String(r.detail ?? '')).join('\n')
    assert.match(planText, /idx_pred_date_model_stock/, `${label}:\n${planText}`)
    assert.doesNotMatch(planText, /\bSCAN predictions\b/, `${label}:\n${planText}`)
    assert.doesNotMatch(planText, /TEMP B-TREE/i, `${label}:\n${planText}`)
  }
  const sampleDates15 = [
    '2026-11-16', '2026-11-17', '2026-11-18', '2026-11-19', '2026-11-20',
    '2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27',
    '2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04',
  ]
  assertIndexedNoTemp('READ_ENSEMBLE', READ_ENSEMBLE_PREDICTIONS_FOR_DATE_SQL, ['2026-11-24'])
  assertIndexedNoTemp('predSummary(15)', buildPredSummaryForDatesSql(15), ['2026-12-04', ...sampleDates15])
  assertIndexedNoTemp('backfillDiscovery(10)', buildBackfillDateDiscoverySql(10), sampleDates15.slice(0, 10))

  // Seed 11 R33 trading days (2026-11-20..2026-12-04) + market_trading_sessions (non-fallback F1 path!)
  const dates = [
    '2026-11-20', '2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27',
    '2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04',
  ]
  for (let i = 0; i < dates.length; i += 1) {
    const d = dates[i]
    if (d < '2026-12-04') {
      f.marketSql.prepare(
        `INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'canonical_market_daily', 1000)`,
      ).run(d)
    }
    const matured = i < 6
    insertPrediction(f.learningSql, {
      stockId: 2330, predictionDate: d, forecastData: r33ForecastJson(1.3 * cost, cost),
      actualReturnPct: matured ? 0.012 : null,
      labelSchemaVersion: matured ? 'horizon-5d-close-net-v4' : null,
      labelKnownDate: matured ? '2026-12-04' : null,
    })
  }

  // Backfill > 10 dates MUST fail closed
  await assert.rejects(
    () => backfillSignalStrengthBuckets(f.env, { startDate: '2026-11-20', endDate: '2026-12-04', dryRun: true }),
    /signal_strength_buckets_max_dates_exceeded/,
  )

  // Backfill <= 10 dates with dry_run=true writes 0 rows
  const dry = await backfillSignalStrengthBuckets(f.env, { startDate: '2026-11-20', endDate: '2026-12-03', dryRun: true })
  assert.equal(dry.dates.length, 10)
  assert.equal(dry.totalWrittenRows, 0)
  assert.equal((f.learningSql.prepare('SELECT COUNT(*) AS n FROM signal_strength_bucket_daily_v1').get() as any).n, 0)

  // Nightly refresh (Wei 12/15 AQ): 1 today (`2026-12-04`) + up to 3 oldest catch-up dates = 4 dates (28 rows)
  const night1 = await runSignalStrengthBucketsRefresh(f.env, '2026-12-04')
  assert.equal(night1.sessionSource, 'market_trading_sessions', 'must use real market_trading_sessions (not fallback)')
  assert.equal(night1.sessionLookupError, null)
  assert.equal(night1.writtenDates.length, 4)
  assert.equal(night1.totalWrittenRows, 28)
  assert.deepEqual(night1.writtenDates, ['2026-12-04', '2026-11-20', '2026-11-23', '2026-11-24'])
})

test('CR r2 F1/F2 + S7/S13/C2/C3: holiday sessions, no silent error swallow, S13 matured recompute, failed-date deprioritization, multi-label S7, owner evidence C2, and admin dry_run=1 C3', async () => {
  const f = createFixture()
  const cost = 0.00585
  const kvMap = new Map<string, string>()
  const envWithKv: any = {
    ...f.env,
    KV: {
      async get(k: string, type?: string) {
        const v = kvMap.get(k) ?? null
        return v === null ? null : type === 'json' ? JSON.parse(v) : v
      },
      async put(k: string, v: string) { kvMap.set(k, v) },
      async delete(k: string) { kvMap.delete(k) },
    },
  }

  // S7: mixing two close-net-v4 label versions on the same day must fail closed
  const multiLabelRes = aggregateSignalStrengthBucketsForDate('2026-11-24', [
    { stock_id: 1, forecast_data: r33ForecastJson(1.2 * cost, cost), actual_return_pct: 0.01, verification_label_schema_version: 'horizon-5d-close-net-v4' },
    { stock_id: 2, forecast_data: r33ForecastJson(1.3 * cost, cost), actual_return_pct: 0.02, verification_label_schema_version: 'alt-5d-close-net-v4' },
  ])
  assert.equal(multiLabelRes.ok, false)
  assert.match(String(multiLabelRes.reason), /^multiple_label_schema_versions:/)

  // F1: market_trading_sessions skips holiday (2026-11-26) and includes runDate (2026-12-04)
  const sessions = [
    '2026-11-19', '2026-11-20', '2026-11-23', '2026-11-24', '2026-11-25',
    // 2026-11-26 holiday omitted
    '2026-11-27', '2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03',
  ]
  for (const d of sessions) {
    f.marketSql.prepare(
      `INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'canonical_market_daily', 900)`,
    ).run(d)
  }

  // Seed 2026-11-20 as a permanently fail-closed date (v3 label) + 5 healthy matured dates + today (unmatured)
  insertPrediction(f.learningSql, {
    stockId: 2330, predictionDate: '2026-11-20', forecastData: r33ForecastJson(1.4 * cost, cost),
    actualReturnPct: 0.015, labelSchemaVersion: 'horizon-5d-close-net-v3', labelKnownDate: '2026-11-27',
  })
  const healthyMatured = ['2026-11-23', '2026-11-24', '2026-11-25', '2026-11-27', '2026-11-30']
  for (const d of healthyMatured) {
    insertPrediction(f.learningSql, {
      stockId: 2330, predictionDate: d, forecastData: r33ForecastJson(1.4 * cost, cost),
      actualReturnPct: 0.015, labelSchemaVersion: 'horizon-5d-close-net-v4', labelKnownDate: '2026-12-03',
    })
  }
  // Seed 2026-12-04 unmatured initially (for S13 test!)
  insertPrediction(f.learningSql, {
    stockId: 2330, predictionDate: '2026-12-04', forecastData: r33ForecastJson(1.6 * cost, cost),
    actualReturnPct: null, labelSchemaVersion: null, labelKnownDate: null,
  })

  // Night 1 (2026-12-04):
  // - 2026-12-04 (today slot) writes with n_matured=0
  // - Strict 1 + 3 = 4 attempt budget (CR r2 F4): 2026-11-20 fails (v3) and counts as 1 of the 3 catch-up attempts;
  //   2026-11-23 and 2026-11-24 fill the remaining 2 catch-up attempts -> processedDates = 4, written = 3, failed = 1.
  const n1 = await runSignalStrengthBucketsRefresh(envWithKv, '2026-12-04')
  assert.equal(n1.sessionSource, 'market_trading_sessions')
  assert.equal(n1.windowDates.includes('2026-11-26'), false, 'holiday must not appear in market_trading_sessions window')
  assert.deepEqual(n1.processedDates, ['2026-12-04', '2026-11-20', '2026-11-23', '2026-11-24'])
  assert.deepEqual(n1.writtenDates, ['2026-12-04', '2026-11-23', '2026-11-24'])
  assert.equal(n1.failedDates.length, 1)
  assert.equal(n1.failedDates[0].date, '2026-11-20')
  assert.ok(kvMap.has(SIGNAL_STRENGTH_BUCKETS_FAILED_DATES_KV_KEY), 'failed date must be recorded in KV')

  // Verify 2026-12-04 stored with n_matured = 0
  const maturedBefore = (f.learningSql.prepare(
    `SELECT COALESCE(SUM(n_matured), 0) AS m FROM signal_strength_bucket_daily_v1 WHERE prediction_date = '2026-12-04'`,
  ).get() as any).m
  assert.equal(maturedBefore, 0)

  // Now 2026-12-04 matures on 2026-12-07 (S13 test!) and 2026-12-07 is next runDate
  f.marketSql.prepare(`INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES ('2026-12-04', 'canonical_market_daily', 900)`).run()
  f.learningSql.prepare(`
    UPDATE predictions
       SET actual_return_pct = 0.022,
           verification_label_schema_version = 'horizon-5d-close-net-v4',
           verification_label_known_date = '2026-12-07'
     WHERE prediction_date = '2026-12-04'
  `).run()
  insertPrediction(f.learningSql, {
    stockId: 2330, predictionDate: '2026-12-07', forecastData: r33ForecastJson(1.5 * cost, cost),
    actualReturnPct: null, labelSchemaVersion: null, labelKnownDate: null,
  })

  // Night 2 (2026-12-07):
  // - 2026-11-20 is deprioritized to the BACK via KV (never starves healthy matured dates!)
  // - Strict 1 + 3 = 4 slots: today (2026-12-07) + 3 oldest healthy matured dates (2026-11-25, 2026-11-27, 2026-11-30)
  const n2 = await runSignalStrengthBucketsRefresh(envWithKv, '2026-12-07')
  assert.deepEqual(n2.deprioritizedFailedDates, ['2026-11-20'])
  assert.deepEqual(n2.processedDates, ['2026-12-07', '2026-11-25', '2026-11-27', '2026-11-30'])
  assert.deepEqual(n2.writtenDates, ['2026-12-07', '2026-11-25', '2026-11-27', '2026-11-30'])
  assert.equal(n2.failedDates.length, 0, '3 healthy catch-up slots filled before deprioritized bad date')

  // Night 3 (2026-12-08): S13 recompute of 2026-12-04 runs BEFORE deprioritized 2026-11-20!
  f.marketSql.prepare(`INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES ('2026-12-07', 'canonical_market_daily', 900)`).run()
  insertPrediction(f.learningSql, {
    stockId: 2330, predictionDate: '2026-12-08', forecastData: r33ForecastJson(1.5 * cost, cost),
    actualReturnPct: null, labelSchemaVersion: null, labelKnownDate: null,
  })
  const n3 = await runSignalStrengthBucketsRefresh(envWithKv, '2026-12-08')
  assert.deepEqual(n3.deprioritizedFailedDates, ['2026-11-20'])
  assert.deepEqual(n3.writtenDates, ['2026-12-08', '2026-12-04'])
  assert.equal(n3.failedDates.length, 1)
  assert.equal(n3.failedDates[0].date, '2026-11-20')
  const maturedAfter = (f.learningSql.prepare(
    `SELECT COALESCE(SUM(n_matured), 0) AS m FROM signal_strength_bucket_daily_v1 WHERE prediction_date = '2026-12-04'`,
  ).get() as any).m
  assert.equal(maturedAfter, 1, 'S13: stored n_matured=0 date must be recomputed once labels mature')

  // F1 error visibility: if market_trading_sessions query throws, sessionLookupError is surfaced (never swallowed)
  const brokenMarketEnv: any = {
    ...envWithKv,
    MARKET_DB: {
      prepare() {
        return {
          bind() {
            return {
              async all() { throw new Error('simulated_market_sessions_unavailable') },
            }
          },
        }
      },
    },
  }
  const errRes = await runSignalStrengthBucketsRefresh(brokenMarketEnv, '2026-12-07')
  assert.equal(errRes.sessionSource, 'weekday_fallback')
  assert.match(String(errRes.sessionLookupError), /simulated_market_sessions_unavailable/)
  assert.match(errRes.summary, /session_lookup_error=simulated_market_sessions_unavailable/)

  // C2: postVerifyOwnerEvidence verifies row count >= writtenDates.length * 7 and returns false when missing
  const taskResult = { task: 'signal-strength-buckets', status: 'success' as const, summary: n2.summary, critical: false }
  const evidence = await capturePostVerifyOwnerEvidence(envWithKv, 'signal-strength-buckets', '2026-12-07', taskResult)
  assert.equal(
    await verifyPostVerifyOwnerEvidence(envWithKv, 'signal-strength-buckets', '2026-12-07', { ...taskResult, evidence }),
    true,
  )
  f.learningSql.prepare(`DELETE FROM signal_strength_bucket_daily_v1 WHERE prediction_date = '2026-12-07'`).run()
  assert.equal(
    await verifyPostVerifyOwnerEvidence(envWithKv, 'signal-strength-buckets', '2026-12-07', { ...taskResult, evidence }),
    false,
    'C2: verifyPostVerifyOwnerEvidence must fail when written rows are missing',
  )

  // C3: adminTriggerWorkerDomainTasks honors ?dry_run=1 (0 writes) vs ?dry_run=0 (writes rows)
  const makeCtx = (query: Record<string, string>) => ({
    env: envWithKv,
    req: { query: (k: string) => query[k] },
  })
  const dryHandler = buildAdminWorkerDomainTaskMap(
    makeCtx({ start_date: '2026-12-07', end_date: '2026-12-07', dry_run: '1' }),
    {} as any,
  )['signal-strength-buckets']
  const drySummary = await dryHandler()
  assert.match(drySummary, /dry_run=1/)
  assert.equal(
    (f.learningSql.prepare(`SELECT COUNT(*) AS n FROM signal_strength_bucket_daily_v1 WHERE prediction_date = '2026-12-07'`).get() as any).n,
    0,
    'C3: admin trigger with ?dry_run=1 must write 0 rows',
  )
  const writeHandler = buildAdminWorkerDomainTaskMap(
    makeCtx({ start_date: '2026-12-07', end_date: '2026-12-07', dry_run: '0' }),
    {} as any,
  )['signal-strength-buckets']
  const writeSummary = await writeHandler()
  assert.match(writeSummary, /dry_run=0/)
  assert.equal(
    (f.learningSql.prepare(`SELECT COUNT(*) AS n FROM signal_strength_bucket_daily_v1 WHERE prediction_date = '2026-12-07'`).get() as any).n,
    7,
    'C3: admin trigger with ?dry_run=0 must write 7 bucket rows',
  )
})

test('post-verify chain stays success when non-critical signal-strength-buckets task fails (SPEC §1.3 & §1.7)', async () => {
  const f = createFixture()
  const runDate = '2026-12-04'
  const runId = 'verify-run-1'
  f.opsSql.prepare(`
    INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, lease_owner, lease_expires_at)
    VALUES (?, 'post_verify_chain', ?, 'running', 'lease-A', '2099-01-01')
  `).run(runDate, runId)
  f.opsSql.prepare(`
    INSERT INTO scheduler_execution_tickets_v1(
      ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date,
      run_id, attempt_id, ticket_kind, status, status_authority, payload_checksum, updated_at
    ) VALUES ('root-1', 'root-1', 'root-1', 'evening-chain', 'evening-chain', ?, ?, 'attempt',
              'physical_root', 'running', 'scheduler_http', 'checksum', '2026-12-04 01:00:00')
  `).run(runDate, runId)
  const kvMap = new Map<string, string>()
  const env: any = {
    ...f.env,
    CF_VERSION_METADATA: { tag: 'a'.repeat(40), id: 'version-A', timestamp: 'now' },
    KV: {
      async get(k: string, type?: string) {
        const v = kvMap.get(k) ?? null
        return v === null ? null : type === 'json' ? JSON.parse(v) : v
      },
      async put(k: string, v: string) { kvMap.set(k, v) },
      async delete(k: string) { kvMap.delete(k) },
      async list() { return { keys: [], list_complete: true } },
    },
    UPDATE_QUEUE: { async send() {} },
  }
  const executed: string[] = []
  const out = await runPostVerifyCallbackChain(
    env,
    { runDate, upstreamRunId: runId, stageLeaseOwner: 'lease-A', assertStageLease: async () => {} },
    {
      productionAuthority: async () => ({
        allowed: true,
        runScope: 'live_canonical' as const,
        reason: 'fixture',
        queuedAt: 'now',
        queuedTaipeiDate: runDate,
        nextSessionOpenUtc: null,
        liveEffectsAllowed: true,
        liveEffectsReason: 'fixture',
      }),
      taskRunner: async (task) => {
        executed.push(task)
        if (task === 'signal-strength-buckets') {
          return { task, status: 'error', summary: 'simulated_signal_buckets_failure', critical: false }
        }
        return { task, status: 'success', summary: `${task}=ok`, critical: true }
      },
    },
  )
  assert.equal(out, 'success')
  assert.ok(executed.includes('model-ic-rolling'))
  assert.ok(executed.includes('signal-strength-buckets'))
  assert.ok(executed.indexOf('model-ic-rolling') < executed.indexOf('signal-strength-buckets'))
  const chainLog = await env.KV.get(`scheduler:run:post-verify-chain:${runDate}`, 'json')
  assert.equal(chainLog.status, 'success')
  assert.match(chainLog.summary, /signal-strength-buckets:error/)
})

test('CR r2 F3/F4: prod nested ensemble_v2.signal_policy, R33-era skip attention, and strict 1+3 attempt cap for skipped dates', async () => {
  const f = createFixture()
  const cost = 0.00585

  // F3 (1): Realistic prod forecast_data (signal/models/forecasts/rank_score + nested ensemble_v2.signal_policy, NO top-level signal_policy)
  const prodForecastJson = JSON.stringify({
    signal: 'BUY',
    models: ['lgbm', 'catboost'],
    forecasts: [101.2, 102.5],
    rank_score: 0.87,
    ensemble_v2: {
      forecast_return_5bar: 1.6 * cost,
      signal_policy: {
        buy_rule: 'ehat_gt_round_trip_cost',
        round_trip_cost: cost,
      },
      r33: { score: 0.0936 },
    },
  })
  const prodRes = aggregateSignalStrengthBucketsForDate('2026-11-24', [
    {
      stock_id: 2330,
      forecast_data: prodForecastJson,
      actual_return_pct: 0.018,
      verification_label_schema_version: 'horizon-5d-close-net-v4',
    },
  ])
  assert.equal(prodRes.ok, true)
  assert.equal(prodRes.status, 'ok')
  assert.equal(prodRes.dayRows, 1)
  assert.equal(prodRes.rows.find((r) => r.bucket === '1.5-2')!.n_rows, 1)

  // F3 (2): Top-level-only signal_policy (stale shape) on R33-era date (>= 2026-11-20) must NOT match and must surface attention
  const staleTopLevelJson = JSON.stringify({
    ensemble_v2: { forecast_return_5bar: 1.6 * cost },
    signal_policy: { buy_rule: 'ehat_gt_round_trip_cost', round_trip_cost: cost },
  })
  const r33Skip = aggregateSignalStrengthBucketsForDate('2026-11-24', [
    {
      stock_id: 2330,
      forecast_data: staleTopLevelJson,
      actual_return_pct: 0.018,
      verification_label_schema_version: 'horizon-5d-close-net-v4',
    },
  ])
  assert.equal(r33Skip.ok, true)
  assert.equal(r33Skip.status, 'skipped')
  assert.equal(r33Skip.reason, 'no_r33_rows_in_r33_era')

  // Verify refresh AND backfill emit `attention=r33_era_skipped(...)` when an R33-era date skips,
  // while pre-R33 dates (< 2026-11-20) stay plain `no_r33_rows` without attention!
  insertPrediction(f.learningSql, {
    stockId: 2330, predictionDate: '2026-11-24', forecastData: staleTopLevelJson,
    actualReturnPct: 0.01, labelSchemaVersion: 'horizon-5d-close-net-v4', labelKnownDate: '2026-12-01',
  })
  const bfAttn = await backfillSignalStrengthBuckets(f.env, { startDate: '2026-11-24', endDate: '2026-11-24', dryRun: true })
  assert.match(bfAttn.summary, /attention=r33_era_skipped\(2026-11-24\)/)

  // F4: 6 skipped pre-R33 catch-up dates + today (R33-era skipped) -> strict 1 + 3 = 4 processedDates!
  const preR33Dates = ['2026-11-11', '2026-11-12', '2026-11-13', '2026-11-16', '2026-11-17', '2026-11-18']
  for (const d of preR33Dates) {
    f.marketSql.prepare(
      `INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'canonical_market_daily', 900)`,
    ).run(d)
    insertPrediction(f.learningSql, {
      stockId: 2330, predictionDate: d,
      forecastData: r33ForecastJson(1.2 * cost, cost, 'conformal_lower_bound_gt_zero'),
      actualReturnPct: 0.01, labelSchemaVersion: 'horizon-5d-close-net-v4', labelKnownDate: '2026-11-24',
    })
  }
  const skippedCap = await runSignalStrengthBucketsRefresh(f.env, '2026-11-24')
  assert.equal(skippedCap.processedDates.length, 4, `expected strict 1 today + 3 catch-up attempts, got ${skippedCap.processedDates.join(',')}`)
  assert.deepEqual(skippedCap.processedDates, ['2026-11-24', '2026-11-11', '2026-11-12', '2026-11-13'])
  assert.equal(skippedCap.skippedDates.length, 4)
  assert.match(skippedCap.summary, /attention=r33_era_skipped\(2026-11-24\)/)
  assert.doesNotMatch(skippedCap.summary, /attention=r33_era_skipped\([^)]*2026-11-11/)
})
