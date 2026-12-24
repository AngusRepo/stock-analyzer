import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  LEARNING_READ_OVERLOAD_MAX_RETRIES,
  LEARNING_READ_OVERLOAD_RETRY_DELAY_MS,
  createLearningReadPacer,
  createLearningReadPacingSharedState,
} from './learningReadPacing'
import {
  auditEveningChainEvidenceClosure,
  summarizeEveningChainEvidenceClosure,
} from './eveningChainEvidenceClosure'
import {
  CANONICAL_SELECTION_ADJUSTMENT_SOURCE,
  CANONICAL_SELECTION_LABEL_SCHEMA_VERSION,
  materializeCanonicalSelectionLabelsV4,
} from './canonicalSelectionLabels'
import { PRICE_HORIZON_PROJECTION_VERSION } from './priceHorizonProjection'
import { runPostVerifyCallbackChain } from './postMarketChain'
import { runPacedP7CachePrecompute } from './p7PrecomputePacing'
import {
  P7_POOL_COVERAGE_SQL,
  P7_R33_COHORT_SQL,
  P7_TRANSIENT_BACKOFF_MS,
  P7_VERIFIED_PROBE_SQL,
  checkP7Streak,
} from './riskChecks/p7Streak'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { P7_ARTIFACT_A, P7_WEEKS, seedP7Cohort } from './p7R33Fixture.testSupport'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import {
  SELECTION_REFERENCE_CONTRACT_VERSION,
  reconcileSelectionDecisionEvidenceV4,
} from './selectionReferenceEvidence'
import {
  buildPredSummaryForDatesSql,
  buildStoredSummaryForDatesSql,
  isStoredSignalStrengthBucketDayComplete,
  materializeSignalStrengthBucketsForDate,
  runSignalStrengthBucketsRefresh,
  SIGNAL_STRENGTH_BUCKET_SCHEME,
  SIGNAL_STRENGTH_BUCKETS,
} from './signalStrengthBuckets'
import {
  STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
  drainHistoricalStrategyEvidenceV5,
  finalizeStrategyLearningEvidenceV5,
  listStrategyRewardSourceRows,
  listStrategySpecsForLearning,
  refreshStrategyAdaptivePolicyState,
  repairHistoricalStrategyDecisionGrid,
  seedDefaultStrategySpecRegistry,
  verifyOrRepairCanonicalStrategyDecisionGrid,
} from './strategyLearning'
import { loadStrategyMarginalEdgeSource, refreshStrategyMarginalEdgeV4 } from './strategyMarginalEdgeV4'
import {
  ROUTE_ELIGIBILITY_HEADS_PER_STATEMENT,
  auditStrategyRouteBackfillEligibility,
} from './strategyRouteBackfillEligibility'
import {
  STRATEGY_ROUTE_AFFINITY_VERSION,
  STRATEGY_ROUTE_CHALLENGER_VERSION,
  refreshStrategyRouteCalibration,
} from './strategyRouteCalibration'
import {
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
} from './strategySpec'
import { buildStrategyProductionContributionFirewall } from './strategyProductionContributionFirewall'
import { persistStrategyProductionPolicy } from './strategyProductionPolicyStore'
import { isStrategyLearningLeaseLost } from './strategyLearningRunState'
import { isTransientD1Overload } from './strategyLearningRecoveryWatchdog'

const readText = (relPath: string) => readFileSync(new URL(relPath, import.meta.url), 'utf8')
const LEARNING_SCHEMA = readText('../../domain-schemas/learning.sql')
const OPS_SCHEMA = readText('../../domain-schemas/ops.sql')
const MARKET_SCHEMA = readText('../../domain-schemas/market.sql')

type QueryEvent = {
  kind: 'all' | 'first' | 'run' | 'batch'
  sql: string
  params: unknown[]
  statementCount?: number
}

type MockD1Hooks = {
  onQuery?: (ev: QueryEvent) => {
    durationMs?: number
    error?: Error
    /** Execute the real SQLite write BEFORE throwing error (simulates ambiguous committed D1 batch). */
    commitBeforeError?: boolean
  } | undefined | void
  onWrite?: (sql: string) => void
  onClockAdvance?: (ms: number) => void
}

function createSqliteD1(db: DatabaseSync, hooks: MockD1Hooks = {}): D1Database {
  const isWriteSql = (sql: string) => /^\s*(?:INSERT|UPDATE|DELETE|REPLACE|CREATE|DROP|ALTER)\b/i.test(sql)
  const runStmt = (sql: string, params: unknown[]) => {
    const res = db.prepare(sql).run(...(params as never[]))
    return { success: true, meta: { changes: Number(res.changes ?? 0) } }
  }
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const stmt: any = {
        _sql: sql,
        _params: () => params,
        bind(...args: unknown[]) {
          params = args
          return stmt
        },
        async first<T>(col?: string) {
          if (isWriteSql(sql)) hooks.onWrite?.(sql)
          const effect = hooks.onQuery?.({ kind: 'first', sql, params }) || undefined
          if (effect?.durationMs) hooks.onClockAdvance?.(effect.durationMs)
          if (effect?.error) throw effect.error
          const row = db.prepare(sql).get(...(params as never[])) as Record<string, unknown> | undefined
          return (row ? (col ? row[col] : row) : null) as T | null
        },
        async all<T>() {
          if (isWriteSql(sql)) hooks.onWrite?.(sql)
          const effect = hooks.onQuery?.({ kind: 'all', sql, params }) || undefined
          if (effect?.durationMs) hooks.onClockAdvance?.(effect.durationMs)
          if (effect?.error) throw effect.error
          const results = db.prepare(sql).all(...(params as never[]))
          return {
            success: true,
            results: results as T[],
            meta: effect?.durationMs !== undefined ? { duration: effect.durationMs } : { changes: 0 },
          }
        },
        async run() {
          if (isWriteSql(sql)) hooks.onWrite?.(sql)
          const effect = hooks.onQuery?.({ kind: 'run', sql, params }) || undefined
          if (effect?.durationMs) hooks.onClockAdvance?.(effect.durationMs)
          if (effect?.error && !effect.commitBeforeError) throw effect.error
          const out = runStmt(sql, params)
          if (effect?.error) throw effect.error
          return {
            ...out,
            meta: {
              ...out.meta,
              ...(effect?.durationMs !== undefined ? { duration: effect.durationMs } : {}),
            },
          }
        },
        async raw() {
          const effect = hooks.onQuery?.({ kind: 'all', sql, params }) || undefined
          if (effect?.durationMs) hooks.onClockAdvance?.(effect.durationMs)
          if (effect?.error) throw effect.error
          return db.prepare(sql).all(...(params as never[]))
        },
      }
      return stmt
    },
    async batch(stmts: any[]) {
      const firstSql = stmts[0]?._sql ?? ''
      if (stmts.some((s) => isWriteSql(String(s._sql ?? '')))) hooks.onWrite?.(firstSql)
      const effect = hooks.onQuery?.({
        kind: 'batch',
        sql: firstSql,
        params: stmts[0]?._params?.() ?? [],
        statementCount: stmts.length,
      }) || undefined
      if (effect?.durationMs) hooks.onClockAdvance?.(effect.durationMs)
      if (effect?.error && !effect.commitBeforeError) throw effect.error
      db.exec('BEGIN')
      let out: Array<{ success: boolean; meta: { changes: number; duration?: number } }>
      try {
        out = stmts.map((s, idx) => {
          const r = runStmt(String(s._sql), s._params())
          if (idx === 0 && effect?.durationMs !== undefined) {
            return { ...r, meta: { ...r.meta, duration: effect.durationMs } }
          }
          return r
        })
        db.exec('COMMIT')
      } catch (err) {
        db.exec('ROLLBACK')
        throw err
      }
      if (effect?.error) throw effect.error
      return out as any
    },
    async exec(sql: string) {
      db.exec(sql)
      return { count: 1, duration: 0 } as any
    },
  } as unknown as D1Database
}

function createFakeClock(startMs = 100_000) {
  let clock = startMs
  const sleeps: number[] = []
  return {
    now: () => clock,
    advance: (ms: number) => { clock += ms },
    sleep: async (ms: number) => {
      sleeps.push(ms)
      clock += ms
    },
    sleeps,
  }
}

/**
 * Sliding 10-second D1 overload-window simulator (Appendix acceptance test):
 * Tracks every query's [startMs, endMs] execution interval on `learning-db`.
 * If cumulative D1 busy time in `(endMs - windowMs, endMs]` exceeds `overloadThresholdMs`,
 * throws `D1_ERROR: D1 DB is overloaded`.
 */
function createOverloadWindowSimulator(options: {
  costPerQueryMs: number
  windowMs?: number
  overloadThresholdMs: number
  clock: ReturnType<typeof createFakeClock>
}) {
  const windowMs = options.windowMs ?? 10_000
  const intervals: Array<{ start: number; end: number; sql: string }> = []
  let maxWindowBusyMs = 0
  let totalQueries = 0

  const isMetadataQuery = (sql: string) =>
    /sqlite_master|pragma_table_info|^\s*CREATE\s+(?:UNIQUE\s+)?(?:TABLE|INDEX)\b/i.test(sql)

  return {
    get maxWindowBusyMs() { return maxWindowBusyMs },
    get totalQueries() { return totalQueries },
    onQuery: (ev: QueryEvent) => {
      if (isMetadataQuery(ev.sql)) return undefined
      totalQueries += 1
      const start = options.clock.now()
      const end = start + options.costPerQueryMs
      options.clock.advance(options.costPerQueryMs)
      intervals.push({ start, end, sql: ev.sql.trim().slice(0, 80) })
      const winStart = end - windowMs
      let busyMs = 0
      for (const iv of intervals) {
        const overlapStart = Math.max(winStart, iv.start)
        const overlapEnd = Math.min(end, iv.end)
        if (overlapEnd > overlapStart) busyMs += overlapEnd - overlapStart
      }
      if (busyMs > maxWindowBusyMs) maxWindowBusyMs = busyMs
      if (busyMs > options.overloadThresholdMs) {
        return {
          error: new Error(
            `D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window (busy=${busyMs}ms>${options.overloadThresholdMs}ms).`,
          ),
        }
      }
      return { durationMs: options.costPerQueryMs }
    },
  }
}

const r33Forecast = (ehat: number | null, cost = 0.00585) =>
  JSON.stringify({
    signal: ehat !== null && ehat > cost ? 'BUY' : 'HOLD',
    ensemble_v2: {
      forecast_return_5bar: ehat,
      signal_policy: { buy_rule: 'ehat_gt_round_trip_cost', round_trip_cost: cost },
    },
  })

function createSignalBucketsFixture(hooks: MockD1Hooks = {}) {
  const learningSql = new DatabaseSync(':memory:')
  const marketSql = new DatabaseSync(':memory:')
  learningSql.exec(LEARNING_SCHEMA)
  marketSql.exec(MARKET_SCHEMA)
  const kvMap = new Map<string, string>()
  const env: any = {
    DB: createSqliteD1(learningSql, hooks),
    LEARNING_DB: createSqliteD1(learningSql, hooks),
    MARKET_DB: createSqliteD1(marketSql),
    MULTI_D1_ACTIVE_DOMAINS: 'learning,market',
    MULTI_D1_STRICT: 'true',
    KV: {
      async get(k: string, type?: string) {
        const v = kvMap.get(k) ?? null
        return v === null ? null : type === 'json' ? JSON.parse(v) : v
      },
      async put(k: string, v: string) { kvMap.set(k, v) },
      async delete(k: string) { kvMap.delete(k) },
    },
    ARTIFACTS: { async get() { return null }, async put() {} },
  }
  return { learningSql, marketSql, kvMap, env }
}

function seedSignalBucketDay(
  learningSql: DatabaseSync,
  date: string,
  rows: Array<{ stockId: number; ehat: number | null; actualReturn: number | null; knownDate: string | null }>,
) {
  const cost = 0.00585
  for (const r of rows) {
    learningSql.prepare(`
      INSERT INTO predictions (
        stock_id, model_name, prediction_date, forecast_data,
        actual_return_pct, verification_label_schema_version, verification_label_known_date
      ) VALUES (?, 'ensemble', ?, ?, ?, ?, ?)
    `).run(
      r.stockId,
      date,
      r33Forecast(r.ehat, cost),
      r.actualReturn,
      r.actualReturn !== null ? 'horizon-5d-close-net-v4' : null,
      r.knownDate,
    )
  }
}

function readAllBucketRowsWithoutTimestamp(sql: DatabaseSync) {
  return sql.prepare(`
    SELECT prediction_date, bucket_scheme, bucket, n_rows, n_matured,
           sum_ehat_over_cost, sum_net_return, sum_net_return_sq,
           sum_excess_return, sum_excess_return_sq,
           day_rows, round_trip_cost, label_schema_version
      FROM signal_strength_bucket_daily_v1
     ORDER BY prediction_date, bucket_scheme, bucket
  `).all()
}

// ============================================================================
// PART A: Signal Strength Buckets
// ============================================================================

test('A1: stored-first skips completed dates from predictions, recomputes newly matured & unwritten dates, matches reference column-by-column, and EXPLAIN has 0 SCAN / 0 TEMP B-TREE', async () => {
  const predSummaryBinds: unknown[][] = []
  const predDateReads: string[] = []
  const f = createSignalBucketsFixture({
    onQuery: (ev) => {
      if (ev.sql.includes('FROM predictions') && ev.sql.includes('known_matured_rows')) {
        predSummaryBinds.push([...ev.params])
      }
      if (ev.sql.includes('SELECT stock_id, forecast_data') && ev.sql.includes('FROM predictions')) {
        predDateReads.push(String(ev.params[0]))
      }
    },
  })
  const ref = createSignalBucketsFixture()

  try {
    // EXPLAIN check: storedSummary and predSummary both use PK / idx_pred_date_model_stock with 0 SCAN & 0 TEMP B-TREE
    const sample15 = [
      '2026-11-26', '2026-11-27', '2026-11-30', '2026-12-01', '2026-12-02',
      '2026-12-03', '2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09',
      '2026-12-10', '2026-12-11', '2026-12-14', '2026-12-15', '2026-12-16',
    ]
    const storedPlan = (f.learningSql.prepare(`EXPLAIN QUERY PLAN ${buildStoredSummaryForDatesSql(15)}`)
      .all(SIGNAL_STRENGTH_BUCKET_SCHEME, ...sample15) as Array<{ detail: string }>).map((r) => r.detail).join('\n')
    assert.doesNotMatch(storedPlan, /\bSCAN signal_strength_bucket_daily_v1\b/, storedPlan)
    assert.doesNotMatch(storedPlan, /TEMP B-TREE/i, storedPlan)

    const predPlan = (f.learningSql.prepare(`EXPLAIN QUERY PLAN ${buildPredSummaryForDatesSql(4)}`)
      .all('2026-12-16', ...sample15.slice(-4)) as Array<{ detail: string }>).map((r) => r.detail).join('\n')
    assert.match(predPlan, /idx_pred_date_model_stock/, predPlan)
    assert.doesNotMatch(predPlan, /\bSCAN predictions\b/, predPlan)
    assert.doesNotMatch(predPlan, /TEMP B-TREE/i, predPlan)

    const sessions = ['2026-12-10', '2026-12-11', '2026-12-14', '2026-12-15']
    const runDate = '2026-12-16'
    for (const target of [f, ref]) {
      for (const d of sessions) {
        target.marketSql.prepare(
          `INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'canonical_market_daily', 900)`,
        ).run(d)
      }
      // 2026-12-10: fully matured (2 of 2)
      seedSignalBucketDay(target.learningSql, '2026-12-10', [
        { stockId: 2330, ehat: 0.012, actualReturn: 0.02, knownDate: '2026-12-15' },
        { stockId: 2317, ehat: 0.002, actualReturn: -0.01, knownDate: '2026-12-15' },
      ])
      // 2026-12-11: initially 1 of 2 matured; later 2nd row matures
      seedSignalBucketDay(target.learningSql, '2026-12-11', [
        { stockId: 2330, ehat: 0.014, actualReturn: 0.03, knownDate: '2026-12-15' },
        { stockId: 2317, ehat: -0.002, actualReturn: null, knownDate: null },
      ])
      // 2026-12-14: unmatured (0 of 2)
      seedSignalBucketDay(target.learningSql, '2026-12-14', [
        { stockId: 2330, ehat: 0.010, actualReturn: null, knownDate: null },
        { stockId: 2317, ehat: null, actualReturn: null, knownDate: null },
      ])
      // 2026-12-15: never written yet, 1 matured
      seedSignalBucketDay(target.learningSql, '2026-12-15', [
        { stockId: 2330, ehat: 0.015, actualReturn: 0.018, knownDate: '2026-12-16' },
        { stockId: 2317, ehat: 0.007, actualReturn: 0.004, knownDate: '2026-12-16' },
      ])
      // 2026-12-16 (today): never written yet, unmatured
      seedSignalBucketDay(target.learningSql, runDate, [
        { stockId: 2330, ehat: 0.013, actualReturn: null, knownDate: null },
        { stockId: 2317, ehat: 0.003, actualReturn: null, knownDate: null },
      ])
    }

    // Pre-materialize 2026-12-10 (complete), 2026-12-11 (partial matured), 2026-12-14 (unmatured)
    for (const d of ['2026-12-10', '2026-12-11', '2026-12-14']) {
      await materializeSignalStrengthBucketsForDate(f.env, d, { pagePauseMs: 0, pacing: { log: () => {} } })
    }
    // Now 2026-12-11's 2nd row matures!
    for (const target of [f, ref]) {
      target.learningSql.prepare(`
        UPDATE predictions
           SET actual_return_pct = -0.005,
               verification_label_schema_version = 'horizon-5d-close-net-v4',
               verification_label_known_date = '2026-12-16'
         WHERE prediction_date = '2026-12-11' AND stock_id = 2317
      `).run()
    }

    predSummaryBinds.length = 0
    predDateReads.length = 0

    const res = await runSignalStrengthBucketsRefresh(f.env, runDate, {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })

    // 2026-12-10 was ALREADY complete (7 buckets & stored_matured === day_rows === 2) -> NEVER queried in predictions!
    assert.equal(predSummaryBinds.length, 1)
    assert.equal(predSummaryBinds[0].includes('2026-12-10'), false, 'completed date must NOT be in predSummary query')
    assert.equal(predSummaryBinds[0].includes('2026-12-11'), true, 'partially matured date MUST be checked')
    assert.equal(predSummaryBinds[0].includes('2026-12-15'), true, 'unwritten date MUST be checked')
    assert.equal(predSummaryBinds[0].includes(runDate), true, 'today unwritten date MUST be checked')
    assert.equal(predDateReads.includes('2026-12-10'), false, 'completed date must NOT read predictions')
    assert.deepEqual(res.writtenDates, ['2026-12-16', '2026-12-11', '2026-12-15'])

    // Column-by-column equivalence against full fresh materialization of every date (ignoring computed_at)
    for (const d of [...sessions, runDate]) {
      await materializeSignalStrengthBucketsForDate(ref.env, d, { pagePauseMs: 0, pacing: { log: () => {} } })
    }
    assert.deepEqual(
      readAllBucketRowsWithoutTimestamp(f.learningSql),
      readAllBucketRowsWithoutTimestamp(ref.learningSql),
      'new stored-first refresh rows must match reference column-by-column (excluding computed_at)',
    )

    // When ALL dates are complete, predictions is queried 0 times!
    for (const d of ['2026-12-14', runDate]) {
      f.learningSql.prepare(`
        UPDATE predictions
           SET actual_return_pct = 0.01,
               verification_label_schema_version = 'horizon-5d-close-net-v4',
               verification_label_known_date = '2026-12-16'
         WHERE prediction_date = ?
      `).run(d)
      await materializeSignalStrengthBucketsForDate(f.env, d, { pagePauseMs: 0, pacing: { log: () => {} } })
    }
    predSummaryBinds.length = 0
    predDateReads.length = 0
    const allDone = await runSignalStrengthBucketsRefresh(f.env, runDate, {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    assert.equal(allDone.writtenDates.length, 0)
    assert.equal(predSummaryBinds.length, 0, 'all-complete window must issue 0 predictions summary queries')
    assert.equal(predDateReads.length, 0, 'all-complete window must issue 0 predictions row queries')

    // Boundary check on isStoredSignalStrengthBucketDayComplete (catches mutation treating incomplete day as complete)
    assert.equal(isStoredSignalStrengthBucketDayComplete({ bucketRows: 7, storedMatured: 2, dayRows: 2 }), true)
    assert.equal(isStoredSignalStrengthBucketDayComplete({ bucketRows: 7, storedMatured: 1, dayRows: 2 }), false)
    assert.equal(isStoredSignalStrengthBucketDayComplete({ bucketRows: 6, storedMatured: 2, dayRows: 2 }), false)
    assert.equal(isStoredSignalStrengthBucketDayComplete({ bucketRows: 7, storedMatured: 0, dayRows: 0 }), false)
    assert.equal(isStoredSignalStrengthBucketDayComplete(undefined), false)
  } finally {
    f.learningSql.close()
    f.marketSql.close()
    ref.learningSql.close()
    ref.marketSql.close()
  }
})

test('A2: signal_strength_buckets cost-based pauses, single-query overload retry (12s), exhausted error, non-overload no-retry, and lease loss 0 reads/writes', async () => {
  const clock = createFakeClock()
  const queryOrder: string[] = []
  let predSummaryAttempts = 0
  let batchWriteAttempts = 0

  const f = createSignalBucketsFixture({
    onClockAdvance: (ms) => clock.advance(ms),
    onQuery: (ev) => {
      if (ev.sql.includes('FROM signal_strength_bucket_daily_v1')) {
        queryOrder.push('stored')
        return { durationMs: 150 }
      }
      if (ev.sql.includes('known_matured_rows')) {
        queryOrder.push('predSummary')
        predSummaryAttempts += 1
        if (predSummaryAttempts === 1) {
          return { error: new Error('D1_ERROR: D1 DB is overloaded') }
        }
        return { durationMs: 600 }
      }
      if (ev.sql.includes('SELECT stock_id, forecast_data')) {
        queryOrder.push(`read:${ev.params[0]}`)
        return { durationMs: 400 }
      }
      if (ev.kind === 'batch') {
        queryOrder.push(`write:${ev.params[0]}`)
        batchWriteAttempts += 1
        if (batchWriteAttempts === 1) {
          return { error: new Error('D1_ERROR: D1 DB is overloaded') }
        }
        return { durationMs: 120 }
      }
    },
  })
  const clean = createSignalBucketsFixture()

  try {
    for (const target of [f, clean]) {
      target.marketSql.prepare(
        `INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES ('2026-12-15', 'canonical_market_daily', 900)`,
      ).run()
      seedSignalBucketDay(target.learningSql, '2026-12-15', [
        { stockId: 2330, ehat: 0.015, actualReturn: 0.02, knownDate: '2026-12-16' },
      ])
      seedSignalBucketDay(target.learningSql, '2026-12-16', [
        { stockId: 2330, ehat: 0.012, actualReturn: null, knownDate: null },
      ])
    }

    const pauses: number[] = []
    const logs: string[] = []
    await runSignalStrengthBucketsRefresh(f.env, '2026-12-16', {
      pacing: {
        now: clock.now,
        sleep: clock.sleep,
        onPause: (ms) => pauses.push(ms),
        log: (line) => logs.push(line),
      },
    })
    await runSignalStrengthBucketsRefresh(clean.env, '2026-12-16', {
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })

    // Exact single-query retry: stored once, predSummary twice, read:16 once, write:16 twice, read:15 once, write:15 once
    assert.deepEqual(queryOrder, [
      'stored',
      'predSummary',
      'predSummary',
      'read:2026-12-16',
      'write:2026-12-16',
      'write:2026-12-16',
      'read:2026-12-15',
      'write:2026-12-15',
    ])
    // Cost-based pauses: 150*2=300, 600*2=1200, 400*2=800, 120*2=240, 400*2=800
    assert.deepEqual(pauses, [300, 1_200, 800, 240, 800])
    assert.deepEqual(clock.sleeps, [300, 12_000, 1_200, 800, 12_000, 240, 800])
    assert.deepEqual(
      readAllBucketRowsWithoutTimestamp(f.learningSql),
      readAllBucketRowsWithoutTimestamp(clean.learningSql),
    )
    assert.match(logs[0], /stage=signal_strength_buckets status=ok queries=6 retries=2/)

    // Exhausted retries throw exact original error object
    const origErr = new Error('D1_ERROR: D1 DB is overloaded: exhausted-A')
    let exhaustAttempts = 0
    const exhaustSleeps: number[] = []
    const exhaustEnv = {
      ...f.env,
      LEARNING_DB: createSqliteD1(f.learningSql, {
        onQuery: (ev) => {
          if (ev.sql.includes('FROM signal_strength_bucket_daily_v1')) {
            exhaustAttempts += 1
            return { error: origErr }
          }
        },
      }),
    }
    let caught: unknown
    try {
      await runSignalStrengthBucketsRefresh(exhaustEnv, '2026-12-16', {
        pagePauseMs: 0,
        pacing: { sleep: async (ms) => { exhaustSleeps.push(ms) }, log: () => {} },
      })
    } catch (e) { caught = e }
    assert.strictEqual(caught, origErr)
    assert.equal(exhaustAttempts, 1 + LEARNING_READ_OVERLOAD_MAX_RETRIES)
    assert.deepEqual(exhaustSleeps, [12_000, 12_000, 12_000])

    // Non-overload error fails immediately with 0 retries
    const sqlErr = new Error('SQLITE_ERROR: no such column: bad')
    let nonOverloadAttempts = 0
    const nonOverloadSleeps: number[] = []
    const badEnv = {
      ...f.env,
      LEARNING_DB: createSqliteD1(f.learningSql, {
        onQuery: () => {
          nonOverloadAttempts += 1
          return { error: sqlErr }
        },
      }),
    }
    await assert.rejects(
      () => runSignalStrengthBucketsRefresh(badEnv, '2026-12-16', {
        pagePauseMs: 0,
        pacing: { sleep: async (ms) => { nonOverloadSleeps.push(ms) }, log: () => {} },
      }),
      (e: unknown) => e === sqlErr,
    )
    assert.equal(nonOverloadAttempts, 1)
    assert.deepEqual(nonOverloadSleeps, [])

    // Lease lost during retry wait -> 0 reads and 0 writes afterward
    let leaseActive = true
    let readsAfterLoss = 0
    let writesAfterLoss = 0
    let triggered = false
    const leaseEnv = {
      ...f.env,
      LEARNING_DB: createSqliteD1(f.learningSql, {
        onQuery: (ev) => {
          if (!leaseActive) readsAfterLoss += 1
          if (!triggered && ev.sql.includes('FROM signal_strength_bucket_daily_v1')) {
            triggered = true
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
        },
        onWrite: () => { if (!leaseActive) writesAfterLoss += 1 },
      }),
    }
    await assert.rejects(
      () => runSignalStrengthBucketsRefresh(leaseEnv, '2026-12-16', {
        pagePauseMs: 0,
        assertLease: async () => {
          if (!leaseActive) throw new Error('pipeline_stage_lease_lost:post_verify_chain')
        },
        pacing: {
          sleep: async (ms) => { if (ms === LEARNING_READ_OVERLOAD_RETRY_DELAY_MS) leaseActive = false },
          log: () => {},
        },
      }),
      /pipeline_stage_lease_lost/,
    )
    assert.equal(readsAfterLoss, 0)
    assert.equal(writesAfterLoss, 0)

    // S1: deadlineAt stops overload retry immediately when retry sleep would cross the task timeout budget
    let deadlineClock = 500_000
    let deadlineAttempts = 0
    const deadlineSleeps: number[] = []
    const deadlineErr = new Error('D1_ERROR: D1 DB is overloaded: near-deadline')
    const deadlineEnv = {
      ...f.env,
      LEARNING_DB: createSqliteD1(f.learningSql, {
        onQuery: () => {
          deadlineAttempts += 1
          return { error: deadlineErr }
        },
      }),
    }
    await assert.rejects(
      () => runSignalStrengthBucketsRefresh(deadlineEnv, '2026-12-16', {
        pagePauseMs: 0,
        pacing: {
          now: () => deadlineClock,
          sleep: async (ms) => { deadlineSleeps.push(ms); deadlineClock += ms },
          deadlineAt: deadlineClock + 8_000, // < 12_000ms retryDelayMs -> must not sleep past deadline
          log: () => {},
        },
      }),
      (e: unknown) => e === deadlineErr,
    )
    assert.equal(deadlineAttempts, 1, 'must abort retry instead of sleeping past deadlineAt')
    assert.deepEqual(deadlineSleeps, [])
  } finally {
    f.learningSql.close()
    f.marketSql.close()
    clean.learningSql.close()
    clean.marketSql.close()
  }
})

// ============================================================================
// PART B1: decision_evidence (reconcileSelectionDecisionEvidenceV4)
// ============================================================================

test('B1: decision_evidence paces 200-row UPDATE batches, retries only the failed batch on overload, throws original on exhaustion, and stops with 0 writes on lease loss', async () => {
  const seedDecisionDb = (count: number) => {
    const learning = new DatabaseSync(':memory:')
    const core = new DatabaseSync(':memory:')
    learning.exec(LEARNING_SCHEMA)
    core.exec('CREATE TABLE daily_recommendations(date TEXT, symbol TEXT, ml_score REAL, ml_vote_summary TEXT, alpha_allocation TEXT, signal TEXT, has_buy_signal INTEGER, eligible_for_ml INTEGER, eligible_for_pending_buy INTEGER, score_components TEXT)')
    const refStmt = learning.prepare(`
      INSERT INTO selection_reference_snapshots_v1(
        signal_date, symbol, producer_run_id, stock_id, hard_gate_passed, hard_gate_reason,
        feature_available, strategy_labeled, strategy_selected, strategy_matrix_status,
        selection_stage, strategy_registry_checksum, feature_contract_version, strategy_labeler_version
      ) VALUES ('2026-12-22', ?, 'run-22', ?, 1, 'ok', 1, 1, 1, 'ready', 'l1', 'chk', ?, ?)
    `)
    const recStmt = core.prepare(`
      INSERT INTO daily_recommendations VALUES ('2026-12-22', ?, 0.72, NULL, NULL, 'BUY', 1, 1, 1, NULL)
    `)
    for (let i = 0; i < count; i += 1) {
      const sym = String(1000 + i)
      refStmt.run(sym, i + 1, SELECTION_REFERENCE_CONTRACT_VERSION, STRATEGY_FORMAL_LABELER_VERSION)
      recStmt.run(sym)
    }
    return { learning, core }
  }

  const a = seedDecisionDb(450)
  const b = seedDecisionDb(450)
  try {
    const clock = createFakeClock()
    const batchesExecuted: number[] = []
    let batch2Attempts = 0
    const pauses: number[] = []
    const dbA = createSqliteD1(a.learning, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (ev.kind === 'all') return { durationMs: 250 }
        if (ev.kind === 'batch') {
          const size = ev.statementCount ?? 0
          batchesExecuted.push(size)
          // 450 rows -> batches of 200, 200, 50. Fail once on the 2nd batch (first time batchesExecuted.length === 2).
          if (batchesExecuted.length === 2 && batch2Attempts === 0) {
            batch2Attempts += 1
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
          return { durationMs: 400 }
        }
      },
    })

    const resA = await reconcileSelectionDecisionEvidenceV4(dbA, '2026-12-22', {
      identityDb: createSqliteD1(a.core),
      canonicalProducerRunId: 'run-22',
      pacing: { now: clock.now, sleep: clock.sleep, onPause: (ms) => pauses.push(ms), log: () => {} },
    })
    const resB = await reconcileSelectionDecisionEvidenceV4(createSqliteD1(b.learning), '2026-12-22', {
      identityDb: createSqliteD1(b.core),
      canonicalProducerRunId: 'run-22',
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })

    assert.deepEqual(resA, resB)
    assert.deepEqual(batchesExecuted, [200, 200, 200, 50], 'only batch #2 retried; batch #1 and #3 ran once')
    assert.deepEqual(pauses, [500, 800, 800])
    assert.deepEqual(clock.sleeps, [500, 800, 12_000, 800])

    const rowsA = a.learning.prepare(
      'SELECT symbol, final_signal, selection_stage, selection_chain_receipt_json FROM selection_reference_snapshots_v1 ORDER BY symbol',
    ).all()
    const rowsB = b.learning.prepare(
      'SELECT symbol, final_signal, selection_stage, selection_chain_receipt_json FROM selection_reference_snapshots_v1 ORDER BY symbol',
    ).all()
    assert.deepEqual(rowsA, rowsB)

    // Lease lost during retry wait on batch #2 -> 0 writes after loss
    const c = seedDecisionDb(450)
    try {
      let leaseActive = true
      let writesAfterLoss = 0
      let bCalls = 0
      const dbC = createSqliteD1(c.learning, {
        onQuery: (ev) => {
          if (ev.kind === 'batch') {
            bCalls += 1
            if (bCalls === 2) return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
        },
        onWrite: () => { if (!leaseActive) writesAfterLoss += 1 },
      })
      await assert.rejects(
        () => reconcileSelectionDecisionEvidenceV4(dbC, '2026-12-22', {
          identityDb: createSqliteD1(c.core),
          canonicalProducerRunId: 'run-22',
          pagePauseMs: 0,
          assertLease: async () => {
            if (!leaseActive) throw new Error('strategy_learning_lease_lost:2026-12-22:run:owner')
          },
          pacing: {
            sleep: async (ms) => { if (ms === LEARNING_READ_OVERLOAD_RETRY_DELAY_MS) leaseActive = false },
            log: () => {},
          },
        }),
        (err: unknown) => isStrategyLearningLeaseLost(err),
      )
      assert.equal(writesAfterLoss, 0)
      assert.equal(bCalls, 2, 'stopped immediately after batch 2 retry wait lease loss')
    } finally {
      c.learning.close()
      c.core.close()
    }
  } finally {
    a.learning.close()
    a.core.close()
    b.learning.close()
    b.core.close()
  }
})

// ============================================================================
// PART B2 & B3: route_backfill_eligibility + route_calibration (with atomic batch readback-before-retry)
// ============================================================================

test('B2: route_backfill_eligibility paces head reads & 100-row write batches and retries only the failed page/batch', async () => {
  const db = new DatabaseSync(':memory:')
  db.exec(LEARNING_SCHEMA)
  try {
    // 105 heads -> ceil(105/4) = 27 read pages, 1 superseded UPDATE, 2 write batches (100 + 5)
    const heads: Record<string, string> = {}
    const baseMs = Date.parse('2026-08-01T00:00:00Z')
    for (let i = 0; i < 105; i += 1) {
      const date = new Date(baseMs + i * 86_400_000).toISOString().slice(0, 10)
      heads[date] = `run-${i}`
    }
    const asOfDate = new Date(baseMs + 104 * 86_400_000).toISOString().slice(0, 10)

    const clock = createFakeClock()
    let readPageCalls = 0
    let writeBatchCalls = 0
    let failedReadOnce = false
    let failedWriteOnce = false
    const batchSizes: number[] = []
    const pauses: number[] = []

    const pacedDb = createSqliteD1(db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (ev.sql.includes('WITH canonical_heads AS')) {
          readPageCalls += 1
          if (readPageCalls === 2 && !failedReadOnce) {
            failedReadOnce = true
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
          return { durationMs: 300 }
        }
        if (ev.kind === 'batch') {
          writeBatchCalls += 1
          batchSizes.push(ev.statementCount ?? 0)
          if (writeBatchCalls === 2 && !failedWriteOnce) {
            failedWriteOnce = true
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
          return { durationMs: 200 }
        }
        return { durationMs: 100 }
      },
    })

    const rows = await auditStrategyRouteBackfillEligibility(pacedDb, asOfDate, {
      canonicalRunIds: heads,
      pacing: { now: clock.now, sleep: clock.sleep, onPause: (ms) => pauses.push(ms), log: () => {} },
    })

    const expectedReadPages = Math.ceil(105 / ROUTE_ELIGIBILITY_HEADS_PER_STATEMENT)
    assert.equal(rows.length, 105)
    assert.equal(readPageCalls, expectedReadPages + 1, 'only read page #2 retried')
    assert.deepEqual(batchSizes, [100, 5, 5], 'only write batch #2 retried')
    assert.equal(clock.sleeps.filter((ms) => ms === 12_000).length, 2)
    assert.equal(pauses.length, expectedReadPages + 1 + 2 - 1, 'cost-based pause between every read/write query')
    const persistedCount = (db.prepare('SELECT COUNT(*) AS n FROM strategy_route_backfill_eligibility_v1').get() as any).n
    assert.equal(persistedCount, 105)
  } finally {
    db.close()
  }
})

test('B3: route_calibration paces paged reads and checks readback before retrying atomic publication batch (both rolled-back and already-committed)', async () => {
  const seedRouteCalibDb = () => {
    const db = new DatabaseSync(':memory:')
    db.exec(LEARNING_SCHEMA)
    db.exec("INSERT OR IGNORE INTO strategy_replacement_authority_v1 (singleton_id, owner, reason) VALUES (1, 'original_paired_daily_nav', 'paper_nav_governance_cutover')")
    const heads: Record<string, string> = {}
    const baseMs = Date.parse('2026-10-01T00:00:00Z')
    const ref = db.prepare(`
      INSERT INTO selection_reference_snapshots_v1(
        signal_date, symbol, producer_run_id, stock_id, hard_gate_passed, hard_gate_reason,
        feature_available, strategy_labeled, strategy_selected, selection_stage,
        strategy_registry_checksum, feature_contract_version, strategy_labeler_version,
        strategy_challenger_affinity_version, strategy_challenger_route_version, strategy_challenger_route_score,
        strategy_router_version, strategy_router_score
      ) VALUES (?, ?, ?, ?, 1, 'ok', 1, 1, 0, 'scored', 'chk', ?, ?, ?, ?, ?, 'router-v1', ?)
    `)
    const lbl = db.prepare(`
      INSERT INTO canonical_selection_labels_v4(
        signal_date, symbol, producer_run_id, entry_date, exit_date, outcome_known_date,
        entry_raw_open, exit_raw_close, entry_adjustment_factor, exit_adjustment_factor,
        gross_return, transaction_cost_bps, absolute_return_net, benchmark_return_net,
        benchmark_scope, residual_return_net, cross_section_rank, adjustment_source, reference_contract_version
      ) VALUES (?, ?, ?, ?, ?, ?, 10, 11, 1, 1, 0.1, 18, ?, 0.0, 'market', ?, 0.5, ?, ?)
    `)
    for (let d = 0; d < 12; d += 1) {
      const date = new Date(baseMs + d * 86_400_000).toISOString().slice(0, 10)
      const entryDate = new Date(baseMs + (d + 1) * 86_400_000).toISOString().slice(0, 10)
      const exitDate = new Date(baseMs + (d + 2) * 86_400_000).toISOString().slice(0, 10)
      const runId = `run-${d}`
      heads[date] = runId
      for (let s = 0; s < 10; s += 1) {
        const high = s >= 7
        const sym = String(2000 + s)
        ref.run(
          date, sym, runId, s + 1,
          SELECTION_REFERENCE_CONTRACT_VERSION, STRATEGY_FORMAL_LABELER_VERSION,
          STRATEGY_ROUTE_AFFINITY_VERSION, STRATEGY_ROUTE_CHALLENGER_VERSION,
          high ? 85 : 20, 100 - s * 5,
        )
        lbl.run(
          date, sym, runId, entryDate, exitDate, exitDate,
          high ? 0.03 : -0.01, high ? 0.025 : -0.008,
          CANONICAL_SELECTION_ADJUSTMENT_SOURCE, SELECTION_REFERENCE_CONTRACT_VERSION,
        )
      }
    }
    const asOfDate = new Date(baseMs + 14 * 86_400_000).toISOString().slice(0, 10)
    // Add a current-day reference row on asOfDate so currentCoverageReady is true!
    heads[asOfDate] = `run-${asOfDate}`
    for (let s = 0; s < 10; s += 1) {
      const high = s >= 7
      ref.run(
        asOfDate, String(2000 + s), `run-${asOfDate}`, s + 1,
        SELECTION_REFERENCE_CONTRACT_VERSION, STRATEGY_FORMAL_LABELER_VERSION,
        STRATEGY_ROUTE_AFFINITY_VERSION, STRATEGY_ROUTE_CHALLENGER_VERSION,
        high ? 85 : 20, 100 - s * 5,
      )
    }
    return { db, heads, asOfDate }
  }

  // Case 1: Overload on read page #2 AND overload on atomic batch (rolled back -> retries whole atomic batch!)
  const f1 = seedRouteCalibDb()
  try {
    const clock = createFakeClock()
    let readCalls = 0
    let batchCalls = 0
    const db1 = createSqliteD1(f1.db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (ev.sql.includes('WITH candidate_routes AS')) {
          readCalls += 1
          if (readCalls === 2) return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          return { durationMs: 250 }
        }
        if (ev.kind === 'batch') {
          batchCalls += 1
          if (batchCalls === 1) return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          return { durationMs: 200 }
        }
        return { durationMs: 100 }
      },
    })
    const res1 = await refreshStrategyRouteCalibration(db1, f1.asOfDate, {
      allowPromotion: true,
      canonicalRunIds: f1.heads,
      pacing: { now: clock.now, sleep: clock.sleep, log: () => {} },
    })
    assert.equal(readCalls, 14, '13 dates + 1 retry of date #2')
    assert.equal(batchCalls, 2, 'rolled-back atomic batch retried once as a single transaction')
    assert.equal(clock.sleeps.filter((ms) => ms === 12_000).length, 2)
    assert.equal(res1.status, 'pass')
    assert.equal(res1.publication.pointerChanged, false)

    // Case 2: Ambiguous overload AFTER atomic batch ALREADY COMMITTED -> readback detects commit and does NOT re-execute db.batch!
    const f2 = seedRouteCalibDb()
    try {
      const clock2 = createFakeClock()
      let batchCalls2 = 0
      const db2 = createSqliteD1(f2.db, {
        onClockAdvance: (ms) => clock2.advance(ms),
        onQuery: (ev) => {
          if (ev.kind === 'batch') {
            batchCalls2 += 1
            if (batchCalls2 === 1) {
              return {
                commitBeforeError: true,
                error: new Error('D1_ERROR: D1 DB is overloaded'),
              }
            }
          }
          return { durationMs: 100 }
        },
      })
      const res2 = await refreshStrategyRouteCalibration(db2, f2.asOfDate, {
        allowPromotion: true,
        canonicalRunIds: f2.heads,
        pacing: { now: clock2.now, sleep: clock2.sleep, log: () => {} },
      })
      assert.equal(batchCalls2, 1, 'already-committed atomic batch must NOT be re-executed after readback confirms commit')
      assert.equal(clock2.sleeps.filter((ms) => ms === 12_000).length, 1)
      assert.equal(res2.runId, res1.runId)
      assert.equal(res2.status, 'pass')
      assert.equal(res2.publication.pointerChanged, false)
    } finally {
      f2.db.close()
    }
  } finally {
    f1.db.close()
  }
})

// ============================================================================
// PART B4 & B6 (Appendix Acceptance Test):
// Full End-to-End Finalizer Under 10-Second Sliding Overload-Window Simulator
// ============================================================================

async function seedFullFinalizerFixture(dateCount = 12, symbolsPerDate = 10) {
  const db = new DatabaseSync(':memory:')
  db.exec(LEARNING_SCHEMA)
  db.exec("INSERT OR IGNORE INTO strategy_replacement_authority_v1 (singleton_id, owner, reason) VALUES (1, 'original_paired_daily_nav', 'paper_nav_governance_cutover')")

  const core = new DatabaseSync(':memory:')
  core.exec('CREATE TABLE daily_recommendations(date TEXT, symbol TEXT, ml_score REAL, ml_vote_summary TEXT, alpha_allocation TEXT, signal TEXT, has_buy_signal INTEGER, eligible_for_ml INTEGER, eligible_for_pending_buy INTEGER, score_components TEXT)')

  const heads: Record<string, string> = {}
  const dates: string[] = []
  const baseMs = Date.parse('2026-10-01T00:00:00Z')
  for (let d = 0; d < dateCount; d += 1) {
    const date = new Date(baseMs + d * 86_400_000).toISOString().slice(0, 10)
    dates.push(date)
    heads[date] = `run-${date}`
  }
  const asOfDate = dates[dates.length - 1]
  const rawD1 = createSqliteD1(db)
  await seedDefaultStrategySpecRegistry(rawD1)
  const { specs } = await listStrategySpecsForLearning(rawD1)
  const runtimeSpecs = specs.filter((s) => s.status !== 'retired')
  const activeSpecs = runtimeSpecs.filter((s) => s.status === 'active')

  // Seed a cryptographically valid prior production policy & evidence metrics so historical_evidence + adaptive_policy + production_policy run completely
  const priorWeights = Object.fromEntries(
    runtimeSpecs.map((s) => [s.id, s.status === 'active' ? 1 / Math.max(1, activeSpecs.length) : 0]),
  )
  const priorPolicyState = buildStrategyProductionContributionFirewall({
    knowledgeCutoffDate: '2026-09-30',
    strategies: runtimeSpecs.map((s) => ({ id: s.id, status: s.status })),
    gates: runtimeSpecs.map((s) => ({
      strategy_id: s.id,
      strategy_version: s.version,
      strategy_status: s.status === 'active' ? 'active' : 'candidate',
      allocation_eligible: s.status === 'active',
      decision: s.status === 'active' ? 'active_monitor' : 'not_ready',
      contribution_mode: s.status === 'active' ? 'full' : 'blocked',
      evidence: { samples: 60, mature_dates: 12 },
    })),
    base: {
      source: 'adaptive_strategy_policy_v2',
      run_id: `2026-09-30T00:00:00Z|strategy-evidence-owner-fusion-v3:${'c'.repeat(64)}`,
      weights: priorWeights,
      evidence_owner: {
        version: 'strategy-evidence-owner-fusion-v3',
        checksum: 'c'.repeat(64),
        weight_effect: 'neutral_until_immutable_calibration',
        ready_profile_count: activeSpecs.length,
        calibration_run_id: null,
        calibration_artifact_checksum: null,
        strategy_decisions: Object.fromEntries(activeSpecs.map((s) => [
          s.id,
          {
            primary_horizon_days: 5,
            performance_state: 'neutral_pending_calibration' as const,
            performance_reason: 'fixture',
            negative_calibration_streak: 0,
            positive_calibration_streak: 0,
            multi_horizon_score: null,
            weight_multiplier: 1,
            contribution_mode: 'full' as const,
          },
        ])),
      },
    },
  })
  const { checksum: policyChecksum } = await persistStrategyProductionPolicy(rawD1, priorPolicyState)

  const metricOutcomeDate = dates[dates.length - 2]
  const { listStrategyEvidenceProfiles } = await import('./strategyEvidenceProfile')
  const evidenceProfiles = listStrategyEvidenceProfiles(runtimeSpecs)
  let totalMetricRows = 0
  const metricStmt = db.prepare(`
    INSERT INTO strategy_evidence_metrics_v1(
      strategy_id, strategy_version, strategy_status, alpha_bucket, primary_horizon_days,
      metric_name, metric_value, metric_status, sample_count, mature_dates,
      outcome_as_of_date, definition_version
    ) VALUES (?, ?, ?, ?, ?, ?, 0.05, 'ready', 60, 12, ?, 'strategy-evidence-metrics-v4')
  `)
  const specById = new Map(runtimeSpecs.map((s) => [s.id, s]))
  for (const profile of evidenceProfiles) {
    const spec = specById.get(profile.strategy_id)
    for (const metricName of profile.required_metrics) {
      metricStmt.run(
        profile.strategy_id,
        profile.strategy_version,
        profile.strategy_status,
        spec?.alphaBucket ?? 'trend_following',
        profile.primary_horizon_days,
        metricName,
        metricOutcomeDate,
      )
      totalMetricRows += 1
    }
  }
  db.prepare(`
    INSERT INTO strategy_evidence_metric_snapshot_runs_v1(
      snapshot_run_id, outcome_as_of_date, definition_version, source_mode,
      materialization_source, status, profile_count, observation_count,
      metric_row_count, ready_row_count, payload_checksum, created_at
    ) VALUES ('snap-init', ?, 'strategy-evidence-metrics-v4', 'authority_bridge',
              'fixture', 'ready', ?, 60, ?, ?, ?, '2026-10-01T00:00:00.000Z')
  `).run(
    metricOutcomeDate,
    evidenceProfiles.length,
    totalMetricRows,
    totalMetricRows,
    'b'.repeat(64),
  )

  const refStmt = db.prepare(`
    INSERT INTO selection_reference_snapshots_v1(
      signal_date, symbol, producer_run_id, stock_id, market_segment, sector,
      hard_gate_passed, hard_gate_reason, feature_available, strategy_labeled, strategy_selected,
      strategy_matrix_status, selection_stage, strategy_registry_checksum, feature_contract_version,
      strategy_labeler_version, strategy_challenger_affinity_version,
      strategy_challenger_route_version, strategy_challenger_route_score,
      strategy_router_version, strategy_router_score, evidence_artifact_id
    ) VALUES (?, ?, ?, ?, 'TSE', 'semiconductor', 1, 'ok', 1, 1, 1, 'ready', 'l1', 'chk', ?, ?, ?, ?, ?, 'router-v1', ?, 'art-1')
  `)
  const runStmt = db.prepare(`
    INSERT INTO strategy_label_matrix_runs_v4(
      producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
      expected_cell_count, persisted_cell_count, strategy_registry_checksum,
      labeler_version, reference_contract_version
    ) VALUES (?, ?, 'ready', ?, ?, ?, ?, 'chk', ?, ?)
  `)
  const cellStmt = db.prepare(`
    INSERT INTO strategy_label_matrix_v4(
      signal_date, symbol, producer_run_id, strategy_id, strategy_version, strategy_status,
      alpha_bucket, family_id, production_owner, strategy_hit, evaluable, evaluability_status,
      weak_label, affinity, match_strength, affinity_evidence_count, position_weight,
      challenger_affinity_version, overlap, labeler_version, strategy_registry_checksum, reference_contract_version
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, 1, 'EVALUABLE', 1, 1, 0.5, ?, 0, ?, 0, ?, 'chk', ?)
  `)
  const decStmt = db.prepare(`
    INSERT INTO strategy_decision_log(
      decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket,
      evaluable, evaluability_status, unavailable_reason, evaluation_contract_version,
      matched, match_score, reason_code, evidence_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 'EVALUABLE', NULL, 'strategy-evaluation-v2', ?, ?, ?, '{}')
  `)
  const horizonStmt = db.prepare(`
    INSERT INTO price_horizon_labels_v1(
      stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
      exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version
    ) VALUES (?, ?, ?, 100, 1, ?, ?, 1, ?, 'fixture', ?)
  `)
  const rebuildStmt = db.prepare(`
    INSERT INTO strategy_evidence_rebuild_runs_v5(
      signal_date, status, candidate_count, strategy_count, decision_rows, evaluable_rows,
      unavailable_rows, matrix_rows, source_checksum, labeler_version, evaluation_contract_version,
      producer_run_id, source_reference_contract_version, production_policy_id,
      production_policy_knowledge_cutoff_date, production_policy_checksum, production_policy_source_contract,
      updated_at
    ) VALUES (?, 'success', ?, ?, ?, ?, 0, ?, 'chk', ?, 'strategy-evaluation-v2', ?, ?,
              'strategy-production-contribution-firewall-v3', '2026-09-30', ?, 'strategy-evidence-owner-fusion-v3',
              '2099-01-01 00:00:00')
  `)
  const recStmt = core.prepare(`
    INSERT INTO daily_recommendations VALUES (?, ?, 0.7, NULL, NULL, 'BUY', 1, 1, 1, NULL)
  `)

  const ops = new DatabaseSync(':memory:')
  const market = new DatabaseSync(':memory:')
  ops.exec(OPS_SCHEMA)
  market.exec(MARKET_SCHEMA)

  const headStmt = ops.prepare(`
    INSERT INTO canonical_run_heads(logical_run_key, run_id, promoted_at)
    VALUES (?, ?, '2026-10-01T00:00:00Z')
  `)
  const sessionStmt = market.prepare(`
    INSERT INTO market_trading_sessions(session_date, source, sample_size)
    VALUES (?, 'canonical_market_daily', 900)
  `)
  const projStatusStmt = ops.prepare(`
    INSERT INTO price_horizon_projection_status(
      signal_date, entry_date, exit_date, candidate_count, materialized_count,
      rejected_count, status, source, projection_version
    ) VALUES (?, ?, ?, ?, ?, 0, 'success', 'fixture', ?)
  `)
  db.prepare(`
    INSERT INTO strategy_redundancy_artifacts_v1(
      artifact_id, as_of_date, status, source_contract, strategy_count, paired_date_count,
      oof_max_date, edge_count, effective_strategy_count, graph_json, evidence_artifact_id
    ) VALUES ('sim-art-1', ?, 'pass', 'strategy-redundancy-oof-evidence-v1', ?, ?, ?, 0, ?, '{}', 'ev-sim-1')
  `).run(asOfDate, runtimeSpecs.length, dates.length, dates[dates.length - 2], runtimeSpecs.length)

  for (let dIdx = 0; dIdx < dates.length; dIdx += 1) {
    const date = dates[dIdx]
    const runId = heads[date]
    const expectedCells = symbolsPerDate * runtimeSpecs.length
    headStmt.run(`screener:${date}:TW:production:market_screener`, runId)
    sessionStmt.run(date)
    if (dIdx < dates.length - 1) {
      const nextDate = new Date(baseMs + (dIdx + 1) * 86_400_000).toISOString().slice(0, 10)
      projStatusStmt.run(date, nextDate, nextDate, symbolsPerDate, symbolsPerDate, PRICE_HORIZON_PROJECTION_VERSION)
    }
    runStmt.run(
      runId, date, symbolsPerDate, runtimeSpecs.length, expectedCells, expectedCells,
      STRATEGY_FORMAL_LABELER_VERSION, SELECTION_REFERENCE_CONTRACT_VERSION,
    )
    // Mark all dates before the last one already rebuilt; leave the last date for historical_evidence to rebuild!
    if (dIdx < dates.length - 1) {
      rebuildStmt.run(
        date, symbolsPerDate, runtimeSpecs.length, expectedCells, expectedCells, expectedCells,
        STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION, runId, SELECTION_REFERENCE_CONTRACT_VERSION,
        policyChecksum,
      )
    }
    for (let sIdx = 0; sIdx < symbolsPerDate; sIdx += 1) {
      const symbol = String(2000 + sIdx)
      const stockId = 100 + sIdx
      const high = sIdx >= Math.floor(symbolsPerDate * 0.7)
      refStmt.run(
        date, symbol, runId, stockId,
        SELECTION_REFERENCE_CONTRACT_VERSION, STRATEGY_FORMAL_LABELER_VERSION,
        STRATEGY_ROUTE_AFFINITY_VERSION, STRATEGY_ROUTE_CHALLENGER_VERSION,
        high ? 82 : 25, 100 - sIdx * 4,
      )
      recStmt.run(date, symbol)
      // Mature horizon label on dates before asOfDate so selection_labels materializes all of them cleanly
      const entryDate = new Date(baseMs + (dIdx + 1) * 86_400_000).toISOString().slice(0, 10)
      const exitDate = new Date(baseMs + (dIdx + 1) * 86_400_000).toISOString().slice(0, 10)
      const exitClose = high ? 104 : 99
      if (exitDate <= asOfDate) {
        horizonStmt.run(stockId, date, entryDate, exitDate, exitClose, exitDate, PRICE_HORIZON_PROJECTION_VERSION)
      }
      for (let stIdx = 0; stIdx < runtimeSpecs.length; stIdx += 1) {
        const spec = runtimeSpecs[stIdx]
        const hit = (sIdx + stIdx + dIdx) % 2 === 0 ? 1 : 0
        cellStmt.run(
          date, symbol, runId, spec.id, spec.version, spec.status, spec.alphaBucket, spec.familyId,
          hit, hit ? 1 : 0,
          STRATEGY_ROUTE_AFFINITY_VERSION, STRATEGY_FORMAL_LABELER_VERSION, SELECTION_REFERENCE_CONTRACT_VERSION,
        )
        decStmt.run(
          `${date}:${symbol}:${spec.id}`, date, symbol, spec.id, spec.version, spec.status, spec.alphaBucket,
          hit, hit ? 0.5 : null, hit ? 'strategy_spec_matched' : 'strategy_spec_no_match',
        )
      }
    }
  }
  const makeClosureEnv = (learningD1: D1Database): any => ({
    DB: learningD1,
    LEARNING_DB: learningD1,
    OPS_DB: createSqliteD1(ops),
    MARKET_DB: createSqliteD1(market),
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops,market',
    MULTI_D1_STRICT: 'true',
  })
  return { db, core, ops, market, heads, dates, asOfDate, makeClosureEnv }
}

test('B6 (Appendix): 10s sliding overload-window simulation runs ENTIRE finalizer (including decision_grid_verify_or_repair + real before_promotion auditEveningChainEvidenceClosure) cleanly in one pass, and removing pacing on any stage turns RED', async () => {
  // 1. Full end-to-end finalizer run under 10s window (threshold = 4,000 ms, cost = 1,200 ms/query).
  // With cost-based pacing (pause = 2 * 1200 = 2400ms, cycle = 3600ms -> at most 3 queries in 10s = 3600ms <= 4000ms),
  // EVERY stage + stage boundary (including verifyOrRepair -> decision_evidence and before_promotion -> marginal_edge)
  // completes in ONE pass with ZERO overloads!
  const full = await seedFullFinalizerFixture(12, 10)
  try {
    const clock = createFakeClock()
    const sim = createOverloadWindowSimulator({
      costPerQueryMs: 1_200,
      windowMs: 10_000,
      overloadThresholdMs: 4_000,
      clock,
    })
    const stageOrder: string[] = []
    const logs: string[] = []
    const pacedDb = createSqliteD1(full.db, { onQuery: sim.onQuery })
    const coreDb = createSqliteD1(full.core)
    const closureEnv = full.makeClosureEnv(pacedDb)
    const sharedState = createLearningReadPacingSharedState()

    const gridCheck = await verifyOrRepairCanonicalStrategyDecisionGrid(pacedDb, {
      date: full.asOfDate,
      canonicalProducerRunId: full.heads[full.asOfDate],
      pacing: {
        sharedState,
        now: clock.now,
        sleep: clock.sleep,
        maxRetries: 0,
        log: (line) => logs.push(line),
      },
    })
    assert.equal(gridCheck.repaired, false)
    assert.equal(sharedState.hasCompletedPage, true, 'verifyOrRepair must carry final cost into decision_evidence')

    let beforePromotionSummary = ''
    const out = await finalizeStrategyLearningEvidenceV5(pacedDb, full.asOfDate, {
      allowPromotion: false,
      persistPolicy: true,
      identityDb: coreDb,
      resolveCanonicalScreenerRunIds: async () => full.heads,
      resolveHistoricalRegime: async () => 'BULL',
      repairHistoricalDecisionGrid: (signalDate, producerRunId, db) => repairHistoricalStrategyDecisionGrid(
        db ?? pacedDb,
        { date: signalDate, canonicalProducerRunId: producerRunId },
      ),
      beforePromotion: async ({ learningDb }) => {
        const audit = await auditEveningChainEvidenceClosure(
          closureEnv,
          full.asOfDate,
          full.heads[full.asOfDate],
          { requireSectorBreadth: false, learningDb },
        )
        beforePromotionSummary = summarizeEveningChainEvidenceClosure(audit)
        return beforePromotionSummary
      },
      onStageTransition: async (stage, status) => {
        if (status === 'success') stageOrder.push(stage)
      },
      pacing: {
        sharedState,
        now: clock.now,
        sleep: clock.sleep,
        maxRetries: 0, // Zero retries allowed: MUST pass purely via pacing + cross-stage carryover!
        log: (line) => logs.push(line),
      },
    })

    assert.ok(out.decisionEvidence.referenceRows === 10)
    assert.ok(out.labels.persisted_rows > 0)
    assert.ok(out.routeBackfillEligibility.length === 12)
    assert.ok(out.routeCalibration.runId.length > 0)
    assert.ok(out.policy !== null)
    assert.match(beforePromotionSummary, /formal_backlog=none/)
    const beforePromotionLog = logs.find((l) => l.includes('stage=before_promotion'))
    assert.ok(beforePromotionLog, `expected before_promotion pacing log, got: ${logs.join('\n')}`)
    const bpQueries = Number(beforePromotionLog.match(/queries=(\d+)/)?.[1] ?? 0)
    assert.ok(bpQueries >= 6, `before_promotion must execute real auditEveningChainEvidenceClosure learning-db queries (>=6), got ${bpQueries}`)
    assert.ok(sim.totalQueries >= 50, `expected full multi-stage query workload, got ${sim.totalQueries}`)
    assert.ok(
      sim.maxWindowBusyMs <= 4_000,
      `10s sliding window busy time must stay <= 4000ms across all stages, got ${sim.maxWindowBusyMs}ms`,
    )
    assert.deepEqual(stageOrder, [
      'decision_evidence',
      'historical_evidence',
      'selection_labels',
      'reward_ledger',
      'route_backfill_eligibility',
      'before_promotion',
      'marginal_edge',
      'route_calibration',
      'adaptive_policy',
      'production_policy',
    ])
  } finally {
    full.db.close()
    full.core.close()
    full.ops.close()
    full.market.close()
  }

  // 2. Mutation check: removing pacing (`pagePauseMs: 0`, `maxRetries: 0`) on ANY individual stage (including before_promotion!) MUST overload & fail RED!
  const stagesToVerifyRed: Array<{
    name: string
    run: (
      db: D1Database,
      core: D1Database,
      heads: Record<string, string>,
      asOfDate: string,
      pacing: any,
      makeClosureEnv: (learningD1: D1Database) => any,
    ) => Promise<unknown>
  }> = [
    {
      name: 'decision_evidence',
      run: async (db, core, heads, asOfDate, pacing) => {
        // Seed extra rows so decision_evidence executes 1 read + 4 write batches = 5 queries > 4000ms threshold
        const raw = (db as any).__raw as DatabaseSync
        const ref = raw.prepare(`
          INSERT OR IGNORE INTO selection_reference_snapshots_v1(
            signal_date, symbol, producer_run_id, stock_id, hard_gate_passed, hard_gate_reason,
            feature_available, strategy_labeled, strategy_selected, strategy_matrix_status,
            selection_stage, strategy_registry_checksum, feature_contract_version, strategy_labeler_version
          ) VALUES (?, ?, ?, ?, 1, 'ok', 1, 1, 1, 'ready', 'l1', 'chk', ?, ?)
        `)
        for (let i = 0; i < 650; i += 1) {
          ref.run(asOfDate, `X${i}`, heads[asOfDate], 5000 + i, SELECTION_REFERENCE_CONTRACT_VERSION, STRATEGY_FORMAL_LABELER_VERSION)
        }
        return reconcileSelectionDecisionEvidenceV4(db, asOfDate, {
          identityDb: core,
          canonicalProducerRunId: heads[asOfDate],
          pagePauseMs: 0,
          pacing,
        })
      },
    },
    {
      name: 'historical_evidence',
      run: (db, core, heads, asOfDate, pacing) => drainHistoricalStrategyEvidenceV5(db, {
        asOfDate,
        identityDb: core,
        resolveCanonicalScreenerRunIds: async () => heads,
        pagePauseMs: 0,
        pacing,
      }),
    },
    {
      name: 'selection_labels',
      run: (db, _core, heads, asOfDate, pacing) => materializeCanonicalSelectionLabelsV4(db, {
        asOfDate,
        canonicalRunIds: heads,
        pagePauseMs: 0,
        pacing,
      }),
    },
    {
      name: 'reward_ledger',
      run: (db, _core, heads, asOfDate, pacing) => listStrategyRewardSourceRows(db, {
        endDate: asOfDate,
        canonicalRunIds: heads,
        limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
        pagePauseMs: 0,
        pacing,
      }),
    },
    {
      name: 'route_backfill_eligibility',
      run: (db, _core, heads, asOfDate, pacing) => auditStrategyRouteBackfillEligibility(db, asOfDate, {
        canonicalRunIds: heads,
        pagePauseMs: 0,
        pacing,
      }),
    },
    {
      name: 'before_promotion',
      run: async (db, core, heads, asOfDate, pacing, makeClosureEnv) => {
        // Prepare decision_reconciled + labels first using raw SQL so closure runs its full 8+ learning-db queries unpaced
        const raw = (db as any).__raw as DatabaseSync
        const cleanDb = createSqliteD1(raw)
        await reconcileSelectionDecisionEvidenceV4(cleanDb, asOfDate, {
          identityDb: core,
          canonicalProducerRunId: heads[asOfDate],
          pagePauseMs: 0,
          pacing: { log: () => {} },
        })
        await materializeCanonicalSelectionLabelsV4(cleanDb, {
          asOfDate,
          canonicalRunIds: heads,
          pagePauseMs: 0,
          pacing: { log: () => {} },
        })
        return auditEveningChainEvidenceClosure(makeClosureEnv(db), asOfDate, heads[asOfDate], {
          requireSectorBreadth: false,
          pagePauseMs: 0,
          pacing,
        })
      },
    },
    {
      name: 'marginal_edge',
      run: (db, _core, heads, asOfDate, pacing) => loadStrategyMarginalEdgeSource(db, asOfDate, '2025-01-01', heads, {
        pagePauseMs: 0,
        pacing,
      }),
    },
    {
      name: 'route_calibration',
      run: (db, _core, heads, asOfDate, pacing) => refreshStrategyRouteCalibration(db, asOfDate, {
        allowPromotion: false,
        canonicalRunIds: heads,
        pagePauseMs: 0,
        pacing,
      }),
    },
    {
      name: 'adaptive_policy',
      run: (db, _core, _heads, asOfDate, pacing) => refreshStrategyAdaptivePolicyState(db, {
        date: asOfDate,
        dryRun: false,
        pagePauseMs: 0,
        pacing,
      }),
    },
  ]

  for (const stage of stagesToVerifyRed) {
    const f = await seedFullFinalizerFixture(12, 10)
    try {
      const clock = createFakeClock()
      const sim = createOverloadWindowSimulator({
        costPerQueryMs: 1_200,
        windowMs: 10_000,
        overloadThresholdMs: 4_000,
        clock,
      })
      const unpacedDb = createSqliteD1(f.db, { onQuery: sim.onQuery }) as any
      unpacedDb.__raw = f.db
      const coreDb = createSqliteD1(f.core)
      await assert.rejects(
        () => stage.run(unpacedDb, coreDb, f.heads, f.asOfDate, {
          now: clock.now,
          sleep: clock.sleep,
          maxRetries: 0,
          log: () => {},
        }, f.makeClosureEnv),
        /D1 DB is overloaded/,
        `removing pacing on stage ${stage.name} must trip the 10s overload window`,
      )
    } finally {
      f.db.close()
      f.core.close()
      f.ops.close()
      f.market.close()
    }
  }

  // 3. Cross-stage carryover check: before_promotion final query cost MUST carry into marginal_edge's FIRST query pause!
  const fCarry = await seedFullFinalizerFixture(12, 10)
  try {
    const cleanDb = createSqliteD1(fCarry.db)
    await reconcileSelectionDecisionEvidenceV4(cleanDb, fCarry.asOfDate, {
      identityDb: createSqliteD1(fCarry.core),
      canonicalProducerRunId: fCarry.heads[fCarry.asOfDate],
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    await materializeCanonicalSelectionLabelsV4(cleanDb, {
      asOfDate: fCarry.asOfDate,
      canonicalRunIds: fCarry.heads,
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })
    const clock = createFakeClock()
    const carryState = createLearningReadPacingSharedState()
    const timedDb = createSqliteD1(fCarry.db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: () => ({ durationMs: 1_500 }),
    })
    await auditEveningChainEvidenceClosure(fCarry.makeClosureEnv(timedDb), fCarry.asOfDate, fCarry.heads[fCarry.asOfDate], {
      requireSectorBreadth: false,
      pacing: {
        sharedState: carryState,
        now: clock.now,
        sleep: clock.sleep,
        log: () => {},
      },
    })
    assert.equal(carryState.hasCompletedPage, true, 'before_promotion must NOT clear sharedState on exit')
    assert.equal(carryState.lastPageCostMs, 1_500)
    const marginalEdgePauses: Array<{ pauseMs: number; costMs: number }> = []
    await loadStrategyMarginalEdgeSource(timedDb, fCarry.asOfDate, '2025-01-01', fCarry.heads, {
      pacing: {
        sharedState: carryState,
        now: clock.now,
        sleep: clock.sleep,
        onPause: (pauseMs, costMs) => marginalEdgePauses.push({ pauseMs, costMs }),
        log: () => {},
      },
    })
    assert.deepEqual(
      marginalEdgePauses[0],
      { pauseMs: 3_000, costMs: 1_500 },
      'marginal_edge first query must pause for before_promotion final query cost',
    )
  } finally {
    fCarry.db.close()
    fCarry.core.close()
    fCarry.ops.close()
    fCarry.market.close()
  }
})

// ============================================================================
// PART B7: verifyOrRepairCanonicalStrategyDecisionGrid + historical repairHistoricalDecisionGrid pacing
// ============================================================================

test('B7 (F1): verifyOrRepairCanonicalStrategyDecisionGrid retries only the overloaded query, carries cost into decision_evidence, repairs idempotently on ambiguous overload, and historical_evidence passes paced D1 into repairHistoricalDecisionGrid', async () => {
  // 1. Parity verify overloads once on the parity JOIN query -> retries ONLY that query after 12s & carries cost forward
  const f1 = await seedFullFinalizerFixture(3, 6)
  try {
    const clock = createFakeClock()
    const sharedState = createLearningReadPacingSharedState()
    const order: string[] = []
    let parityFailedOnce = false
    const flakyDb = createSqliteD1(f1.db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (ev.sql.includes('strategy_label_matrix_runs_v4')) {
          order.push('header')
          return { durationMs: 200 }
        }
        if (ev.sql.includes('matrix_evaluable_rows')) {
          order.push('parity')
          if (!parityFailedOnce) {
            parityFailedOnce = true
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
          return { durationMs: 900 }
        }
        if (ev.sql.includes('SELECT COUNT(*) count') && ev.sql.includes('FROM strategy_decision_log')) {
          order.push('count')
          return { durationMs: 1_100 }
        }
        return { durationMs: 150 }
      },
    })

    const verifyRes = await verifyOrRepairCanonicalStrategyDecisionGrid(flakyDb, {
      date: f1.asOfDate,
      canonicalProducerRunId: f1.heads[f1.asOfDate],
      pacing: { sharedState, now: clock.now, sleep: clock.sleep, log: () => {} },
    })
    assert.equal(verifyRes.repaired, false)
    assert.deepEqual(order, ['header', 'parity', 'parity', 'count'], 'only the overloaded parity query retried')
    assert.equal(clock.sleeps.filter((ms) => ms === 12_000).length, 1)
    assert.equal(sharedState.hasCompletedPage, true)
    assert.equal(sharedState.lastPageCostMs, 1_100)

    // Carryover into decision_evidence first query
    const dePauses: Array<{ pauseMs: number; costMs: number }> = []
    await reconcileSelectionDecisionEvidenceV4(flakyDb, f1.asOfDate, {
      identityDb: createSqliteD1(f1.core),
      canonicalProducerRunId: f1.heads[f1.asOfDate],
      pacing: {
        sharedState,
        now: clock.now,
        sleep: clock.sleep,
        onPause: (pauseMs, costMs) => dePauses.push({ pauseMs, costMs }),
        log: () => {},
      },
    })
    assert.deepEqual(dePauses[0], { pauseMs: 2_200, costMs: 1_100 })
  } finally {
    f1.db.close()
    f1.core.close()
    f1.ops.close()
    f1.market.close()
  }

  // 2. Parity mismatch triggers repair; ambiguous overload (commitBeforeError) on repair UPSERT retries ONLY that upsert idempotently!
  const f2 = await seedFullFinalizerFixture(3, 6)
  try {
    // Delete 1 symbol's decisions so parity fails and triggers mismatched_symbols repair
    f2.db.prepare('DELETE FROM strategy_decision_log WHERE date=? AND symbol=?').run(f2.asOfDate, '2000')
    const clock = createFakeClock()
    let upsertCalls = 0
    let failedUpsertOnce = false
    const flakyDb = createSqliteD1(f2.db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (ev.sql.includes('INSERT INTO strategy_decision_log')) {
          upsertCalls += 1
          if (!failedUpsertOnce) {
            failedUpsertOnce = true
            return { error: new Error('D1_ERROR: D1 DB is overloaded'), commitBeforeError: true }
          }
          return { durationMs: 300 }
        }
        return { durationMs: 100 }
      },
    })
    const repaired = await verifyOrRepairCanonicalStrategyDecisionGrid(flakyDb, {
      date: f2.asOfDate,
      canonicalProducerRunId: f2.heads[f2.asOfDate],
      pagePauseMs: 0,
      pacing: { now: clock.now, sleep: clock.sleep, log: () => {} },
    })
    assert.equal(repaired.repaired, true)
    assert.equal(repaired.parity.mismatchRows, 0)
    assert.equal(upsertCalls, 2, 'only the overloaded repair upsert retried and succeeded idempotently')
    assert.deepEqual(clock.sleeps, [12_000])
  } finally {
    f2.db.close()
    f2.core.close()
    f2.ops.close()
    f2.market.close()
  }

  // 3. historical_evidence passes its paced D1 into repairHistoricalDecisionGrid callback
  const f3 = await seedFullFinalizerFixture(3, 6)
  try {
    // Delete decisions on the pending rebuild date (asOfDate) so historical_evidence invokes repairHistoricalDecisionGrid
    f3.db.prepare('DELETE FROM strategy_decision_log WHERE date=?').run(f3.asOfDate)
    const clock = createFakeClock()
    let callbackReceivedPacedDb = false
    let repairUpsertAttempts = 0
    const rawDb = createSqliteD1(f3.db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (ev.sql.includes('INSERT INTO strategy_decision_log')) {
          repairUpsertAttempts += 1
          if (repairUpsertAttempts === 1) {
            return { error: new Error('D1_ERROR: D1 DB is overloaded') }
          }
        }
        return { durationMs: 100 }
      },
    })
    const histRes = await drainHistoricalStrategyEvidenceV5(rawDb, {
      asOfDate: f3.asOfDate,
      identityDb: createSqliteD1(f3.core),
      resolveCanonicalScreenerRunIds: async () => f3.heads,
      resolveHistoricalRegime: async () => 'BULL',
      repairHistoricalDecisionGrid: (signalDate, producerRunId, pacedDb) => {
        callbackReceivedPacedDb = Boolean(pacedDb && pacedDb !== rawDb)
        return repairHistoricalStrategyDecisionGrid(pacedDb ?? rawDb, {
          date: signalDate,
          canonicalProducerRunId: producerRunId,
        })
      },
      pagePauseMs: 0,
      pacing: { now: clock.now, sleep: clock.sleep, log: () => {} },
    })
    assert.equal(callbackReceivedPacedDb, true, 'historical_evidence must pass paced D1 into repairHistoricalDecisionGrid')
    assert.equal(repairUpsertAttempts, 2, 'overload inside repairHistoricalDecisionGrid must retry via paced D1')
    assert.equal(histRes.successfulDates, 1)
    assert.equal(clock.sleeps.filter((ms) => ms === 12_000).length, 1)
  } finally {
    f3.db.close()
    f3.core.close()
    f3.ops.close()
    f3.market.close()
  }
})

// ============================================================================
// PART B8 (F2): Lease-loss latch blocks catch-block UPDATE after lease expiry (<60s)
// ============================================================================

test('B8 (F2): once lease loss is observed during retry wait, pacer latches it and blocks marginal_edge catch-block status=failed UPDATE with 0 post-loss DB queries', async () => {
  const f = await seedFullFinalizerFixture(12, 10)
  try {
    const cleanDb = createSqliteD1(f.db)
    await materializeCanonicalSelectionLabelsV4(cleanDb, {
      asOfDate: f.asOfDate,
      canonicalRunIds: f.heads,
      pagePauseMs: 0,
      pacing: { log: () => {} },
    })

    const clock = createFakeClock()
    const sharedState = createLearningReadPacingSharedState()
    let leaseActive = true
    let triggeredWriteOverload = false
    let queriesAfterLeaseLoss = 0
    let failedStatusUpdateAttempts = 0

    const flakyDb = createSqliteD1(f.db, {
      onClockAdvance: (ms) => clock.advance(ms),
      onQuery: (ev) => {
        if (!leaseActive) {
          queriesAfterLeaseLoss += 1
          if (ev.sql.includes("SET status='failed'")) {
            failedStatusUpdateAttempts += 1
          }
        }
        if (ev.kind === 'batch' && ev.sql.includes('INSERT INTO strategy_marginal_edge_v4') && !triggeredWriteOverload) {
          triggeredWriteOverload = true
          return { error: new Error('D1_ERROR: D1 DB is overloaded') }
        }
        return { durationMs: 100 }
      },
    })

    const leaseErr = new Error(`strategy_learning_lease_lost:${f.asOfDate}:run-edge:owner-1`)
    let caught: unknown
    try {
      await refreshStrategyMarginalEdgeV4(flakyDb, f.asOfDate, {
        allowPromotion: false,
        canonicalRunIds: f.heads,
        pagePauseMs: 0,
        assertLease: async () => {
          if (!leaseActive) throw leaseErr
        },
        pacing: {
          sharedState,
          now: clock.now,
          sleep: async (ms) => {
            await clock.sleep(ms)
            // Lease expires during the 12s retry wait (only 12s < 60s since last successful check!)
            if (ms === LEARNING_READ_OVERLOAD_RETRY_DELAY_MS) {
              leaseActive = false
            }
          },
          log: () => {},
        },
      })
    } catch (e) {
      caught = e
    }

    assert.equal(triggeredWriteOverload, true, 'must hit strategy_marginal_edge_v4 write overload')
    assert.strictEqual(caught, leaseErr, 'must rethrow exact lease-loss error')
    assert.equal(failedStatusUpdateAttempts, 0, 'catch-block UPDATE SET status=failed MUST execute 0 times after lease loss')
    assert.equal(queriesAfterLeaseLoss, 0, '0 DB queries may execute after lease loss even within 60s interval')

    // Sibling pacer sharing the same sharedState MUST also refuse all queries immediately with 0 DB calls
    let siblingDbCalls = 0
    const siblingPacer = createLearningReadPacer({
      stage: 'sibling_after_loss',
      sharedState,
      assertLease: async () => {}, // even if assertLease wouldn't be due, latch MUST fire!
      log: () => {},
    })
    await assert.rejects(
      () => siblingPacer.runPage(async () => { siblingDbCalls += 1; return 'never' }),
      (err: unknown) => err === leaseErr,
    )
    assert.equal(siblingDbCalls, 0)
  } finally {
    f.db.close()
    f.core.close()
    f.ops.close()
    f.market.close()
  }
})

// ============================================================================
// PART B5: historical_evidence exhausted overload throws original error (not swallowed)
// ============================================================================

test('B5: historical_evidence exhausted overload surfaces original D1 overload error (watchdog-compatible) and stops with 0 writes on lease loss', async () => {
  const f = await seedFullFinalizerFixture(2, 5)
  try {
    const origErr = new Error('D1_ERROR: D1 DB is overloaded: historical-exhausted')
    const sleeps: number[] = []
    let decisionLogAttempts = 0
    const flakyDb = createSqliteD1(f.db, {
      onQuery: (ev) => {
        if (ev.sql.includes('FROM strategy_decision_log d')) {
          decisionLogAttempts += 1
          return { error: origErr }
        }
      },
    })
    let caught: unknown
    try {
      await drainHistoricalStrategyEvidenceV5(flakyDb, {
        asOfDate: f.asOfDate,
        identityDb: createSqliteD1(f.core),
        resolveCanonicalScreenerRunIds: async () => f.heads,
        pagePauseMs: 0,
        pacing: { sleep: async (ms) => { sleeps.push(ms) }, log: () => {} },
      })
    } catch (e) { caught = e }
    assert.strictEqual(caught, origErr, 'must throw original D1 overload error, not backlog_not_drained')
    assert.equal(isTransientD1Overload(caught), true)
    assert.equal(decisionLogAttempts, 1 + LEARNING_READ_OVERLOAD_MAX_RETRIES)
    assert.deepEqual(sleeps, [12_000, 12_000, 12_000])
  } finally {
    f.db.close()
    f.core.close()
  }
})

// ============================================================================
// PART C: P7 Paced Precompute + Post-Verify Chain Ordering / Timeout / Yield
// ============================================================================

test('C1: runPacedP7CachePrecompute retries only the overloaded query with 12s delay, respects lease loss, and leaves premarket checkP7Streak 2/5/10s untouched', async () => {
  const f = l4NativeFixture()
  f.sqls.learning.exec(
    'CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)',
  )
  f.sqls.learning.prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,'cohort','checksum','base')").run(P7_ARTIFACT_A)
  P7_WEEKS.slice(P7_WEEKS.length - 5).forEach(([date, end], i) =>
    seedP7Cohort(f.sqls.learning, { date, end, excess: i < 4 ? -0.01 : 0.02, verifiedAt: '2026-09-11 06:21:00' }),
  )

  try {
    const clock = createFakeClock(Date.parse('2026-09-11T14:25:00+08:00'))
    const counts = { pointer: 0, probe: 0, cohort: 0, coverage: 0 }
    let cohortFailedOnce = false
    let coverage3FailedOnce = false
    const pauses: number[] = []
    const realDb = f.env.LEARNING_DB
    const flakyDb = {
      ...realDb,
      prepare(sql: string) {
        const stmt = realDb.prepare(sql)
        const wrap = (bound: any) => ({
          ...bound,
          bind(...args: unknown[]) { return wrap(bound.bind(...args)) },
          async first(col?: string) {
            if (sql.includes('active8_ensemble_pointer_v1')) {
              counts.pointer += 1
              clock.advance(100)
              return col ? bound.first(col) : bound.first()
            }
            if (sql === P7_VERIFIED_PROBE_SQL) {
              counts.probe += 1
              clock.advance(100)
              return col ? bound.first(col) : bound.first()
            }
            if (sql === P7_POOL_COVERAGE_SQL) {
              counts.coverage += 1
              if (counts.coverage === 3 && !coverage3FailedOnce) {
                coverage3FailedOnce = true
                throw new Error('D1_ERROR: D1 DB is overloaded')
              }
              clock.advance(200)
              return col ? bound.first(col) : bound.first()
            }
            return col ? bound.first(col) : bound.first()
          },
          async all() {
            if (sql === P7_R33_COHORT_SQL) {
              counts.cohort += 1
              if (!cohortFailedOnce) {
                cohortFailedOnce = true
                throw new Error('D1_ERROR: D1 DB is overloaded')
              }
              clock.advance(3_000)
              return bound.all()
            }
            return bound.all()
          },
        })
        return wrap(stmt)
      },
    } as unknown as D1Database

    f.ports.nowMs = clock.now()
    const pre = (await withPaperExecutionScope(f.ports, () =>
      runPacedP7CachePrecompute(flakyDb, DEFAULT_TRADING_CONFIG, f.env.KV, {
        pacing: {
          now: clock.now,
          sleep: clock.sleep,
          onPause: (ms) => pauses.push(ms),
          log: () => {},
        },
      }),
    )).result!

    assert.equal(pre.status, 'cached')
    assert.equal(pre.fired, true)
    // Pointer and probe NEVER restarted when cohort or coverage #3 overloaded!
    assert.equal(counts.pointer, 1)
    assert.equal(counts.probe, 1)
    assert.equal(counts.cohort, 2, 'cohort SQL retried once on its own')
    assert.equal(counts.coverage, 6, '5 coverage queries + 1 retry of #3 only')
    assert.equal(clock.sleeps.filter((ms) => ms === 12_000).length, 2, 'evening precompute waits 12s on overload')
    assert.equal(pauses[2], 5_000, '3s cohort SQL cost clamps next pause to 5,000ms before first coverage query')
    assert.equal(pre.retries?.length, 2)

    // Exhausted retries on precompute throw original error after 3×12s (NO 2/5/10s outer retries!)
    f.kvs.clear()
    const origErr = new Error('D1_ERROR: D1 DB is overloaded: p7-exhausted')
    let exhaustCalls = 0
    const exhaustSleeps: number[] = []
    const alwaysOverloadDb = {
      prepare() {
        return {
          bind() { return this },
          async first() { exhaustCalls += 1; throw origErr },
          async all() { exhaustCalls += 1; throw origErr },
        }
      },
    } as unknown as D1Database
    let caught: unknown
    try {
      await withPaperExecutionScope(f.ports, () =>
        runPacedP7CachePrecompute(alwaysOverloadDb, DEFAULT_TRADING_CONFIG, f.env.KV, {
          pagePauseMs: 0,
          pacing: { sleep: async (ms) => { exhaustSleeps.push(ms) }, log: () => {} },
        }),
      )
    } catch (e) { caught = e }
    assert.strictEqual(caught, origErr)
    assert.equal(exhaustCalls, 4, '1 initial + 3 retries, no outer withP7TransientRetry loop')
    assert.deepEqual(exhaustSleeps, [12_000, 12_000, 12_000])

    // Premarket checkP7Streak backoff schedule MUST remain [2_000, 5_000, 10_000]!
    assert.deepEqual([...P7_TRANSIENT_BACKOFF_MS], [2_000, 5_000, 10_000])
    const premarketSleeps: number[] = []
    f.ports.nowMs = Date.parse('2026-09-14T07:33:00+08:00')
    const premarketRes = (await withPaperExecutionScope(f.ports, () =>
      checkP7Streak(
        alwaysOverloadDb,
        DEFAULT_TRADING_CONFIG,
        {
          defaults: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
          effectiveBuy: 0.6,
          effectiveSell: 0.65,
        },
        f.env.KV,
        { sleep: async (ms) => { premarketSleeps.push(ms) } },
      ),
    )).result!
    assert.equal(premarketRes.halt, true)
    assert.deepEqual(premarketSleeps, [2_000, 5_000, 10_000], 'premarket checkP7Streak backoff must stay 2/5/10s')
  } finally {
    f.close()
  }
})

test('C2: post-verify chain runs P7 BEFORE strategy-learning, still enqueues strategy-learning once on P7 error or timeout, and yields when wall budget is tight', async () => {
  const createChainEnv = (runDate: string, runId: string) => {
    const opsSql = new DatabaseSync(':memory:')
    const learningSql = new DatabaseSync(':memory:')
    opsSql.exec(OPS_SCHEMA)
    learningSql.exec(LEARNING_SCHEMA)
    opsSql.prepare(`
      INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, lease_owner, lease_expires_at)
      VALUES (?, 'post_verify_chain', ?, 'running', 'lease-A', '2099-01-01')
    `).run(runDate, runId)
    opsSql.prepare(`
      INSERT INTO scheduler_execution_tickets_v1(
        ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date,
        run_id, attempt_id, ticket_kind, status, status_authority, payload_checksum, updated_at
      ) VALUES ('root-1', 'root-1', 'root-1', 'evening-chain', 'evening-chain', ?, ?, 'attempt',
                'physical_root', 'running', 'scheduler_http', 'checksum', '2026-12-22 01:00:00')
    `).run(runDate, runId)
    const kvMap = new Map<string, string>()
    const env: any = {
      DB: createSqliteD1(learningSql),
      LEARNING_DB: createSqliteD1(learningSql),
      OPS_DB: createSqliteD1(opsSql),
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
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
    const authority = async () => ({
      allowed: true,
      runScope: 'live_canonical' as const,
      reason: 'fixture',
      queuedAt: 'now',
      queuedTaipeiDate: runDate,
      nextSessionOpenUtc: null,
      liveEffectsAllowed: true,
      liveEffectsReason: 'fixture',
    })
    return { env, opsSql, learningSql, authority }
  }

  // 1. Happy path: P7 completes strictly BEFORE strategy-learning enqueue
  const run1 = createChainEnv('2026-12-22', 'verify-1')
  try {
    const events: string[] = []
    let slCount = 0
    const status = await runPostVerifyCallbackChain(
      run1.env,
      { runDate: '2026-12-22', upstreamRunId: 'verify-1', stageLeaseOwner: 'lease-A', assertStageLease: async () => {} },
      {
        productionAuthority: run1.authority,
        taskRunner: async (task) => {
          if (task === 'strategy-learning') {
            slCount += 1
            events.push('strategy-learning:enqueue')
            return { task, status: 'triggered', summary: 'triggered strategy-learning', critical: true }
          }
          return { task, status: 'success', summary: `${task}=ok`, critical: true }
        },
        p7Precompute: async () => {
          events.push('p7:start')
          await new Promise((r) => setTimeout(r, 5))
          events.push('p7:end')
          return { status: 'cached', newest: '2026-12-22 06:21:00', fired: false }
        },
      },
    )
    assert.equal(status, 'waiting')
    assert.equal(slCount, 1)
    assert.deepEqual(events, ['p7:start', 'p7:end', 'strategy-learning:enqueue'])
  } finally {
    run1.opsSql.close()
    run1.learningSql.close()
  }

  // 2. P7 throws error -> strategy-learning STILL enqueued once
  const run2 = createChainEnv('2026-12-22', 'verify-2')
  try {
    let slCount = 0
    const status = await runPostVerifyCallbackChain(
      run2.env,
      { runDate: '2026-12-22', upstreamRunId: 'verify-2', stageLeaseOwner: 'lease-A', assertStageLease: async () => {} },
      {
        productionAuthority: run2.authority,
        taskRunner: async (task) => {
          if (task === 'strategy-learning') {
            slCount += 1
            return { task, status: 'triggered', summary: 'triggered strategy-learning', critical: true }
          }
          return { task, status: 'success', summary: `${task}=ok`, critical: true }
        },
        p7Precompute: async () => { throw new Error('D1_ERROR: D1 DB is overloaded') },
      },
    )
    assert.equal(status, 'waiting')
    assert.equal(slCount, 1, 'P7 failure must not block strategy-learning and must enqueue exactly once')
  } finally {
    run2.opsSql.close()
    run2.learningSql.close()
  }

  // 3. P7 times out -> strategy-learning STILL enqueued once
  const run3 = createChainEnv('2026-12-22', 'verify-3')
  try {
    let slCount = 0
    const status = await runPostVerifyCallbackChain(
      run3.env,
      { runDate: '2026-12-22', upstreamRunId: 'verify-3', stageLeaseOwner: 'lease-A', assertStageLease: async () => {} },
      {
        productionAuthority: run3.authority,
        p7TimeoutMs: 25,
        taskRunner: async (task) => {
          if (task === 'strategy-learning') {
            slCount += 1
            return { task, status: 'triggered', summary: 'triggered strategy-learning', critical: true }
          }
          return { task, status: 'success', summary: `${task}=ok`, critical: true }
        },
        p7Precompute: async () => new Promise(() => {}), // hangs past p7TimeoutMs
      },
    )
    assert.equal(status, 'waiting')
    assert.equal(slCount, 1, 'P7 timeout must not block strategy-learning and must enqueue exactly once')
  } finally {
    run3.opsSql.close()
    run3.learningSql.close()
  }

  // 4. Tight queue wall budget -> yields 'continue' BEFORE P7 & BEFORE strategy-learning; next hop runs P7 then enqueues once
  const run4 = createChainEnv('2026-12-22', 'verify-4')
  try {
    let fakeNow = 1_000_000
    let p7Calls = 0
    let slCount = 0
    let injectedDelay = false
    const runHop = (hop: number) => runPostVerifyCallbackChain(
      run4.env,
      { runDate: '2026-12-22', upstreamRunId: 'verify-4', stageLeaseOwner: 'lease-A', assertStageLease: async () => {} },
      {
        productionAuthority: run4.authority,
        yieldAfterHeavyTask: true,
        hop,
        p7TimeoutMs: 240_000,
        queueWallBudgetMs: 600_000,
        now: () => fakeNow,
        taskRunner: async (task) => {
          if (task === 'ga-shadow-daily' && !injectedDelay) {
            injectedDelay = true
            // Simulate earlier tail tasks already consuming 400s (> 600 - 240 - 25 = 335s)
            fakeNow += 400_000
          }
          if (task === 'strategy-learning') {
            slCount += 1
            return { task, status: 'triggered', summary: 'triggered strategy-learning', critical: true }
          }
          return { task, status: 'success', summary: `${task}=ok`, critical: true }
        },
        p7Precompute: async () => {
          p7Calls += 1
          return { status: 'cached', newest: '2026-12-22 06:21:00', fired: false }
        },
      },
    )
    // Hops 0..3 complete the 4 heavy tasks; hop 4 reaches ga-shadow-daily, sees 400s elapsed, and yields BEFORE P7!
    for (let h = 0; h <= 4; h += 1) {
      const s = await runHop(h)
      assert.equal(s, 'continue', `hop ${h} should yield`)
    }
    assert.equal(injectedDelay, true, 'tail hop reached ga-shadow-daily before yielding for P7 wall budget')
    assert.equal(p7Calls, 0)
    assert.equal(slCount, 0)

    // Hop 5 starts fresh -> earlier tasks replay from checkpoints -> P7 runs -> strategy-learning enqueued ONCE
    const hop5 = await runHop(5)
    assert.equal(hop5, 'waiting')
    assert.equal(p7Calls, 1)
    assert.equal(slCount, 1)
  } finally {
    run4.opsSql.close()
    run4.learningSql.close()
  }
})
