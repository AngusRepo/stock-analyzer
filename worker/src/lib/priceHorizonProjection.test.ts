import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import {
  DEFAULT_LOOKBACK_DAYS,
  PRICE_HORIZON_PROJECTION_VERSION,
  PRICE_HORIZON_SOURCE,
  REBASE_STALE_V1_MAX_DATES,
  REBASE_STALE_V2_MAX_DATES_PER_HORIZON,
  STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
  buildPriceHorizonObservations,
  isStatusStaleForRebaseLedger,
  loadPendingRebaseRepairLedgers,
  markCompletedRebaseRepairLedgers,
  materializePriceHorizonLabels,
  materializeStrategyMultiHorizonPriceLabels,
  planPriceHorizonWork,
  type RebaseRepairLedgerEntry,
} from './priceHorizonProjection'
import { capturePostVerifyLabelEvidence, verifyPostVerifyLabelEvidence } from './postVerifyLabelEvidence'
import { SELECTION_REFERENCE_CONTRACT_VERSION } from './selectionReferenceEvidence'

const result = buildPriceHorizonObservations(
  [3, 1, 2, 1],
  '2026-07-01',
  '2026-07-02',
  '2026-07-08',
  [
    { stock_id: 1, open: 100, close: 101, adj_close: 202 },
    { stock_id: 2, open: null, close: 50, adj_close: 50 },
    { stock_id: 3, open: 30, close: 30, adj_close: 30 },
  ],
  [
    { stock_id: 1, open: 110, close: 120, adj_close: 240 },
    { stock_id: 2, open: 51, close: 55, adj_close: 55 },
  ],
)

assert.deepEqual(result.labels, [{
  stockId: 1,
  priceDate: '2026-07-01',
  entryDate: '2026-07-02',
  entryRawOpen: 100,
  entryAdjustmentFactor: 2,
  exitDate: '2026-07-08',
  exitRawClose: 120,
  exitAdjustmentFactor: 2,
}])
assert.deepEqual(result.rejections, [
  {
    stockId: 2,
    priceDate: '2026-07-01',
    entryDate: '2026-07-02',
    exitDate: '2026-07-08',
    reason: 'entry_open_invalid',
  },
  {
    stockId: 3,
    priceDate: '2026-07-01',
    entryDate: '2026-07-02',
    exitDate: '2026-07-08',
    reason: 'exit_price_row_missing',
  },
])

const factorFailure = buildPriceHorizonObservations(
  [7],
  '2026-07-01',
  '2026-07-02',
  '2026-07-08',
  [{ stock_id: 7, open: 10, close: 10, adj_close: null }],
  [{ stock_id: 7, open: 11, close: 12, adj_close: 12 }],
)
assert.equal(factorFailure.labels.length, 0)
assert.equal(factorFailure.rejections[0]?.reason, 'entry_adjustment_factor_invalid')

const horizons = Array.from({ length: 12 }, (_, index) => ({
  signal_date: `2026-06-${String(index + 1).padStart(2, '0')}`,
  entry_date: `2026-06-${String(index + 2).padStart(2, '0')}`,
  exit_date: `2026-06-${String(index + 6).padStart(2, '0')}`,
}))
const statuses = [
  {
    ...horizons[0],
    status: 'success',
    projection_version: PRICE_HORIZON_PROJECTION_VERSION,
    updated_at: '2026-07-20 00:00:00',
  },
  {
    ...horizons[1],
    status: 'incomplete',
    projection_version: PRICE_HORIZON_PROJECTION_VERSION,
    updated_at: '2026-07-20 00:00:00',
  },
]
const plan = planPriceHorizonWork(horizons, statuses, {
  maxProcessDates: 4,
  nowMs: Date.parse('2026-07-23T00:00:00Z'),
})
assert.deepEqual(
  plan.work.map((row) => row.signal_date),
  ['2026-06-12', '2026-06-11', '2026-06-03', '2026-06-04'],
)
assert.equal(plan.skippedCompleteDates, 1)
assert.equal(plan.deferredSignalDates, 7)
const independentContractPlan = planPriceHorizonWork(horizons.slice(0, 1), statuses.slice(0, 1), {
  maxProcessDates: 1,
  projectionVersion: STRATEGY_MULTI_HORIZON_PROJECTION_VERSION,
})
assert.deepEqual(
  independentContractPlan.work.map((row) => row.signal_date),
  ['2026-06-01'],
  'canonical 5d success must not suppress a distinct strategy multi-horizon projection contract',
)

const forced = planPriceHorizonWork(horizons, statuses, {
  force: true,
  maxProcessDates: 3,
  nowMs: Date.parse('2026-07-23T00:00:00Z'),
})
assert.deepEqual(
  forced.work.map((row) => row.signal_date),
  ['2026-06-12', '2026-06-11', '2026-06-01'],
)
const projectionSource = readFileSync(new URL('./priceHorizonProjection.ts', import.meta.url), 'utf8')
assert.match(projectionSource, /price_horizon_v4_finlab_canonical_adjusted_price_lineage/)
assert.match(projectionSource, /await verifiedCanonicalSessions/)
assert.match(projectionSource, /FROM canonical_market_daily/)
assert.match(projectionSource, /source IN \('finlab\.price', 'finlab\.rotc_price'\)/)
assert.match(projectionSource, /loadCoreStockIdentitiesByIds/)
assert.doesNotMatch(
  projectionSource,
  /SELECT stock_id, open, close, adj_close\s+FROM stock_prices INDEXED BY idx_prices_date_stock/,
  'price horizon labels must not consume legacy raw-close fallback rows',
)

// ── Card #672: vendor rebase stale detection, caps, ledger lifecycle & post-verify evidence ──
assert.equal(DEFAULT_LOOKBACK_DAYS, 120)
assert.equal(REBASE_STALE_V1_MAX_DATES, 10)
assert.equal(REBASE_STALE_V2_MAX_DATES_PER_HORIZON, 8)

const sampleLedger: RebaseRepairLedgerEntry = {
  runId: 'finlab-rebase-2026-12-07',
  kbreakDates: ['2026-12-01'],
  markedAt: '2026-12-07 14:00:00',
  markedAtMs: Date.parse('2026-12-07T14:00:00Z'),
}

// 1. All 3 stale conditions + strict entry_date < b <= exit_date boundaries
assert.equal(
  isStatusStaleForRebaseLedger(
    { status: 'success', entry_date: '2026-11-30', exit_date: '2026-12-04', updated_at: '2026-12-05 14:00:00' },
    sampleLedger,
  ),
  true,
  'success + updated_at < marked_at + entry < b <= exit => stale',
)
assert.equal(
  isStatusStaleForRebaseLedger(
    { status: 'success', entry_date: '2026-11-25', exit_date: '2026-12-01', updated_at: '2026-12-05 14:00:00' },
    sampleLedger,
  ),
  true,
  'b == exit_date is inclusive => stale',
)
assert.equal(
  isStatusStaleForRebaseLedger(
    { status: 'success', entry_date: '2026-12-01', exit_date: '2026-12-05', updated_at: '2026-12-05 14:00:00' },
    sampleLedger,
  ),
  false,
  'b == entry_date is NOT strictly greater than entry_date => not stale',
)
assert.equal(
  isStatusStaleForRebaseLedger(
    { status: 'success', entry_date: '2026-11-20', exit_date: '2026-11-28', updated_at: '2026-12-05 14:00:00' },
    sampleLedger,
  ),
  false,
  'b > exit_date => not stale',
)
assert.equal(
  isStatusStaleForRebaseLedger(
    { status: 'success', entry_date: '2026-11-30', exit_date: '2026-12-04', updated_at: '2026-12-08 01:00:00' },
    sampleLedger,
  ),
  false,
  'updated_at > marked_at => already recomputed, not stale',
)
assert.equal(
  isStatusStaleForRebaseLedger(
    { status: 'incomplete', entry_date: '2026-11-30', exit_date: '2026-12-04', updated_at: '2026-12-05 14:00:00' },
    sampleLedger,
  ),
  false,
  'non-success status is not handled by stale override',
)

// 2. Ordering (recent 2 -> stale up to cap -> backlog) & cap enforcement
{
  const staleHorizons = Array.from({ length: 16 }, (_, i) => ({
    signal_date: `2026-11-${String(i + 1).padStart(2, '0')}`,
    entry_date: `2026-11-${String(i + 2).padStart(2, '0')}`,
    exit_date: '2026-12-04',
  }))
  // 01..12 are complete+stale (12 stale dates), 13..16 are new pending (2 recent + 2 backlog)
  const staleStatuses = staleHorizons.slice(0, 12).map((row) => ({
    ...row,
    status: 'success',
    projection_version: PRICE_HORIZON_PROJECTION_VERSION,
    updated_at: '2026-12-05 12:00:00',
  }))
  const planned = planPriceHorizonWork(staleHorizons, staleStatuses, {
    maxProcessDates: 3,
    rebaseStale: { ledgers: [sampleLedger], maxStaleDates: 10 },
  })
  // Recent 2 (16, 15) come first, then 10 capped stale (01..10), then 1 backlog (13).
  assert.deepEqual(planned.work.slice(0, 2).map((r) => r.signal_date), ['2026-11-16', '2026-11-15'])
  assert.deepEqual(planned.work.slice(2, 12).map((r) => r.signal_date), staleHorizons.slice(0, 10).map((r) => r.signal_date))
  assert.deepEqual(planned.work.slice(12).map((r) => r.signal_date), ['2026-11-13'])
  assert.equal(planned.staleSignalDates.length, 10)
  assert.equal(planned.staleCountsByLedger[sampleLedger.runId], 12)
  assert.equal(planned.skippedCompleteDates, 0)
  // 1 deferred normal backlog (14) + 2 deferred stale (11, 12) = 3
  assert.equal(planned.deferredSignalDates, 3)

  // Recomputed dates (updated_at > marked_at) are skipped on the next run.
  const recomputedStatuses = staleStatuses.map((row, idx) => (
    idx < 10 ? { ...row, updated_at: '2026-12-08 02:00:00' } : row
  ))
  const nextPlan = planPriceHorizonWork(staleHorizons.slice(0, 12), recomputedStatuses, {
    maxProcessDates: 8,
    rebaseStale: { ledgers: [sampleLedger], maxStaleDates: 10 },
  })
  assert.deepEqual(nextPlan.work.map((r) => r.signal_date), ['2026-11-11', '2026-11-12'])
  assert.equal(nextPlan.skippedCompleteDates, 10)
  assert.equal(nextPlan.staleCountsByLedger[sampleLedger.runId], 2)
}

// 3. Ledger load + labels_done_at only set when ALL stale keys across v1 & v2 are processed + post-verify evidence passes
void (async () => {
  const sql = new DatabaseSync(':memory:')
  const extract = (file: string, table: string) => {
    const text = readFileSync(new URL(`../../${file}`, import.meta.url), 'utf8')
    const match = text.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))
    assert.ok(match, table)
    sql.exec(match[0])
  }
  sql.exec(readFileSync(new URL('../../domain-migrations/ops/0033_canonical_adjusted_rebase_repairs.sql', import.meta.url), 'utf8'))
  for (const name of ['price_horizon_labels_v1', 'price_horizon_label_rejections_v1']) {
    extract('domain-migrations/learning/0001_learning_baseline.sql', name)
  }
  for (const name of ['price_horizon_labels_v2', 'price_horizon_label_rejections_v2']) {
    extract('domain-migrations/learning/0011_strategy_multi_horizon_outcomes.sql', name)
  }
  for (const name of ['price_horizon_projection_status', 'price_horizon_projection_runs']) {
    extract('domain-migrations/ops/0001_ops_baseline.sql', name)
  }
  extract('domain-migrations/ops/0007_strategy_multi_horizon_projection_status.sql', 'price_horizon_projection_status_v2')
  extract('domain-migrations/ops/0005_ops_artifact_compute_cost_runtime.sql', 'canonical_run_heads')
  sql.exec(readFileSync(new URL('../../domain-migrations/ops/0011_scheduler_execution_tickets.sql', import.meta.url), 'utf8'))
  sql.exec(`CREATE TABLE pipeline_stage_runs(business_date TEXT,stage TEXT,canonical_run_id TEXT,status TEXT,lease_expires_at TEXT);
    CREATE TABLE selection_reference_snapshots_v1(signal_date TEXT,symbol TEXT,producer_run_id TEXT,stock_id INTEGER,
      market_segment TEXT,sector TEXT,feature_contract_version TEXT,hard_gate_passed INTEGER,
      PRIMARY KEY(signal_date,symbol,producer_run_id));`)

  const db: any = {
    prepare(query: string) {
      let values: any[] = []
      const st: any = {
        bind(...args: any[]) { values = args; return st },
        async all() { return { success: true, results: sql.prepare(query).all(...values) } },
        async first() { return sql.prepare(query).get(...values) ?? null },
        async run() {
          const r = sql.prepare(query).run(...values)
          return { success: true, meta: { changes: Number(r.changes) } }
        },
      }
      return st
    },
  }

  sql.prepare(`
    INSERT INTO canonical_adjusted_rebase_repairs_v1 (
      run_id, event_id, business_date, window_start, status,
      rebased_total, repaired_count, remaining_count,
      repair_statements, remaining_statements_estimate,
      anchor_dates_json, kbreak_dates_json, repaired_symbols_json, applied_at
    ) VALUES (?, ?, ?, ?, 'applied', 2, 1, 1, 1000, 1000, '["2026-11-30"]', '["2026-12-01"]', '["2330"]', '2026-12-07 14:00:00')
  `).run('run-partial', 'evt-1', '2026-12-07', '2026-12-01')
  sql.prepare(`
    INSERT INTO canonical_adjusted_rebase_repairs_v1 (
      run_id, event_id, business_date, window_start, status,
      rebased_total, repaired_count, remaining_count,
      repair_statements, remaining_statements_estimate,
      anchor_dates_json, kbreak_dates_json, repaired_symbols_json, applied_at
    ) VALUES (?, ?, ?, ?, 'applied', 1, 1, 0, 500, 0, '["2026-11-30"]', '["2026-12-01"]', '["2357"]', '2026-12-08 14:00:00')
  `).run('run-complete', 'evt-1', '2026-12-08', '2026-12-02')

  const pending = await loadPendingRebaseRepairLedgers(db, '2026-12-08')
  assert.deepEqual(pending.map((l) => l.runId), ['run-partial', 'run-complete'])

  // Partial progress: run-partial still has 1 unprocessed stale key in v2 -> NOT marked done; run-complete fully processed -> marked done.
  const doneCount1 = await markCompletedRebaseRepairLedgers(db, pending, [
    { 'run-partial': { stale: 2, processed: 2 }, 'run-complete': { stale: 1, processed: 1 } },
    { 'run-partial': { stale: 3, processed: 2 }, 'run-complete': { stale: 3, processed: 3 } },
  ])
  assert.equal(doneCount1, 1)
  const partialRow1: any = sql.prepare("SELECT labels_done_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-partial'").get()
  const completeRow1: any = sql.prepare("SELECT labels_done_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-complete'").get()
  assert.equal(partialRow1.labels_done_at, null)
  assert.ok(completeRow1.labels_done_at)

  // Next day: only run-partial remains pending, and once all remaining stale keys are processed it gets labels_done_at.
  const pending2 = await loadPendingRebaseRepairLedgers(db, '2026-12-09')
  assert.deepEqual(pending2.map((l) => l.runId), ['run-partial'])
  const doneCount2 = await markCompletedRebaseRepairLedgers(db, pending2, [
    { 'run-partial': { stale: 0, processed: 0 } },
    { 'run-partial': { stale: 1, processed: 1 } },
  ])
  assert.equal(doneCount2, 1)
  const partialRow2: any = sql.prepare("SELECT labels_done_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-partial'").get()
  assert.ok(partialRow2.labels_done_at)

  // Post-verify label evidence check: recomputed stale key inside 120d window passes capturePostVerifyLabelEvidence + verify.
  const businessDate = '2026-12-08'
  const staleSignal = '2026-11-27'
  sql.prepare('INSERT INTO pipeline_stage_runs VALUES(?,?,?,?,?)').run(businessDate, 'post_verify_chain', 'finlab-1208', 'running', '2099-01-01')
  sql.prepare(`INSERT INTO scheduler_execution_tickets_v1
    (ticket_id,dedupe_key,root_ticket_id,scheduler_job_id,task,business_date,run_id,attempt_id,ticket_kind,status,status_authority,payload_checksum,updated_at)
    VALUES('root-1208','root-1208','root-1208','evening-chain','evening-chain',?,'physical-evening','attempt','physical_root','running','scheduler_http','checksum','2026-12-08 00:00:00')`).run(businessDate)
  sql.prepare(`INSERT INTO price_horizon_projection_runs(run_id,start_date,end_date,outcome_as_of_date,eligible_signal_dates,
    processed_signal_dates,candidate_count,materialized_count,rejected_count,status,completed_at)
    VALUES('proj-1208','2026-08-10','2026-12-08','2026-12-08',1,1,1,1,0,'success','2026-12-08 14:30:00')`).run()
  sql.prepare('INSERT INTO canonical_run_heads(logical_run_key,run_id,promoted_at) VALUES(?,?,?)')
    .run(`screener:${staleSignal}:TW:production:market_screener`, 'screener-1127', staleSignal)
  sql.prepare('INSERT INTO selection_reference_snapshots_v1 VALUES(?,?,?,?,?,?,?,1)')
    .run(staleSignal, '2330', 'screener-1127', 1, 'listed', 'semi', SELECTION_REFERENCE_CONTRACT_VERSION)
  sql.prepare(`INSERT INTO price_horizon_labels_v1(stock_id,price_date,entry_date,entry_raw_open,entry_adjustment_factor,
    exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version)
    VALUES(1,?,'2026-11-30',100,2,'2026-12-04',105,2,'2026-12-04',?,?)`).run(staleSignal, PRICE_HORIZON_SOURCE, PRICE_HORIZON_PROJECTION_VERSION)
  sql.prepare(`INSERT INTO price_horizon_projection_status(signal_date,entry_date,exit_date,candidate_count,materialized_count,
    rejected_count,status,source,projection_version,updated_at)
    VALUES(?,'2026-11-30','2026-12-04',1,1,0,'success',?,?,'2026-12-08 14:30:00')`).run(staleSignal, PRICE_HORIZON_SOURCE, PRICE_HORIZON_PROJECTION_VERSION)
  for (const h of [3, 5, 10]) {
    sql.prepare(`INSERT INTO price_horizon_labels_v2(stock_id,price_date,horizon_days,entry_date,entry_raw_open,entry_adjustment_factor,
      exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version)
      VALUES(1,?,?,'2026-11-30',100,2,'2026-12-04',105,2,'2026-12-04',?,?)`).run(staleSignal, h, PRICE_HORIZON_SOURCE, STRATEGY_MULTI_HORIZON_PROJECTION_VERSION)
    sql.prepare(`INSERT INTO price_horizon_projection_status_v2(signal_date,horizon_days,entry_date,exit_date,candidate_count,
      materialized_count,rejected_count,status,source,projection_version,updated_at)
      VALUES(?,?,'2026-11-30','2026-12-04',1,1,0,'success',?,?,'2026-12-08 14:30:00')`).run(staleSignal, h, PRICE_HORIZON_SOURCE, STRATEGY_MULTI_HORIZON_PROJECTION_VERSION)
  }

  const readOnlyEnv: any = { DB: db, CF_VERSION_METADATA: { tag: 'b'.repeat(40), id: 'ver-1208' } }
  const proof = await capturePostVerifyLabelEvidence(readOnlyEnv, {
    task: 'price-horizon-projection',
    businessDate,
    canonicalRunId: 'finlab-1208',
    projectionRunId: 'proj-1208',
    producerResult: {
      canonical: {
        runId: 'proj-1208', eligibleSignalDates: 1, processedSignalDates: 1, skippedCompleteDates: 0, deferredSignalDates: 0,
        candidateCount: 1, materializedCount: 1, rejectedCount: 0, breadthMaterializedCount: 0, status: 'success', summary: 'ok',
        processedHorizonKeys: [{ signalDate: staleSignal, horizonDays: 5 }],
      },
      multiHorizon: {
        horizons: [3, 5, 10], eligibleSignalDates: 3, processedSignalDates: 3, skippedCompleteDates: 0, deferredSignalDates: 0,
        candidateCount: 3, materializedCount: 3, rejectedCount: 0, status: 'success', summary: 'ok',
        processedHorizonKeys: [3, 5, 10].map((horizonDays) => ({ signalDate: staleSignal, horizonDays })),
      },
    },
  })
  assert.equal(await verifyPostVerifyLabelEvidence(readOnlyEnv, proof), true)
  sql.close()

  // 4. Card #672 r2 (T6): loadPendingRebaseRepairLedgers returns [] when table is absent (pre-migration fallback)
  {
    const bareSql = new DatabaseSync(':memory:')
    const bareDb: any = {
      prepare(query: string) {
        let values: any[] = []
        const st: any = {
          bind(...args: any[]) { values = args; return st },
          async all() { return { success: true, results: bareSql.prepare(query).all(...values) } },
        }
        return st
      },
    }
    assert.deepEqual(await loadPendingRebaseRepairLedgers(bareDb, '2026-12-08'), [])
    bareSql.close()
  }

  // 5. Card #672 r2 (CR §9 / T8): real v1 + v2 materializePriceHorizonLabels / materializeStrategyMultiHorizonPriceLabels
  //    integration test where h=10 has 10 stale keys (> REBASE_STALE_V2_MAX_DATES_PER_HORIZON=8 cap):
  //    Day 1: v1 stale=5/processed=5, v2 stale=18/processed=16 (stale > processed) -> labels_done_at stays NULL.
  //    Day 2: v1 stale=0/processed=0, v2 stale=2/processed=2 (stale == processed) -> labels_done_at is written.
  {
    const domains = ['core', 'market', 'learning', 'ops'] as const
    const dbs: Record<string, DatabaseSync> = {}
    const wrap = (sqliteDb: DatabaseSync): any => ({
      prepare(query: string) {
        let values: any[] = []
        const st: any = {
          bind(...args: any[]) { values = args; return st },
          async all() { return { success: true, results: sqliteDb.prepare(query).all(...values) } },
          async first() { return sqliteDb.prepare(query).get(...values) ?? null },
          async run() {
            const r = sqliteDb.prepare(query).run(...values)
            return { success: true, meta: { changes: Number(r.changes) } }
          },
        }
        return st
      },
      async batch(statements: any[]) {
        const out = []
        for (const s of statements) out.push(await s.run())
        return out
      },
    })
    const bindings: Record<string, any> = {}
    for (const domain of domains) {
      const s = new DatabaseSync(':memory:')
      s.exec(readFileSync(new URL(`../../domain-schemas/${domain}.sql`, import.meta.url), 'utf8'))
      dbs[domain] = s
      bindings[`${domain.toUpperCase()}_DB`] = wrap(s)
    }
    const env: any = {
      DB: bindings.CORE_DB,
      ...bindings,
      MULTI_D1_ACTIVE_DOMAINS: domains.join(','),
      MULTI_D1_STRICT: 'true',
    }

    // Seed 25 consecutive weekday sessions from 2026-11-02 to 2026-12-04.
    const sessions: string[] = []
    for (let d = new Date('2026-11-02T00:00:00Z'); sessions.length < 25; d.setUTCDate(d.getUTCDate() + 1)) {
      const dow = d.getUTCDay()
      if (dow === 0 || dow === 6) continue
      sessions.push(d.toISOString().slice(0, 10))
    }
    // Break on session index 15 (2026-11-23):
    // For horizon h, signal s has entry = sessions[i+1], exit = sessions[i+h].
    // entry < sessions[15] <= exit <=> i+1 < 15 <= i+h <=> 15 - h <= i <= 13:
    //   h=3  -> i in [12..13] (2 stale)
    //   h=5  -> i in [10..13] (4 stale)
    //   h=10 -> i in [5..13]  (9 stale > cap 8!)
    //   total v2 stale = 2 + 4 + 9 = 15, Day 1 processed = 2 + 4 + 8 = 14 (< 15!), Day 2 remaining = 1!
    const breakDate = sessions[15]
    const lastSession = sessions[sessions.length - 1]

    // Seed 100 stocks in core + market so verifiedCanonicalSessions (>= 100/day) passes; candidate stock_id=1 ('2330').
    dbs.core.exec('BEGIN')
    for (let id = 1; id <= 100; id += 1) {
      const sym = id === 1 ? '2330' : String(3000 + id)
      dbs.core.prepare('INSERT INTO stocks (id, symbol, name, market) VALUES (?, ?, ?, ?)').run(id, sym, sym, 'TWSE')
    }
    dbs.core.exec('COMMIT')

    dbs.market.exec('BEGIN')
    const insSession = dbs.market.prepare(
      "INSERT INTO finlab_source_sessions_v1 (session_date, source_run_id, positive_close_count, source_checksum, observed_at) VALUES (?, 'finlab-seed', 100, 'chk', ?)",
    )
    const insLegacy = dbs.market.prepare('INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume) VALUES (?, ?, 100, 102, 99, 101, 202, 1000)')
    const insCanon = dbs.market.prepare(
      "INSERT INTO canonical_market_daily (stock_id, date, source, open, high, low, close, adj_close, volume, as_of_date, lineage_json) VALUES (?, ?, 'finlab.price', 100, 102, 99, 101, 202, 1000, ?, '{}')",
    )
    const insBreadth = dbs.market.prepare(
      'INSERT INTO market_breadth (date, advance_count, decline_count, unchanged_count, advance_ratio, sample_size, limit_down_count) VALUES (?, 50, 40, 10, 0.5, 100, 0)',
    )
    for (const dt of sessions) {
      insSession.run(dt, `${dt}T13:00:00Z`)
      insBreadth.run(dt)
      for (let id = 1; id <= 100; id += 1) {
        const sym = id === 1 ? '2330' : String(3000 + id)
        insLegacy.run(id, dt)
        insCanon.run(sym, dt, dt)
      }
    }
    dbs.market.exec('COMMIT')

    // Seed predictions + already-complete status rows (updated_at before ledger marked_at) for all mature signal dates.
    const oldUpdatedAt = '2026-11-20 00:00:00'
    dbs.learning.exec('BEGIN')
    dbs.ops.exec('BEGIN')
    for (let i = 0; i < sessions.length; i += 1) {
      const sig = sessions[i]
      dbs.learning.prepare(
        "INSERT INTO predictions (stock_id, model_name, generated_at, prediction_date, horizon, trade_signal) VALUES (1, 'ensemble', ?, ?, 5, 'buy')",
      ).run(`${sig} 08:00:00`, sig)
      if (i + 5 < sessions.length) {
        dbs.ops.prepare(`
          INSERT INTO price_horizon_projection_status (
            signal_date, entry_date, exit_date, candidate_count, materialized_count,
            rejected_count, status, source, projection_version, updated_at
          ) VALUES (?, ?, ?, 1, 1, 0, 'success', ?, ?, ?)
        `).run(sig, sessions[i + 1], sessions[i + 5], PRICE_HORIZON_SOURCE, PRICE_HORIZON_PROJECTION_VERSION, oldUpdatedAt)
      }
      for (const h of [3, 5, 10]) {
        if (i + h < sessions.length) {
          dbs.ops.prepare(`
            INSERT INTO price_horizon_projection_status_v2 (
              signal_date, horizon_days, entry_date, exit_date, candidate_count, materialized_count,
              rejected_count, status, source, projection_version, updated_at
            ) VALUES (?, ?, ?, ?, 1, 1, 0, 'success', ?, ?, ?)
          `).run(sig, h, sessions[i + 1], sessions[i + h], PRICE_HORIZON_SOURCE, STRATEGY_MULTI_HORIZON_PROJECTION_VERSION, oldUpdatedAt)
        }
      }
    }
    dbs.ops.prepare(`
      INSERT INTO canonical_adjusted_rebase_repairs_v1 (
        run_id, event_id, business_date, window_start, status,
        rebased_total, repaired_count, remaining_count,
        repair_statements, remaining_statements_estimate,
        anchor_dates_json, kbreak_dates_json, repaired_symbols_json, applied_at
      ) VALUES ('run-v2-e2e', 'evt-v2-e2e', ?, ?, 'applied', 1, 1, 0, 100, 0, '[]', ?, '["2330"]', '2026-12-01 00:00:00')
    `).run(lastSession, sessions[14], JSON.stringify([breakDate]))
    dbs.learning.exec('COMMIT')
    dbs.ops.exec('COMMIT')

    // Day 1: real v1 + v2 materialize with rebaseStale -> h=10 capped at 8/9 -> stale (15) > processed (14) -> NOT done!
    const ledgersDay1 = await loadPendingRebaseRepairLedgers(bindings.OPS_DB, lastSession)
    assert.deepEqual(ledgersDay1.map((l) => l.runId), ['run-v2-e2e'])
    const v1Day1 = await materializePriceHorizonLabels(env, {
      endDate: lastSession,
      outcomeAsOfDate: lastSession,
      maxSignalDates: 60,
      maxProcessDates: 8,
      rebaseStale: { ledgers: ledgersDay1, maxStaleDates: REBASE_STALE_V1_MAX_DATES },
    })
    const v2Day1 = await materializeStrategyMultiHorizonPriceLabels(env, {
      endDate: lastSession,
      outcomeAsOfDate: lastSession,
      maxSignalDates: 60,
      maxProcessDates: 3,
      rebaseStale: { ledgers: ledgersDay1, maxStaleDates: REBASE_STALE_V2_MAX_DATES_PER_HORIZON },
    })
    assert.deepEqual(v1Day1.rebaseStaleByLedger?.['run-v2-e2e'], { stale: 4, processed: 4 })
    assert.deepEqual(v2Day1.rebaseStaleByLedger?.['run-v2-e2e'], { stale: 15, processed: 14 })
    assert.ok(v2Day1.rebaseStaleByLedger!['run-v2-e2e'].stale > v2Day1.rebaseStaleByLedger!['run-v2-e2e'].processed)
    const doneDay1 = await markCompletedRebaseRepairLedgers(bindings.OPS_DB, ledgersDay1, [
      v1Day1.rebaseStaleByLedger,
      v2Day1.rebaseStaleByLedger,
    ])
    assert.equal(doneDay1, 0)
    const rowAfterDay1: any = dbs.ops.prepare("SELECT labels_done_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-v2-e2e'").get()
    assert.equal(rowAfterDay1.labels_done_at, null)

    // Day 2: remaining 1 h=10 stale key is processed -> stale (1) == processed (1) -> labels_done_at written!
    const ledgersDay2 = await loadPendingRebaseRepairLedgers(bindings.OPS_DB, lastSession)
    assert.deepEqual(ledgersDay2.map((l) => l.runId), ['run-v2-e2e'])
    const v1Day2 = await materializePriceHorizonLabels(env, {
      endDate: lastSession,
      outcomeAsOfDate: lastSession,
      maxSignalDates: 60,
      maxProcessDates: 8,
      rebaseStale: { ledgers: ledgersDay2, maxStaleDates: REBASE_STALE_V1_MAX_DATES },
    })
    const v2Day2 = await materializeStrategyMultiHorizonPriceLabels(env, {
      endDate: lastSession,
      outcomeAsOfDate: lastSession,
      maxSignalDates: 60,
      maxProcessDates: 3,
      rebaseStale: { ledgers: ledgersDay2, maxStaleDates: REBASE_STALE_V2_MAX_DATES_PER_HORIZON },
    })
    assert.deepEqual(v1Day2.rebaseStaleByLedger?.['run-v2-e2e'], { stale: 0, processed: 0 })
    assert.deepEqual(v2Day2.rebaseStaleByLedger?.['run-v2-e2e'], { stale: 1, processed: 1 })
    const doneDay2 = await markCompletedRebaseRepairLedgers(bindings.OPS_DB, ledgersDay2, [
      v1Day2.rebaseStaleByLedger,
      v2Day2.rebaseStaleByLedger,
    ])
    assert.equal(doneDay2, 1)
    const rowAfterDay2: any = dbs.ops.prepare("SELECT labels_done_at FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id='run-v2-e2e'").get()
    assert.ok(rowAfterDay2.labels_done_at)

    for (const s of Object.values(dbs)) s.close()
  }

  console.log('priceHorizonProjection rebase stale + v1/v2 e2e + evidence tests passed')
})().catch((error) => {
  console.error(error)
  process.exit(1)
})
