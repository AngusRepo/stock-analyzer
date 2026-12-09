import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import type { Bindings } from '../types'
import {
  FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS,
  FINLAB_FUNDAMENTAL_QUARTERLY_KEY_SCOPE_JSON,
  FINLAB_FUNDAMENTAL_QUARTERLY_TASK,
  FUNDAMENTAL_QUARTERLY_COVERAGE_SQL,
  FUNDAMENTAL_QUARTERLY_DATASET,
  FUNDAMENTAL_QUARTERLY_LANES,
  FUNDAMENTAL_QUARTERLY_MAX_DISPATCHES,
  FUNDAMENTAL_QUARTERLY_MIN_STOCKS,
  assessFundamentalCoverage,
  buildFinLabFundamentalQuarterlyRequestBody,
  classifyFundamentalQuarterlyCallback,
  fundamentalQuarterCycle,
  fundamentalSlotFromRunId,
  readFundamentalQuarterlyState,
  runFinLabFundamentalQuarterly,
  type FundamentalQuarterlyCoverage,
  type FundamentalQuarterlyState,
} from './finlabFundamentalQuarterly'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { classifySchedulerRunSummary, getTaskDisplayName } from './schedulerRunLogger'
import { getSchedulerTaskPolicy } from './schedulerPolicy'
import { SCHEDULER_DEPENDENCY_MAP } from './schedulerDependencyMap'

class FakeKV {
  store = new Map<string, string>()
  async get(key: string, type?: string) {
    const value = this.store.get(key)
    return value == null ? null : type === 'json' ? JSON.parse(value) : value
  }
  async put(key: string, value: string) { this.store.set(key, value) }
  async delete(key: string) { this.store.delete(key) }
  async list() { return { keys: [], list_complete: true } }
}

class FakeDb {
  queries: Array<{ sql: string; values: unknown[] }> = []
  constructor(public coverage: FundamentalQuarterlyCoverage = {
    maxAvailableDate: null, sessionCount: 0, rowCount: 0, stockCount: 0, epsRoeStockCount: 0,
  }) {}
  prepare(sql: string) {
    const db = this
    const statement = {
      values: [] as unknown[],
      bind(...values: unknown[]) { statement.values = values; return statement },
      async first() {
        db.queries.push({ sql, values: statement.values })
        if (sql === FUNDAMENTAL_QUARTERLY_COVERAGE_SQL) {
          const [from, to] = statement.values as [string, string]
          const d = db.coverage.maxAvailableDate
          const inWindow = d !== null && d >= from && d <= to
          return inWindow
            ? {
                max_available_date: db.coverage.maxAvailableDate,
                session_count: db.coverage.sessionCount,
                row_count: db.coverage.rowCount,
                stock_count: db.coverage.stockCount,
                eps_roe_stock_count: db.coverage.epsRoeStockCount,
              }
            : { max_available_date: null, session_count: 0, row_count: 0, stock_count: 0, eps_roe_stock_count: 0 }
        }
        return null
      },
      async all() {
        db.queries.push({ sql, values: statement.values })
        return { results: [] }
      },
      async run() { return { success: true, results: [], meta: { changes: 0 } } },
    }
    return statement
  }
  async batch(statements: Array<{ run: () => Promise<unknown> }>) { return Promise.all(statements.map((s) => s.run())) }
}

const tw = (isoLocal: string) => Date.parse(`${isoLocal}+08:00`)

function envWith(db: FakeDb, kv = new FakeKV()) {
  return {
    DB: db,
    KV: kv,
    ML_CONTROLLER_URL: 'https://controller.invalid',
    FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: '1',
    FINLAB_BACKFILL_GCS_BUCKET: 'bucket-under-test',
  } as unknown as Bindings & { KV: FakeKV }
}

function mockController(t: any, reply: (body: any) => Response) {
  const sent: any[] = []
  t.mock.method(globalThis, 'fetch', async (url: string, init?: RequestInit) => {
    const href = String(url)
    if (!href.startsWith('https://controller.invalid/')) {
      return Response.json({ stat: 'OK', data: [] })
    }
    const body = JSON.parse(String(init?.body))
    sent.push({ url: href, body })
    return reply(body)
  })
  return sent
}

const spawned = (body: any) => Response.json({ status: 'spawned', run_id: body.run_id, function_call_id: `fc-${body.run_id}`, executor: 'modal' })

test('quarterly filing cycle resolution covers all 4 deadlines, late-industry deadlines, overlapping windows, and Dec 2026 Q3 catchup', () => {
  // After 3/31 -> prior year Q4 annual report; window overlaps prior Q3 filingDeadline (Y-1)-11-14
  assert.deepEqual(fundamentalQuarterCycle('2026-04-01'), {
    cycleId: '2025Q4',
    previousCycleId: '2025Q3',
    filingDeadline: '2026-03-31',
    lateIndustryDeadline: '2026-04-30',
    sourceStart: '2025-11-14',
  })
  // On 5/15 deadline day itself -> still 2025Q4 until after deadline
  assert.equal(fundamentalQuarterCycle('2026-05-15').cycleId, '2025Q4')
  // After 5/15 -> Q1; window overlaps Q4 filingDeadline Y-03-31
  assert.deepEqual(fundamentalQuarterCycle('2026-05-16'), {
    cycleId: '2026Q1',
    previousCycleId: '2025Q4',
    filingDeadline: '2026-05-15',
    lateIndustryDeadline: '2026-05-31',
    sourceStart: '2026-03-31',
  })
  // After 8/14 -> Q2; lateIndustryDeadline 08-31 (financial/insurance), window overlaps Q1 filingDeadline Y-05-15
  assert.deepEqual(fundamentalQuarterCycle('2026-08-15'), {
    cycleId: '2026Q2',
    previousCycleId: '2026Q1',
    filingDeadline: '2026-08-14',
    lateIndustryDeadline: '2026-08-31',
    sourceStart: '2026-05-15',
  })
  // After 11/14 -> Q3; window overlaps Q2 filingDeadline Y-08-14 (including 08-31 financial Q2)
  assert.deepEqual(fundamentalQuarterCycle('2026-11-15'), {
    cycleId: '2026Q3',
    previousCycleId: '2026Q2',
    filingDeadline: '2026-11-14',
    lateIndustryDeadline: '2026-11-30',
    sourceStart: '2026-08-14',
  })
  // First post-deploy run in Dec 2026 catches 2026Q3 (past 11-30 lateIndustryDeadline)
  assert.deepEqual(fundamentalQuarterCycle('2026-12-09'), {
    cycleId: '2026Q3',
    previousCycleId: '2026Q2',
    filingDeadline: '2026-11-14',
    lateIndustryDeadline: '2026-11-30',
    sourceStart: '2026-08-14',
  })
  // Year boundary: Jan-Mar before 03-31 stays on prior-year Q3
  assert.deepEqual(fundamentalQuarterCycle('2027-01-04'), {
    cycleId: '2026Q3',
    previousCycleId: '2026Q2',
    filingDeadline: '2026-11-14',
    lateIndustryDeadline: '2026-11-30',
    sourceStart: '2026-08-14',
  })
  assert.equal(fundamentalQuarterCycle('2027-03-31').cycleId, '2026Q3')
  assert.equal(fundamentalQuarterCycle('2027-04-01').cycleId, '2026Q4')
  assert.equal(fundamentalSlotFromRunId('finlab-fundamental-20261209-s1-d1'), 1)
  assert.equal(fundamentalSlotFromRunId('finlab-fundamental-20261209-s2-d2'), 2)
  assert.equal(fundamentalSlotFromRunId('finlab-fundamental-rehearsal-20261209-1'), null)
})

test('FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS matches build_fundamental_rows (63 fields) and CORE_SPECS minus pe/pb/dividend_yield', () => {
  assert.equal(FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS.length, 63)
  assert.equal(new Set(FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS).size, 63)
  for (const valuationKey of ['pe', 'pb', 'dividend_yield']) {
    assert.equal(FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS.includes(valuationKey as any), false, `must exclude daily valuation field ${valuationKey}`)
  }

  // Cross-check 1: exact verbatim match to build_fundamental_rows fields in finlab_canonical_materializer.py
  const matSource = readFileSync(new URL('../../../ml-controller/services/finlab_canonical_materializer.py', import.meta.url), 'utf8')
  const fnMatch = matSource.match(/def build_fundamental_rows\([\s\S]*?fields\s*=\s*\[([\s\S]*?)\]/)
  assert.ok(fnMatch, 'build_fundamental_rows fields list must exist in finlab_canonical_materializer.py')
  const matFields = [...fnMatch[1].matchAll(/"([a-z0-9_]+)"/g)].map((m) => m[1])
  assert.deepEqual([...FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS], matFields)

  // Cross-check 2: exact set match to CORE_SPECS['fundamental_factor_diversity'] (66 keys) minus pe/pb/dividend_yield
  const backfillSource = readFileSync(new URL('../../../tools/finlab_v4_remote_backfill.py', import.meta.url), 'utf8')
  const coreBlock = backfillSource.match(/lane="fundamental_factor_diversity"[\s\S]*?keys=\{\s*([\s\S]*?)\s*\},/)
  assert.ok(coreBlock, 'fundamental_factor_diversity DatasetSpec must exist in tools/finlab_v4_remote_backfill.py')
  const updateBlock = backfillSource.match(/if spec\.lane == "fundamental_factor_diversity":\s*spec\.keys\.update\(\{([\s\S]*?)\}\)/)
  assert.ok(updateBlock, 'fundamental_factor_diversity spec.keys.update must exist in tools/finlab_v4_remote_backfill.py')
  const coreKeys = [
    ...[...coreBlock[1].matchAll(/"([a-z0-9_]+)"\s*:/g)].map((m) => m[1]),
    ...[...updateBlock[1].matchAll(/"([a-z0-9_]+)"\s*:/g)].map((m) => m[1]),
  ]
  assert.equal(coreKeys.length, 66)
  const expectedQuarterly = coreKeys.filter((k) => k !== 'pe' && k !== 'pb' && k !== 'dividend_yield').sort()
  assert.deepEqual([...FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS].sort(), expectedQuarterly)
})

test('request body always sends explicit 63-field key_scope_json excluding pe/pb/dividend_yield and enforces canonical-only isolation', () => {
  const env = envWith(new FakeDb())
  const body = buildFinLabFundamentalQuarterlyRequestBody(env, {
    runId: 'finlab-fundamental-20261209-s1-d1',
    runDate: '2026-12-09',
    rehearsal: false,
    dryRun: false,
  })
  assert.equal(body.write_d1, false)
  assert.equal(body.apply_canonical_d1, true)
  assert.equal(body.canonical_dry_run, false)
  assert.equal(body.lanes, FUNDAMENTAL_QUARTERLY_LANES)
  assert.equal(body.canonical_datasets, FUNDAMENTAL_QUARTERLY_DATASET)
  assert.equal(body.source_start_date, '2026-08-14')
  assert.equal(body.source_end_date, '2026-12-09')
  assert.equal(body.canonical_start_date, '2026-08-14')
  assert.equal(body.canonical_end_date, '2026-12-09')
  assert.equal(body.callback_task, FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.equal(body.post_writebacks, false)
  assert.equal(body.skip_diff_counts, true)
  assert.equal(body.key_scope_json, FINLAB_FUNDAMENTAL_QUARTERLY_KEY_SCOPE_JSON)
  const parsedScope = JSON.parse(String(body.key_scope_json)) as Record<string, string[]>
  assert.deepEqual(Object.keys(parsedScope), [FUNDAMENTAL_QUARTERLY_LANES])
  const parsedFields: string[] = parsedScope[FUNDAMENTAL_QUARTERLY_LANES]
  assert.equal(parsedFields.length, 63)
  assert.deepEqual(parsedFields, [...FINLAB_FUNDAMENTAL_QUARTERLY_FIELDS])
  const parsedFieldSet = new Set<string>(parsedFields)
  for (const valuationKey of ['pe', 'pb', 'dividend_yield']) {
    assert.equal(parsedFieldSet.has(valuationKey), false)
  }
  assert.equal('fundamental_training_fields_only' in body, false)
  assert.doesNotMatch(String(body.run_id), /-(daily|3y|5y)-/)
})

test('coverage gate requires stock count >= max(1000, 95% prev) and >= 85% non-null eps/roe on or after filingDeadline', () => {
  const empty = assessFundamentalCoverage({ maxAvailableDate: null, sessionCount: 0, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 }, '2026-11-14')
  assert.equal(empty.covered, false)
  assert.equal(empty.reason, 'not_published')

  // Prior-quarter Q2 financial/insurance session at 2026-08-31 must NOT satisfy 2026Q3 (filingDeadline 2026-11-14)
  const q2Spillover = assessFundamentalCoverage({ maxAvailableDate: '2026-08-31', sessionCount: 1, rowCount: 4000, stockCount: 1850, epsRoeStockCount: 1800 }, '2026-11-14')
  assert.equal(q2Spillover.covered, false)
  assert.equal(q2Spillover.reason, 'not_published')

  // Prior-quarter Q4 ffill spillover at 2027-04-01 must NOT satisfy 2027Q1 (filingDeadline 2027-05-15)
  const q4Spillover = assessFundamentalCoverage({ maxAvailableDate: '2027-04-01', sessionCount: 1, rowCount: 4000, stockCount: 1850, epsRoeStockCount: 1800 }, '2027-05-15')
  assert.equal(q4Spillover.covered, false)
  assert.equal(q4Spillover.reason, 'not_published')

  const tooFew = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', sessionCount: 1, rowCount: 999, stockCount: 999, epsRoeStockCount: 990 }, '2026-11-14')
  assert.equal(tooFew.covered, false)
  assert.equal(tooFew.reason, 'low_stock_coverage')
  assert.equal(tooFew.requiredStocks, FUNDAMENTAL_QUARTERLY_MIN_STOCKS)

  const belowPrev95 = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', sessionCount: 1, rowCount: 1700, stockCount: 1700, epsRoeStockCount: 1650 }, '2026-11-14', 1800)
  assert.equal(belowPrev95.covered, false)
  assert.equal(belowPrev95.reason, 'low_stock_coverage')
  assert.equal(belowPrev95.requiredStocks, 1710)

  const lowEpsRoe = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', sessionCount: 2, rowCount: 2000, stockCount: 1800, epsRoeStockCount: 1400 }, '2026-11-14', 1800)
  assert.equal(lowEpsRoe.covered, false)
  assert.equal(lowEpsRoe.reason, 'low_eps_roe_coverage')

  const pass = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', sessionCount: 2, rowCount: 3600, stockCount: 1800, epsRoeStockCount: 1720 }, '2026-11-14', 1800)
  assert.equal(pass.covered, true)
  assert.equal(pass.reason, null)
})

test('prior-quarter ffill spillover on 04-01 (Q4) and 08-31 (Q2) does not falsely close Q1/Q3 cycles', async (t) => {
  const q1Db = new FakeDb({ maxAvailableDate: '2027-04-01', sessionCount: 1, rowCount: 3700, stockCount: 1850, epsRoeStockCount: 1800 })
  const q1Env = envWith(q1Db)
  const sent = mockController(t, spawned)

  const q1Summary = await runFinLabFundamentalQuarterly(q1Env, { nowMs: tw('2027-05-17T19:10:00') })
  assert.equal(classifySchedulerRunSummary(q1Summary), 'triggered')
  assert.match(q1Summary, /^triggered finlab-fundamental-quarterly cycle=2027Q1 phase=initial /)
  assert.deepEqual(q1Db.queries[0].values, ['2027-05-15', '2027-05-17'])
  assert.equal(sent.length, 1)
  assert.equal(sent[0].body.source_start_date, '2027-03-31')
  assert.equal((await readFundamentalQuarterlyState(q1Env.KV, '2027Q1')).completed, undefined)

  const q3Db = new FakeDb({ maxAvailableDate: '2026-08-31', sessionCount: 1, rowCount: 3700, stockCount: 1850, epsRoeStockCount: 1800 })
  const q3Env = envWith(q3Db)

  const q3Summary = await runFinLabFundamentalQuarterly(q3Env, { nowMs: tw('2026-12-09T19:10:00') })
  assert.equal(classifySchedulerRunSummary(q3Summary), 'triggered')
  assert.match(q3Summary, /^triggered finlab-fundamental-quarterly cycle=2026Q3 phase=sweep /)
  assert.deepEqual(q3Db.queries[0].values, ['2026-11-14', '2026-12-09'])
  assert.equal(sent.length, 2)
  assert.equal(sent[1].body.source_start_date, '2026-08-14')
  assert.equal((await readFundamentalQuarterlyState(q3Env.KV, '2026Q3')).completed, undefined)
})

async function postCallback(env: any, body: Record<string, unknown>) {
  const response = await adminControlRoutes.request('/api/admin/scheduler-callback', {
    method: 'POST',
    headers: { Authorization: 'Bearer test-token', 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }, { ...env, STOCKVISION_AUTH_TOKEN: 'test-token' })
  return { status: response.status, json: await response.json() as Record<string, any> }
}

test('Q2 financial-sector 08-31 session is captured by post-08-31 sweep dispatch (not dropped after 08-16 initial pass)', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, sessionCount: 0, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  // Phase 1: 2027-08-16 (Monday after 08-14 general Q2 deadline) dispatches initial run
  const phase1 = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2027-08-16T19:10:00') })
  assert.equal(classifySchedulerRunSummary(phase1), 'triggered')
  assert.match(phase1, /^triggered finlab-fundamental-quarterly cycle=2027Q2 phase=initial run_id=finlab-fundamental-20270816-s1-d1/)
  assert.equal(sent.length, 1)
  assert.equal(sent[0].body.source_start_date, '2027-05-15')
  assert.equal(sent[0].body.source_end_date, '2027-08-16')

  // Initial callback passes on 08-16 -> records initial_completed ONLY (cycle stays open for 08-31 financial sweep!)
  db.coverage = { maxAvailableDate: '2027-08-16', sessionCount: 1, rowCount: 1850, stockCount: 1850, epsRoeStockCount: 1790 }
  const cb1 = await postCallback(env, {
    task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK,
    status: 'success',
    run_id: 'finlab-fundamental-20270816-s1-d1',
    run_date: '2027-08-16',
    duration_ms: 520_000,
    result: { canonical_d1_apply: { status: 'ready' } },
  })
  assert.equal(cb1.status, 200)
  assert.equal(cb1.json.status, 'success')
  const stateAfterPhase1 = await readFundamentalQuarterlyState(env.KV, '2027Q2')
  assert.equal(stateAfterPhase1.initial_completed?.max_available_date, '2027-08-16')
  assert.equal(stateAfterPhase1.completed, undefined, 'must NOT permanently close 2027Q2 before 08-31 financial deadline')

  // Intermediate days (08-17 through 08-31) skip with ZERO D1 queries waiting for post-08-31 sweep
  const qBeforeWait = db.queries.length
  const waitMid = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2027-08-20T19:10:00') })
  assert.equal(classifySchedulerRunSummary(waitMid), 'skipped')
  assert.match(waitMid, /^skipped waiting_late_industry_sweep cycle=2027Q2 sweep_after=2027-08-31/)
  const waitOn31 = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2027-08-31T19:10:00') })
  assert.equal(classifySchedulerRunSummary(waitOn31), 'skipped')
  assert.match(waitOn31, /^skipped waiting_late_industry_sweep cycle=2027Q2 sweep_after=2027-08-31/)
  assert.equal(db.queries.length, qBeforeWait, 'waiting days before lateIndustryDeadline must not query D1')
  assert.equal(sent.length, 1)

  // Phase 2: 2027-09-01 (first trading day strictly after 08-31) dispatches final sweep covering 2027-05-15..2027-09-01
  const phase2 = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2027-09-01T19:10:00') })
  assert.equal(classifySchedulerRunSummary(phase2), 'triggered')
  assert.match(phase2, /^triggered finlab-fundamental-quarterly cycle=2027Q2 phase=sweep run_id=finlab-fundamental-20270901-s1-d2/)
  assert.equal(sent.length, 2)
  assert.equal(sent[1].body.source_start_date, '2027-05-15')
  assert.equal(sent[1].body.source_end_date, '2027-09-01')
  assert.equal(sent[1].body.canonical_start_date, '2027-05-15')
  assert.equal(sent[1].body.canonical_end_date, '2027-09-01')

  // Sweep callback reads back D1 including the 2027-08-31 financial-sector session and closes 2027Q2 permanently
  db.coverage = { maxAvailableDate: '2027-08-31', sessionCount: 2, rowCount: 3700, stockCount: 1850, epsRoeStockCount: 1810 }
  const cb2 = await postCallback(env, {
    task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK,
    status: 'success',
    run_id: 'finlab-fundamental-20270901-s1-d2',
    run_date: '2027-09-01',
    duration_ms: 540_000,
    result: { canonical_d1_apply: { status: 'ready' } },
  })
  assert.equal(cb2.status, 200)
  assert.equal(cb2.json.status, 'success')
  const stateClosed = await readFundamentalQuarterlyState(env.KV, '2027Q2')
  assert.equal(stateClosed.completed?.cycle_id, '2027Q2')
  assert.equal(stateClosed.completed?.max_available_date, '2027-08-31')
  assert.equal(stateClosed.completed?.session_count, 2)

  // Next trading day (2027-09-02) skips permanently with 0 D1 queries
  const qBeforeClosed = db.queries.length
  const afterClose = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2027-09-02T19:10:00') })
  assert.equal(classifySchedulerRunSummary(afterClose), 'skipped')
  assert.match(afterClose, /^skipped already_ingested cycle=2027Q2 max_available_date=2027-08-31/)
  assert.equal(db.queries.length, qBeforeClosed)
  assert.equal(sent.length, 2)
})

test('FUNDAMENTAL_QUARTERLY_COVERAGE_SQL uses date index SEARCH with zero base-table SCAN on market schema', () => {
  const db = new DatabaseSync(':memory:')
  try {
    const schemaUrl = new URL('../../domain-schemas/market.sql', import.meta.url)
    db.exec(readFileSync(schemaUrl, 'utf8').replace(/^\uFEFF/, ''))
    const plan = db.prepare(`EXPLAIN QUERY PLAN ${FUNDAMENTAL_QUARTERLY_COVERAGE_SQL}`)
      .all('2026-11-14', '2026-12-09')
      .map((r) => String(r.detail))
    const joined = plan.join('\n')
    assert.match(joined, /SEARCH canonical_fundamental_features USING INDEX idx_canonical_fundamental_features_available \(available_date>\? AND available_date<\?\)/, joined)
    for (const line of plan) {
      assert.doesNotMatch(line, /^SCAN canonical_fundamental_features\b/, joined)
    }
  } finally {
    db.close()
  }
})

test('first post-deploy Q3 catchup on Dec 2026 dispatches cleanly, closes immediately, then skips with 0 D1 queries', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, sessionCount: 0, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  const summary = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:10:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'triggered')
  assert.match(summary, /^triggered finlab-fundamental-quarterly cycle=2026Q3 phase=sweep run_id=finlab-fundamental-20261209-s1-d1 /)
  assert.equal(sent.length, 1)
  assert.equal(sent[0].body.lanes, 'fundamental_factor_diversity')
  assert.equal(sent[0].body.write_d1, false)
  assert.equal(sent[0].body.apply_canonical_d1, true)
  assert.equal(sent[0].body.key_scope_json, FINLAB_FUNDAMENTAL_QUARTERLY_KEY_SCOPE_JSON)
  assert.equal(sent[0].body.source_start_date, '2026-08-14')

  // In-flight tick at 19:25 skips without dispatching
  const inFlight = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:25:00') })
  assert.equal(classifySchedulerRunSummary(inFlight), 'skipped')
  assert.match(inFlight, /^skipped in_flight cycle=2026Q3 active_run_id=finlab-fundamental-20261209-s1-d1/)
  assert.equal(sent.length, 1)

  // Callback with sufficient D1 readback closes 2026Q3 immediately (2026-12-09 > 2026-11-30 lateIndustryDeadline)
  db.coverage = { maxAvailableDate: '2026-11-16', sessionCount: 2, rowCount: 4200, stockCount: 1850, epsRoeStockCount: 1790 }
  const cb = await postCallback(env, {
    task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK,
    status: 'success',
    run_id: 'finlab-fundamental-20261209-s1-d1',
    run_date: '2026-12-09',
    duration_ms: 610_000,
    result: { canonical_d1_apply: { status: 'ready' } },
  })
  assert.equal(cb.status, 200)
  assert.equal(cb.json.status, 'success')
  assert.equal(cb.json.cycle_id, '2026Q3')

  const state = await readFundamentalQuarterlyState(env.KV, '2026Q3')
  assert.equal(state.active, null)
  assert.equal(state.completed?.cycle_id, '2026Q3')
  assert.equal(state.completed?.max_available_date, '2026-11-16')
  assert.equal(state.completed?.stock_count, 1850)

  // Next trading day: skips in 1 KV read with ZERO D1 queries
  const queriesBefore = db.queries.length
  const nextDay = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-10T19:10:00') })
  assert.equal(classifySchedulerRunSummary(nextDay), 'skipped')
  assert.match(nextDay, /^skipped already_ingested cycle=2026Q3 max_available_date=2026-11-16 stocks=1850/)
  assert.equal(db.queries.length, queriesBefore, 'closed cycle must not query D1')
  assert.equal(sent.length, 1)
})

test('callback coverage failure alerts without closing KV, retries up to max dispatches, and throttles exhausted alerts to once per day', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, sessionCount: 0, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:10:00') })
  // Simulate partial write (only 300 stocks) -> callback must fail coverage gate and NOT close cycle
  db.coverage = { maxAvailableDate: '2026-11-16', sessionCount: 1, rowCount: 300, stockCount: 300, epsRoeStockCount: 290 }
  const cb = await postCallback(env, {
    task: FINLAB_FUNDAMENTAL_QUARTERLY_TASK,
    status: 'success',
    run_id: 'finlab-fundamental-20261209-s1-d1',
    run_date: '2026-12-09',
    result: { canonical_d1_apply: { status: 'ready' } },
  })
  assert.equal(cb.status, 200)
  assert.equal(cb.json.status, 'error')
  const stateAfterFail = await readFundamentalQuarterlyState(env.KV, '2026Q3')
  assert.equal(stateAfterFail.completed, undefined)
  assert.equal(stateAfterFail.active, null)

  // Slot 2 at 20:10 retries cleanly
  const retry = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T20:10:00') })
  assert.equal(classifySchedulerRunSummary(retry), 'triggered')
  assert.match(retry, /run_id=finlab-fundamental-20261209-s2-d2/)
  assert.equal(sent.length, 2)

  // Exhausted cap (6 dispatches): slot 1 alerts once, slot 2 same day skips without duplicate alert
  const capped: FundamentalQuarterlyState = {
    cycle_id: '2026Q3',
    active: null,
    dispatches: Array.from({ length: FUNDAMENTAL_QUARTERLY_MAX_DISPATCHES }, (_, i) => ({
      run_id: `finlab-fundamental-20261209-s1-d${i + 1}`,
      run_date: '2026-12-09',
      slot: 1,
      dispatched_at: new Date(tw('2026-12-09T19:10:00')).toISOString(),
      outcome: 'error',
    })),
  }
  await env.KV.put('finlab-fundamental-quarterly:state:2026Q3', JSON.stringify(capped))
  const exhaustedSlot1 = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-11T19:10:00') })
  assert.equal(classifySchedulerRunSummary(exhaustedSlot1), 'error')
  assert.match(exhaustedSlot1, /^failed exhausted cycle=2026Q3 dispatches=6/)
  const exhaustedSlot2 = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-11T20:10:00') })
  assert.equal(classifySchedulerRunSummary(exhaustedSlot2), 'skipped')
  assert.match(exhaustedSlot2, /^skipped exhausted_alerted_today cycle=2026Q3 dispatches=6/)
  assert.equal(sent.length, 2)
})

test('lost callback supersedes prior Modal call and pure callback classifier handles rehearsal and failure', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, sessionCount: 0, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:10:00') })
  // 60 minutes later (> 45m in-flight timeout) -> supersedes previous Modal function_call_id and alerts
  const lost = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T20:10:00') })
  assert.equal(classifySchedulerRunSummary(lost), 'error')
  assert.match(lost, /^failed \(callback_lost\) redispatched cycle=2026Q3 /)
  assert.equal(sent.length, 2)
  assert.equal(sent[1].body.supersede_function_call_id, 'fc-finlab-fundamental-20261209-s1-d1')

  const ok = classifyFundamentalQuarterlyCallback({
    run_id: 'finlab-fundamental-20261209-s1-d1',
    status: 'success',
    result: { canonical_d1_apply: { status: 'ready' } },
  })
  assert.equal(ok.status, 'success')
  assert.equal(ok.shouldReadBack, true)

  const rehearsalOk = classifyFundamentalQuarterlyCallback({
    run_id: 'finlab-fundamental-rehearsal-20261209-1',
    status: 'success',
    result: { canonical_d1_apply: { status: 'dry_run' } },
  })
  assert.equal(rehearsalOk.status, 'success')
  assert.equal(rehearsalOk.shouldReadBack, false)

  const notReady = classifyFundamentalQuarterlyCallback({
    run_id: 'finlab-fundamental-20261209-s1-d1',
    status: 'success',
    result: { canonical_d1_apply: { status: 'partial_failed' } },
  })
  assert.equal(notReady.status, 'error')
  assert.equal(notReady.shouldReadBack, false)

  const crashed = classifyFundamentalQuarterlyCallback({
    run_id: 'finlab-fundamental-20261209-s1-d1',
    status: 'error',
    error: 'modal_timeout',
  })
  assert.equal(crashed.status, 'error')
  assert.equal(crashed.shouldReadBack, false)
})

test('scheduler manifest, policy, dependency map, and logger all register finlab-fundamental-quarterly outside D1 blackouts', () => {
  const manifestUrl = new URL('../../../infra/gcp-scheduler-jobs.json', import.meta.url)
  const manifest = JSON.parse(readFileSync(manifestUrl, 'utf8')) as {
    jobs: Array<{ id: string; schedule: string; timeZone?: string; task: string; query?: string; desiredState?: string }>
  }
  const job = manifest.jobs.find((entry) => entry.id === FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.ok(job, 'finlab-fundamental-quarterly must be registered in infra/gcp-scheduler-jobs.json')
  assert.equal(job.task, FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.equal(job.timeZone, 'Asia/Taipei')
  assert.equal(job.schedule, '10 19,20 * * 1-5')
  assert.equal(job.query, 'sync=1')
  assert.equal(job.desiredState, undefined, 'defaults to ENABLED so first post-deploy run catches Q3')

  const policy = getSchedulerTaskPolicy(FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.equal(policy.kind, 'trading_day')
  assert.equal(policy.holidayGated, true)
  assert.ok(SCHEDULER_DEPENDENCY_MAP[FINLAB_FUNDAMENTAL_QUARTERLY_TASK])
  assert.equal(getTaskDisplayName(FINLAB_FUNDAMENTAL_QUARTERLY_TASK), 'FinLab Quarterly Fundamentals Release')
})
