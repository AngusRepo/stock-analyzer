import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import schedulerManifest from '../../../infra/gcp-scheduler-jobs.json'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import {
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
import { getSchedulerDependencySpec } from './schedulerDependencyMap'
import { getSchedulerTaskPolicy } from './schedulerPolicy'
import { classifySchedulerRunSummary, getTaskDisplayName } from './schedulerRunLogger'
import type { Bindings } from '../types'

// Board #559 Track 2: scheduled quarterly FinLab financial statements release and callback.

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
    maxAvailableDate: null, rowCount: 0, stockCount: 0, epsRoeStockCount: 0,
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
                row_count: db.coverage.rowCount,
                stock_count: db.coverage.stockCount,
                eps_roe_stock_count: db.coverage.epsRoeStockCount,
              }
            : { max_available_date: null, row_count: 0, stock_count: 0, eps_roe_stock_count: 0 }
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

const spawned = (body: any) => Response.json({ status: 'spawned', run_id: body.run_id, function_call_id: 'fc-q3-1', executor: 'modal' })

test('quarterly filing cycle resolution covers all 4 Taiwan deadlines, year boundary, and Dec 2026 Q3 catchup', () => {
  // After 3/31 -> prior year Q4 annual report
  assert.deepEqual(fundamentalQuarterCycle('2026-04-01'), {
    cycleId: '2025Q4', previousCycleId: '2025Q3', filingDeadline: '2026-03-31', sourceStart: '2026-01-01',
  })
  // On 5/15 deadline day itself -> still 2025Q4 until after deadline
  assert.equal(fundamentalQuarterCycle('2026-05-15').cycleId, '2025Q4')
  // After 5/15 -> Q1
  assert.deepEqual(fundamentalQuarterCycle('2026-05-16'), {
    cycleId: '2026Q1', previousCycleId: '2025Q4', filingDeadline: '2026-05-15', sourceStart: '2026-04-01',
  })
  assert.equal(fundamentalQuarterCycle('2026-08-14').cycleId, '2026Q1')
  // After 8/14 -> Q2
  assert.deepEqual(fundamentalQuarterCycle('2026-08-15'), {
    cycleId: '2026Q2', previousCycleId: '2026Q1', filingDeadline: '2026-08-14', sourceStart: '2026-06-01',
  })
  assert.equal(fundamentalQuarterCycle('2026-11-14').cycleId, '2026Q2')
  // After 11/14 -> Q3 (including Dec 2026 first post-deploy catchup)
  assert.deepEqual(fundamentalQuarterCycle('2026-11-15'), {
    cycleId: '2026Q3', previousCycleId: '2026Q2', filingDeadline: '2026-11-14', sourceStart: '2026-09-01',
  })
  assert.deepEqual(fundamentalQuarterCycle('2026-12-09'), {
    cycleId: '2026Q3', previousCycleId: '2026Q2', filingDeadline: '2026-11-14', sourceStart: '2026-09-01',
  })
  // Year boundary Jan-Mar -> prior year Q3 (already closed in KV after Nov/Dec run)
  assert.deepEqual(fundamentalQuarterCycle('2027-01-04'), {
    cycleId: '2026Q3', previousCycleId: '2026Q2', filingDeadline: '2026-11-14', sourceStart: '2026-09-01',
  })
  assert.equal(fundamentalQuarterCycle('2027-03-31').cycleId, '2026Q3')
  assert.throws(() => fundamentalQuarterCycle('2026/12/09'), /YYYY-MM-DD/)

  assert.equal(fundamentalSlotFromRunId('finlab-fundamental-20261209-s1-d1'), 1)
  assert.equal(fundamentalSlotFromRunId('finlab-fundamental-20261209-s2-d4'), 2)
  assert.equal(fundamentalSlotFromRunId('finlab-fundamental-rehearsal-20261209-123'), null)
})

test('request body enforces full 63-field lane (no key_scope_json narrowing) and canonical-only isolation', () => {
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
  assert.equal(body.source_start_date, '2026-09-01')
  assert.equal(body.source_end_date, '2026-12-09')
  assert.equal(body.canonical_start_date, '2026-09-01')
  assert.equal(body.canonical_end_date, '2026-12-09')
  assert.equal(body.callback_task, FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.equal(body.post_writebacks, false)
  assert.equal(body.skip_diff_counts, true)
  // Full 63-field key scope: must NOT narrow key_scope_json or pass training-fields-only flag
  assert.equal('key_scope_json' in body, false)
  assert.equal('fundamental_training_fields_only' in body, false)
  assert.doesNotMatch(String(body.run_id), /-(daily|3y|5y)-/)
})

test('coverage gate requires stock count >= max(1000, 95% prev) and >= 85% non-null eps/roe on or after filingDeadline', () => {
  const empty = assessFundamentalCoverage({ maxAvailableDate: null, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 }, '2026-11-14')
  assert.equal(empty.covered, false)
  assert.equal(empty.reason, 'not_published')

  // Prior-quarter Q2 ffill spillover at 2026-09-01 must NOT satisfy 2026Q3 (filingDeadline 2026-11-14)
  const q2Spillover = assessFundamentalCoverage({ maxAvailableDate: '2026-09-01', rowCount: 4000, stockCount: 1850, epsRoeStockCount: 1800 }, '2026-11-14')
  assert.equal(q2Spillover.covered, false)
  assert.equal(q2Spillover.reason, 'not_published')

  // Prior-quarter Q4 ffill spillover at 2027-04-01 must NOT satisfy 2027Q1 (filingDeadline 2027-05-15)
  const q4Spillover = assessFundamentalCoverage({ maxAvailableDate: '2027-04-01', rowCount: 4000, stockCount: 1850, epsRoeStockCount: 1800 }, '2027-05-15')
  assert.equal(q4Spillover.covered, false)
  assert.equal(q4Spillover.reason, 'not_published')

  const tooFew = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', rowCount: 999, stockCount: 999, epsRoeStockCount: 990 }, '2026-11-14')
  assert.equal(tooFew.covered, false)
  assert.equal(tooFew.reason, 'low_stock_coverage')
  assert.equal(tooFew.requiredStocks, FUNDAMENTAL_QUARTERLY_MIN_STOCKS)

  const belowPrev95 = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', rowCount: 1700, stockCount: 1700, epsRoeStockCount: 1650 }, '2026-11-14', 1800)
  assert.equal(belowPrev95.covered, false)
  assert.equal(belowPrev95.reason, 'low_stock_coverage')
  assert.equal(belowPrev95.requiredStocks, 1710)

  const lowEpsRoe = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', rowCount: 2000, stockCount: 1800, epsRoeStockCount: 1400 }, '2026-11-14', 1800)
  assert.equal(lowEpsRoe.covered, false)
  assert.equal(lowEpsRoe.reason, 'low_eps_roe_coverage')

  const pass = assessFundamentalCoverage({ maxAvailableDate: '2026-11-14', rowCount: 3600, stockCount: 1800, epsRoeStockCount: 1720 }, '2026-11-14', 1800)
  assert.equal(pass.covered, true)
  assert.equal(pass.reason, null)
})

test('prior-quarter ffill spillover on 04-01 (Q4) and 09-01 (Q2) does not falsely close Q1/Q3 cycles', async (t) => {
  // 2027Q1 (filingDeadline 2027-05-15): prior Q4 ffill rows landed on 2027-04-01 across all 1850 stocks
  const q1Db = new FakeDb({ maxAvailableDate: '2027-04-01', rowCount: 3700, stockCount: 1850, epsRoeStockCount: 1800 })
  const q1Env = envWith(q1Db)
  const sent = mockController(t, spawned)

  const q1Summary = await runFinLabFundamentalQuarterly(q1Env, { nowMs: tw('2027-05-17T19:10:00') })
  assert.equal(classifySchedulerRunSummary(q1Summary), 'triggered')
  assert.match(q1Summary, /^triggered finlab-fundamental-quarterly cycle=2027Q1 /)
  assert.deepEqual(q1Db.queries[0].values, ['2027-05-15', '2027-05-17'])
  assert.equal(sent.length, 1)
  assert.equal(sent[0].body.source_start_date, '2027-04-01')
  assert.equal((await readFundamentalQuarterlyState(q1Env.KV, '2027Q1')).completed, undefined)

  // 2026Q3 (filingDeadline 2026-11-14): prior Q2 financial/insurance ffill rows landed on 2026-09-01 across all 1850 stocks
  const q3Db = new FakeDb({ maxAvailableDate: '2026-09-01', rowCount: 3700, stockCount: 1850, epsRoeStockCount: 1800 })
  const q3Env = envWith(q3Db)

  const q3Summary = await runFinLabFundamentalQuarterly(q3Env, { nowMs: tw('2026-12-09T19:10:00') })
  assert.equal(classifySchedulerRunSummary(q3Summary), 'triggered')
  assert.match(q3Summary, /^triggered finlab-fundamental-quarterly cycle=2026Q3 /)
  assert.deepEqual(q3Db.queries[0].values, ['2026-11-14', '2026-12-09'])
  assert.equal(sent.length, 2)
  assert.equal(sent[1].body.source_start_date, '2026-09-01')
  assert.equal((await readFundamentalQuarterlyState(q3Env.KV, '2026Q3')).completed, undefined)
})

test('FUNDAMENTAL_QUARTERLY_COVERAGE_SQL uses date index SEARCH with zero base-table SCAN on market schema', () => {
  const db = new DatabaseSync(':memory:')
  try {
    const schemaUrl = new URL('../../domain-schemas/market.sql', import.meta.url)
    db.exec(readFileSync(schemaUrl, 'utf8').replace(/^\uFEFF/, ''))
    const plan = db.prepare(`EXPLAIN QUERY PLAN ${FUNDAMENTAL_QUARTERLY_COVERAGE_SQL}`)
      .all('2026-09-01', '2026-12-09')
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

async function postCallback(env: any, body: Record<string, unknown>) {
  const response = await adminControlRoutes.request('/api/admin/scheduler-callback', {
    method: 'POST',
    headers: { Authorization: 'Bearer test-token', 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }, { ...env, STOCKVISION_AUTH_TOKEN: 'test-token' })
  return { status: response.status, json: await response.json() as Record<string, any> }
}

test('first post-deploy Q3 catchup dispatches cleanly, then skips with 0 D1 queries after KV completion', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  const summary = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:10:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'triggered')
  assert.match(summary, /^triggered finlab-fundamental-quarterly cycle=2026Q3 run_id=finlab-fundamental-20261209-s1-d1 function_call_id=fc-q3-1 slot=s1 source=2026-09-01\.\.2026-12-09 callback expected$/)
  assert.equal(sent.length, 1)
  assert.equal(sent[0].body.lanes, 'fundamental_factor_diversity')
  assert.equal(sent[0].body.write_d1, false)
  assert.equal(sent[0].body.apply_canonical_d1, true)
  assert.equal('key_scope_json' in sent[0].body, false)

  // In-flight tick at 19:25 skips without dispatching
  const inFlight = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:25:00') })
  assert.equal(classifySchedulerRunSummary(inFlight), 'skipped')
  assert.match(inFlight, /^skipped in_flight cycle=2026Q3 active_run_id=finlab-fundamental-20261209-s1-d1/)
  assert.equal(sent.length, 1)

  // Callback with sufficient D1 readback closes 2026Q3 in KV
  db.coverage = { maxAvailableDate: '2026-11-14', rowCount: 4200, stockCount: 1850, epsRoeStockCount: 1790 }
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
  assert.equal(state.completed?.max_available_date, '2026-11-14')
  assert.equal(state.completed?.stock_count, 1850)

  // Next trading day: skips in 1 KV read with ZERO D1 queries
  const queriesBefore = db.queries.length
  const nextDay = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-10T19:10:00') })
  assert.equal(classifySchedulerRunSummary(nextDay), 'skipped')
  assert.match(nextDay, /^skipped already_ingested cycle=2026Q3 max_available_date=2026-11-14 stocks=1850/)
  assert.equal(db.queries.length, queriesBefore, 'closed cycle must not query D1')
  assert.equal(sent.length, 1)
})

test('callback coverage failure alerts without closing KV, allowing next slot retry up to max dispatches', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T19:10:00') })
  // Simulate partial write (only 300 stocks) -> callback must fail coverage gate and NOT close cycle
  db.coverage = { maxAvailableDate: '2026-11-14', rowCount: 300, stockCount: 300, epsRoeStockCount: 290 }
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

  // Exhausted cap (6 dispatches) returns failed exhausted without dispatching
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
  const exhausted = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-11T19:10:00') })
  assert.equal(classifySchedulerRunSummary(exhausted), 'error')
  assert.match(exhausted, /^failed exhausted cycle=2026Q3 dispatches=6/)
  assert.equal(sent.length, 2)
})

test('lost callback supersedes prior Modal call and pure callback classifier handles rehearsal and failure', async (t) => {
  const db = new FakeDb({ maxAvailableDate: null, rowCount: 0, stockCount: 0, epsRoeStockCount: 0 })
  const env = envWith(db)
  const sent = mockController(t, spawned)

  const lost: FundamentalQuarterlyState = {
    cycle_id: '2026Q3',
    active: {
      run_id: 'finlab-fundamental-20261209-s1-d1',
      run_date: '2026-12-09',
      slot: 1,
      dispatched_at: new Date(tw('2026-12-09T19:10:00')).toISOString(),
      function_call_id: 'fc-lost-0',
    },
    dispatches: [{
      run_id: 'finlab-fundamental-20261209-s1-d1',
      run_date: '2026-12-09',
      slot: 1,
      dispatched_at: new Date(tw('2026-12-09T19:10:00')).toISOString(),
      function_call_id: 'fc-lost-0',
    }],
  }
  await env.KV.put('finlab-fundamental-quarterly:state:2026Q3', JSON.stringify(lost))

  const res = await runFinLabFundamentalQuarterly(env, { nowMs: tw('2026-12-09T20:10:00') })
  assert.equal(classifySchedulerRunSummary(res), 'error')
  assert.match(res, /^failed \(callback_lost\) redispatched cycle=2026Q3 run_id=finlab-fundamental-20261209-s2-d2/)
  assert.equal(sent[0].body.supersede_function_call_id, 'fc-lost-0')

  const rehOk = classifyFundamentalQuarterlyCallback({
    run_id: 'finlab-fundamental-rehearsal-20261209-1', status: 'success', result: { canonical_d1_apply: { status: 'dry_run' } },
  })
  assert.equal(rehOk.status, 'success')
  assert.equal(rehOk.shouldReadBack, false)

  const fail = classifyFundamentalQuarterlyCallback({
    run_id: 'finlab-fundamental-20261209-s1-d1', status: 'error', error: 'finlab_quota',
  })
  assert.equal(fail.status, 'error')
  assert.equal(fail.shouldReadBack, false)
})

test('scheduler manifest, policy, dependency map, and logger all register finlab-fundamental-quarterly outside D1 blackouts', () => {
  const job = (schedulerManifest as { jobs: Array<{ id: string; schedule: string; timeZone?: string; task: string; query?: string; desiredState?: string }> })
    .jobs.find((j) => j.id === FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.ok(job, 'finlab-fundamental-quarterly must be present in infra/gcp-scheduler-jobs.json')
  assert.equal(job.task, FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.equal(job.timeZone, 'Asia/Taipei')
  assert.equal(job.schedule, '10 19,20 * * 1-5')
  assert.equal(job.query, 'sync=1')
  assert.equal(job.desiredState, undefined, 'must default to ENABLED so first post-deploy run executes Q3 catchup')

  const policy = getSchedulerTaskPolicy(FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.equal(policy.kind, 'trading_day')
  assert.equal(policy.holidayGated, true)

  const dep = getSchedulerDependencySpec(FINLAB_FUNDAMENTAL_QUARTERLY_TASK)
  assert.ok(dep && dep.consolidationClass === 'keep_scheduler')
  assert.equal(getTaskDisplayName(FINLAB_FUNDAMENTAL_QUARTERLY_TASK), 'FinLab Quarterly Fundamentals Release')
})
