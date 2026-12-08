import assert from 'node:assert/strict'
import { test } from 'node:test'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import {
  FINLAB_REVENUE_MONTHLY_TASK,
  REVENUE_MONTHLY_MAX_DISPATCHES,
  REVENUE_MONTH_COUNTS_SQL,
  REVENUE_READBACK_SQL,
  assessRevenueIngestion,
  buildFinLabRevenueMonthlyRequestBody,
  classifyRevenueMonthlyCallback,
  meetsRevenueCoverage,
  readRevenueMonthlyState,
  revenueMonthWindow,
  runFinLabRevenueMonthly,
  slotFromRunId,
  type RevenueMonthlyState,
} from './finlabRevenueMonthly'
import { classifySchedulerRunSummary } from './schedulerRunLogger'
import type { Bindings } from '../types'

// HL1-1#B2: monthly revenue release job and its callback.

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

type CountRow = { revenue_month: string; source: string; n: number }
type ReadbackRow = { source: string; as_of_date: string; n: number }

class FakeDb {
  queries: Array<{ sql: string; values: unknown[] }> = []
  constructor(public counts: CountRow[] = [], public readback: ReadbackRow[] = []) {}
  prepare(sql: string) {
    const db = this
    const statement = {
      values: [] as unknown[],
      bind(...values: unknown[]) { statement.values = values; return statement },
      async all() {
        db.queries.push({ sql, values: statement.values })
        if (sql === REVENUE_MONTH_COUNTS_SQL) {
          const [from, to] = statement.values as string[]
          return { results: db.counts.filter((row) => row.revenue_month >= from && row.revenue_month <= to) }
        }
        if (sql === REVENUE_READBACK_SQL) return { results: db.readback }
        return { results: [] }
      },
      async first() { return null },
      async run() { return { success: true, results: [], meta: { changes: 0 } } },
    }
    return statement
  }
  async batch(statements: Array<{ run: () => Promise<unknown> }>) { return Promise.all(statements.map((s) => s.run())) }
}

const LISTED = 'finlab.monthly_revenue'
const ROTC = 'finlab.rotc_monthly_revenue'
// Prod market D1 11/23 (read-only): 10-month revenue at index 2026-11-10, listed 1989, ROTC 367.
const NOV: CountRow[] = [
  { revenue_month: '2026-11-10', source: LISTED, n: 1989 },
  { revenue_month: '2026-11-10', source: ROTC, n: 367 },
]
const tw = (isoLocal: string) => Date.parse(`${isoLocal}+08:00`)

function envWith(db: FakeDb, kv = new FakeKV()) {
  return {
    DB: db, KV: kv, ML_CONTROLLER_URL: 'https://controller.invalid', FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: '1',
    FINLAB_BACKFILL_GCS_BUCKET: 'bucket-under-test',
  } as unknown as Bindings & { KV: FakeKV }
}

function mockController(t: any, reply: (body: any) => Response) {
  const sent: any[] = []
  t.mock.method(globalThis, 'fetch', async (url: string, init: RequestInit) => {
    const body = JSON.parse(String(init.body))
    sent.push({ url: String(url), body })
    return reply(body)
  })
  return sent
}

const spawned = (body: any) => Response.json({ status: 'spawned', run_id: body.run_id, function_call_id: 'fc-1', executor: 'modal' })

test('month window and slot parsing, including the year boundary', () => {
  assert.deepEqual(revenueMonthWindow('2026-12-10'), { previousMonthStart: '2026-11-01', monthStart: '2026-12-01', month: '2026-12' })
  assert.deepEqual(revenueMonthWindow('2027-01-11'), { previousMonthStart: '2026-12-01', monthStart: '2027-01-01', month: '2027-01' })
  assert.throws(() => revenueMonthWindow('12/10'), /YYYY-MM-DD/)
  assert.equal(slotFromRunId('finlab-revenue-20261210-s1-d1'), 1)
  assert.equal(slotFromRunId('finlab-revenue-20261210-s2-d4'), 2)
  assert.equal(slotFromRunId('finlab-revenue-rehearsal-20261130-1'), null)
})

test('coverage boundary is exact: 97% passes, below fails', () => {
  assert.equal(meetsRevenueCoverage(97, 100), true)
  assert.equal(meetsRevenueCoverage(96, 100), false)
  assert.equal(meetsRevenueCoverage(1930, 1989), true)
  assert.equal(meetsRevenueCoverage(1929, 1989), false)
})

test('ingestion needs every source at >= 97% of the previous index rows', () => {
  const full = assessRevenueIngestion({ '2026-11-10': { [LISTED]: 1989, [ROTC]: 367 }, '2026-12-10': { [LISTED]: 1990, [ROTC]: 360 } }, '2026-12-01')
  assert.deepEqual([full.current, full.previous, full.ingested], ['2026-12-10', '2026-11-10', true])
  const partial = assessRevenueIngestion({ '2026-11-10': { [LISTED]: 1989, [ROTC]: 367 }, '2026-12-10': { [LISTED]: 1990, [ROTC]: 355 } }, '2026-12-01')
  assert.equal(partial.ingested, false, '355/367 = 96.7% ROTC is a partial write')
  const none = assessRevenueIngestion({ '2026-11-10': { [LISTED]: 1989, [ROTC]: 367 } }, '2026-12-01')
  assert.deepEqual([none.current, none.ingested], [null, false])
})

test('request body: as-of release, canonical only, its own callback task, never a daily/3y run id', () => {
  const env = envWith(new FakeDb())
  const body = buildFinLabRevenueMonthlyRequestBody(env, { runId: 'finlab-revenue-20261210-s1-d1', runDate: '2026-12-10', rehearsal: false, dryRun: false })
  assert.equal(body.monthly_release_asof, true)
  assert.equal(body.write_d1, false, 'D5: no macro, external evidence, restrictions or source key report')
  assert.equal(body.apply_canonical_d1, true)
  assert.equal(body.canonical_dry_run, false)
  assert.equal(body.source_start_date, '2026-11-01')
  assert.equal(body.source_end_date, '2026-12-10')
  assert.equal(body.canonical_start_date, undefined, 'the tool resolves the index date')
  assert.equal(body.canonical_end_date, undefined)
  assert.equal(body.lanes, 'revenue,emerging_revenue_diversity')
  assert.equal(body.canonical_datasets, 'canonical_revenue_monthly')
  assert.equal(body.callback_task, FINLAB_REVENUE_MONTHLY_TASK)
  assert.equal(body.continue_evening_chain, undefined)
  assert.equal(body.daily_source_refresh, undefined)
  assert.equal(body.capture_deadline_seconds, 1500)
  assert.equal(body.gcs_bucket, 'bucket-under-test')
  assert.doesNotMatch(String(body.run_id), /-(?:3y|daily)-/)
  const rehearsal = buildFinLabRevenueMonthlyRequestBody(env, { runId: 'r', runDate: '2026-11-30', rehearsal: true, dryRun: false })
  assert.equal(rehearsal.canonical_dry_run, true)
  assert.equal(rehearsal.source_start_date, '2026-10-01')
})

test('days 1-9: only the previous month is checked, never a dispatch', async (t) => {
  const sent = mockController(t, spawned)
  const ok = await runFinLabRevenueMonthly(envWith(new FakeDb(NOV)), { nowMs: tw('2026-12-09T18:40:00') })
  assert.equal(classifySchedulerRunSummary(ok), 'skipped')
  assert.match(ok, /^skipped not_due run_date=2026-12-09 previous_revenue_month=2026-11-10 listed=1989 rotc=367$/)
  const missing = await runFinLabRevenueMonthly(envWith(new FakeDb([])), { nowMs: tw('2026-12-01T18:40:00') })
  assert.equal(classifySchedulerRunSummary(missing), 'error')
  assert.match(missing, /^failed previous_month_missing run_date=2026-12-01 since=2026-11-01 latest=none/)
  const rotcMissing = await runFinLabRevenueMonthly(envWith(new FakeDb(NOV.slice(0, 1))), { nowMs: tw('2026-12-02T18:40:00') })
  assert.equal(classifySchedulerRunSummary(rotcMissing), 'error')
  assert.equal(sent.length, 0)
})

test('the 10th dispatches s1 at 18:40 with the release body and records it in the month state', async (t) => {
  const sent = mockController(t, spawned)
  const env = envWith(new FakeDb(NOV))
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T18:40:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'triggered')
  assert.match(summary, /^triggered finlab-revenue-monthly run_id=finlab-revenue-20261210-s1-d1 function_call_id=fc-1 slot=s1 source=2026-11-01\.\.2026-12-10 callback expected$/)
  assert.equal(sent.length, 1)
  assert.match(sent[0].url, /\/finlab\/backfill\/run$/)
  assert.equal(sent[0].body.monthly_release_asof, true)
  assert.equal(sent[0].body.dry_run, false)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.equal(state.active?.run_id, 'finlab-revenue-20261210-s1-d1')
  assert.equal(state.active?.function_call_id, 'fc-1')
  assert.equal(state.dispatches.length, 1)
  // The daily FinLab head and fence are never written by this task.
  assert.equal([...env.KV.store.keys()].some((key) => key.includes('finlab-v4-backfill')), false)
})

test('20:40 is slot 2 and the dispatch count continues', async (t) => {
  mockController(t, spawned)
  const env = envWith(new FakeDb(NOV))
  const state: RevenueMonthlyState = { month: '2026-12', active: null, dispatches: [
    { run_id: 'finlab-revenue-20261210-s1-d1', run_date: '2026-12-10', slot: 1, dispatched_at: '2026-12-10T10:40:00.000Z', outcome: 'waiting' },
  ] }
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify(state))
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T20:40:00') })
  assert.match(summary, /run_id=finlab-revenue-20261210-s2-d2 .*slot=s2/)
})

test('already ingested (by this job or by hand) skips without calling the controller', async (t) => {
  const sent = mockController(t, spawned)
  const env = envWith(new FakeDb([...NOV,
    { revenue_month: '2026-12-10', source: LISTED, n: 1990 }, { revenue_month: '2026-12-10', source: ROTC, n: 365 }]))
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-11T18:40:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'skipped')
  assert.match(summary, /^skipped already_ingested revenue_month=2026-12-10 listed=1990 rotc=365 previous_revenue_month=2026-11-10/)
  assert.equal(sent.length, 0)
  assert.equal((await readRevenueMonthlyState(env.KV as any, '2026-12')).completed?.revenue_month, '2026-12-10')
})

test('after this job ran and failed, a partial month above 97% is still dispatched; a closed month is not', async (t) => {
  const sent = mockController(t, spawned)
  const partial = [...NOV, { revenue_month: '2026-12-10', source: LISTED, n: 1989 }, { revenue_month: '2026-12-10', source: ROTC, n: 360 }]
  const env = envWith(new FakeDb(partial))
  const failed = { run_id: 'finlab-revenue-20261210-s1-d1', run_date: '2026-12-10', slot: 1, dispatched_at: '2026-12-10T10:40:00.000Z', outcome: 'error' }
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ month: '2026-12', active: null, dispatches: [failed] }))
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T20:40:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'triggered', '360/367 ROTC clears 97% but the failed apply may have left rows out')
  assert.equal(sent.length, 1)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ ...state, active: null,
    completed: { run_id: state.active!.run_id, revenue_month: '2026-12-10', at: '2026-12-10T12:44:00.000Z' } }))
  const closed = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-11T18:40:00') })
  assert.match(closed, /^skipped already_ingested revenue_month=2026-12-10 /)
  assert.equal(sent.length, 1)
})

for (const status of ['failed', 'error']) {
  test(`a controller answer of status=${status} counts toward the monthly cap`, async (t) => {
    mockController(t, () => Response.json({ status, error: 'modal_spawn_failed' }))
    const env = envWith(new FakeDb(NOV))
    const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T18:40:00') })
    assert.equal(classifySchedulerRunSummary(summary), 'error')
    const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
    assert.deepEqual([state.active, state.dispatches.length, state.dispatches[0].outcome], [null, 1, `dispatch_${status}`])
  })
}

test('a refused redispatch still supersedes the lost run, so the next tick does not count it twice', async (t) => {
  mockController(t, () => Response.json({ status: 'failed', error: 'modal_spawn_failed' }))
  const env = envWith(new FakeDb(NOV))
  await seedActive(env)
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T20:40:00') })
  assert.match(summary, /^failed: modal_spawn_failed run_id=finlab-revenue-20261210-s2-d2 lost_run_id=finlab-revenue-20261210-s1-d1$/)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.equal(state.active, null)
  assert.deepEqual(state.dispatches.map((d) => d.outcome), ['superseded_callback_lost', 'dispatch_failed'])
})

test('rehearsals never count: not toward the cap, and not as this job having run this month', async (t) => {
  const sent = mockController(t, () => Response.json({ status: 'failed', error: 'x' }))
  const env = envWith(new FakeDb([...NOV,
    { revenue_month: '2026-12-10', source: LISTED, n: 1990 }, { revenue_month: '2026-12-10', source: ROTC, n: 365 }]))
  const refused = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T15:00:00'), rehearsal: true })
  assert.equal(classifySchedulerRunSummary(refused), 'error')
  assert.equal((await readRevenueMonthlyState(env.KV as any, '2026-12')).dispatches[0].rehearsal, true)
  const real = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T18:40:00') })
  assert.match(real, /^skipped already_ingested revenue_month=2026-12-10 /, 'a month filled by hand is still trusted')
  assert.equal(sent.length, 1)
})

test('a partial month below the threshold is dispatched again', async (t) => {
  const sent = mockController(t, spawned)
  const env = envWith(new FakeDb([...NOV, { revenue_month: '2026-12-10', source: LISTED, n: 900 }]))
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T20:40:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'triggered')
  assert.equal(sent.length, 1)
})

test('in flight under 30 minutes skips; a lost callback is superseded and alerts', async (t) => {
  const sent = mockController(t, spawned)
  const env = envWith(new FakeDb(NOV))
  const active = { run_id: 'finlab-revenue-20261210-s1-d1', run_date: '2026-12-10', slot: 1 as const,
    dispatched_at: new Date(tw('2026-12-10T18:40:00')).toISOString(), function_call_id: 'fc-old' }
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ month: '2026-12', active, dispatches: [active] }))
  const busy = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T19:09:00') })
  assert.equal(classifySchedulerRunSummary(busy), 'skipped')
  assert.match(busy, /^skipped in_flight active_run_id=finlab-revenue-20261210-s1-d1 age_min=29$/)
  assert.doesNotMatch(busy, /(?:^|\s)run_id=/, 'a skip never names a run id the run log would adopt')
  assert.equal(sent.length, 0)
  const lost = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T20:40:00') })
  assert.equal(classifySchedulerRunSummary(lost), 'error')
  assert.match(lost, /^failed \(callback_lost\) redispatched run_id=finlab-revenue-20261210-s2-d2 function_call_id=fc-1 lost_run_id=finlab-revenue-20261210-s1-d1 superseded_function_call_id=fc-old$/)
  assert.equal(sent[0].body.supersede_function_call_id, 'fc-old')
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.equal(state.active?.run_id, 'finlab-revenue-20261210-s2-d2')
  assert.equal(state.dispatches.find((d) => d.run_id === active.run_id)?.outcome, 'superseded_callback_lost')
})

test('six dispatches a month at most, then a daily exhausted alert', async (t) => {
  const sent = mockController(t, spawned)
  const env = envWith(new FakeDb(NOV))
  const dispatches = Array.from({ length: REVENUE_MONTHLY_MAX_DISPATCHES }, (_, i) => ({
    run_id: `finlab-revenue-2026121${Math.floor(i / 2)}-s${(i % 2) + 1}-d${i + 1}`, run_date: '2026-12-10', slot: 1 as const,
    dispatched_at: '2026-12-10T10:40:00.000Z', outcome: 'error' }))
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ month: '2026-12', active: null, dispatches }))
  const summary = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-14T18:40:00') })
  assert.equal(classifySchedulerRunSummary(summary), 'error')
  assert.match(summary, /^failed exhausted month=2026-12 dispatches=6 .*HL1-1#C/)
  assert.equal(sent.length, 0)
  // A rehearsal or a manual force is not capped.
  const forced = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-14T18:40:00'), force: true })
  assert.match(forced, /run_id=finlab-revenue-20261214-s1-d7/)
})

test('after the cap, a month at 97% is closed once with an alert instead of alerting until month end', async (t) => {
  const sent = mockController(t, spawned)
  const env = envWith(new FakeDb([...NOV,
    { revenue_month: '2026-12-10', source: LISTED, n: 1990 }, { revenue_month: '2026-12-10', source: ROTC, n: 367 }]))
  const dispatches = Array.from({ length: REVENUE_MONTHLY_MAX_DISPATCHES }, (_, i) => ({
    run_id: `finlab-revenue-20261210-s1-d${i + 1}`, run_date: '2026-12-10', slot: 1 as const,
    dispatched_at: '2026-12-10T10:40:00.000Z', outcome: 'error' }))
  const lost = { ...dispatches[5], outcome: undefined }
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ month: '2026-12', active: lost,
    dispatches: [...dispatches.slice(0, 5), lost] }))
  const closing = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-14T18:40:00') })
  assert.equal(classifySchedulerRunSummary(closing), 'error')
  assert.match(closing, /^failed exhausted_closed_on_coverage month=2026-12 dispatches=6 revenue_month=2026-12-10 listed=1990 rotc=367 .* lost_run_id=finlab-revenue-20261210-s1-d6; /)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.deepEqual([state.active, state.completed?.revenue_month, state.dispatches[5].outcome], [null, '2026-12-10', 'superseded_callback_lost'])
  const next = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-14T20:40:00') })
  assert.match(next, /^skipped already_ingested /)
  assert.equal(sent.length, 0)
})

test('unknown dispatch outcome holds the slot in flight and alerts; a refusal counts toward the cap', async (t) => {
  const env = envWith(new FakeDb(NOV))
  t.mock.method(globalThis, 'fetch', async () => new Response('<!DOCTYPE html><html>502</html>', { status: 502 }))
  const unconfirmed = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-10T18:40:00') })
  assert.equal(classifySchedulerRunSummary(unconfirmed), 'error')
  assert.match(unconfirmed, /^failed \(dispatch_unconfirmed\) run_id=finlab-revenue-20261210-s1-d1 function_call_id=unknown error=html_502$/)
  assert.equal((await readRevenueMonthlyState(env.KV as any, '2026-12')).active?.run_id, 'finlab-revenue-20261210-s1-d1')

  const env2 = envWith(new FakeDb(NOV))
  t.mock.method(globalThis, 'fetch', async () => new Response('{"detail":"FINLAB_BACKFILL_EXECUTOR=modal is required"}', { status: 409 }))
  const refused = await runFinLabRevenueMonthly(env2, { nowMs: tw('2026-12-10T18:40:00') })
  assert.equal(classifySchedulerRunSummary(refused), 'error')
  const state = await readRevenueMonthlyState(env2.KV as any, '2026-12')
  assert.equal(state.active, null)
  assert.equal(state.dispatches[0].outcome, 'dispatch_failed_409')

  const env3 = envWith(new FakeDb(NOV))
  t.mock.method(globalThis, 'fetch', async () => { throw new Error('Network connection lost.') })
  const transport = await runFinLabRevenueMonthly(env3, { nowMs: tw('2026-12-10T18:40:00') })
  assert.match(transport, /^failed \(dispatch_unconfirmed\) run_id=finlab-revenue-20261210-s1-d1 /)
})

test('dry run asks the controller for a dry run only; rehearsal may target a past date; real runs may not', async (t) => {
  const sent = mockController(t, (body) => Response.json({ status: body.dry_run ? 'dry_run' : 'spawned', executor: 'modal', run_id: body.run_id, function_call_id: 'fc-r' }))
  const env = envWith(new FakeDb(NOV))
  const dry = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-07T15:00:00'), runDate: '2026-12-10', dryRun: true, showBody: true })
  assert.equal(classifySchedulerRunSummary(dry), 'skipped')
  assert.match(dry, /^skipped dry_run controller_status=dry_run executor=modal run_date=2026-12-10 revenue_month=none ingested=false dispatches=0 body=\{/)
  assert.equal(sent[0].body.dry_run, true)
  assert.deepEqual(await readRevenueMonthlyState(env.KV as any, '2026-12'), { month: '2026-12', dispatches: [], active: null })

  const rehearsal = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-07T15:00:00'), runDate: '2026-11-30', rehearsal: true })
  assert.equal(classifySchedulerRunSummary(rehearsal), 'triggered')
  assert.match(rehearsal, /run_id=finlab-revenue-rehearsal-20261130-\d+ .*rehearsal=canonical_dry_run source=2026-10-01\.\.2026-11-30/)
  assert.equal(sent[1].body.canonical_dry_run, true)
  assert.equal(sent[1].body.write_d1, false)

  const real = await runFinLabRevenueMonthly(env, { nowMs: tw('2026-12-07T15:00:00'), runDate: '2026-11-30' })
  assert.match(real, /^failed run_date_override_requires_dry_run_or_rehearsal/)
  assert.equal(sent.length, 2)
})

function release(overrides: Record<string, unknown> = {}) {
  return {
    status: 'materialized', blocker: null, resolved_index: '2026-12-10', previous_index: '2026-11-10', warnings: [],
    lanes: {
      revenue: { rows: 1990, previous_rows: 1989, coverage: 1.0005 },
      emerging_revenue_diversity: { rows: 365, previous_rows: 367, coverage: 0.9946 },
    },
    ...overrides,
  }
}
const callbackBody = (runId: string, status: string, rel: Record<string, unknown> | null, extra: Record<string, unknown> = {}) => ({
  task: FINLAB_REVENUE_MONTHLY_TASK, status, run_id: runId, run_date: '2026-12-10', duration_ms: 173000,
  summary: `FinLab V4 backfill run_id=${runId} status=x`,
  result: rel ? { canonical_d1_apply: { status: 'ready', monthly_release: rel } } : {}, ...extra,
})

test('classification: not published waits only on the index day 18:40 run', () => {
  const notPublished = release({ status: 'blocked', blocker: 'monthly_release_not_published', resolved_index: null, unpublished_lanes: ['emerging_revenue_diversity', 'revenue'] })
  assert.equal(classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-20261210-s1-d1', 'error', notPublished), { indexDay: true }).status, 'waiting')
  assert.equal(classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-20261210-s2-d2', 'error', notPublished), { indexDay: true }).status, 'error')
  assert.equal(classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-20261211-s1-d3', 'error', notPublished), { indexDay: false }).status, 'error')
  const coverage = classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-20261210-s1-d1', 'error',
    release({ status: 'blocked', blocker: 'monthly_release_coverage_low', low_coverage_lanes: ['revenue'] })), { indexDay: true })
  assert.equal(coverage.status, 'error')
  assert.match(coverage.summary, /^failed monthly_release_coverage_low low_coverage_lanes=revenue resolved_index=2026-12-10/)
  const already = classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-20261211-s1-d3', 'error',
    release({ status: 'blocked', blocker: 'monthly_release_already_materialized' })), { indexDay: false })
  assert.equal(already.status, 'skipped')
  const crash = classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-20261210-s1-d1', 'error', null, { summary: 'RuntimeError: quota' }), { indexDay: true })
  assert.equal(crash.status, 'error')
  const rehearsalBlocked = classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-rehearsal-20261207-1', 'error', notPublished), { indexDay: false })
  assert.equal(rehearsalBlocked.status, 'skipped')
  const rehearsalOk = classifyRevenueMonthlyCallback(callbackBody('finlab-revenue-rehearsal-20261130-1', 'success',
    release({ status: 'dry_run_ready', resolved_index: '2026-11-10', warnings: ['monthly_release_already_materialized'] })), { indexDay: false })
  assert.equal(rehearsalOk.status, 'success')
  assert.equal(rehearsalOk.readbackMonth, undefined, 'a rehearsal writes nothing to read back')
})

async function postCallback(env: any, body: Record<string, unknown>) {
  const response = await adminControlRoutes.request('/api/admin/scheduler-callback', {
    method: 'POST',
    headers: { Authorization: 'Bearer test-token', 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }, { ...env, STOCKVISION_AUTH_TOKEN: 'test-token' })
  return { status: response.status, json: await response.json() as Record<string, any> }
}

async function seedActive(env: any, runId = 'finlab-revenue-20261210-s1-d1') {
  const active = { run_id: runId, run_date: '2026-12-10', slot: 1, dispatched_at: '2026-12-10T10:40:00.000Z', function_call_id: 'fc-1' }
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ month: '2026-12', active, dispatches: [active] }))
}

const head = async (kv: FakeKV) => kv.get('scheduler:run:finlab-revenue-monthly:2026-12-10', 'json') as Promise<any>

test('callback: success is read back from market D1 and closes the month', async () => {
  const db = new FakeDb(NOV, [{ source: LISTED, as_of_date: '2026-12-10', n: 1990 }, { source: ROTC, as_of_date: '2026-12-10', n: 365 }])
  const env = envWith(db)
  await seedActive(env)
  const running = await postCallback(env, { ...callbackBody('finlab-revenue-20261210-s1-d1', 'running', null) })
  assert.equal(running.status, 200)
  assert.equal((await head(env.KV)).status, 'running')
  const done = await postCallback(env, callbackBody('finlab-revenue-20261210-s1-d1', 'success', release()))
  assert.equal(done.status, 200)
  assert.equal(done.json.status, 'success')
  const logged = await head(env.KV)
  assert.equal(logged.status, 'success')
  assert.match(logged.summary, /^ingested resolved_index=2026-12-10 previous_index=2026-11-10 listed=1990\/1989\(1\.0005\) rotc=365\/367\(0\.9946\) run_id=finlab-revenue-20261210-s1-d1 readback listed=1990 rotc=365 expected_listed=1990 expected_rotc=365 as_of=2026-12-10$/)
  assert.deepEqual(db.queries.at(-1), { sql: REVENUE_READBACK_SQL, values: ['2026-12-10'] })
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.equal(state.active, null)
  assert.deepEqual([state.completed?.run_id, state.completed?.revenue_month], ['finlab-revenue-20261210-s1-d1', '2026-12-10'])
  assert.equal(state.dispatches[0].outcome, 'success')
  assert.equal([...env.KV.store.keys()].some((key) => key.includes('finlab-v4-backfill')), false)
})

test('callback: a success whose rows are not in D1 is an error', async () => {
  const env = envWith(new FakeDb(NOV, [{ source: LISTED, as_of_date: '2026-12-10', n: 1990 }]))
  await seedActive(env)
  const done = await postCallback(env, callbackBody('finlab-revenue-20261210-s1-d1', 'success', release()))
  assert.equal(done.json.status, 'error')
  assert.match((await head(env.KV)).summary, /^failed ingested .* readback listed=1990 rotc=0 /)
})

test('callback: a superseded or already reported run is ignored and leaves the log alone', async () => {
  const env = envWith(new FakeDb(NOV))
  const old = { run_id: 'finlab-revenue-20261210-s1-d1', run_date: '2026-12-10', slot: 1, dispatched_at: '2026-12-10T10:40:00.000Z', outcome: 'superseded_callback_lost' }
  const active = { run_id: 'finlab-revenue-20261210-s2-d2', run_date: '2026-12-10', slot: 2, dispatched_at: '2026-12-10T12:40:00.000Z' }
  await env.KV.put('finlab-revenue-monthly:state:2026-12', JSON.stringify({ month: '2026-12', active, dispatches: [old, active] }))
  const stale = await postCallback(env, callbackBody(old.run_id, 'success', release()))
  assert.equal(stale.status, 200)
  assert.deepEqual([stale.json.ignored, stale.json.reason, stale.json.active_run_id], [true, 'stale_run_id', active.run_id])
  assert.equal(await head(env.KV), null)
  // The active run reports; a duplicate of that report is then ignored too.
  const notPublished = release({ status: 'blocked', blocker: 'monthly_release_not_published', resolved_index: null })
  await postCallback(env, { ...callbackBody(active.run_id, 'error', notPublished) })
  assert.equal((await head(env.KV)).status, 'error')
  const duplicate = await postCallback(env, callbackBody(active.run_id, 'success', release()))
  assert.equal(duplicate.json.reason, 'stale_run_id')
  assert.equal((await head(env.KV)).status, 'error')
})

test('callback: already materialized (a lost success callback) is read back and closes the month', async () => {
  const env = envWith(new FakeDb(NOV, [{ source: LISTED, as_of_date: '2026-12-10', n: 1990 }, { source: ROTC, as_of_date: '2026-12-10', n: 365 }]))
  await seedActive(env, 'finlab-revenue-20261211-s1-d2')
  const result = await postCallback(env, callbackBody('finlab-revenue-20261211-s1-d2', 'error',
    release({ status: 'blocked', blocker: 'monthly_release_already_materialized' })))
  assert.equal(result.json.status, 'skipped')
  assert.match((await head(env.KV)).summary, /^skipped already_ingested resolved_index=2026-12-10 .* readback listed=1990 rotc=365 /)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.deepEqual([state.active, state.completed?.revenue_month], [null, '2026-12-10'])
})

test('callback: already materialized with a short readback is an error and leaves the month open', async () => {
  const env = envWith(new FakeDb(NOV, [{ source: LISTED, as_of_date: '2026-12-10', n: 1990 }, { source: ROTC, as_of_date: '2026-12-10', n: 300 }]))
  await seedActive(env, 'finlab-revenue-20261211-s1-d2')
  const result = await postCallback(env, callbackBody('finlab-revenue-20261211-s1-d2', 'error',
    release({ status: 'blocked', blocker: 'monthly_release_already_materialized' })))
  assert.equal(result.json.status, 'error')
  assert.match((await head(env.KV)).summary, /^failed skipped already_ingested .* readback listed=1990 rotc=300 /)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.deepEqual([state.active, state.completed, state.dispatches[0].outcome], [null, undefined, 'error'])
})

test('callback: index-day 18:40 not published waits without closing the month', async () => {
  const env = envWith(new FakeDb(NOV))
  await seedActive(env)
  const notPublished = release({ status: 'blocked', blocker: 'monthly_release_not_published', resolved_index: null, unpublished_lanes: ['revenue'] })
  const result = await postCallback(env, callbackBody('finlab-revenue-20261210-s1-d1', 'error', notPublished))
  assert.equal(result.json.status, 'waiting')
  const logged = await head(env.KV)
  assert.equal(logged.status, 'waiting')
  assert.match(logged.summary, /^status=waiting not_published unpublished_lanes=revenue retry=20:40/)
  const state = await readRevenueMonthlyState(env.KV as any, '2026-12')
  assert.equal(state.active, null)
  assert.equal(state.completed, undefined)
})
