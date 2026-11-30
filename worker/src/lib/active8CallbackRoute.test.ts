import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { active8OofContinuationDelay } from './active8OofContinuationPolicy'
import { active8DailyClosureFenceKey } from './active8DailyClosureFence'
import { runActive8OofLifecycle } from './controllerResearchWorkflows'
import { admitSchedulerExecutionTicket, schedulerDeliveryIdentity, updateSchedulerExecutionTicket } from './schedulerExecutionTickets'

// Executes the real scheduler-callback handler for Active-8 job callbacks (replaces the source-text
// contract). Only the fixture schema and the queue/controller boundaries are stand-ins.
const day = '2026-11-26'
const prepDay = '2026-11-25'

async function fixture(run: (f: any) => Promise<void>) {
  const mf = new Miniflare({ modules: true, script: 'export default { fetch() { return new Response("isolated") } }',
    d1Databases: ['OPS', 'LEARNING', 'PAPER'], kvNamespaces: ['KV'] })
  try {
    const ops = await mf.getD1Database('OPS')
    const learning = await mf.getD1Database('LEARNING')
    const paper = await mf.getD1Database('PAPER')
    const kv = await mf.getKVNamespace('KV')
    await paper.prepare(`CREATE TABLE paper_order_intents(intent_key TEXT PRIMARY KEY,account_id INTEGER,trade_date TEXT,
      symbol TEXT,side TEXT,source TEXT,status TEXT,created_at TEXT,updated_at TEXT,order_id INTEGER,error_message TEXT)`).run()
    for (const [db, file] of [[ops, 'domain-migrations/ops/0011_scheduler_execution_tickets.sql'],
      [learning, 'migrations/0102_active8_oof_freshness_sla.sql'], [paper, 'domain-migrations/paper/0005_l4_distribution.sql']] as const) {
      for (const sql of fs.readFileSync(file, 'utf8').replace(/^--.*$/gm, '').split(';').map(s => s.trim()).filter(Boolean)) {
        await db.prepare(sql).run()
      }
    }
    await ops.prepare(`CREATE TABLE pipeline_stage_runs (business_date TEXT,stage TEXT,canonical_run_id TEXT,
      status TEXT,cursor_key TEXT,last_error TEXT,PRIMARY KEY(business_date,stage))`).run()
    await learning.prepare(`CREATE TABLE dataset_snapshots (snapshot_id TEXT,business_date TEXT,
      kind TEXT,access_tier TEXT,status TEXT)`).run()
    const queued: Array<{ message: any; options: any }> = []
    const env: any = { DB: ops, OPS_DB: ops, LEARNING_DB: learning, PAPER_DB: paper, KV: kv,
      MULTI_D1_ACTIVE_DOMAINS: 'ops,learning,paper', MULTI_D1_STRICT: 'true', STOCKVISION_AUTH_TOKEN: 'route-token',
      UPDATE_QUEUE: { send: async (message: any, options: any) => { queued.push({ message, options }) } } }
    const ticket = async (task = 'active8-oof-daily') => {
      const admitted = await admitSchedulerExecutionTicket(ops as any, {
        identity: schedulerDeliveryIdentity(new Headers({
          'X-CloudScheduler-JobName': 'projects/local/locations/asia-east1/jobs/active8-oof-daily-watchdog',
          'X-CloudScheduler-ScheduleTime': `${day}T18:25:00Z`,
        })), task, requestedRunDate: day, proposedRunId: `${task}:${day}:watchdog` })
      await updateSchedulerExecutionTicket(ops as any, { ticketId: admitted.ticket.ticket_id,
        runId: admitted.ticket.run_id, status: 'triggered', authority: 'scheduler_http', summary: 'job dispatched' })
      return admitted.ticket
    }
    const row = (id: string) => ops.prepare('SELECT * FROM scheduler_execution_tickets_v1 WHERE ticket_id=?').bind(id).first<any>()
    const post = (body: Record<string, unknown>) => adminControlRoutes.request('https://local.test/api/admin/scheduler-callback', {
      method: 'POST', headers: { Authorization: 'Bearer route-token', 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    }, env, { waitUntil() {}, passThroughOnException() {} } as any)
    await run({ ops, learning, paper, kv, env, queued, ticket, row, post })
  } finally { await mf.dispose() }
}

const metadata = (extra: Record<string, unknown>) => ({ continuation_attempt: 2, continuation_max_attempts: 12, ...extra })

test('a triggered lifecycle with a live dependency queues its exact bounded continuation', async () => fixture(async f => {
  for (const cadence of ['daily', 'weekly', 'monthly'] as const) {
    for (const lifecycle of ['pending', 'spawned', 'materialized', 'shadow_evaluated']) {
      f.queued.length = 0
      const response = await f.post({ task: `active8-oof-${cadence}`, status: 'triggered', run_date: day,
        run_id: `run-${cadence}`, attempt_id: 'attempt-1', scheduler_ticket_id: 'ticket-x', scheduler_run_id: 'run-x',
        metadata: metadata({ cadence, lifecycle_status: lifecycle, cohort_id: 'cohort-B' }) })
      assert.equal(response.status, 200, await response.text())
      assert.equal(f.queued.length, 1, `${cadence}/${lifecycle}`)
      assert.deepEqual(f.queued[0].message, { type: 'active8_oof_continuation', cursor: 0, triggerTime: day,
        runId: `run-${cadence}`, schedulerTicketId: 'ticket-x', schedulerRunId: 'run-x', oofCadence: cadence,
        oofExpectedCohortId: 'cohort-B', oofContinuationAttempt: 3 })
      assert.equal(f.queued[0].options.delaySeconds, active8OofContinuationDelay(3))
    }
  }
  for (const [label, body] of [
    ['lifecycle status the Worker does not continue', { cadence: 'daily', lifecycle_status: 'blocked' }],
    ['weekly continuation without its cohort', { cadence: 'weekly', lifecycle_status: 'pending' }],
    ['exhausted attempts', { cadence: 'daily', lifecycle_status: 'pending', continuation_attempt: 12 }],
  ] as const) {
    f.queued.length = 0
    const response = await f.post({ task: `active8-oof-${body.cadence}`, status: 'triggered', run_date: day,
      run_id: 'run-none', metadata: metadata(body) })
    assert.equal(response.status, 200)
    assert.equal(f.queued.length, 0, label)
  }
}))

test('fresh daily OOF re-checks allocator readiness on the immutable prep date before settling', async () => fixture(async f => {
  const ticket = await f.ticket()
  // The fixture has no serving tables: readiness fails, so the callback must continue, not settle success.
  const response = await f.post({ task: 'active8-oof-daily', status: 'success', run_date: day, run_id: 'oof-run',
    attempt_id: 'exec-7', scheduler_ticket_id: ticket.ticket_id, scheduler_run_id: ticket.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'materialized', continuation_attempt: 0,
      oof_freshness: { business_date: prepDay, expected_max_date: prepDay, effective_max_date: prepDay, cohort_id: 'c' } }) })
  assert.equal(response.status, 200)
  assert.equal((await response.json() as any).status, 'triggered')
  const readiness = JSON.parse(await f.kv.get(`scheduler:run:allocator-ev-readiness:${prepDay}`))
  assert.equal(readiness.status, 'error')
  assert.equal(readiness.run_id, 'oof-run')
  assert.equal(readiness.attempt_id, 'exec-7')
  assert.match(readiness.summary, /^active8_allocator_readiness_incomplete:/)
  assert.equal(f.queued.length, 1)
  assert.equal(f.queued[0].message.oofContinuationAttempt, 1)
  assert.equal((await f.row(ticket.ticket_id)).status, 'triggered', 'a pending dependency does not settle the ticket')
}))

test('stale OOF freshness fails closed: error settlement, no readiness, no continuation', async () => fixture(async f => {
  const ticket = await f.ticket()
  const response = await f.post({ task: 'active8-oof-daily', status: 'success', run_date: day, run_id: 'oof-run',
    attempt_id: 'exec-8', scheduler_ticket_id: ticket.ticket_id, scheduler_run_id: ticket.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'materialized',
      oof_freshness: { business_date: prepDay, expected_max_date: prepDay, effective_max_date: '2026-11-24' } }) })
  assert.equal(response.status, 200)
  assert.deepEqual(await response.json(), { ok: true, task: 'active8-oof-daily', status: 'error', ticket_settlement: 'settled' })
  const settled = await f.row(ticket.ticket_id)
  assert.equal(settled.status, 'error')
  assert.match(settled.last_error, /^active8_oof_freshness_closure_failed:effective_oof_max_behind_immutable_prep/)
  assert.equal(await f.kv.get(`scheduler:run:allocator-ev-readiness:${prepDay}`), null)
  assert.equal(f.queued.length, 0)
}))

test('a deterministic native L4 closure failure settles error and fences the remaining slots', async () => fixture(async f => {
  const ticket = await f.ticket()
  await f.kv.put('trading:config', JSON.stringify({ l4Distribution: { artifact: { model_checksum: 'm'.repeat(64) } } }))
  const receipt = { schema_version: 'l4-daily-plan-closure-v1', signal_date: day, plan_id: 'plan-1',
    model_checksum: 'm'.repeat(64), legacy_oof_maturity_requested: false, training_dispatched: false }
  const response = await f.post({ task: 'active8-oof-daily', status: 'success', run_date: day, run_id: 'oof-run',
    attempt_id: 'exec-9', scheduler_ticket_id: ticket.ticket_id, scheduler_run_id: ticket.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: receipt }) })
  assert.equal(response.status, 200, 'a deterministic failure is a recorded error, never a 5xx')
  assert.equal((await response.json() as any).status, 'error')
  const settled = await f.row(ticket.ticket_id)
  assert.equal(settled.status, 'error')
  assert.match(settled.last_error, /^new_l4_daily_closure_unverified:/)
  assert.equal(f.queued.length, 0, 'a deterministic failure is not continued')
  const fence = await f.kv.get(active8DailyClosureFenceKey(day), 'json')
  assert.deepEqual(fence.receipt, receipt)
  assert.equal(fence.run_id, 'oof-run')
  assert.equal(fence.closure_inputs, `head=none@none;model=${'m'.repeat(64)}`)

  const previousFetch = globalThis.fetch
  let dispatches = 0
  globalThis.fetch = async () => { dispatches++; return Response.json({ status: 'spawned' }) }
  f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
  try {
    await assert.rejects(runActive8OofLifecycle(f.env, day, 'daily'),
      /^Error: active8_daily_blocked:new_l4_daily_closure_unverified:2026-11-26:.*:recorded_run=oof-run:awaiting=closure_input_change$/)
    assert.equal(dispatches, 0, 'the next slot re-checks the receipt instead of spending a Cloud Run execution')
    await runActive8OofLifecycle(f.env, '2026-11-27', 'daily')
    assert.equal(dispatches, 1, 'another date is not fenced')
    // A fence store that cannot be read fails open: the slot dispatches.
    const kv = f.kv
    f.env.KV = { get: (key: string, type?: any) => key === active8DailyClosureFenceKey(day)
      ? Promise.reject(new Error('KV GET failed: 503')) : kv.get(key, type),
    put: kv.put.bind(kv), delete: kv.delete.bind(kv), list: kv.list.bind(kv) }
    await runActive8OofLifecycle(f.env, day, 'daily')
    assert.equal(dispatches, 2, 'an unreadable fence store never blocks')
  } finally { globalThis.fetch = previousFetch }
}))

test('closure inputs unreadable when the fence is recorded and when it is checked: the slot dispatches', async () => fixture(async f => {
  const ticket = await f.ticket()
  await f.kv.put('trading:config', JSON.stringify({ l4Distribution: { artifact: { model_checksum: 'm'.repeat(64) } } }))
  // The head plan cannot be read at either time, so the recorded and the re-checked failure are the same.
  await f.paper.prepare('DROP TABLE l4_portfolio_head_v1').run()
  const receipt = { schema_version: 'l4-daily-plan-closure-v1', signal_date: day, plan_id: 'plan-1',
    model_checksum: 'm'.repeat(64), legacy_oof_maturity_requested: false, training_dispatched: false }
  const response = await f.post({ task: 'active8-oof-daily', status: 'success', run_date: day, run_id: 'oof-run',
    attempt_id: 'exec-10', scheduler_ticket_id: ticket.ticket_id, scheduler_run_id: ticket.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: receipt }) })
  assert.equal(response.status, 200)
  assert.match((await f.row(ticket.ticket_id)).last_error, /^new_l4_daily_closure_unverified:.*l4_portfolio_head_v1/)
  const fence = await f.kv.get(active8DailyClosureFenceKey(day), 'json')
  assert.equal(fence.closure_inputs, null)
  const previousFetch = globalThis.fetch
  let dispatches = 0
  globalThis.fetch = async () => { dispatches++; return Response.json({ status: 'spawned' }) }
  f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
  try {
    await runActive8OofLifecycle(f.env, day, 'daily')
    assert.equal(dispatches, 1, 'unknown inputs cannot prove a re-run would fail the same way')
  } finally { globalThis.fetch = previousFetch }
}))

test('a ready dataset snapshot queues the exact Active-8 child continuation', async () => fixture(async f => {
  const snapshotId = `backtest_dataset:${day}:fixture`
  await f.learning.prepare(`INSERT INTO dataset_snapshots VALUES(?,?,'backtest_dataset','compute','ready')`).bind(snapshotId, day).run()
  const response = await f.post({ task: 'dataset-snapshot-export', status: 'success', run_date: day, run_id: 'snapshot-run',
    summary: `run_id=snapshot-run backtest=${snapshotId} rows=1` })
  assert.equal(response.status, 200, await response.text())
  assert.equal(f.queued.length, 1)
  const message = f.queued[0].message
  assert.equal(message.type, 'active8_oof_after_snapshot')
  assert.equal(message.active8SnapshotId, snapshotId)
  const child = await f.row(message.schedulerTicketId)
  assert.equal(child.task, 'active8-oof-daily')
  assert.equal(child.run_id, message.runId)
  assert.equal(JSON.parse(child.metadata_json).active8_callback_run_id, `active8-oof-daily:${day}:resolve-after-prep`)
}))
