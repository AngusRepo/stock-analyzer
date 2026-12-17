import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { active8OofContinuationDelay } from './active8OofContinuationPolicy'
import { active8DailyClosureFenceKey, active8DailyClosureVerifiedKey } from './active8DailyClosureFence'
import { buildAdminGcpTriggerTaskMap } from './adminTriggerGcpTasks'
import { runActive8OofLifecycle } from './controllerResearchWorkflows'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { classifySchedulerRunSummary } from './schedulerRunLogger'
import { admitSchedulerExecutionTicket, schedulerDeliveryIdentity, updateSchedulerExecutionTicket } from './schedulerExecutionTickets'
import { domainSchemaStatements } from './domainSchemaReplay.testSupport'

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
    for (const stmt of domainSchemaStatements('paper')) {
      await paper.prepare(stmt).run()
    }
    await paper.prepare('INSERT OR IGNORE INTO l4_portfolio_head_v1(account_id,plan_id) VALUES(1,NULL)').run()
    for (const [db, file] of [[ops, 'domain-migrations/ops/0011_scheduler_execution_tickets.sql'],
      [learning, 'migrations/0102_active8_oof_freshness_sla.sql']] as const) {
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
    let ticketSeq = 0
    const ticket = async (task = 'active8-oof-daily') => {
      const seq = String(ticketSeq++).padStart(2, '0')
      const admitted = await admitSchedulerExecutionTicket(ops as any, {
        identity: schedulerDeliveryIdentity(new Headers({
          'X-CloudScheduler-JobName': 'projects/local/locations/asia-east1/jobs/active8-oof-daily-watchdog',
          'X-CloudScheduler-ScheduleTime': `${day}T18:25:${seq}Z`,
        })), task, requestedRunDate: day, proposedRunId: `${task}:${day}:watchdog:${seq}` })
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

async function seedVerifiedNativeL4Closure(f: any, signalDate = day) {
  const hex = (c: string) => c.repeat(64)
  const model = hex('b')
  const planId = hex('3')
  const snapshotId = hex('c')
  const l3 = { artifact_id: 'l3-A', cohort_id: 'cohort-A', payload_checksum: hex('d'), base_artifact_set_checksum: hex('e') }
  const plan = {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', parent_plan_id: null, plan_id: planId,
    signal_date: signalDate, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    policy_identity: hex('a'), model_checksum: model, account_id: 1, nav_at_decision: 1e6, l3_identity: l3,
    weights: { A: 0.3, B: 0.2, C: 0 },
    targets: {
      A: { weight: 0.3, current_weight: 0.1, locked: false, expected_return_gross: 0.02 },
      B: { weight: 0.2, current_weight: 0, locked: false, expected_return_gross: -0.001 },
      C: { weight: 0, current_weight: 0.1, locked: false, expected_return_gross: -0.02 },
    },
    constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 2 },
    proof: { within_tolerance: true, absolute_objective_gap: 1e-10, tolerance: 1e-8, evaluated_candidate_count: 3, preselection: false },
    prediction_coverage: { available: 3, candidate_count: 3, unavailable: {} },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  await f.ops.prepare(`CREATE TABLE IF NOT EXISTS daily_recommendations(date TEXT,symbol TEXT,alpha_allocation TEXT,has_buy_signal INTEGER,eligible_for_pending_buy INTEGER)`).run()
  await f.learning.prepare(`CREATE TABLE IF NOT EXISTS paired_nav_frozen_manifests_v1(snapshot_id TEXT PRIMARY KEY)`).run()
  await f.learning.prepare(`CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)`).run()
  await f.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').bind(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum).run()
  await f.paper.prepare('INSERT OR REPLACE INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)')
    .bind(planId, signalDate, plan.policy_identity, snapshotId, JSON.stringify(plan)).run()
  await f.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').bind(planId).run()
  await f.learning.prepare('INSERT OR IGNORE INTO paired_nav_frozen_manifests_v1 VALUES(?)').bind(snapshotId).run()
  for (const symbol of ['A', 'B', 'C']) {
    await f.ops.prepare('INSERT INTO daily_recommendations VALUES(?,?,?,0,0)').bind(signalDate, symbol, JSON.stringify({ expected_return_owner: 'l4_distribution', plan_id: planId })).run()
  }
  f.env.CORE_DB = f.ops
  f.env.MULTI_D1_ACTIVE_DOMAINS = 'ops,learning,paper,core'
  const valReceipt = {
    schema_version: 'l4-paper-acceptance-v1', feature_schema: L4_FEATURE_SCHEMA,
    checks: Object.fromEntries([...L4_ACCEPTANCE_CHECKS, 'native_l3_baseline_preserved', 'incremental_comparison_contract'].map(k => [k, true])),
    model_checksum: model, acceptance_mode: 'paper_experiment', efficacy_status: 'unproven',
    experiment_authorization: { approved: true, scope: 'paper', model_checksum: model, source_reference: 'synthetic-test-only' },
  }
  await f.kv.put('trading:config', JSON.stringify({
    l4Distribution: {
      scope: 'paper',
      artifact: {
        schema_version: 'l4-distribution-v1', feature_schema: L4_FEATURE_SCHEMA, model_checksum: model, l3_identity: l3,
        release: {
          scope: 'paper', decision: 'PASS', model_checksum: model, acceptance_mode: 'paper_experiment', efficacy_status: 'unproven',
          validation_receipt: valReceipt, validation_receipt_checksum: hex('f'),
        },
      },
    },
  }))
  const closureReceipt = {
    schema_version: 'l4-daily-plan-closure-v1', signal_date: signalDate, plan_id: planId,
    model_checksum: model, legacy_oof_maturity_requested: false, training_dispatched: false, promoted: false,
  }
  return { closureReceipt, planId, model, l3 }
}

test('#743 T1: verified+success+refreshed writes receipt; unverified, transient, refreshed_with_exclusions, and readiness failure do not', async () => fixture(async f => {
  const { closureReceipt } = await seedVerifiedNativeL4Closure(f, day)
  const forwardRefreshed = { status: 'refreshed', latest_observed_signal_date: day, latest_mature_evaluation_date: '2026-11-18' }

  // 1) refreshed_with_exclusions -> must NOT write verified receipt
  const tExcl = await f.ticket()
  const rExcl = await f.post({
    task: 'active8-oof-daily', status: 'success', run_date: day, run_id: `active8-oof-daily:${day}:resolve-after-prep`,
    attempt_id: 'exec-excl', scheduler_ticket_id: tExcl.ticket_id, scheduler_run_id: tExcl.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: closureReceipt,
      forward_learning_data: { ...forwardRefreshed, status: 'refreshed_with_exclusions' } }),
  })
  assert.equal(rExcl.status, 200)
  assert.equal((await rExcl.json() as any).status, 'success')
  assert.equal(await f.kv.get(active8DailyClosureVerifiedKey(day)), null, 'refreshed_with_exclusions must not write verified receipt')

  // 2) unverified closure -> must NOT write verified receipt
  const tUnv = await f.ticket()
  const rUnv = await f.post({
    task: 'active8-oof-daily', status: 'success', run_date: day, run_id: `active8-oof-daily:${day}:resolve-after-prep`,
    attempt_id: 'exec-unv', scheduler_ticket_id: tUnv.ticket_id, scheduler_run_id: tUnv.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: { ...closureReceipt, plan_id: '0'.repeat(64) }, forward_learning_data: forwardRefreshed }),
  })
  assert.equal(rUnv.status, 200)
  assert.equal((await rUnv.json() as any).status, 'error')
  assert.equal(await f.kv.get(active8DailyClosureVerifiedKey(day)), null, 'unverified closure must not write verified receipt')

  // 3) transient verification error -> must NOT write verified receipt
  const origPaper = f.env.PAPER_DB
  f.env.PAPER_DB = { prepare: () => ({ bind() { return this }, first: async () => { throw new Error('D1_ERROR: D1 DB is overloaded.') }, all: async () => { throw new Error('D1_ERROR: D1 DB is overloaded.') } }) }
  const tTrans = await f.ticket()
  const rTrans = await f.post({
    task: 'active8-oof-daily', status: 'success', run_date: day, run_id: `active8-oof-daily:${day}:resolve-after-prep`,
    attempt_id: 'exec-trans', scheduler_ticket_id: tTrans.ticket_id, scheduler_run_id: tTrans.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: closureReceipt, forward_learning_data: forwardRefreshed }),
  })
  f.env.PAPER_DB = origPaper
  assert.equal(rTrans.status, 200)
  assert.equal((await rTrans.json() as any).status, 'triggered')
  assert.equal(await f.kv.get(active8DailyClosureVerifiedKey(day)), null, 'transient verification must not write verified receipt')

  // 4) allocator readiness failure -> must NOT write verified receipt
  const origKv = f.env.KV
  f.env.KV = {
    get: (k: string, t?: any) => origKv.get(k, t),
    delete: (k: string) => origKv.delete(k),
    list: (o?: any) => origKv.list(o),
    put: async (k: string, v: string, o?: any) => {
      if (k === `scheduler:run:allocator-ev-readiness:${day}` && JSON.parse(v).status === 'success') {
        throw new Error('simulated_readiness_write_failure')
      }
      return origKv.put(k, v, o)
    },
  }
  const tReadyFail = await f.ticket()
  const rReadyFail = await f.post({
    task: 'active8-oof-daily', status: 'success', run_date: day, run_id: `active8-oof-daily:${day}:resolve-after-prep`,
    attempt_id: 'exec-rfail', scheduler_ticket_id: tReadyFail.ticket_id, scheduler_run_id: tReadyFail.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: closureReceipt, forward_learning_data: forwardRefreshed }),
  })
  f.env.KV = origKv
  assert.equal(rReadyFail.status, 200)
  assert.equal((await rReadyFail.json() as any).status, 'triggered')
  assert.equal(await f.kv.get(active8DailyClosureVerifiedKey(day)), null, 'readiness failure must not write verified receipt')

  // 5) verified + success + refreshed + readiness ok -> writes verified receipt
  const tOk = await f.ticket()
  const rOk = await f.post({
    task: 'active8-oof-daily', status: 'success', run_date: day, run_id: `active8-oof-daily:${day}:resolve-after-prep`,
    attempt_id: 'exec-ok', scheduler_ticket_id: tOk.ticket_id, scheduler_run_id: tOk.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: closureReceipt, forward_learning_data: forwardRefreshed }),
  })
  assert.equal(rOk.status, 200)
  assert.equal((await rOk.json() as any).status, 'success')
  const stored = await f.kv.get(active8DailyClosureVerifiedKey(day), 'json') as any
  assert.equal(stored.schema_version, 'active8-daily-closure-verified-v1')
  assert.equal(stored.business_date, day)
  assert.equal(stored.forward_status, 'refreshed')
  assert.equal(stored.forward_observed, day)
  assert.equal(stored.forward_mature, '2026-11-18')
  assert.equal(stored.attempt_id, 'exec-ok')
  assert.equal(stored.scheduler_ticket_id, tOk.ticket_id)
  assert.deepEqual(stored.receipt, closureReceipt)
}))

test('#743 T2/T3/T6: verified receipt reuses with 0 controller dispatches; re-check fail/transient/KV error dispatches; force=1 is admin manual only', async () => fixture(async f => {
  const { closureReceipt } = await seedVerifiedNativeL4Closure(f, day)
  const forwardRefreshed = { status: 'refreshed', latest_observed_signal_date: day, latest_mature_evaluation_date: '2026-11-18' }
  const tOk = await f.ticket()
  const rOk = await f.post({
    task: 'active8-oof-daily', status: 'success', run_date: day, run_id: `active8-oof-daily:${day}:resolve-after-prep`,
    attempt_id: 'wqdmq', scheduler_ticket_id: tOk.ticket_id, scheduler_run_id: tOk.run_id,
    metadata: metadata({ cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', native_l4_daily_closure: closureReceipt, forward_learning_data: forwardRefreshed }),
  })
  assert.equal((await rOk.json() as any).status, 'success')

  const previousFetch = globalThis.fetch
  let dispatches = 0
  globalThis.fetch = async () => { dispatches++; return Response.json({ status: 'spawned' }) }
  f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
  try {
    // T2: verified receipt + live re-check passes -> 0 dispatches, success summary with reuse evidence
    const reused = await runActive8OofLifecycle(f.env, day, 'daily')
    assert.equal(dispatches, 0, 'T2: verified receipt must not dispatch Cloud Run')
    assert.equal(classifySchedulerRunSummary(reused), 'success')
    assert.match(reused, /\bstatus=native_l4_daily_accounted\b/)
    assert.match(reused, /\bevidence=reused_verified_daily_closure\b/)
    assert.match(reused, /\bsource_attempt=wqdmq\b/)
    assert.match(reused, /\bjob_dispatched=false\b/)

    // T6: force=1 ignored on scheduler & queue; honored ONLY on manual admin trigger
    const queueIgnored = await runActive8OofLifecycle(f.env, day, 'daily', { force: true, manualTrigger: true, continuationAttempt: 1 })
    assert.equal(dispatches, 0, 'T6: queue continuation must ignore force=1')
    assert.match(queueIgnored, /\bevidence=reused_verified_daily_closure\b/)

    const schedulerC = { env: f.env, req: { query: (k: string) => k === 'date' ? day : k === 'force' ? '1' : undefined, header: (h: string) => h === 'X-CloudScheduler-JobName' ? 'projects/p/locations/l/jobs/active8-oof-daily-watchdog' : undefined } }
    const schedSummary = await buildAdminGcpTriggerTaskMap(schedulerC, {} as any, { businessDate: day })['active8-oof-daily']()
    assert.equal(dispatches, 0, 'T6: Cloud Scheduler header must ignore force=1')
    assert.match(schedSummary, /\bevidence=reused_verified_daily_closure\b/)

    const manualC = { env: f.env, req: { query: (k: string) => k === 'date' ? day : k === 'force' ? '1' : undefined, header: () => undefined } }
    const manualSummary = await buildAdminGcpTriggerTaskMap(manualC, {} as any, { businessDate: day })['active8-oof-daily']()
    assert.equal(dispatches, 1, 'T6: manual admin force=1 must dispatch')
    assert.match(manualSummary, /\bforced_redispatch=1\b/)

    // T3a: KV read throws -> fail-open to dispatch
    const origKv = f.env.KV
    f.env.KV = {
      get: (k: string, t?: any) => k === active8DailyClosureVerifiedKey(day) ? Promise.reject(new Error('KV 503')) : origKv.get(k, t),
      put: origKv.put.bind(origKv), delete: origKv.delete.bind(origKv), list: origKv.list.bind(origKv),
    }
    await runActive8OofLifecycle(f.env, day, 'daily')
    f.env.KV = origKv
    assert.equal(dispatches, 2, 'T3a: unreadable verified KV must dispatch')

    // T3b: re-verification hits transient D1 error -> fail-open to dispatch
    const origCore = f.env.CORE_DB
    f.env.CORE_DB = { prepare: () => ({ bind() { return this }, all: async () => { throw new Error('D1_ERROR: D1 DB is overloaded.') }, first: async () => { throw new Error('D1_ERROR: D1 DB is overloaded.') } }) }
    await runActive8OofLifecycle(f.env, day, 'daily')
    f.env.CORE_DB = origCore
    assert.equal(dispatches, 3, 'T3b: transient re-verification must dispatch')

    // T3c: re-verification fails (recommendations deleted) -> fail-open to dispatch
    await f.ops.prepare('DELETE FROM daily_recommendations WHERE date=?').bind(day).run()
    await runActive8OofLifecycle(f.env, day, 'daily')
    assert.equal(dispatches, 4, 'T3c: failed re-verification must dispatch')
  } finally {
    globalThis.fetch = previousFetch
  }
}))
