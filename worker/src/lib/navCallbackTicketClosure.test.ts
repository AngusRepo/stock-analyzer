import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import worker from '../index'
import { processUpdateBatch } from './updateOrchestrator'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { processActive8AfterDatasetSnapshot, settleActive8SnapshotContinuationTicket } from './active8SnapshotReadyContinuation'
import { admitSchedulerExecutionTicket, admitSchedulerChildTicket, schedulerDeliveryIdentity,
  updateSchedulerExecutionTicket } from './schedulerExecutionTickets'

// Only the upstream stage summaries are fixture inputs. Ticket admissions,
// callback handling, CAS settlement, root closure and KV logging are original.
// No NAV verdict, model promotion, production I/O or return claim is involved.
async function fixture(run: (value: any) => Promise<void>) {
  const mf = createLocalBindings({ d1Databases: ['OPS', 'LEARNING'], kvNamespaces: ['NAV'] })
  try {
    const ops = await mf.getD1Database('OPS')
    const learning = await mf.getD1Database('LEARNING')
    const kv = await mf.getKVNamespace('NAV')
    for (const [db, file] of [[ops, 'domain-migrations/ops/0011_scheduler_execution_tickets.sql'],
      [learning, 'migrations/0102_active8_oof_freshness_sla.sql']] as const) {
      for (const sql of fs.readFileSync(file, 'utf8').replace(/^--.*$/gm, '').split(';').map(s => s.trim()).filter(Boolean)) {
        await db.prepare(sql).run()
      }
    }
    await ops.prepare(`CREATE TABLE pipeline_stage_runs (business_date TEXT,stage TEXT,canonical_run_id TEXT,
      status TEXT,cursor_key TEXT,PRIMARY KEY(business_date,stage))`).run()
    await ops.prepare('ALTER TABLE pipeline_stage_runs ADD COLUMN last_error TEXT').run()
    await ops.prepare(`CREATE TABLE strategy_learning_runs (business_date TEXT PRIMARY KEY,canonical_run_id TEXT,
      producer_run_id TEXT,status TEXT,expected_candidates INTEGER,processed_candidates INTEGER,
      expected_decision_rows INTEGER,persisted_decision_rows INTEGER,production_authority_intent INTEGER,
      policy_closure_status TEXT,policy_closure_reason TEXT,completed_at TEXT)`).run()
    await learning.prepare(`CREATE TABLE dataset_snapshots (snapshot_id TEXT,business_date TEXT,
      kind TEXT,access_tier TEXT,status TEXT)`).run()
    const day = '2026-09-09'
    const canonical = `pipeline:${day}:fixture`
    await learning.prepare(`INSERT INTO dataset_snapshots VALUES('fixture-snapshot',?,
      'backtest_dataset','compute','ready')`).bind(day).run()
    for (const stage of ['pipeline_execution', 'post_pipeline_chain', 'verify_v2', 'screener_v2', 'post_verify_chain']) {
      await ops.prepare('INSERT INTO pipeline_stage_runs (business_date,stage,canonical_run_id,status,cursor_key) VALUES(?,?,?,?,?)')
        .bind(day, stage, canonical, 'success', stage === 'screener_v2' ? 'fixture-screener' : null).run()
    }
    await ops.prepare(`INSERT INTO strategy_learning_runs VALUES(?,?,?,'success',1,1,1,1,0,'evidence_only',NULL,CURRENT_TIMESTAMP)`)
      .bind(day, canonical, 'fixture-screener').run()
    const admitted = await admitSchedulerExecutionTicket(ops as any, {
      identity: schedulerDeliveryIdentity(new Headers({
        'X-CloudScheduler-JobName': 'projects/local/locations/asia-east1/jobs/evening-chain',
        'X-CloudScheduler-ScheduleTime': `${day}T13:00:00Z`,
      })), task: 'evening-chain', requestedRunDate: day, proposedRunId: `evening-chain:${day}` })
    const root = admitted.ticket
    await updateSchedulerExecutionTicket(ops as any, { ticketId: root.ticket_id, runId: root.run_id,
      status: 'triggered', authority: 'scheduler_http', summary: 'fixture stages pending child' })
    const snapshot = await admitSchedulerChildTicket(ops as any, { rootTicketId: root.ticket_id,
      parentTicketId: root.ticket_id, childKey: 'snapshot', task: 'dataset-snapshot-export', businessDate: day,
      runId: `${canonical}:snapshot`, metadata: { origin: 'dataset_snapshot_ready', snapshot_id: 'fixture-snapshot' } })
    await updateSchedulerExecutionTicket(ops as any, { ticketId: snapshot.ticket_id, runId: snapshot.run_id,
      status: 'success', authority: 'logical_child', summary: 'fixture snapshot ready' })
    const callbackRunId = `active8-oof-daily:${day}:resolve-after-prep`
    const child = await admitSchedulerChildTicket(ops as any, { rootTicketId: root.ticket_id,
      parentTicketId: snapshot.ticket_id, childKey: 'active8', task: 'active8-oof-daily', businessDate: day,
      runId: `${snapshot.run_id}:active8`, metadata: { origin: 'dataset_snapshot_ready',
        snapshot_id: 'fixture-snapshot', snapshot_run_id: snapshot.run_id,
        active8_callback_run_id: callbackRunId } })
    const env = { DB: ops, OPS_DB: ops, LEARNING_DB: learning, KV: kv,
      MULTI_D1_ACTIVE_DOMAINS: 'ops,learning', MULTI_D1_STRICT: 'true',
      STOCKVISION_AUTH_TOKEN: 'isolated-nav-token', UPDATE_QUEUE: {
        send: async () => { throw new Error('terminal callback cannot queue') },
      } } as any
    const row = async (id: string) => ops.prepare('SELECT * FROM scheduler_execution_tickets_v1 WHERE ticket_id=?').bind(id).first()
    const settle = (status: 'success' | 'error' | 'skipped', runId = callbackRunId) =>
      settleActive8SnapshotContinuationTicket(env, { businessDate: day, callbackRunId: runId,
        status, summary: `fixture terminal ${status}`, error: status === 'error' ? 'nav_failed' : undefined })
    const terminalChild = (status: 'success' | 'error') => updateSchedulerExecutionTicket(ops as any, {
      ticketId: child.ticket_id, runId: child.run_id, status, authority: 'scheduler_http', summary: `fixture ${status}` })
    const postError = (ctx?: any) => adminControlRoutes.request('https://local.test/api/admin/cron-callback', {
      method: 'POST', headers: { Authorization: 'Bearer isolated-nav-token', 'Content-Type': 'application/json' },
      body: JSON.stringify({ task: 'active8-oof-daily', status: 'error', run_date: day, run_id: callbackRunId,
        attempt_id: 'fixture-exhausted', scheduler_ticket_id: child.ticket_id, scheduler_run_id: child.run_id,
        summary: 'NAV incomplete', error: 'paired_nav_daily_closure_incomplete',
        metadata: { cadence: 'daily', lifecycle_status: 'pending', continuation_attempt: 12,
          continuation_max_attempts: 12, nav_retry_required: true } }),
    }, env, ctx)
    await run({ ops, learning, kv, env, day, canonical, root, snapshot, callbackRunId, child, row, settle, terminalChild, postError })
  } finally { await mf.dispose() }
}

for (const status of ['success', 'error'] as const) {
  test(`matching already-${status} child must finish its pending root`, async () => fixture(async f => {
    await f.terminalChild(status)
    const childBefore = await f.row(f.child.ticket_id)
    assert.equal(await f.settle(status), true)
    assert.deepEqual(await f.row(f.child.ticket_id), childBefore, 'replay must not rewrite terminal child')
    assert.equal((await f.row(f.root.ticket_id)).status, status)
    assert.equal((await f.kv.get(`scheduler:run:evening-chain:${f.day}`, 'json')).status, status)
    assert.equal(await f.settle(status), true, 'repeated root/log reconciliation remains possible')
    assert.equal((await f.kv.get(`scheduler:run:evening-chain:${f.day}`, 'json')).run_id, f.canonical,
      'root replay must preserve the canonical pipeline run, not substitute the callback run')
  }))
}

test('actual callback ticket pre-settlement must not skip root error closure', async () => fixture(async f => {
  const response = await f.postError()
  assert.equal(response.status, 200, await response.text())
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
  assert.equal((await f.row(f.root.ticket_id)).status, 'error')
}))

// The OOF job posts once (--max-retries=0): a non-200 would fail its execution and lock the date in the
// controller's daily dispatch guard. A settlement failure is acknowledged and retried by the update queue.
test('child commit then root write failure is acknowledged and settled by the queued retry', async () => fixture(async f => {
  const queued: any[] = []
  f.env.UPDATE_QUEUE.send = async (message: any, options: any) => { queued.push({ message, options }) }
  await f.ops.prepare(`CREATE TRIGGER fixture_root_write_down BEFORE UPDATE ON scheduler_execution_tickets_v1
    WHEN OLD.task='evening-chain' BEGIN SELECT RAISE(ABORT,'fixture_root_write_down'); END`).run()
  const failed = await f.postError()
  assert.equal(failed.status, 200)
  assert.equal((await failed.json() as any).ticket_settlement, 'queued')
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
  assert.equal((await f.row(f.root.ticket_id)).status, 'triggered')
  assert.equal(queued.length, 1)
  assert.equal(queued[0].message.type, 'active8_callback_settlement')
  assert.equal(queued[0].options.delaySeconds, 30)
  assert.match(JSON.parse(await f.kv.get(`scheduler:run:active8-oof-daily:${f.day}`)).summary, /ticket_settlement=queued/)
  const delivery = JSON.parse(JSON.stringify(queued[0].message))
  await assert.rejects(processUpdateBatch(delivery, f.env, {} as any), /fixture_root_write_down/,
    'a still-failing settlement throws so the queue redelivers it')
  // Through the real queue handler: every failed delivery is retried; the one that exhausts max_retries=8
  // (attempt 9, next stop the consumer-less DLQ) reports the open ticket to the operator, once.
  const alerts = await captureOperatorAlerts(f, async ({ alerts, release }) => {
    release()
    // [attempt, alerts after it]: silent before the last delivery, one alert on it, deduplicated after.
    for (const [attempts, expected] of [[7, 0], [8, 0], [9, 1], [9, 1]]) {
      assert.deepEqual(await deliverSettlement(f, delivery, attempts), ['retry'], `attempt ${attempts}`)
      assert.equal(alerts.length, expected, `alerts after attempt ${attempts}`)
    }
  })
  assert.equal(alerts.length, 1)
  assert.match(alerts[0], /Active-8 ticket settlement dead_lettered \(`active8-oof-daily`\)/)
  assert.match(alerts[0], /fixture_root_write_down.*; attempts=9/)
  await f.ops.prepare('DROP TRIGGER fixture_root_write_down').run()
  await processUpdateBatch(delivery, f.env, {} as any)
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
  assert.equal((await f.row(f.root.ticket_id)).status, 'error')
}))

test('a settlement the queue also refuses is still acknowledged and marked unsettled', async () => fixture(async f => {
  await f.ops.prepare(`CREATE TRIGGER fixture_root_write_down BEFORE UPDATE ON scheduler_execution_tickets_v1
    WHEN OLD.task='evening-chain' BEGIN SELECT RAISE(ABORT,'fixture_root_write_down'); END`).run()
  const refused: any[] = []
  f.env.UPDATE_QUEUE.send = async (message: any) => { refused.push(message); throw new Error('fixture_queue_unavailable') }
  const alerts = await captureOperatorAlerts(f, async ({ alerts, ctx, release, drain }) => {
    // The job's one POST has a 15 s budget: the callback answers while the alert is still in flight.
    const failed = await Promise.race([f.postError(ctx),
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error('callback waited for the operator alert')), 2000))])
    assert.equal(failed.status, 200)
    assert.equal((await failed.json() as any).ticket_settlement, 'unsettled')
    assert.match(JSON.parse(await f.kv.get(`scheduler:run:active8-oof-daily:${f.day}`)).summary, /ticket_settlement=unsettled/)
    assert.equal(alerts.length, 0, 'the alert is still waiting on its channel')
    release(); await drain()
    assert.equal(alerts.length, 1)
    assert.equal((await f.postError(ctx)).status, 200, 'a replayed callback is still acknowledged')
    await drain()
    assert.equal(alerts.length, 1, 'the open ticket reaches the operator once per outcome')
    // The same ticket later dead-lettered (a queued copy exhausting its deliveries) is a second outcome.
    assert.equal(refused[0]?.type, 'active8_callback_settlement')
    assert.deepEqual(await deliverSettlement(f, refused[0], 9), ['retry'])
    assert.equal(alerts.length, 2)
  })
  assert.match(alerts[0], /Active-8 ticket settlement unsettled \(`active8-oof-daily`\)/)
  assert.match(alerts[0], /stays open/)
  assert.match(alerts[1], /Active-8 ticket settlement dead_lettered \(`active8-oof-daily`\)/)
}))

/** One delivery through the real queue handler; returns its ack/retry calls. */
async function deliverSettlement(f: any, body: any, attempts: number): Promise<string[]> {
  const calls: string[] = []
  await worker.queue({ messages: [{ id: `m-${attempts}`, attempts, body: JSON.parse(JSON.stringify(body)),
    ack: () => { calls.push('ack') }, retry: () => { calls.push('retry') } }] } as any, f.env, {} as any)
  return calls
}

/**
 * Operator alerts through the existing scheduler-failure sender (Discord channel in this fixture). The
 * webhook is held until release(); ctx collects waitUntil work, and drain() awaits it.
 */
async function captureOperatorAlerts(f: any, run: (h: { alerts: string[]; ctx: any; release: () => void;
  drain: () => Promise<void> }) => Promise<void>): Promise<string[]> {
  const alerts: string[] = []
  const pending: Promise<unknown>[] = []
  let release = () => {}
  const held = new Promise<void>(resolve => { release = resolve })
  const previous = globalThis.fetch
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.invalid/fixture-webhook'
  globalThis.fetch = (async (url: any, init?: any) => {
    if (String(url) !== f.env.DISCORD_WEBHOOK_URL) throw new Error(`unexpected fetch ${url}`)
    await held
    alerts.push(JSON.parse(String(init?.body)).content)
    return new Response(null, { status: 204 })
  }) as typeof fetch
  const ctx = { waitUntil: (task: Promise<unknown>) => { pending.push(task) }, passThroughOnException() {} }
  const drain = async () => { while (pending.length) await pending.shift() }
  try { await run({ alerts, ctx, release: () => release(), drain }) } finally {
    release(); await drain(); globalThis.fetch = previous; delete f.env.DISCORD_WEBHOOK_URL
  }
  return alerts
}

test('wrong callback identity or conflicting terminal result cannot close the root', async () => fixture(async f => {
  await f.terminalChild('error')
  const before = await f.row(f.root.ticket_id)
  assert.equal(await f.settle('error', 'old-run'), false)
  assert.equal(await f.settle('success'), false)
  assert.deepEqual(await f.row(f.root.ticket_id), before)
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
}))

test('verified later native L4 plan can satisfy a stale snapshot continuation with its own source receipt', async () => fixture(async f => {
  await updateSchedulerExecutionTicket(f.ops, { ticketId: f.child.ticket_id, runId: f.child.run_id,
    status: 'triggered', authority: 'durable_queue', summary: 'original compute dispatched' })
  const source = await admitSchedulerExecutionTicket(f.ops, {
    identity: schedulerDeliveryIdentity(new Headers({
      'X-CloudScheduler-JobName': 'projects/local/locations/asia-east1/jobs/active8-oof-daily-watchdog',
      'X-CloudScheduler-ScheduleTime': `${f.day}T23:25:00Z`,
    })), task: 'active8-oof-daily', requestedRunDate: f.day,
    proposedRunId: 'later-physical-active8-run',
  })
  const summary = `run_id=${f.callbackRunId} status=native_l4_daily_accounted completion_scope=verified_formal_paper_plan`
  await updateSchedulerExecutionTicket(f.ops, { ticketId: source.ticket.ticket_id, runId: source.ticket.run_id,
    status: 'success', authority: 'scheduler_http', summary })
  await f.ops.prepare("UPDATE scheduler_execution_tickets_v1 SET completed_at=datetime('now','+1 second') WHERE ticket_id=?")
    .bind(source.ticket.ticket_id).run()
  const input = { businessDate: f.day, callbackRunId: f.callbackRunId,
    schedulerTicketId: source.ticket.ticket_id, schedulerRunId: source.ticket.run_id,
    status: 'success' as const, summary }
  assert.equal(await settleActive8SnapshotContinuationTicket(f.env, {
    ...input, verifiedNativeL4Closure: true,
  }), false, 'a recent child may still have an active original attempt')
  await f.ops.prepare("UPDATE scheduler_execution_tickets_v1 SET updated_at=datetime('now','-2 hours') WHERE ticket_id=?")
    .bind(f.child.ticket_id).run()
  assert.equal(await settleActive8SnapshotContinuationTicket(f.env, input), false,
    'unverified callback must not bridge ticket identities')
  assert.equal((await f.row(f.child.ticket_id)).status, 'triggered')
  assert.equal(await settleActive8SnapshotContinuationTicket(f.env, {
    ...input, callbackRunId: 'different-callback', verifiedNativeL4Closure: true,
  }), false, 'the source callback identity must match the logical child')
  await f.learning.prepare("UPDATE dataset_snapshots SET status='pending' WHERE snapshot_id='fixture-snapshot'").run()
  await assert.rejects(settleActive8SnapshotContinuationTicket(f.env, {
    ...input, verifiedNativeL4Closure: true,
  }), /active8_snapshot_ready_receipt_missing/)
  assert.equal((await f.row(f.child.ticket_id)).status, 'triggered')
  await f.learning.prepare("UPDATE dataset_snapshots SET status='ready' WHERE snapshot_id='fixture-snapshot'").run()
  assert.equal(await settleActive8SnapshotContinuationTicket(f.env, {
    ...input, verifiedNativeL4Closure: true,
  }), true)
  const settled = await f.row(f.child.ticket_id)
  assert.equal(settled.status, 'success')
  assert.match(settled.last_summary, new RegExp(source.ticket.ticket_id))
  assert.equal((await f.row(f.root.ticket_id)).status, 'success')
  assert.equal((await f.kv.get(`scheduler:run:evening-chain:${f.day}`, 'json')).status, 'success')
}))

test('root D1 commit without KV projection is queued and its log replayed', async () => fixture(async f => {
  const originalKv = f.env.KV
  f.env.KV = {
    get: (...args: any[]) => originalKv.get(...args),
    put: (key: string, ...args: any[]) => {
      if (key.startsWith('scheduler:run:evening-chain:') || key.startsWith('cron:log:evening-chain:')) {
        throw new Error('fixture_root_kv_unavailable')
      }
      return originalKv.put(key, ...args)
    },
  }
  const queued: any[] = []
  f.env.UPDATE_QUEUE.send = async (message: any) => { queued.push(message) }
  const failed = await f.postError()
  assert.equal(failed.status, 200, 'the job result is acknowledged; the root projection is retried by the queue')
  assert.equal((await failed.json() as any).ticket_settlement, 'queued')
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
  assert.equal((await f.row(f.root.ticket_id)).status, 'error', 'durable commit is preserved')
  assert.equal(await originalKv.get(`scheduler:run:evening-chain:${f.day}`, 'json'), null)
  f.env.KV = originalKv
  await processUpdateBatch(queued[0], f.env, {} as any)
  const log = await originalKv.get(`scheduler:run:evening-chain:${f.day}`, 'json')
  assert.equal(log.status, 'error')
  assert.equal(log.run_id, f.canonical)
}))

test('continuation verifies the original ticket date, task and run before dispatch', async () => fixture(async f => {
  const originalFetch = globalThis.fetch
  let calls = 0
  f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
  globalThis.fetch = async () => { calls++; return Response.json({ status: 'spawned' }) }
  const message = { type: 'active8_oof_continuation' as const, cursor: 0,
    triggerTime: f.day, oofCadence: 'daily' as const, oofContinuationAttempt: 1,
    schedulerTicketId: f.child.ticket_id, schedulerRunId: f.child.run_id }
  try {
    for (const wrong of [
      { schedulerTicketId: 'missing-ticket' },
      { schedulerRunId: 'other-run' },
      { triggerTime: '2026-09-08' },
      { schedulerTicketId: f.snapshot.ticket_id, schedulerRunId: f.snapshot.run_id },
      { oofCadence: 'weekly' as const },
    ]) {
      await assert.rejects(processUpdateBatch({ ...message, ...wrong }, f.env, {} as any),
        /active8_oof_continuation_scheduler_identity_mismatch/)
      assert.equal(calls, 0, 'mismatched ownership must not dispatch a durable job')
    }
    await processUpdateBatch(message, f.env, {} as any)
    assert.equal(calls, 1, 'the same admitted ticket can continue normally')
    assert.equal((await f.row(f.root.ticket_id)).status, 'triggered')
  } finally { globalThis.fetch = originalFetch }
}))

test('failed-day fence settles different watchdog owners as blocked without redispatch or false success', async () => fixture(async f => {
  const { active8DailyFailureFenceKey } = await import('./active8DailyFailureFence')
  await f.kv.put(active8DailyFailureFenceKey(f.day), JSON.stringify({
    schema_version: 'active8-daily-failure-fence-v1', business_date: f.day,
    status: 'blocked', reason: 'verified_cloud_run_terminal_failure',
    evidence_sha256: 'a'.repeat(64), failed_executions: ['active8-oof-materialize-timeout'] }))
  const previous = globalThis.fetch
  let calls = 0
  globalThis.fetch = async () => { calls++; throw new Error('must not dispatch') }
  f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
  try {
    for (const minute of ['25', '55']) {
      const admitted = await admitSchedulerExecutionTicket(f.ops as any, {
        identity: schedulerDeliveryIdentity(new Headers({
          'X-CloudScheduler-JobName': 'projects/local/locations/asia-east1/jobs/active8-oof-daily-watchdog',
          'X-CloudScheduler-ScheduleTime': `${f.day}T18:${minute}:00Z`, })),
        task: 'active8-oof-daily', requestedRunDate: f.day, proposedRunId: `watchdog-${minute}` })
      await updateSchedulerExecutionTicket(f.ops as any, { ticketId: admitted.ticket.ticket_id,
        runId: admitted.ticket.run_id, status: 'triggered', authority: 'scheduler_http' })
      await assert.rejects(updateSchedulerExecutionTicket(f.ops as any, { ticketId: admitted.ticket.ticket_id,
        runId: admitted.ticket.run_id, status: 'blocked', authority: 'scheduler_http' }), /transition rejected/)
      const message = { type: 'active8_oof_continuation' as const, cursor: 0, triggerTime: f.day,
        oofCadence: 'daily' as const, oofContinuationAttempt: 12,
        schedulerTicketId: admitted.ticket.ticket_id, schedulerRunId: admitted.ticket.run_id }
      await processUpdateBatch(message, f.env, {} as any)
      const settled = await f.row(admitted.ticket.ticket_id)
      assert.equal(settled.status, 'blocked')
      assert.match(settled.last_error, /verified_cloud_run_failure_requires_repair/)
      await processUpdateBatch(message, f.env, {} as any)
    }
    assert.equal(calls, 0)
    assert.equal((await f.row(f.root.ticket_id)).status, 'triggered', 'a circuit breaker cannot certify chain success')
  } finally { globalThis.fetch = previous }
}))

for (const status of ['pending', 'spawned']) {
  test(`snapshot child retains scheduler identity through ${status} controller dispatch`, async () => fixture(async f => {
    const sent: any[] = []
    const requests: any[] = []
    f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
    f.env.UPDATE_QUEUE.send = async (message: any, options: any) => { sent.push({ message, options }) }
    const oldFetch = globalThis.fetch
    globalThis.fetch = async (url, init) => {
      assert.equal(String(url), 'https://isolated-controller.test/walk_forward/oof/lifecycle')
      requests.push(JSON.parse(String(init?.body)))
      return Response.json({ status, reason: status === 'pending' ? 'materialization_job_active' : 'durable_job_dispatched',
        cohort_id: 'fixture-cohort' })
    }
    try {
      await processActive8AfterDatasetSnapshot({ type: 'active8_oof_after_snapshot', cursor: 0,
        triggerTime: f.day, runId: f.child.run_id, schedulerTicketId: f.child.ticket_id,
        active8SnapshotId: 'fixture-snapshot' }, f.env)
    } finally { globalThis.fetch = oldFetch }
    assert.equal(requests.length, 1)
    assert.equal(requests[0].scheduler_ticket_id, f.child.ticket_id)
    assert.equal(requests[0].scheduler_run_id, f.child.run_id)
    assert.equal((await f.row(f.child.ticket_id)).status, 'triggered')
    assert.equal((await f.row(f.root.ticket_id)).status, 'triggered')
    assert.equal(sent.length, status === 'pending' ? 1 : 0)
    if (status === 'pending') {
      assert.equal(sent[0].message.type, 'active8_oof_continuation')
      assert.equal(sent[0].message.schedulerTicketId, f.child.ticket_id)
      assert.equal(sent[0].message.schedulerRunId, f.child.run_id)
      assert.equal(sent[0].message.oofExpectedCohortId, 'fixture-cohort')
      assert.equal(sent[0].message.oofContinuationAttempt, 1)
      assert.equal(sent[0].options.delaySeconds, 300)
    }
  }))
}

test('callback for an older exact child cannot settle the newer same-day child', async () => fixture(async f => {
  const newer = await admitSchedulerChildTicket(f.ops, { rootTicketId: f.root.ticket_id,
    parentTicketId: f.snapshot.ticket_id, childKey: 'second-snapshot-child', task: 'active8-oof-daily',
    businessDate: f.day, runId: 'second-child-run', metadata: { origin: 'dataset_snapshot_ready',
      snapshot_run_id: f.snapshot.run_id, active8_callback_run_id: f.callbackRunId } })
  // Deterministic test ordering of same-day ticket deliveries, not market data.
  await f.ops.prepare("UPDATE scheduler_execution_tickets_v1 SET updated_at=datetime('now','+1 second') WHERE ticket_id=?")
    .bind(newer.ticket_id).run()
  const before = await f.row(newer.ticket_id)
  const oldBefore = await f.row(f.child.ticket_id)
  await assert.rejects(f.settle('error'), /active8_snapshot_callback_ticket_ambiguous/)
  assert.deepEqual(await f.row(newer.ticket_id), before)
  assert.deepEqual(await f.row(f.child.ticket_id), oldBefore)
  const response = await f.postError()
  assert.equal(response.status, 200, await response.text())
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
  assert.deepEqual(await f.row(newer.ticket_id), before, 'old callback must not settle the latest matching-day ticket')
  assert.equal((await f.row(f.root.ticket_id)).status, 'triggered')
}))

for (const missing of ['ticket', 'run']) {
  test(`incomplete callback ${missing} identity performs no settlement`, async () => fixture(async f => {
    const before = (await f.ops.prepare('SELECT * FROM scheduler_execution_tickets_v1 ORDER BY ticket_id').all()).results
    await assert.rejects(settleActive8SnapshotContinuationTicket(f.env, {
      businessDate: f.day, callbackRunId: f.callbackRunId, status: 'error', summary: 'fixture',
      schedulerTicketId: missing === 'ticket' ? undefined : f.child.ticket_id,
      schedulerRunId: missing === 'run' ? undefined : f.child.run_id,
    }), /active8_snapshot_callback_ticket_identity_incomplete/)
    assert.deepEqual((await f.ops.prepare('SELECT * FROM scheduler_execution_tickets_v1 ORDER BY ticket_id').all()).results, before)
  }))
}

test('an old-root child callback cannot reconcile a newer physical root', async () => fixture(async f => {
  const newer = await admitSchedulerExecutionTicket(f.ops, {
    identity: schedulerDeliveryIdentity(new Headers({
      'X-CloudScheduler-JobName': 'projects/local/locations/asia-east1/jobs/evening-chain',
      'X-CloudScheduler-ScheduleTime': `${f.day}T14:00:00Z`,
    })), task: 'evening-chain', requestedRunDate: f.day, proposedRunId: 'new-root-run' })
  await f.ops.prepare("UPDATE scheduler_execution_tickets_v1 SET updated_at=datetime('now','+1 second') WHERE ticket_id=?")
    .bind(newer.ticket.ticket_id).run()
  const before = await f.row(newer.ticket.ticket_id)
  const response = await f.postError()
  assert.equal(response.status, 200, await response.text())
  assert.equal((await f.row(f.child.ticket_id)).status, 'error')
  assert.deepEqual(await f.row(newer.ticket.ticket_id), before)
  assert.equal((await f.row(f.root.ticket_id)).status, 'triggered')
}))


test('healthy long compute callback queues a delayed exact continuation without closing its root', async () => fixture(async f => {
  const queued: any[] = []
  f.env.UPDATE_QUEUE.send = async (message: any, options: any) => { queued.push({ message, options }) }
  const response = await adminControlRoutes.request('https://local.test/api/admin/cron-callback', {
    method: 'POST', headers: { Authorization: 'Bearer isolated-nav-token', 'Content-Type': 'application/json' },
    body: JSON.stringify({ task: 'active8-oof-daily', status: 'triggered', run_date: f.day,
      run_id: f.callbackRunId, attempt_id: 'running-compute', scheduler_ticket_id: f.child.ticket_id,
      scheduler_run_id: f.child.run_id, metadata: { cadence: 'daily', lifecycle_status: 'pending',
        cohort_id: 'immutable-B', continuation_attempt: 12, continuation_max_attempts: 64 } }),
  }, f.env)
  assert.equal(response.status, 200)
  assert.equal(queued.length, 1)
  assert.equal(queued[0].message.oofContinuationAttempt, 13)
  assert.equal(queued[0].message.oofExpectedCohortId, 'immutable-B')
  assert.equal(queued[0].options.delaySeconds, 1800)
  assert.notEqual((await f.row(f.root.ticket_id)).status, 'success')
}))


test('delayed continuation cannot redispatch an already successful exact child', async () => fixture(async f => {
  await f.terminalChild('success')
  const before = await f.row(f.child.ticket_id)
  const previousFetch = globalThis.fetch
  let calls = 0
  globalThis.fetch = async () => { calls++; return Response.json({ status: 'spawned' }) }
  f.env.ML_CONTROLLER_URL = 'https://isolated-controller.test'
  try {
    await processUpdateBatch({ type: 'active8_oof_continuation', cursor: 0,
      triggerTime: f.day, oofCadence: 'daily', oofContinuationAttempt: 4,
      schedulerTicketId: f.child.ticket_id, schedulerRunId: f.child.run_id }, f.env, {} as any)
    assert.equal(calls, 0, 'the original successful callback already completed this ticket')
    assert.deepEqual(await f.row(f.child.ticket_id), before)
  } finally { globalThis.fetch = previousFetch }
}))


test('queued Active-8 awaiting premarket parks its ticket and acknowledges without dispatch', async () => fixture(async f => {
  await f.ops.prepare("UPDATE pipeline_stage_runs SET status='waiting',last_error='awaiting_premarket' WHERE business_date=? AND stage='pipeline_execution'").bind(f.day).run()
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.ML_CONTROLLER_URL = 'https://controller.invalid'
  const originalFetch = globalThis.fetch
  let requests = 0, replays = 0
  globalThis.fetch = (async (url: any) => {
    // Without the OOF job tonight the OPB arm replay is booked on its own (research evidence only).
    if (String(url).endsWith('/l4_distribution/opb-arm-replay/context')) {
      return Response.json({ status: 'ok', context_identity: 'a'.repeat(64) })
    }
    if (String(url).endsWith('/l4_distribution/opb-arm-replay')) { replays++; throw new Error('controller down') }
    requests++; throw new Error('unexpected dispatch')
  }) as typeof fetch
  try {
    const message = { type: 'active8_oof_continuation', cursor: 0, triggerTime: f.day,
      oofCadence: 'daily', oofContinuationAttempt: 1,
      schedulerTicketId: f.child.ticket_id, schedulerRunId: f.child.run_id } as any
    await processUpdateBatch(message, f.env, {} as any)
    const settled = await f.row(f.child.ticket_id)
    assert.equal(settled.status, 'triggered')
    assert.equal(settled.last_error, null)
    assert.match(settled.last_summary, /reason=awaiting_premarket/)
    assert.equal(JSON.parse(settled.metadata_json).premarket_resume.schedulerTicketId, f.child.ticket_id)
    await processUpdateBatch(message, f.env, {} as any)
    assert.equal((await f.row(f.child.ticket_id)).attempt_count, settled.attempt_count, 'waiting does not consume attempts')
    assert.equal(requests, 0)
    assert.equal(replays, 2, 'a failed independent replay never changes the ticket and is retried')
  } finally { globalThis.fetch = originalFetch }
}))
