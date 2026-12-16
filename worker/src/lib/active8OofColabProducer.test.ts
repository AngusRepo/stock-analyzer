import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { buildAdminGcpTriggerTaskMap } from './adminTriggerGcpTasks'
import {
  ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS,
  ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS,
  ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS,
  active8OofColabContinuationDelay,
  active8OofContinuationDelay,
} from './active8OofContinuationPolicy'
import {
  evaluateColabContinuationBudget,
  extractAuthorizedAtFromPayload,
  latestAuthorizedAtWithNow,
  parseAcceptedAtUtc,
  parseActive8TriggerProducers,
  parseAuthorizedAtIsoUtc,
  reconcileActive8OofProducers,
} from './active8OofProducerPolicy'
import { runActive8OofLifecycle, R33_MONTHLY_MODEL_PROFILE } from './controllerResearchWorkflows'
import {
  admitSchedulerExecutionTicket,
  schedulerDeliveryIdentity,
  updateSchedulerExecutionTicket,
} from './schedulerExecutionTickets'
import {
  planActive8OofColabContinuationCollisionRetry,
  planActive8OofContinuationCollisionRetry,
  processUpdateBatch,
} from './updateOrchestrator'

const DAY = '2026-12-15'

async function withFixture(run: (f: any) => Promise<void>) {
  const mf = new Miniflare({
    modules: true,
    script: 'export default { fetch() { return new Response("isolated") } }',
    d1Databases: ['OPS', 'LEARNING'],
    kvNamespaces: ['KV'],
  })
  try {
    const ops = await mf.getD1Database('OPS')
    const learning = await mf.getD1Database('LEARNING')
    const kv = await mf.getKVNamespace('KV')
    for (const [db, file] of [
      [ops, 'domain-migrations/ops/0011_scheduler_execution_tickets.sql'],
      [learning, 'migrations/0102_active8_oof_freshness_sla.sql'],
    ] as const) {
      const sqls = fs.readFileSync(file, 'utf8')
        .replace(/^--.*$/gm, '')
        .split(';')
        .map((s) => s.trim())
        .filter(Boolean)
      for (const sql of sqls) {
        await db.prepare(sql).run()
      }
    }
    const queued: Array<{ message: any; options: any }> = []
    const env: any = {
      DB: ops,
      OPS_DB: ops,
      LEARNING_DB: learning,
      KV: kv,
      MULTI_D1_ACTIVE_DOMAINS: 'ops,learning',
      MULTI_D1_STRICT: 'true',
      STOCKVISION_AUTH_TOKEN: 'route-token',
      ML_CONTROLLER_URL: 'https://isolated-controller.test',
      R33_MONTHLY_PROFILE: '1',
      ACTIVE8_FEATURE_SEMANTIC_VERSION: 'formal131-without-unverified-daily-owners-v1',
      UPDATE_QUEUE: {
        send: async (message: any, options?: any) => {
          queued.push({ message, options })
        },
      },
    }
    const triggerApp = createAdminTriggerRoutes({
      buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
    })
    const postTrigger = (
      path: string,
      init: { body?: string; headers?: Record<string, string> } = {},
    ) => triggerApp.request(`https://local.test${path}`, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer route-token',
        ...(init.body !== undefined ? { 'Content-Type': 'application/json' } : {}),
        ...(init.headers ?? {}),
      },
      body: init.body,
    }, env, { waitUntil() {}, passThroughOnException() {} } as any)

    const postCallback = (body: Record<string, unknown>) => adminControlRoutes.request(
      'https://local.test/api/admin/scheduler-callback',
      {
        method: 'POST',
        headers: { Authorization: 'Bearer route-token', 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      },
      env,
      { waitUntil() {}, passThroughOnException() {} } as any,
    )

    let ticketSeq = 0
    const admitMonthlyTicket = async (
      metadata: Record<string, unknown> = {},
      task: 'active8-oof-monthly' | 'active8-oof-weekly' = 'active8-oof-monthly',
    ) => {
      ticketSeq += 1
      const sec = String(ticketSeq % 60).padStart(2, '0')
      const min = String(Math.floor(ticketSeq / 60) % 60).padStart(2, '0')
      const admitted = await admitSchedulerExecutionTicket(ops as any, {
        identity: schedulerDeliveryIdentity(new Headers({
          'X-CloudScheduler-JobName': `projects/local/locations/asia-east1/jobs/${task}`,
          'X-CloudScheduler-ScheduleTime': `${DAY}T02:${min}:${sec}Z`,
        })),
        task,
        requestedRunDate: DAY,
        proposedRunId: `${task}:${DAY}:fixture-${ticketSeq}`,
        metadata: { requested_task: task, ...metadata },
      })
      await updateSchedulerExecutionTicket(ops as any, {
        ticketId: admitted.ticket.ticket_id,
        runId: admitted.ticket.run_id,
        status: 'triggered',
        authority: 'scheduler_http',
        summary: 'job dispatched',
      })
      return admitted.ticket
    }

    const row = (ticketId: string) => ops
      .prepare('SELECT * FROM scheduler_execution_tickets_v1 WHERE ticket_id=?')
      .bind(ticketId)
      .first<any>()

    await run({ ops, learning, kv, env, queued, postTrigger, postCallback, admitMonthlyTicket, row })
  } finally {
    await mf.dispose()
  }
}

test('monthly trigger accepts oof_producer and full_fit_producer from body/query and persists to ticket', async () => withFixture(async (f) => {
  const calls: Array<{ url: string; body: Record<string, unknown> }> = []
  const prevFetch = globalThis.fetch
  globalThis.fetch = async (input, init) => {
    calls.push({ url: String(input), body: JSON.parse(String(init?.body)) })
    return Response.json({
      status: 'spawned',
      reason: 'durable_prep_first_oof_job_dispatched',
      cohort_id: 'cohort-colab-1',
    })
  }
  try {
    // 1. JSON body with explicit oof_producer + full_fit_producer
    const r1 = await f.postTrigger(`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}`, {
      body: JSON.stringify({ oof_producer: 'colab', full_fit_producer: 'colab' }),
    })
    const r1Text = await r1.text()
    assert.equal(r1.status, 200, r1Text)
    const j1 = JSON.parse(r1Text) as any
    assert.equal(calls.length, 1)
    assert.equal(calls[0].body.oof_producer, 'colab')
    assert.equal(calls[0].body.full_fit_producer, 'colab')
    assert.equal(calls[0].body.model_profile_schema_version, R33_MONTHLY_MODEL_PROFILE)
    const ticket1 = await f.row(j1.ticket_id)
    assert.equal(JSON.parse(ticket1.metadata_json).oof_producer, 'colab')
    assert.equal(JSON.parse(ticket1.metadata_json).full_fit_producer, 'colab')

    // 2. Query string D1 fallback (oof_producer=colab, full_fit_producer=modal)
    const r2 = await f.postTrigger(`/api/admin/trigger/active8-oof-monthly?sync=1&date=2026-12-16&oof_producer=colab&full_fit_producer=modal`)
    assert.equal(r2.status, 200, await r2.text())
    assert.equal(calls.length, 2)
    assert.equal(calls[1].body.oof_producer, 'colab')
    assert.equal(calls[1].body.full_fit_producer, 'modal')

    // 3. Shorthand producer=colab via query
    const r3 = await f.postTrigger(`/api/admin/trigger/active8-oof-monthly?sync=1&date=2026-12-17&producer=colab`)
    assert.equal(r3.status, 200, await r3.text())
    assert.equal(calls.length, 3)
    assert.equal(calls[2].body.oof_producer, 'colab')
    assert.equal(calls[2].body.full_fit_producer, 'colab')

    // 4. D1 fallback resolution from controller dispatch.json truth (trigger sets oof_producer=colab only)
    const d1Ticket = await f.admitMonthlyTicket({ oof_producer: 'colab' })
    f.queued.length = 0
    const d1Cb = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'active8-oof-monthly:d1-fallback',
      scheduler_ticket_id: d1Ticket.ticket_id,
      scheduler_run_id: d1Ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-d1',
        continuation_attempt: 1,
        continuation_max_attempts: 64,
        oof_producer: 'colab',
        full_fit_producer: 'modal',
        external_compute_pending: true,
      },
    })
    assert.equal(d1Cb.status, 200, await d1Cb.text())
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofProducer, 'colab')
    assert.equal(f.queued[0].message.fullFitProducer, 'modal')
    const d1TicketRow = await f.row(d1Ticket.ticket_id)
    assert.equal(JSON.parse(d1TicketRow.metadata_json).oof_producer, 'colab')
    assert.equal(JSON.parse(d1TicketRow.metadata_json).full_fit_producer, 'modal')
  } finally {
    globalThis.fetch = prevFetch
  }
}))

test('trigger rejects invalid producer, query/body conflict, malformed JSON, or non-monthly colab fail-closed (HTTP 400)', async () => withFixture(async (f) => {
  let fetchCalls = 0
  const prevFetch = globalThis.fetch
  globalThis.fetch = async () => { fetchCalls++; return Response.json({ status: 'spawned' }) }
  try {
    const cases: Array<[string, string | undefined, RegExp]> = [
      [`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}&oof_producer=gcp`, undefined, /active8_oof_producer_invalid/],
      [`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}`, JSON.stringify({ full_fit_producer: '' }), /active8_oof_producer_invalid/],
      [`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}`, JSON.stringify({ oof_producer: 123 }), /active8_oof_producer_invalid/],
      [`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}&oof_producer=colab`, JSON.stringify({ oof_producer: 'modal' }), /active8_oof_producer_conflict/],
      [`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}`, '{not-json', /active8_oof_trigger_body_invalid/],
      [`/api/admin/trigger/active8-oof-daily?sync=1&date=${DAY}&oof_producer=colab`, undefined, /active8_oof_producer_colab_requires_monthly/],
      [`/api/admin/trigger/active8-oof-weekly?sync=1&date=${DAY}`, JSON.stringify({ full_fit_producer: 'colab' }), /active8_oof_producer_colab_requires_monthly/],
    ]
    for (const [path, body, expected] of cases) {
      const resp = await f.postTrigger(path, body !== undefined ? { body } : {})
      assert.equal(resp.status, 400, `expected 400 for ${path}`)
      const payload = await resp.json() as any
      assert.match(String(payload.error), expected, path)
    }
    assert.equal(fetchCalls, 0, 'fail-closed trigger validation must never dispatch controller')
    const count = await f.ops.prepare('SELECT COUNT(*) AS n FROM scheduler_execution_tickets_v1').first()
    assert.equal(count.n, 0, 'fail-closed trigger validation must not admit any scheduler ticket')
  } finally {
    globalThis.fetch = prevFetch
  }
}))

test('oof_producer=colab and full_fit_producer=colab are preserved verbatim across callback -> queue -> continuation -> controller', async () => withFixture(async (f) => {
  const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
  const authAt = new Date(Date.now() - 2 * 3600_000).toISOString()

  // Step 1: Controller job posts pending callback with dispatch.json producer truth + authorized_at
  const cb = await f.postCallback({
    task: 'active8-oof-monthly',
    status: 'triggered',
    run_date: DAY,
    run_id: 'active8-oof-monthly:run-1',
    attempt_id: 'exec-1',
    scheduler_ticket_id: ticket.ticket_id,
    scheduler_run_id: ticket.run_id,
    metadata: {
      cadence: 'monthly',
      lifecycle_status: 'pending',
      cohort_id: 'r33-cohort-jan',
      continuation_attempt: 1,
      continuation_max_attempts: 64,
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      external_compute_pending: true,
      authorized_at: authAt,
    },
  })
  assert.equal(cb.status, 200, await cb.text())
  assert.equal(f.queued.length, 1)
  const queuedMsg = f.queued[0].message
  assert.equal(queuedMsg.type, 'active8_oof_continuation')
  assert.equal(queuedMsg.oofProducer, 'colab')
  assert.equal(queuedMsg.fullFitProducer, 'colab')
  assert.equal(queuedMsg.oofAuthorizedAt, authAt)
  assert.equal(queuedMsg.oofContinuationAttempt, 2)

  // Step 2: Queue consumer invokes runActive8OofLifecycle and preserves both producers verbatim (even at full-fit stage)
  const dispatchedBodies: Array<Record<string, unknown>> = []
  const prevFetch = globalThis.fetch
  globalThis.fetch = async (_input, init) => {
    dispatchedBodies.push(JSON.parse(String(init?.body)))
    return Response.json({
      status: 'pending',
      reason: 'materialization_job_active',
      cohort_id: 'r33-cohort-jan',
      oof_producer: 'colab',
      full_fit_producer: 'colab',
    })
  }
  try {
    f.queued.length = 0
    await processUpdateBatch(queuedMsg, f.env, {} as any)
  } finally {
    globalThis.fetch = prevFetch
  }
  assert.equal(dispatchedBodies.length, 1)
  assert.equal(dispatchedBodies[0].oof_producer, 'colab')
  assert.equal(dispatchedBodies[0].full_fit_producer, 'colab')
  assert.equal(dispatchedBodies[0].expected_cohort_id, 'r33-cohort-jan')
  assert.equal(dispatchedBodies[0].continuation_only, true)

  // Collision retry must also preserve oofProducer, fullFitProducer, oofAuthorizedAt
  assert.equal(f.queued.length, 1)
  assert.equal(f.queued[0].message.oofProducer, 'colab')
  assert.equal(f.queued[0].message.fullFitProducer, 'colab')
  assert.equal(f.queued[0].message.oofAuthorizedAt, authAt)
  assert.equal(f.queued[0].message.oofContinuationAttempt, 3)
}))

test('fail-closed on missing or mismatched producer: settles error, never falls back to modal', async () => withFixture(async (f) => {
  // Case A: Callback for a Colab ticket returns modal -> error settlement, 0 continuations
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'r-mismatch',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'cohort-x',
        continuation_attempt: 1,
        continuation_max_attempts: 64,
        oof_producer: 'colab',
        full_fit_producer: 'modal',
      },
    })
    assert.equal(resp.status, 200)
    const body = await resp.json() as any
    assert.equal(body.status, 'error')
    assert.equal(f.queued.length, 0)
    const row = await f.row(ticket.ticket_id)
    assert.equal(row.status, 'error')
    assert.match(row.last_error, /active8_oof_producer_mismatch:full_fit_producer:expected=colab:actual=modal/)
  }

  // Case B: Callback for a Colab ticket is missing producer -> fail-closed error, 0 continuations
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'r-missing',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'cohort-x',
        continuation_attempt: 1,
        continuation_max_attempts: 64,
      },
    })
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'error')
    assert.equal(f.queued.length, 0)
    const row = await f.row(ticket.ticket_id)
    assert.equal(row.status, 'error')
    assert.match(row.last_error, /^active8_oof_producer_missing:dispatch_truth_required$/)
  }

  // Case C: Queue message for a Colab ticket drops oofProducer -> processUpdateBatch fails closed with 0 controller calls
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    let calls = 0
    const prevFetch = globalThis.fetch
    globalThis.fetch = async () => { calls++; return Response.json({ status: 'spawned' }) }
    try {
      await processUpdateBatch({
        type: 'active8_oof_continuation',
        cursor: 0,
        triggerTime: DAY,
        runId: ticket.run_id,
        schedulerTicketId: ticket.ticket_id,
        schedulerRunId: ticket.run_id,
        oofCadence: 'monthly',
        oofExpectedCohortId: 'cohort-x',
        oofContinuationAttempt: 2,
        // oofProducer and fullFitProducer intentionally omitted!
      }, f.env, {} as any)
    } finally {
      globalThis.fetch = prevFetch
    }
    assert.equal(calls, 0, 'missing producer on colab queue continuation must not call controller')
    const row = await f.row(ticket.ticket_id)
    assert.equal(row.status, 'error')
    assert.match(row.last_error, /active8_oof_producer_missing:queue_oof_producer/)
  }

  // Case D: Controller response returns external_oof_pending without producer or with modal mismatch -> runActive8OofLifecycle throws
  {
    const prevFetch = globalThis.fetch
    try {
      globalThis.fetch = async () => Response.json({
        status: 'pending',
        reason: 'external_oof_pending',
        cohort_id: 'cohort-x',
      })
      await assert.rejects(
        runActive8OofLifecycle(f.env, DAY, 'monthly', { oofProducer: 'colab', fullFitProducer: 'colab' }),
        /active8_oof_producer_missing/,
      )

      globalThis.fetch = async () => Response.json({
        status: 'pending',
        reason: 'external_oof_pending',
        cohort_id: 'cohort-x',
        oof_producer: 'modal',
        full_fit_producer: 'colab',
      })
      await assert.rejects(
        runActive8OofLifecycle(f.env, DAY, 'monthly', { oofProducer: 'colab', fullFitProducer: 'colab' }),
        /active8_oof_producer_mismatch:oof_producer:expected=colab:actual=modal/,
      )

      // Modal request receiving colab dispatch.json truth -> fail-closed mismatch
      globalThis.fetch = async () => Response.json({
        status: 'pending',
        reason: 'external_oof_pending',
        cohort_id: 'cohort-x',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      })
      await assert.rejects(
        runActive8OofLifecycle(f.env, DAY, 'monthly', { continuationAttempt: 2, continuationOnly: true, expectedCohortId: 'cohort-x' }),
        /active8_oof_producer_mismatch:expected=modal:actual=colab/,
      )
    } finally {
      globalThis.fetch = prevFetch
    }
  }
}))

test('Colab 36h cap counts strictly from authorized_at: waiting before auth does not burn budget, >36h after auth stops cleanly', async () => withFixture(async (f) => {
  const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })

  // 1. Pre-authorization wait beyond Modal's 64-attempt limit (e.g. attempt=99, ~50h waiting for Wei)
  f.queued.length = 0
  const cbPreAuth = await f.postCallback({
    task: 'active8-oof-monthly',
    status: 'triggered',
    run_date: DAY,
    run_id: 'colab-wait',
    scheduler_ticket_id: ticket.ticket_id,
    scheduler_run_id: ticket.run_id,
    metadata: {
      cadence: 'monthly',
      lifecycle_status: 'pending',
      cohort_id: 'cohort-wait',
      continuation_attempt: 99,
      continuation_max_attempts: 64,
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      external_compute_pending: true,
      authorized_at: null,
    },
  })
  assert.equal(cbPreAuth.status, 200)
  assert.equal((await cbPreAuth.json() as any).status, 'triggered')
  assert.equal(f.queued.length, 1)
  assert.equal(f.queued[0].message.oofContinuationAttempt, 100)
  assert.equal(f.queued[0].message.oofAuthorizedAt, undefined)
  assert.equal(f.queued[0].options.delaySeconds, 1800)

  // Queue consumer at attempt 100 (pre-auth) dispatches controller with continuation_attempt clamped to 63 (<64)
  const sentBodies: Array<Record<string, unknown>> = []
  const prevFetch = globalThis.fetch
  globalThis.fetch = async (_input, init) => {
    sentBodies.push(JSON.parse(String(init?.body)))
    return Response.json({ status: 'spawned', reason: 'durable_prep_first_oof_job_dispatched', cohort_id: 'cohort-wait' })
  }
  try {
    await processUpdateBatch(f.queued[0].message, f.env, {} as any)
  } finally {
    globalThis.fetch = prevFetch
  }
  assert.equal(sentBodies.length, 1)
  assert.equal(sentBodies[0].continuation_attempt, 63)
  assert.equal(sentBodies[0].oof_producer, 'colab')
  assert.equal(sentBodies[0].full_fit_producer, 'colab')

  // 2. Authorized 35h50m ago (even at attempt=120!): still allowed, authorized_at persisted to ticket
  const authWithin36h = new Date(Date.now() - (35 * 60 + 50) * 60_000).toISOString()
  f.queued.length = 0
  const cbWithin = await f.postCallback({
    task: 'active8-oof-monthly',
    status: 'triggered',
    run_date: DAY,
    run_id: 'colab-wait',
    scheduler_ticket_id: ticket.ticket_id,
    scheduler_run_id: ticket.run_id,
    metadata: {
      cadence: 'monthly',
      lifecycle_status: 'pending',
      cohort_id: 'cohort-wait',
      continuation_attempt: 120,
      continuation_max_attempts: 64,
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      external_compute_pending: true,
      external_heartbeat: { authorized_at: authWithin36h, updated_at: new Date().toISOString() },
    },
  })
  assert.equal(cbWithin.status, 200)
  assert.equal((await cbWithin.json() as any).status, 'triggered')
  assert.equal(f.queued.length, 1)
  assert.equal(f.queued[0].message.oofAuthorizedAt, authWithin36h)
  assert.equal(JSON.parse((await f.row(ticket.ticket_id)).metadata_json).authorized_at, authWithin36h)

  // 3. Subsequent callback omits authorized_at -> ticket's persisted authorized_at is NOT lost
  f.queued.length = 0
  const cbOmittedAuth = await f.postCallback({
    task: 'active8-oof-monthly',
    status: 'triggered',
    run_date: DAY,
    run_id: 'colab-wait',
    scheduler_ticket_id: ticket.ticket_id,
    scheduler_run_id: ticket.run_id,
    metadata: {
      cadence: 'monthly',
      lifecycle_status: 'pending',
      cohort_id: 'cohort-wait',
      continuation_attempt: 121,
      continuation_max_attempts: 64,
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      external_compute_pending: true,
    },
  })
  assert.equal(cbOmittedAuth.status, 200)
  assert.equal(f.queued.length, 1)
  assert.equal(f.queued[0].message.oofAuthorizedAt, authWithin36h)

  // 4. Exceeding 36h after authorized_at (even on attempt=2!) terminates cleanly on callback
  const expiredTicket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
  const authExpired = new Date(Date.now() - (ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 60_000)).toISOString()
  f.queued.length = 0
  const cbExpired = await f.postCallback({
    task: 'active8-oof-monthly',
    status: 'triggered',
    run_date: DAY,
    run_id: 'colab-expired',
    scheduler_ticket_id: expiredTicket.ticket_id,
    scheduler_run_id: expiredTicket.run_id,
    metadata: {
      cadence: 'monthly',
      lifecycle_status: 'pending',
      cohort_id: 'cohort-expired',
      continuation_attempt: 2,
      continuation_max_attempts: 64,
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      external_compute_pending: true,
      external_authorized_at: authExpired,
    },
  })
  assert.equal(cbExpired.status, 200)
  assert.equal((await cbExpired.json() as any).status, 'error')
  assert.equal(f.queued.length, 0, 'expired post-auth colab run must not enqueue another continuation')
  const expiredRow = await f.row(expiredTicket.ticket_id)
  assert.equal(expiredRow.status, 'error')
  assert.match(expiredRow.last_error, /^active8_oof_colab_post_auth_timeout_36h:/)

  // 5. Exceeding 36h after authorized_at also terminates cleanly in queue consumer with 0 controller calls
  const queueExpiredTicket = await f.admitMonthlyTicket({
    oof_producer: 'colab',
    full_fit_producer: 'colab',
    authorized_at: authExpired,
  })
  let callsAfterExpiry = 0
  globalThis.fetch = async () => { callsAfterExpiry++; return Response.json({ status: 'spawned' }) }
  try {
    await processUpdateBatch({
      type: 'active8_oof_continuation',
      cursor: 0,
      triggerTime: DAY,
      runId: queueExpiredTicket.run_id,
      schedulerTicketId: queueExpiredTicket.ticket_id,
      schedulerRunId: queueExpiredTicket.run_id,
      oofCadence: 'monthly',
      oofExpectedCohortId: 'cohort-expired-q',
      oofContinuationAttempt: 2,
      oofProducer: 'colab',
      fullFitProducer: 'colab',
      oofAuthorizedAt: authExpired,
    }, f.env, {} as any)
  } finally {
    globalThis.fetch = prevFetch
  }
  assert.equal(callsAfterExpiry, 0, 'expired colab queue continuation must not call controller')
  const qRow = await f.row(queueExpiredTicket.ticket_id)
  assert.equal(qRow.status, 'error')
  assert.match(qRow.last_error, /^active8_oof_colab_post_auth_timeout_36h:/)
}))

test('pure policy helpers: authorized_at extraction, 36h & 7d boundaries, future skew guard, and Colab collision retry', () => {
  const baseMs = Date.parse('2026-12-17T00:00:00.000Z')
  const fixedNowMs = Date.parse('2026-12-18T12:00:00.000Z')
  assert.equal(
    extractAuthorizedAtFromPayload({ authorized_at: '2026-12-17T00:00:00+00:00' }, { nowMs: fixedNowMs }),
    '2026-12-17T00:00:00.000Z',
  )
  assert.equal(
    extractAuthorizedAtFromPayload({ external_authorized_at: '2026-12-17T01:00:00Z' }, { nowMs: fixedNowMs }),
    '2026-12-17T01:00:00.000Z',
  )
  assert.equal(
    extractAuthorizedAtFromPayload({ external_heartbeat: { authorized_at: '2026-12-17T02:00:00Z' } }, { nowMs: fixedNowMs }),
    '2026-12-17T02:00:00.000Z',
  )
  assert.equal(extractAuthorizedAtFromPayload({ authorized_at: null }, { nowMs: fixedNowMs }), null)
  assert.throws(
    () => extractAuthorizedAtFromPayload({ authorized_at: 'not-a-timestamp' }, { nowMs: fixedNowMs }),
    /active8_oof_colab_authorized_at_invalid/,
  )

  // Exactly 36h -> allowed; 36h + 1ms -> rejected
  const at36h = evaluateColabContinuationBudget({
    authorizedAt: '2026-12-17T00:00:00Z',
    nowMs: baseMs + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS,
    attempt: 200,
  })
  assert.equal(at36h.allowed, true)
  const past36h = evaluateColabContinuationBudget({
    authorizedAt: '2026-12-17T00:00:00Z',
    nowMs: baseMs + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 1,
    attempt: 1,
  })
  assert.equal(past36h.allowed, false)
  assert.match(past36h.reason ?? '', /^active8_oof_colab_post_auth_timeout_36h:/)

  // S1: Exactly 7d pre-auth wait from accepted_at -> allowed; 7d + 1ms -> rejected
  const at7d = evaluateColabContinuationBudget({
    authorizedAt: null,
    acceptedAt: '2026-12-17T00:00:00Z',
    nowMs: baseMs + ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS,
    attempt: 200,
  })
  assert.equal(at7d.allowed, true)
  assert.equal(at7d.phase, 'awaiting_authorization')
  assert.equal(at7d.elapsedMs, ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS)
  assert.equal(at7d.remainingMs, 0)
  assert.equal(at7d.preAuthTimedOut, false)

  const past7d = evaluateColabContinuationBudget({
    authorizedAt: null,
    acceptedAt: '2026-12-17T00:00:00Z',
    nowMs: baseMs + ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS + 1,
    attempt: 200,
  })
  assert.equal(past7d.allowed, false)
  assert.equal(past7d.phase, 'rejected')
  assert.equal(past7d.preAuthTimedOut, true)
  assert.match(past7d.reason ?? '', /^active8_oof_colab_pre_auth_timeout_7d:/)

  // S3: Future authorized_at tolerance (+5m allowed; >+5m rejected and never shifts 36h window)
  assert.equal(ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS, 5 * 60 * 1000)
  const plus4m59sIso = new Date(baseMs + (4 * 60 + 59) * 1000).toISOString()
  const plus5m00sIso = new Date(baseMs + ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS).toISOString()
  const plus5m01sIso = new Date(baseMs + ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS + 1000).toISOString()
  const plus10dIso = new Date(baseMs + 10 * 24 * 3600_000).toISOString()

  assert.equal(parseAuthorizedAtIsoUtc(plus4m59sIso, 'authorized_at', { nowMs: baseMs }), plus4m59sIso)
  assert.equal(parseAuthorizedAtIsoUtc(plus5m00sIso, 'authorized_at', { nowMs: baseMs }), plus5m00sIso)
  assert.equal(parseAuthorizedAtIsoUtc(plus5m01sIso, 'authorized_at', { nowMs: baseMs }), null)
  assert.equal(parseAuthorizedAtIsoUtc(plus10dIso, 'authorized_at', { nowMs: baseMs }), null)

  const budget4m59s = evaluateColabContinuationBudget({
    authorizedAt: plus4m59sIso,
    acceptedAt: '2026-12-16T00:00:00Z',
    nowMs: baseMs,
    attempt: 2,
  })
  assert.equal(budget4m59s.allowed, true)
  assert.equal(budget4m59s.phase, 'post_authorization')
  assert.equal(budget4m59s.authorizedAt, plus4m59sIso)

  const budget5m00s = evaluateColabContinuationBudget({
    authorizedAt: plus5m00sIso,
    acceptedAt: '2026-12-16T00:00:00Z',
    nowMs: baseMs,
    attempt: 2,
  })
  assert.equal(budget5m00s.allowed, true)
  assert.equal(budget5m00s.phase, 'post_authorization')
  assert.equal(budget5m00s.authorizedAt, plus5m00sIso)

  const budget5m01sWithAccepted = evaluateColabContinuationBudget({
    authorizedAt: plus5m01sIso,
    acceptedAt: '2026-12-16T00:00:00Z',
    nowMs: baseMs,
    attempt: 2,
  })
  assert.equal(budget5m01sWithAccepted.phase, 'awaiting_authorization')
  assert.equal(budget5m01sWithAccepted.authorizedAt, null)
  assert.match(budget5m01sWithAccepted.reason ?? '', /^future_authorized_at_rejected:/)

  // CR r2 probe: authorized_at = accepted + 10d, now = accepted + 3d -> must NOT enter post_authorization
  const acceptedBaseMs = Date.parse('2026-12-15T00:00:00.000Z')
  const probeNow3d = acceptedBaseMs + 3 * 24 * 3600_000
  const probeAuth10d = new Date(acceptedBaseMs + 10 * 24 * 3600_000).toISOString()
  const probe3d = evaluateColabContinuationBudget({
    authorizedAt: probeAuth10d,
    acceptedAt: '2026-12-15T00:00:00Z',
    nowMs: probeNow3d,
    attempt: 2,
  })
  assert.equal(probe3d.phase, 'awaiting_authorization')
  assert.equal(probe3d.authorizedAt, null)
  assert.match(probe3d.reason ?? '', /^future_authorized_at_rejected:/)
  // Past 7d, future authorized_at cannot bypass pre-auth timeout
  const probePast7d = evaluateColabContinuationBudget({
    authorizedAt: probeAuth10d,
    acceptedAt: '2026-12-15T00:00:00Z',
    nowMs: acceptedBaseMs + ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS + 1,
    attempt: 2,
  })
  assert.equal(probePast7d.allowed, false)
  assert.equal(probePast7d.phase, 'rejected')
  assert.equal(probePast7d.preAuthTimedOut, true)
  assert.match(probePast7d.reason ?? '', /^active8_oof_colab_pre_auth_timeout_7d:/)
  // Without acceptedAt, future authorized_at is explicitly rejected
  const budgetFutureNoAccepted = evaluateColabContinuationBudget({
    authorizedAt: plus5m01sIso,
    nowMs: baseMs,
    attempt: 2,
  })
  assert.equal(budgetFutureNoAccepted.allowed, false)
  assert.equal(budgetFutureNoAccepted.phase, 'rejected')
  assert.equal(budgetFutureNoAccepted.authorizedAt, null)
  assert.match(budgetFutureNoAccepted.reason ?? '', /^active8_oof_colab_future_authorized_at_rejected:/)

  // Colab collision retry works past attempt 64 when pre-auth within 7d accepted_at, and stops past 36h post-auth or missing accepted_at
  const colabCollision = planActive8OofColabContinuationCollisionRetry(
    'active8_oof_lifecycle status=pending cadence=monthly cohort=c1 promoted=false reason=materialization_job_active',
    80,
    null,
    baseMs + 2 * 3600_000,
    '2026-12-17 00:00:00',
  )
  assert.deepEqual(colabCollision, { attempt: 81, delaySeconds: 1800 })
  assert.equal(active8OofColabContinuationDelay(81), 1800)
  assert.throws(
    () => planActive8OofColabContinuationCollisionRetry(
      'active8_oof_lifecycle status=pending cadence=monthly cohort=c1 promoted=false reason=materialization_job_active',
      2,
      null,
      baseMs + 2 * 3600_000,
      null,
    ),
    /active8_oof_colab_pre_auth_accepted_at_missing/,
  )
  assert.throws(
    () => planActive8OofColabContinuationCollisionRetry(
      'active8_oof_lifecycle status=pending cadence=monthly cohort=c1 promoted=false reason=materialization_job_active',
      2,
      '2026-12-17T00:00:00Z',
      baseMs + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 1000,
    ),
    /active8_oof_colab_post_auth_timeout_36h/,
  )

  // parseAcceptedAtUtc supports both SQLite CURRENT_TIMESTAMP and ISO-8601 UTC, fails closed on malformed
  assert.equal(parseAcceptedAtUtc('2026-12-17 00:00:00')?.iso, '2026-12-17T00:00:00.000Z')
  assert.equal(parseAcceptedAtUtc('2026-12-17T00:00:00Z')?.iso, '2026-12-17T00:00:00.000Z')
  assert.equal(parseAcceptedAtUtc(null), null)
  assert.throws(() => parseAcceptedAtUtc('not-a-date'), /active8_oof_colab_pre_auth_accepted_at_invalid/)

  // latestAuthorizedAtWithNow & extractAuthorizedAtFromPayload follow latest-wins semantics (and drop future timestamps)
  assert.equal(
    latestAuthorizedAtWithNow(
      ['2026-12-17T00:00:00Z', '2026-12-18T06:00:00Z', '2026-12-17T12:00:00Z', '2026-12-28T00:00:00Z'],
      fixedNowMs,
    ),
    '2026-12-18T06:00:00.000Z',
  )
  assert.equal(
    extractAuthorizedAtFromPayload(
      {
        dispatch: { authorized_at: '2026-12-17T00:00:00Z' },
        full_fit_dispatch: { authorized_at: '2026-12-18T06:00:00Z' },
        external_heartbeat: { authorized_at: '2026-12-28T00:00:00Z' },
      },
      { nowMs: fixedNowMs },
    ),
    '2026-12-18T06:00:00.000Z',
  )

  // parseActive8TriggerProducers unit checks
  assert.deepEqual(parseActive8TriggerProducers({ cadence: 'monthly', query: {}, body: null }), {
    oofProducer: undefined,
    fullFitProducer: undefined,
  })
  assert.deepEqual(
    parseActive8TriggerProducers({ cadence: 'monthly', query: { producer: 'colab' }, body: { full_fit_producer: 'modal' } }),
    { oofProducer: 'colab', fullFitProducer: 'modal' },
  )
})

test('Modal mode remains 100% unchanged: 64x30m cap, omitted producer fields, untouched collision retry', async () => withFixture(async (f) => {
  assert.equal(ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS, 64)
  assert.equal(active8OofContinuationDelay(64), 1800)
  assert.throws(() => active8OofContinuationDelay(65), /active8_oof_continuation_attempt_invalid/)
  assert.throws(
    () => planActive8OofContinuationCollisionRetry(
      'active8_oof_lifecycle status=pending cadence=monthly cohort=c1 promoted=false reason=materialization_job_active',
      64,
    ),
    /active8_oof_continuation_collision_exhausted:64/,
  )

  // Modal continuation attempt 65 still fails with active8_oof_continuation_exhausted
  await assert.rejects(
    processUpdateBatch({
      type: 'active8_oof_continuation',
      cursor: 0,
      triggerTime: DAY,
      oofCadence: 'monthly',
      oofExpectedCohortId: 'modal-cohort',
      oofContinuationAttempt: 65,
    }, f.env, {} as any),
    /active8_oof_continuation_exhausted:monthly:2026-12-15:65/,
  )

  // Default monthly trigger without producer omits oof_producer / full_fit_producer from controller body
  const bodies: Array<Record<string, unknown>> = []
  const prevFetch = globalThis.fetch
  globalThis.fetch = async (_input, init) => {
    bodies.push(JSON.parse(String(init?.body)))
    return Response.json({ status: 'spawned', reason: 'durable_prep_first_oof_job_dispatched', cohort_id: 'modal-c' })
  }
  try {
    const resp = await f.postTrigger(`/api/admin/trigger/active8-oof-monthly?sync=1&date=${DAY}`)
    assert.equal(resp.status, 200, await resp.text())
  } finally {
    globalThis.fetch = prevFetch
  }
  assert.equal(bodies.length, 1)
  assert.equal('oof_producer' in bodies[0], false)
  assert.equal('full_fit_producer' in bodies[0], false)
}))

test('Wei AQ #1: re-authorization resets the 36h window (latest-wins) and older/omitted callbacks never regress it', async () => withFixture(async (f) => {
  const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
  const t0Ms = Date.parse('2026-12-17T00:00:00.000Z')
  const t0Iso = new Date(t0Ms).toISOString()
  const reauthIso = new Date(t0Ms + 30 * 3600_000).toISOString()
  const staleIso = new Date(t0Ms + 10 * 3600_000).toISOString()

  const realNow = Date.now
  let fakeNowMs = t0Ms + 1 * 3600_000
  Date.now = () => fakeNowMs
  try {
    // 1. Initial authorization at T0
    f.queued.length = 0
    const cb1 = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'reauth-run',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-reauth',
        continuation_attempt: 1,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: t0Iso,
      },
    })
    assert.equal(cb1.status, 200)
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, t0Iso)
    assert.equal(JSON.parse((await f.row(ticket.ticket_id)).metadata_json).authorized_at, t0Iso)

    // 2. Re-authorization at T0 + 30h (e.g. resume with new TOTP or full-fit authorization)
    fakeNowMs = t0Ms + 30 * 3600_000 + 60_000
    f.queued.length = 0
    const cb2 = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'reauth-run',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-reauth',
        continuation_attempt: 15,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: reauthIso,
      },
    })
    assert.equal(cb2.status, 200)
    assert.equal((await cb2.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, reauthIso)
    const metaAfterReauth = JSON.parse((await f.row(ticket.ticket_id)).metadata_json)
    assert.equal(metaAfterReauth.authorized_at, reauthIso)
    assert.equal(metaAfterReauth.reauthorized_count, 1)

    // 3. At T0 + 50h (>36h since T0, but only 20h since T0 + 30h): MUST be allowed even if callback sends stale or omitted authorized_at
    fakeNowMs = t0Ms + 50 * 3600_000
    f.queued.length = 0
    const cb3 = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'reauth-run',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-reauth',
        continuation_attempt: 40,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: staleIso,
      },
    })
    assert.equal(cb3.status, 200)
    assert.equal((await cb3.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1, '50h after T0 but only 20h after re-auth must keep running')
    assert.equal(f.queued[0].message.oofAuthorizedAt, reauthIso, 'older authorized_at must not overwrite newer one')
    assert.equal(JSON.parse((await f.row(ticket.ticket_id)).metadata_json).authorized_at, reauthIso)

    // 4. At T0 + 30h + 36h01m (36h01m after re-authorization): MUST time out cleanly
    fakeNowMs = t0Ms + 30 * 3600_000 + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 60_000
    f.queued.length = 0
    const cb4 = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'reauth-run',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-reauth',
        continuation_attempt: 63,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cb4.status, 200)
    assert.equal((await cb4.json() as any).status, 'error')
    assert.equal(f.queued.length, 0)
    const finalRow = await f.row(ticket.ticket_id)
    assert.equal(finalRow.status, 'error')
    assert.match(finalRow.last_error, new RegExp(`^active8_oof_colab_post_auth_timeout_36h:authorized_at=${reauthIso.replace(/[.+?^${}()|[\]\\]/g, '\\$&')}:`))
  } finally {
    Date.now = realNow
  }
}))

test('F2 + Wei AQ #2: real callback->queue->controller round-trips with clamped attempt<=63 enforce 7d accepted_at cap, daily reminders from Day 1, and timeout alert', async () => withFixture(async (f) => {
  const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
  // Simulate SQLite CURRENT_TIMESTAMP format ("YYYY-MM-DD HH:MM:SS") persisted by Ops D1
  await f.ops.prepare('UPDATE scheduler_execution_tickets_v1 SET accepted_at=? WHERE ticket_id=?')
    .bind('2026-12-15 02:00:00', ticket.ticket_id).run()
  const acceptedMs = Date.parse('2026-12-15T02:00:00.000Z')

  f.env.DISCORD_WEBHOOK_URL = 'https://discord.invalid/colab-auth-hook'
  const discordAlerts: string[] = []
  let maxSentAttempt = 0
  let lastEchoedAttempt = 0

  const realNow = Date.now
  const prevFetch = globalThis.fetch
  let fakeNowMs = acceptedMs
  Date.now = () => fakeNowMs
  globalThis.fetch = async (input, init) => {
    const url = String(input)
    if (url === f.env.DISCORD_WEBHOOK_URL) {
      const payload = JSON.parse(String(init?.body ?? '{}'))
      discordAlerts.push(String(payload.content ?? ''))
      return new Response(null, { status: 204 })
    }
    const body = JSON.parse(String(init?.body ?? '{}'))
    const sentAttempt = Number(body.continuation_attempt ?? 0)
    maxSentAttempt = Math.max(maxSentAttempt, sentAttempt)
    lastEchoedAttempt = sentAttempt
    return Response.json({
      status: 'spawned',
      reason: 'durable_prep_first_oof_job_dispatched',
      cohort_id: 'r33-cohort-f2',
    })
  }

  const runRoundTrip = async (atMs: number, incomingAttempt: number) => {
    fakeNowMs = atMs
    f.queued.length = 0
    const cb = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'f2-roundtrip',
      attempt_id: `exec-${atMs}`,
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        oof_freshness: { status: 'not_evaluated' },
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-f2',
        mode: 'oof_lifecycle',
        continuation_attempt: incomingAttempt,
        continuation_max_attempts: 64,
        continuation_only: true,
        prep_lifecycle: {},
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cb.status, 200)
    const cbJson = await cb.json() as any
    if (f.queued.length === 1) {
      await processUpdateBatch(f.queued[0].message, f.env, {} as any)
    }
    return cbJson
  }

  try {
    // Pump 70 real round-trips during Day 0 (0h..23h30m) so controller-facing continuation_attempt hits and sticks at clamp=63
    let echoed = 0
    for (let i = 0; i < 70; i++) {
      const atMs = acceptedMs + Math.floor((i * 20 * 60_000)) // spans 0m .. 23h00m
      const res = await runRoundTrip(atMs, echoed)
      assert.equal(res.status, 'triggered')
      assert.equal(f.queued.length, 1)
      echoed = lastEchoedAttempt
    }
    assert.equal(maxSentAttempt, 63, 'Colab controller-facing continuation_attempt must clamp at 63')
    assert.equal(echoed, 63, 'controller echoes back clamped attempt=63')
    assert.equal(discordAlerts.length, 0, 'Day 0 (<24h) must not send authorization reminder')

    // Day 1 exactly (T0 + 24h): sends 1st reminder and persists last_auth_reminder_at
    const day1Res = await runRoundTrip(acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS, echoed)
    assert.equal(day1Res.status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(discordAlerts.length, 1, 'Day 1 (>=24h) must send first daily reminder')
    assert.match(discordAlerts[0], /active8-colab-auth-reminder/)
    assert.match(discordAlerts[0], /r33-cohort-f2/)
    assert.equal(
      JSON.parse((await f.row(ticket.ticket_id)).metadata_json).last_auth_reminder_at,
      new Date(acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS).toISOString(),
    )

    // Still Day 1 (T0 + 24h30m and T0 + 47h30m): must NOT send duplicate reminder within 24h
    await runRoundTrip(acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS + 30 * 60_000, echoed)
    await runRoundTrip(acceptedMs + 2 * ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS - 30 * 60_000, echoed)
    assert.equal(discordAlerts.length, 1, 'same 24h window must not duplicate reminder')

    // Day 2 (T0 + 48h): sends 2nd reminder
    await runRoundTrip(acceptedMs + 2 * ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS, echoed)
    assert.equal(discordAlerts.length, 2, 'Day 2 (>=48h) must send second daily reminder')

    // Past Day 7 (T0 + 7d + 1m), while controller STILL echoes continuation_attempt=63:
    // MUST stop cleanly with error settlement, 0 enqueue, and 7-day timeout alert!
    const timeoutRes = await runRoundTrip(acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS + 60_000, echoed)
    assert.equal(timeoutRes.status, 'error')
    assert.equal(f.queued.length, 0, 'expired 7d pre-auth run must not enqueue another continuation')
    const settled = await f.row(ticket.ticket_id)
    assert.equal(settled.status, 'error')
    assert.match(settled.last_error, /^active8_oof_colab_pre_auth_timeout_7d:accepted_at=2026-12-15T02:00:00\.000Z:/)
    assert.equal(discordAlerts.length, 3, '7d timeout must send timeout alert')
    assert.match(discordAlerts[2], /active8-colab-auth-timeout/)
    assert.match(discordAlerts[2], /重新 trigger/)
    for (const alert of discordAlerts) {
      assert.doesNotMatch(alert, /route-token|totp=/i, 'alerts must never leak tokens or TOTP')
    }

    // Queue consumer also enforces 7d pre-auth timeout with 0 controller calls and safe no-op when webhook is unset
    const queueTimeoutTicket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    await f.ops.prepare('UPDATE scheduler_execution_tickets_v1 SET accepted_at=? WHERE ticket_id=?')
      .bind('2026-12-15 02:00:00', queueTimeoutTicket.ticket_id).run()
    delete f.env.DISCORD_WEBHOOK_URL
    let controllerCalls = 0
    globalThis.fetch = async () => { controllerCalls++; return Response.json({ status: 'spawned' }) }
    fakeNowMs = acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS + 120_000
    await processUpdateBatch({
      type: 'active8_oof_continuation',
      cursor: 0,
      triggerTime: DAY,
      runId: queueTimeoutTicket.run_id,
      schedulerTicketId: queueTimeoutTicket.ticket_id,
      schedulerRunId: queueTimeoutTicket.run_id,
      oofCadence: 'monthly',
      oofExpectedCohortId: 'r33-cohort-f2-q',
      oofContinuationAttempt: 64,
      oofProducer: 'colab',
      fullFitProducer: 'colab',
    }, f.env, {} as any)
    assert.equal(controllerCalls, 0, 'expired 7d pre-auth queue continuation must not call controller')
    const qSettled = await f.row(queueTimeoutTicket.ticket_id)
    assert.equal(qSettled.status, 'error')
    assert.match(qSettled.last_error, /^active8_oof_colab_pre_auth_timeout_7d:/)
  } finally {
    Date.now = realNow
    globalThis.fetch = prevFetch
  }
}))

test('F1 + M3 contract: #671 r3 exact callback payloads (prep pending, OOF external pending, full-fit pending) pass without synthetic fields, and missing dispatch truth kills M3', async () => withFixture(async (f) => {
  const recentAuth = new Date(Date.now() - 3600_000).toISOString()

  // Helper building the exact metadata emitted by #671 r3 oof_materialize_job_main.py (no synthetic external_compute_pending)
  const buildJobCallback = (
    ticket: { ticket_id: string; run_id: string },
    metadata: Record<string, unknown>,
  ) => ({
    task: 'active8-oof-monthly',
    status: 'triggered',
    summary: 'active8_oof_lifecycle status=pending',
    duration_ms: 1200,
    run_id: `job:${ticket.run_id}`,
    attempt_id: 'exec-contract',
    run_date: DAY,
    scheduler_ticket_id: ticket.ticket_id,
    scheduler_run_id: ticket.run_id,
    metadata: {
      oof_freshness: { status: 'not_evaluated', reason: 'pending_lifecycle' },
      cadence: 'monthly',
      lifecycle_status: 'pending',
      mode: 'oof_lifecycle',
      prep_lifecycle: {},
      ...metadata,
    },
  })

  // 1a. Prep pending (with cohort_id on continuation): accepted and enqueued
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback(buildJobCallback(ticket, {
      cohort_id: 'r33-cohort-prep',
      continuation_attempt: 1,
      continuation_max_attempts: 12,
      continuation_only: false,
      prep_lifecycle: { stage_path: 'prep/2026-12-15', cloud_compute_stopped: true },
      dependency_retry_reason: 'awaiting_oof_snapshot',
      oof_producer: 'colab',
      full_fit_producer: 'colab',
    }))
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofProducer, 'colab')
    assert.equal(f.queued[0].message.fullFitProducer, 'colab')
    assert.equal((await f.row(ticket.ticket_id)).status, 'triggered')
  }

  // 1b. Prep pending (pre-cohort, cohort_id: null): accepted without settling error
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback(buildJobCallback(ticket, {
      cohort_id: null,
      continuation_attempt: 0,
      continuation_max_attempts: 12,
      continuation_only: false,
      prep_lifecycle: { stage_path: 'prep/2026-12-15', cloud_compute_stopped: true },
      dependency_retry_reason: 'awaiting_oof_snapshot',
      oof_producer: 'colab',
      full_fit_producer: 'colab',
    }))
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'triggered')
    assert.equal((await f.row(ticket.ticket_id)).status, 'triggered')
  }

  // 2. OOF external pending (no synthetic external_compute_pending key; continuation_max_attempts=64)
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback(buildJobCallback(ticket, {
      cohort_id: 'r33-cohort-oof',
      continuation_attempt: 63,
      continuation_max_attempts: 64,
      continuation_only: true,
      dependency_retry_reason: 'external_oof_pending',
      oof_producer: 'colab',
      full_fit_producer: 'colab',
    }))
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofProducer, 'colab')
    assert.equal(f.queued[0].message.fullFitProducer, 'colab')
  }

  // 3a. Full-fit pending (Colab full-fit: external_full_fit_pending + authorized_at)
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback(buildJobCallback(ticket, {
      cohort_id: 'r33-cohort-ff-colab',
      continuation_attempt: 5,
      continuation_max_attempts: 64,
      continuation_only: true,
      dependency_retry_reason: 'external_full_fit_pending',
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      authorized_at: recentAuth,
    }))
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofProducer, 'colab')
    assert.equal(f.queued[0].message.fullFitProducer, 'colab')
    assert.equal(f.queued[0].message.oofAuthorizedAt, recentAuth)
  }

  // 3b. Full-fit pending (D1 Part-1 downgrade: oof=colab, full_fit=modal, modal_full_fit_still_running)
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'modal' })
    f.queued.length = 0
    const resp = await f.postCallback(buildJobCallback(ticket, {
      cohort_id: 'r33-cohort-ff-modal',
      continuation_attempt: 5,
      continuation_max_attempts: 64,
      continuation_only: true,
      dependency_retry_reason: 'modal_full_fit_still_running',
      oof_producer: 'colab',
      full_fit_producer: 'modal',
      authorized_at: recentAuth,
    }))
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofProducer, 'colab')
    assert.equal(f.queued[0].message.fullFitProducer, 'modal')
    assert.equal(f.queued[0].message.oofAuthorizedAt, recentAuth)
  }

  // M3 negative test 1: Colab monthly ticket receives triggered callback missing both oof_producer and full_fit_producer
  {
    const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    f.queued.length = 0
    const resp = await f.postCallback(buildJobCallback(ticket, {
      cohort_id: 'r33-cohort-m3',
      continuation_attempt: 5,
      continuation_max_attempts: 64,
      continuation_only: true,
      dependency_retry_reason: 'external_full_fit_pending',
      authorized_at: recentAuth,
      // oof_producer and full_fit_producer intentionally missing!
    }))
    assert.equal(resp.status, 200)
    assert.equal((await resp.json() as any).status, 'error')
    assert.equal(f.queued.length, 0)
    const row = await f.row(ticket.ticket_id)
    assert.equal(row.status, 'error')
    assert.equal(row.last_error, 'active8_oof_producer_missing:dispatch_truth_required')
  }

  // M3 negative test 2: Exclusive Colab signal with no expected producers and neither actual producer (ONLY dispatch_truth_required catches this)
  assert.throws(
    () => reconcileActive8OofProducers({
      cadence: 'monthly',
      payload: { dependency_retry_reason: 'external_oof_pending' },
      requireProducerWhenColab: true,
      expectModalWhenUnset: false,
    }),
    /^Error: active8_oof_producer_missing:dispatch_truth_required$/,
  )
}))

test('S1: daily active8 callback skips Ops D1 ticket metadata lookup (0 extra D1 SELECTs)', async () => withFixture(async (f) => {
  const executedSqls: string[] = []
  const wrappedOps = new Proxy(f.ops, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          executedSqls.push(sql)
          return target.prepare(sql)
        }
      }
      const value = Reflect.get(target, prop, target)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  f.env.OPS_DB = wrappedOps
  f.env.DB = wrappedOps

  f.queued.length = 0
  const resp = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'triggered',
    run_date: DAY,
    run_id: 'daily-run-s1',
    attempt_id: 'exec-1',
    scheduler_ticket_id: 'daily-ticket-s1',
    scheduler_run_id: 'daily-run-s1',
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'pending',
      cohort_id: 'daily-cohort-s1',
      continuation_attempt: 1,
      continuation_max_attempts: 12,
    },
  })
  assert.equal(resp.status, 200, await resp.text())
  assert.equal(f.queued.length, 1)
  const ticketSelects = executedSqls.filter((sql) => /SELECT[\s\S]*FROM\s+scheduler_execution_tickets_v1/i.test(sql))
  assert.equal(ticketSelects.length, 0, `daily active8 callback must not query Ops D1 tickets: ${JSON.stringify(ticketSelects)}`)
}))

test('S2: best-effort last_auth_reminder_at D1 write failure logs warning, returns 200, and still advances continuation (callback + queue)', async () => withFixture(async (f) => {
  const ticket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
  await f.ops.prepare('UPDATE scheduler_execution_tickets_v1 SET accepted_at=? WHERE ticket_id=?')
    .bind('2026-12-15 02:00:00', ticket.ticket_id).run()
  const acceptedMs = Date.parse('2026-12-15T02:00:00.000Z')

  const realNow = Date.now
  const prevWarn = console.warn
  const prevFetch = globalThis.fetch
  const warnings: unknown[][] = []
  let reminderWriteFailures = 0

  const wrappedOps = new Proxy(f.ops, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          if (/last_auth_reminder_at/i.test(sql)) {
            return {
              bind: () => ({
                run: async () => {
                  reminderWriteFailures += 1
                  throw new Error('D1_SIMULATED_REMINDER_WRITE_FAILURE')
                },
              }),
            }
          }
          return target.prepare(sql)
        }
      }
      const value = Reflect.get(target, prop, target)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  f.env.OPS_DB = wrappedOps
  f.env.DB = wrappedOps

  Date.now = () => acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS
  console.warn = (...args: unknown[]) => { warnings.push(args) }
  let controllerDispatches = 0
  globalThis.fetch = async () => {
    controllerDispatches += 1
    return Response.json({
      status: 'spawned',
      reason: 'durable_prep_first_oof_job_dispatched',
      cohort_id: 'r33-cohort-s2',
    })
  }

  try {
    // 1. Callback path: D1 failure on last_auth_reminder_at must NOT return 500 and MUST still enqueue continuation
    f.queued.length = 0
    const cb = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's2-reminder-d1-fail',
      attempt_id: 'exec-s2-cb',
      scheduler_ticket_id: ticket.ticket_id,
      scheduler_run_id: ticket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s2',
        continuation_attempt: 10,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cb.status, 200, 'best-effort last_auth_reminder_at failure must still return HTTP 200')
    assert.equal((await cb.json() as any).status, 'triggered')
    assert.equal(reminderWriteFailures, 1, 'injected D1 failure must have been exercised')
    assert.equal(f.queued.length, 1, 'callback must still enqueue continuation even when D1 reminder write fails')
    assert.equal(f.queued[0].message.oofContinuationAttempt, 11)
    assert.equal((await f.row(ticket.ticket_id)).status, 'triggered')
    assert.ok(
      warnings.some((entry) => String(entry[0]).includes('last_auth_reminder_at')),
      'must emit warning log on reminder D1 write failure',
    )

    // 2. Queue consumer path: D1 failure on last_auth_reminder_at must NOT throw and MUST still dispatch controller
    await processUpdateBatch(f.queued[0].message, f.env, {} as any)
    assert.equal(reminderWriteFailures, 2, 'queue consumer must also exercise best-effort D1 write')
    assert.equal(controllerDispatches, 1, 'queue consumer must still dispatch controller despite D1 reminder write failure')
  } finally {
    Date.now = realNow
    console.warn = prevWarn
    globalThis.fetch = prevFetch
  }
}))

test('S3: future authorized_at (>now+5m) is rejected on callback & queue, never shifts 36h window, and preserves prior valid authorized_at or pre-auth state', async () => withFixture(async (f) => {
  const realNow = Date.now
  const prevWarn = console.warn
  const prevFetch = globalThis.fetch
  const warnings: unknown[][] = []
  let fakeNowMs = Date.parse('2026-12-17T00:00:00.000Z')
  Date.now = () => fakeNowMs
  console.warn = (...args: unknown[]) => { warnings.push(args) }

  try {
    // Case A: Pre-auth ticket receives future authorized_at (now+5m01s and now+10d) -> rejected, stays pre-auth, still hits 7d timeout
    const preAuthTicket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
    await f.ops.prepare('UPDATE scheduler_execution_tickets_v1 SET accepted_at=? WHERE ticket_id=?')
      .bind('2026-12-15 00:00:00', preAuthTicket.ticket_id).run()
    const acceptedMs = Date.parse('2026-12-15T00:00:00.000Z')

    fakeNowMs = acceptedMs + 3 * 24 * 3600_000
    f.queued.length = 0
    const cbFuturePre = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's3-pre-future',
      scheduler_ticket_id: preAuthTicket.ticket_id,
      scheduler_run_id: preAuthTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s3-pre',
        continuation_attempt: 5,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        external_heartbeat: {
          authorized_at: new Date(fakeNowMs + 10 * 24 * 3600_000).toISOString(),
        },
      },
    })
    assert.equal(cbFuturePre.status, 200)
    assert.equal((await cbFuturePre.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, undefined, 'future authorized_at must not be forwarded to queue')
    assert.equal(
      JSON.parse((await f.row(preAuthTicket.ticket_id)).metadata_json).authorized_at,
      undefined,
      'future authorized_at must not be persisted to ticket metadata',
    )
    assert.ok(
      warnings.some((entry) => String(entry[0]).includes('future_authorized_at_rejected')),
      'future authorized_at rejection must be logged',
    )

    // At accepted_at + 7d + 1m, even if callback injects authorized_at = now + 10d, 7d pre-auth timeout MUST still fire
    fakeNowMs = acceptedMs + ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS + 60_000
    f.queued.length = 0
    const cbFuturePast7d = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's3-pre-future-7d',
      scheduler_ticket_id: preAuthTicket.ticket_id,
      scheduler_run_id: preAuthTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s3-pre',
        continuation_attempt: 63,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: new Date(fakeNowMs + 10 * 24 * 3600_000).toISOString(),
      },
    })
    assert.equal(cbFuturePast7d.status, 200)
    assert.equal((await cbFuturePast7d.json() as any).status, 'error')
    assert.equal(f.queued.length, 0)
    assert.match((await f.row(preAuthTicket.ticket_id)).last_error, /^active8_oof_colab_pre_auth_timeout_7d:/)

    // Case B: Post-auth ticket (authorized at T0) receives now+4m59s (accepted), then now+5m01s and now+10d (rejected -> preserves prior valid authorized_at)
    const t0Ms = Date.parse('2026-12-17T00:00:00.000Z')
    const t0Iso = new Date(t0Ms).toISOString()
    const postTicket = await f.admitMonthlyTicket({
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      authorized_at: t0Iso,
    })

    // Within +5m tolerance (+4m59s) is accepted as a valid re-authorization
    fakeNowMs = t0Ms + 2 * 3600_000
    const skewAllowedIso = new Date(fakeNowMs + (4 * 60 + 59) * 1000).toISOString()
    f.queued.length = 0
    const cbAllowedSkew = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's3-skew-ok',
      scheduler_ticket_id: postTicket.ticket_id,
      scheduler_run_id: postTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s3-post',
        continuation_attempt: 4,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: skewAllowedIso,
      },
    })
    assert.equal(cbAllowedSkew.status, 200)
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, skewAllowedIso)
    assert.equal(JSON.parse((await f.row(postTicket.ticket_id)).metadata_json).authorized_at, skewAllowedIso)
    assert.equal(JSON.parse((await f.row(postTicket.ticket_id)).metadata_json).reauthorized_count, 1)

    // Now inject +5m01s and +10d -> both MUST be rejected, preserving skewAllowedIso without bumping reauthorized_count
    fakeNowMs = Date.parse(skewAllowedIso) + 20 * 3600_000
    f.queued.length = 0
    const cbRejected5m01s = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's3-skew-bad-5m01s',
      scheduler_ticket_id: postTicket.ticket_id,
      scheduler_run_id: postTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s3-post',
        continuation_attempt: 20,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: new Date(fakeNowMs + ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS + 1000).toISOString(),
      },
    })
    assert.equal(cbRejected5m01s.status, 200)
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, skewAllowedIso, '+5m01s must not overwrite prior valid authorized_at')
    assert.equal(JSON.parse((await f.row(postTicket.ticket_id)).metadata_json).authorized_at, skewAllowedIso)
    assert.equal(JSON.parse((await f.row(postTicket.ticket_id)).metadata_json).reauthorized_count, 1)

    // Past 36h from skewAllowedIso, injecting now+10d MUST NOT extend the 36h window!
    fakeNowMs = Date.parse(skewAllowedIso) + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 60_000
    f.queued.length = 0
    const cbExpiredWithFuture = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's3-skew-expired',
      scheduler_ticket_id: postTicket.ticket_id,
      scheduler_run_id: postTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s3-post',
        continuation_attempt: 40,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: new Date(fakeNowMs + 10 * 24 * 3600_000).toISOString(),
      },
    })
    assert.equal(cbExpiredWithFuture.status, 200)
    assert.equal((await cbExpiredWithFuture.json() as any).status, 'error')
    assert.equal(f.queued.length, 0, 'future authorized_at must never extend an expired 36h window')
    assert.match(
      (await f.row(postTicket.ticket_id)).last_error,
      new RegExp(`^active8_oof_colab_post_auth_timeout_36h:authorized_at=${skewAllowedIso.replace(/[.+?^${}()|[\]\\]/g, '\\$&')}:`),
    )

    // Case C: Queue consumer rejects future oofAuthorizedAt and still enforces prior valid 36h cap with 0 controller calls
    const queueTicket = await f.admitMonthlyTicket({
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      authorized_at: t0Iso,
    })
    fakeNowMs = t0Ms + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 60_000
    let queueControllerCalls = 0
    globalThis.fetch = async () => { queueControllerCalls++; return Response.json({ status: 'spawned' }) }
    await processUpdateBatch({
      type: 'active8_oof_continuation',
      cursor: 0,
      triggerTime: DAY,
      runId: queueTicket.run_id,
      schedulerTicketId: queueTicket.ticket_id,
      schedulerRunId: queueTicket.run_id,
      oofCadence: 'monthly',
      oofExpectedCohortId: 'r33-cohort-s3-q',
      oofContinuationAttempt: 12,
      oofProducer: 'colab',
      fullFitProducer: 'colab',
      oofAuthorizedAt: new Date(fakeNowMs + 10 * 24 * 3600_000).toISOString(),
    }, f.env, {} as any)
    assert.equal(queueControllerCalls, 0, 'queue consumer must reject future oofAuthorizedAt and enforce prior 36h expiry')
    const qRow = await f.row(queueTicket.ticket_id)
    assert.equal(qRow.status, 'error')
    assert.match(qRow.last_error, /^active8_oof_colab_post_auth_timeout_36h:/)
  } finally {
    Date.now = realNow
    console.warn = prevWarn
    globalThis.fetch = prevFetch
  }
}))

test('S4: full-fit TOTP restarts 36h under latest-wins, while waiting for full-fit TOTP after OOF auth does NOT pause the OOF 36h clock', async () => withFixture(async (f) => {
  const realNow = Date.now
  const t0Ms = Date.parse('2026-12-17T00:00:00.000Z')
  const t0Iso = new Date(t0Ms).toISOString()
  let fakeNowMs = t0Ms + 3600_000
  Date.now = () => fakeNowMs

  try {
    // Part 1: Waiting for full-fit TOTP after OOF authorization does NOT pause the OOF 36h clock
    const waitTicket = await f.admitMonthlyTicket({
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      authorized_at: t0Iso,
    })

    // At T0 + 30h: OOF finished, now waiting for full-fit TOTP (no new authorized_at yet) -> still allowed under OOF's 36h
    fakeNowMs = t0Ms + 30 * 3600_000
    f.queued.length = 0
    const cbWaiting = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's4-wait-ff',
      scheduler_ticket_id: waitTicket.ticket_id,
      scheduler_run_id: waitTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s4-wait',
        continuation_attempt: 20,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cbWaiting.status, 200)
    assert.equal((await cbWaiting.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, t0Iso)

    // At T0 + 36h + 1m: still waiting for full-fit TOTP (no new authorized_at) -> MUST time out on OOF's 36h clock
    fakeNowMs = t0Ms + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 60_000
    f.queued.length = 0
    const cbWaitExpired = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's4-wait-ff-expired',
      scheduler_ticket_id: waitTicket.ticket_id,
      scheduler_run_id: waitTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s4-wait',
        continuation_attempt: 30,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cbWaitExpired.status, 200)
    assert.equal((await cbWaitExpired.json() as any).status, 'error')
    assert.equal(f.queued.length, 0)
    assert.match(
      (await f.row(waitTicket.ticket_id)).last_error,
      new RegExp(`^active8_oof_colab_post_auth_timeout_36h:authorized_at=${t0Iso.replace(/[.+?^${}()|[\]\\]/g, '\\$&')}:`),
    )

    // Part 2: Giving a new full-fit TOTP within 36h (at T0 + 35h) restarts the 36h window from that full-fit authorized_at
    const fullFitTicket = await f.admitMonthlyTicket({
      oof_producer: 'colab',
      full_fit_producer: 'colab',
      authorized_at: t0Iso,
    })
    const ffAuthMs = t0Ms + 35 * 3600_000
    const ffAuthIso = new Date(ffAuthMs).toISOString()
    fakeNowMs = ffAuthMs + 1000
    f.queued.length = 0
    const cbFfAuth = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's4-ff-reauth',
      scheduler_ticket_id: fullFitTicket.ticket_id,
      scheduler_run_id: fullFitTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s4-ff',
        continuation_attempt: 25,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        full_fit_dispatch: { authorized_at: ffAuthIso },
      },
    })
    assert.equal(cbFfAuth.status, 200)
    assert.equal((await cbFfAuth.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)
    assert.equal(f.queued[0].message.oofAuthorizedAt, ffAuthIso)
    const ffMeta = JSON.parse((await f.row(fullFitTicket.ticket_id)).metadata_json)
    assert.equal(ffMeta.authorized_at, ffAuthIso)
    assert.equal(ffMeta.reauthorized_count, 1)

    // At ffAuthMs + 36h exact (71h after OOF T0): still allowed
    fakeNowMs = ffAuthMs + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS
    f.queued.length = 0
    const cbFfExact36h = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's4-ff-36h-exact',
      scheduler_ticket_id: fullFitTicket.ticket_id,
      scheduler_run_id: fullFitTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s4-ff',
        continuation_attempt: 63,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cbFfExact36h.status, 200)
    assert.equal((await cbFfExact36h.json() as any).status, 'triggered')
    assert.equal(f.queued.length, 1)

    // At ffAuthMs + 36h + 1ms: times out cleanly anchored at ffAuthIso
    fakeNowMs = ffAuthMs + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 1
    f.queued.length = 0
    const cbFfExpired = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 's4-ff-36h-expired',
      scheduler_ticket_id: fullFitTicket.ticket_id,
      scheduler_run_id: fullFitTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-s4-ff',
        continuation_attempt: 63,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
      },
    })
    assert.equal(cbFfExpired.status, 200)
    assert.equal((await cbFfExpired.json() as any).status, 'error')
    assert.equal(f.queued.length, 0)
    assert.match(
      (await f.row(fullFitTicket.ticket_id)).last_error,
      new RegExp(`^active8_oof_colab_post_auth_timeout_36h:authorized_at=${ffAuthIso.replace(/[.+?^${}()|[\]\\]/g, '\\$&')}:`),
    )
  } finally {
    Date.now = realNow
  }
}))

test('F1: best-effort producer/authorized_at/reauthorized_count D1 writeback failure logs warning, returns 200, and still enqueues continuation', async () => withFixture(async (f) => {
  const realNow = Date.now
  const prevWarn = console.warn
  const prevFetch = globalThis.fetch
  const warnings: unknown[][] = []
  let metadataWriteFailures = 0

  const t0Ms = Date.parse('2026-12-17T00:00:00.000Z')
  const t0Iso = new Date(t0Ms).toISOString()
  let fakeNowMs = t0Ms + 60_000

  const firstAuthTicket = await f.admitMonthlyTicket({ oof_producer: 'colab', full_fit_producer: 'colab' })
  const reauthTicket = await f.admitMonthlyTicket({
    oof_producer: 'colab',
    full_fit_producer: 'colab',
    authorized_at: t0Iso,
  })

  const wrappedOps = new Proxy(f.ops, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          if (/UPDATE\s+scheduler_execution_tickets_v1[\s\S]*SET\s+metadata_json=[\s\S]*(oof_producer|full_fit_producer|authorized_at|reauthorized_count)/i.test(sql)) {
            return {
              bind: () => ({
                run: async () => {
                  metadataWriteFailures += 1
                  throw new Error('D1_SIMULATED_METADATA_WRITE_FAILURE')
                },
              }),
            }
          }
          return target.prepare(sql)
        }
      }
      const value = Reflect.get(target, prop, target)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  f.env.OPS_DB = wrappedOps
  f.env.DB = wrappedOps

  Date.now = () => fakeNowMs
  console.warn = (...args: unknown[]) => { warnings.push(args) }
  const dispatchedBodies: Array<Record<string, unknown>> = []
  globalThis.fetch = async (_input, init) => {
    dispatchedBodies.push(JSON.parse(String(init?.body)))
    return Response.json({
      status: 'spawned',
      reason: 'durable_prep_first_oof_job_dispatched',
      cohort_id: 'r33-cohort-f1',
    })
  }

  try {
    // 1. First authorized_at writeback throws D1 error -> HTTP 200, triggered, continuation enqueued with resolved fields
    f.queued.length = 0
    const cbFirst = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'f1-first-auth-d1-fail',
      attempt_id: 'exec-f1-1',
      scheduler_ticket_id: firstAuthTicket.ticket_id,
      scheduler_run_id: firstAuthTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-f1',
        continuation_attempt: 3,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_oof_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        authorized_at: t0Iso,
      },
    })
    assert.equal(cbFirst.status, 200, 'best-effort metadata_json writeback failure must still return HTTP 200')
    assert.equal((await cbFirst.json() as any).status, 'triggered')
    assert.equal(metadataWriteFailures, 1, 'injected D1 metadata_json failure must have been exercised on first auth')
    assert.equal(f.queued.length, 1, 'callback must still enqueue continuation when metadata_json writeback fails')
    assert.equal(f.queued[0].message.oofContinuationAttempt, 4)
    assert.equal(f.queued[0].message.oofProducer, 'colab')
    assert.equal(f.queued[0].message.fullFitProducer, 'colab')
    assert.equal(f.queued[0].message.oofAuthorizedAt, t0Iso)
    assert.equal((await f.row(firstAuthTicket.ticket_id)).status, 'triggered')
    assert.ok(
      warnings.some((entry) => String(entry[0]).includes('producer/authorized_at')),
      'must emit warning log on producer/authorized_at metadata D1 write failure',
    )

    // 2. Re-authorization (authorized_at + reauthorized_count) writeback throws D1 error -> still HTTP 200 & enqueue,
    //    and queue consumer carries forward msg.oofAuthorizedAt (latest-wins) so continuation dispatches past T0+36h
    const reauthMs = t0Ms + 35 * 3600_000
    const reauthIso = new Date(reauthMs).toISOString()
    fakeNowMs = reauthMs + 2 * 3600_000 // T0 + 37h (past old T0+36h, within reauth+36h)
    f.queued.length = 0
    const cbReauth = await f.postCallback({
      task: 'active8-oof-monthly',
      status: 'triggered',
      run_date: DAY,
      run_id: 'f1-reauth-d1-fail',
      attempt_id: 'exec-f1-2',
      scheduler_ticket_id: reauthTicket.ticket_id,
      scheduler_run_id: reauthTicket.run_id,
      metadata: {
        cadence: 'monthly',
        lifecycle_status: 'pending',
        cohort_id: 'r33-cohort-f1-reauth',
        continuation_attempt: 12,
        continuation_max_attempts: 64,
        dependency_retry_reason: 'external_full_fit_pending',
        oof_producer: 'colab',
        full_fit_producer: 'colab',
        full_fit_dispatch: { authorized_at: reauthIso },
      },
    })
    assert.equal(cbReauth.status, 200, 'reauthorization metadata_json D1 failure must still return HTTP 200')
    assert.equal((await cbReauth.json() as any).status, 'triggered')
    assert.equal(metadataWriteFailures, 2, 'injected D1 metadata_json failure must have been exercised on reauthorization')
    assert.equal(f.queued.length, 1, 'callback must still enqueue continuation on reauthorization metadata_json D1 failure')
    assert.equal(f.queued[0].message.oofAuthorizedAt, reauthIso)

    // Queue consumer receives msg.oofAuthorizedAt=reauthIso while ticket still has stale t0Iso -> latest-wins succeeds
    await processUpdateBatch(f.queued[0].message, f.env, {} as any)
    assert.equal(dispatchedBodies.length, 1, 'queue consumer must still dispatch controller using msg.oofAuthorizedAt')
    assert.equal(dispatchedBodies[0].oof_producer, 'colab')
    assert.equal(dispatchedBodies[0].full_fit_producer, 'colab')
  } finally {
    Date.now = realNow
    console.warn = prevWarn
    globalThis.fetch = prevFetch
  }
}))
