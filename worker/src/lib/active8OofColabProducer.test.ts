import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { buildAdminGcpTriggerTaskMap } from './adminTriggerGcpTasks'
import {
  ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS,
  ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS,
  active8OofColabContinuationDelay,
  active8OofContinuationDelay,
} from './active8OofContinuationPolicy'
import {
  evaluateColabContinuationBudget,
  extractAuthorizedAtFromPayload,
  parseActive8TriggerProducers,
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

    const admitMonthlyTicket = async (
      metadata: Record<string, unknown> = {},
      task: 'active8-oof-monthly' | 'active8-oof-weekly' = 'active8-oof-monthly',
    ) => {
      const admitted = await admitSchedulerExecutionTicket(ops as any, {
        identity: schedulerDeliveryIdentity(new Headers({
          'X-CloudScheduler-JobName': `projects/local/locations/asia-east1/jobs/${task}`,
          'X-CloudScheduler-ScheduleTime': `${DAY}T02:00:00Z`,
        })),
        task,
        requestedRunDate: DAY,
        proposedRunId: `${task}:${DAY}:fixture`,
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
    assert.match(row.last_error, /active8_oof_producer_missing/)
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

test('pure policy helpers: authorized_at extraction, 36h boundary, and Colab collision retry', () => {
  const baseMs = Date.parse('2026-12-17T00:00:00.000Z')
  assert.equal(extractAuthorizedAtFromPayload({ authorized_at: '2026-12-17T00:00:00+00:00' }), '2026-12-17T00:00:00.000Z')
  assert.equal(extractAuthorizedAtFromPayload({ external_authorized_at: '2026-12-17T01:00:00Z' }), '2026-12-17T01:00:00.000Z')
  assert.equal(extractAuthorizedAtFromPayload({ external_heartbeat: { authorized_at: '2026-12-17T02:00:00Z' } }), '2026-12-17T02:00:00.000Z')
  assert.equal(extractAuthorizedAtFromPayload({ authorized_at: null }), null)
  assert.throws(() => extractAuthorizedAtFromPayload({ authorized_at: 'not-a-timestamp' }), /active8_oof_colab_authorized_at_invalid/)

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

  // Colab collision retry works past attempt 64 when pre-auth, and stops past 36h post-auth
  const colabCollision = planActive8OofColabContinuationCollisionRetry(
    'active8_oof_lifecycle status=pending cadence=monthly cohort=c1 promoted=false reason=materialization_job_active',
    80,
    null,
  )
  assert.deepEqual(colabCollision, { attempt: 81, delaySeconds: 1800 })
  assert.equal(active8OofColabContinuationDelay(81), 1800)
  assert.throws(
    () => planActive8OofColabContinuationCollisionRetry(
      'active8_oof_lifecycle status=pending cadence=monthly cohort=c1 promoted=false reason=materialization_job_active',
      2,
      '2026-12-17T00:00:00Z',
      baseMs + ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS + 1000,
    ),
    /active8_oof_colab_post_auth_timeout_36h/,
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
