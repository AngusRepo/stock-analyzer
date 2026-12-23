import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import {
  R33_AUTO_PROMO_CALLBACK_TIMEOUT_SECONDS,
  checkR33AutoPromotionCallbackTimeout,
  classifyR33AutoPromotionOutcome,
  runR33AutoPromotion,
} from './controllerDailyWorkflows'
import { processUpdateBatch } from './updateOrchestrator'
import { buildAdminGcpTriggerTaskMap } from './adminTriggerGcpTasks'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { withOpsRuntimeScope } from './opsRuntimeScope'
import {
  classifySchedulerRunSummary,
  getTaskDisplayName,
  logSchedulerRunResult,
  type SchedulerRunLogEntry,
} from './schedulerRunLogger'
import { shouldRunScheduledTask, TASK_POLICIES } from './schedulerPolicy'
import { SCHEDULER_DEPENDENCY_MAP } from './schedulerDependencyMap'
import { schedulerSummaryZh } from './schedulerSummaryZh'

const DISCORD_WEBHOOK_URL = 'https://discord.test/api/webhooks/r33-auto-promo'
const CONTROLLER_URL = 'https://controller.test'
const SERVICE_TOKEN = 'test-service-token-123456'
const TICKETS_MIGRATION = fs.readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8')

function makeMemoryKv(initial: Record<string, string> = {}) {
  const store = new Map<string, string>(Object.entries(initial))
  return {
    store,
    async get(key: string, type?: 'text' | 'json') {
      const value = store.get(key)
      if (value === undefined) return null
      if (type === 'json') return JSON.parse(value)
      return value
    },
    async put(key: string, value: string) {
      store.set(key, String(value))
    },
    async delete(key: string) {
      store.delete(key)
    },
  }
}

async function withTestEnv<T>(
  kvInitial: Record<string, string>,
  run: (ctx: {
    env: any
    kv: ReturnType<typeof makeMemoryKv>
    opsDb: D1Database
    queued: Array<{ message: any; options: any }>
  }) => Promise<T>,
): Promise<T> {
  const mf = createLocalBindings({ d1Databases: ['OPS'] })
  try {
    const opsDb = await mf.getD1Database('OPS') as unknown as D1Database
    for (const statement of TICKETS_MIGRATION.replace(/^--.*$/gm, '').split(';').map((s) => s.trim()).filter(Boolean)) {
      await opsDb.prepare(statement).run()
    }
    const kv = makeMemoryKv({
      'market:twse_holiday_schedule:v2:2027': JSON.stringify({
        schemaVersion: 'twse-holiday-schedule-v2',
        year: 2027,
        dates: ['2027-01-01'],
        fetchedAt: '2027-01-01T00:00:00Z',
      }),
      'market:twse_adhoc_closure_check:v1:2027-02-08': 'open',
      ...kvInitial,
    })
    const queued: Array<{ message: any; options: any }> = []
    const env = {
      ML_CONTROLLER_URL: CONTROLLER_URL,
      ML_CONTROLLER_SECRET: 'ctrl-secret-123456',
      STOCKVISION_AUTH_TOKEN: SERVICE_TOKEN,
      DISCORD_WEBHOOK_URL,
      KV: kv,
      DB: opsDb,
      OPS_DB: opsDb,
      MARKET_DB: opsDb,
      CORE_DB: opsDb,
      PAPER_DB: opsDb,
      LEARNING_DB: opsDb,
      UPDATE_QUEUE: {
        send: async (message: any, options?: any) => {
          queued.push({ message, options: options ?? null })
        },
      },
    } as any
    return await run({ env, kv, opsDb, queued })
  } finally {
    await mf.dispose()
  }
}

function assertCleanChineseSummary(summary: string) {
  const zh = schedulerSummaryZh('r33-auto-promotion', summary)
  assert.ok(zh, `schedulerSummaryZh must format summary: ${summary}`)
  assert.match(zh!, /[\u4e00-\u9fff]/, `summaryZh must be Chinese: ${zh}`)
  assert.doesNotMatch(zh!, /\b[A-Za-z][\w.-]*=\S/, `summaryZh must not leak key=value: ${zh}`)
  assert.doesNotMatch(zh!, /\b[a-z][a-z0-9]*(?:_[a-z0-9]+)+\b/i, `summaryZh must not leak snake_case: ${zh}`)
}

test('r33-auto-promotion calls POST /r33/auto_promotion/run with { as_of, run_id, callback_task } and rehearsal (assume_live_cohort + rehearsal_cohort_id)', async () => {
  const origFetch = globalThis.fetch
  const requests: Array<{ url: string; method: string; body: any }> = []
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    requests.push({
      url: String(input),
      method: init?.method ?? 'GET',
      body: JSON.parse(String(init?.body ?? '{}')),
    })
    return new Response(JSON.stringify({
      status: 'verified',
      cohort_id: '2027-02',
      mode: 'on',
    }), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }) as typeof fetch

  try {
    await withTestEnv({}, async ({ env }) => {
      const summary1 = await runR33AutoPromotion(env, '2027-02-08', {
        schedulerTicketId: 'ticket-1',
        schedulerRunId: 'run-1',
      })
      assert.equal(requests.length, 1)
      assert.equal(requests[0].url, `${CONTROLLER_URL}/r33/auto_promotion/run`)
      assert.equal(requests[0].method, 'POST')
      assert.deepEqual(requests[0].body, {
        as_of: '2027-02-08',
        run_id: 'run-1',
        callback_task: 'r33-auto-promotion',
        scheduler_ticket_id: 'ticket-1',
        scheduler_run_id: 'run-1',
      })
      assert.equal(classifySchedulerRunSummary(summary1), 'success')
      assertCleanChineseSummary(summary1)

      // F3 (SPEC §14-1): rehearsal supports both assume_live_cohort and cohort_id via admin trigger query params
      const routes = createAdminTriggerRoutes({
        buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
      })
      const respBoth = await routes.request(
        '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1&assume_live_cohort=2026-11&rehearsal_cohort_id=2026-12',
        { method: 'POST', headers: { Authorization: `Bearer ${SERVICE_TOKEN}` } },
        env,
      )
      assert.equal(respBoth.status, 200)
      assert.deepEqual(requests[1].body.rehearsal, {
        assume_live_cohort: '2026-11',
        cohort_id: '2026-12',
      })
      assert.ok(requests[1].body.scheduler_ticket_id, 'trigger must forward scheduler_ticket_id')
      assert.ok(requests[1].body.scheduler_run_id, 'trigger must forward scheduler_run_id')

      const respCohortOnly = await routes.request(
        '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1&rehearsal_cohort_id=2026-12',
        { method: 'POST', headers: { Authorization: `Bearer ${SERVICE_TOKEN}` } },
        env,
      )
      assert.equal(respCohortOnly.status, 200)
      assert.deepEqual(requests[2].body.rehearsal, { cohort_id: '2026-12' })

      const respAssumeOnly = await routes.request(
        '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1&assume_live_cohort=2026-11',
        { method: 'POST', headers: { Authorization: `Bearer ${SERVICE_TOKEN}` } },
        env,
      )
      assert.equal(respAssumeOnly.status, 200)
      assert.deepEqual(requests[3].body.rehearsal, { assume_live_cohort: '2026-11' })
    })
  } finally {
    globalThis.fetch = origFetch
  }
})

test('r33-auto-promotion notification paths: every alerting status triggers operatorAlert via schedulerRunLogger, while verified/off/dry_run/applied_unverified/wait/noop do NOT notify', async () => {
  const alertCases: Array<{
    name: string
    payload: Record<string, unknown>
    expectedOutcome: string
    expectCritical: boolean
  }> = [
    {
      name: 'hold',
      payload: { status: 'hold', cohort_id: '2027-02', mode: 'on', hold_reason: 'opb_warm_start_disabled' },
      expectedOutcome: 'hold',
      expectCritical: false,
    },
    {
      name: 'held',
      payload: { status: 'held', cohort_id: '2027-02', mode: 'on', hold_reason: 'degradation_composition_net_excess' },
      expectedOutcome: 'held',
      expectCritical: false,
    },
    {
      name: 'hold_prefixed',
      payload: { status: 'hold:selection_fail_closed', cohort_id: '2027-02', mode: 'on' },
      expectedOutcome: 'hold',
      expectCritical: false,
    },
    {
      name: 'rollback',
      payload: { status: 'rollback', cohort_id: '2027-02', mode: 'on', reason: 'h2_fail_attributable' },
      expectedOutcome: 'rollback',
      expectCritical: false,
    },
    {
      name: 'rolled_back',
      payload: { status: 'rolled_back', cohort_id: '2027-02', mode: 'on', reason: 'h1_resolver_mismatch' },
      expectedOutcome: 'rolled_back',
      expectCritical: false,
    },
    {
      name: 'rollback_failed',
      payload: { status: 'rollback_failed', cohort_id: '2027-02', mode: 'on', error: 'reinstate_rejected' },
      expectedOutcome: 'rollback_failed',
      expectCritical: true,
    },
    {
      name: 'critical',
      payload: { status: 'critical', cohort_id: '2027-02', mode: 'on', reason: 'step_drift_detected' },
      expectedOutcome: 'critical',
      expectCritical: true,
    },
    {
      name: 'inconclusive',
      payload: { status: 'inconclusive', cohort_id: '2027-02', mode: 'on', reason: 'pipeline_infra_timeout' },
      expectedOutcome: 'inconclusive',
      expectCritical: false,
    },
    {
      name: 'halted_by_kill_switch',
      payload: { status: 'halted_by_kill_switch', cohort_id: '2027-02', mode: 'off', reason: 'mode_flipped_off_step_3' },
      expectedOutcome: 'halted_by_kill_switch',
      expectCritical: false,
    },
    {
      name: 'lock_lost',
      payload: { status: 'lock_lost', cohort_id: '2027-02', mode: 'on', reason: 'lease_generation_mismatch' },
      expectedOutcome: 'lock_lost',
      expectCritical: false,
    },
    {
      name: 'unknown_status_fail_closed',
      payload: { status: 'unexpected_mystery_state', cohort_id: '2027-02', mode: 'on' },
      expectedOutcome: 'unknown_status',
      expectCritical: false,
    },
    {
      name: 'missing_status_fail_closed',
      payload: { cohort_id: '2027-02', mode: 'on' },
      expectedOutcome: 'unknown_status',
      expectCritical: false,
    },
  ]

  const nonAlertCases: Array<{
    name: string
    payload: Record<string, unknown>
    expectedSchedulerStatus: 'success' | 'skipped' | 'waiting'
  }> = [
    {
      name: 'verified',
      payload: { status: 'verified', cohort_id: '2027-02', mode: 'on' },
      expectedSchedulerStatus: 'success',
    },
    {
      name: 'off',
      payload: { status: 'off', mode: 'off' },
      expectedSchedulerStatus: 'skipped',
    },
    {
      name: 'dry_run',
      payload: { status: 'dry_run', cohort_id: '2026-12', mode: 'dry_run' },
      expectedSchedulerStatus: 'success',
    },
    {
      name: 'applied_unverified',
      payload: { status: 'applied_unverified', cohort_id: '2027-02', mode: 'on' },
      expectedSchedulerStatus: 'success',
    },
    {
      name: 'wait',
      payload: { status: 'wait', cohort_id: '2027-02', mode: 'on', reason: 'non_trading_day' },
      expectedSchedulerStatus: 'skipped',
    },
    {
      name: 'noop',
      payload: { status: 'noop', mode: 'on', reason: 'no_unverified_or_sealed_cohort' },
      expectedSchedulerStatus: 'skipped',
    },
  ]

  const origFetch = globalThis.fetch
  try {
    // 1. Alerting statuses: every case throws -> adminTriggerRoutes logs status=error -> operatorAlert sends 1 alert.
    for (const tc of alertCases) {
      const alertsSent: string[] = []
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        if (url === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
          return new Response(JSON.stringify(tc.payload), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          })
        }
        if (url === DISCORD_WEBHOOK_URL) {
          const parsed = JSON.parse(String(init?.body ?? '{}'))
          alertsSent.push(String(parsed.content ?? ''))
          return new Response(null, { status: 204 })
        }
        throw new Error(`unexpected fetch url: ${url}`)
      }) as typeof fetch

      const outcome = classifyR33AutoPromotionOutcome(tc.payload, '2027-02-08')
      assert.equal(outcome.normalizedStatus, tc.expectedOutcome, `[${tc.name}] normalizedStatus`)
      assert.equal(outcome.schedulerStatus, 'error', `[${tc.name}] schedulerStatus`)
      assert.equal(outcome.notification, tc.expectCritical ? 'critical' : 'alert', `[${tc.name}] notification`)
      assertCleanChineseSummary(outcome.summary)

      await withTestEnv({}, async ({ env, kv }) => {
        const routes = createAdminTriggerRoutes({
          buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
        })
        const response = await routes.request(
          '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1',
          {
            method: 'POST',
            headers: { Authorization: `Bearer ${SERVICE_TOKEN}` },
          },
          env,
        )
        assert.equal(response.status, 500, `[${tc.name}] HTTP status must be 500 on alerting outcome`)
        const runLog = await kv.get('scheduler:run:r33-auto-promotion:2027-02-08', 'json') as SchedulerRunLogEntry | null
        assert.equal(runLog?.status, 'error', `[${tc.name}] scheduler run log must record error`)
        assert.equal(alertsSent.length, 1, `[${tc.name}] must send exactly 1 operatorAlert`)
        assert.match(alertsSent[0], /R33 Auto Promotion/, `[${tc.name}] alert must name task`)
        assert.match(alertsSent[0], new RegExp(`outcome=${tc.expectedOutcome}`), `[${tc.name}] alert must include outcome`)
        if (tc.expectCritical) {
          assert.match(alertsSent[0], /severity=critical/, `[${tc.name}] critical alert must include severity=critical`)
        }
      })
    }

    // 2. Non-alerting statuses: every case succeeds with 0 operatorAlerts sent.
    for (const tc of nonAlertCases) {
      const alertsSent: string[] = []
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        if (url === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
          return new Response(JSON.stringify(tc.payload), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          })
        }
        if (url === DISCORD_WEBHOOK_URL) {
          const parsed = JSON.parse(String(init?.body ?? '{}'))
          alertsSent.push(String(parsed.content ?? ''))
          return new Response(null, { status: 204 })
        }
        throw new Error(`unexpected fetch url: ${url}`)
      }) as typeof fetch

      const outcome = classifyR33AutoPromotionOutcome(tc.payload, '2027-02-08')
      assert.equal(outcome.notification, 'none', `[${tc.name}] must not alert`)
      assert.equal(outcome.schedulerStatus, tc.expectedSchedulerStatus, `[${tc.name}] schedulerStatus`)
      assertCleanChineseSummary(outcome.summary)

      await withTestEnv({}, async ({ env, kv }) => {
        const routes = createAdminTriggerRoutes({
          buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
        })
        const response = await withOpsRuntimeScope(env, () =>
          routes.request(
            '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1',
            {
              method: 'POST',
              headers: { Authorization: `Bearer ${SERVICE_TOKEN}` },
            },
            env,
          ),
        )
        assert.equal(response.status, 200, `[${tc.name}] HTTP status must be 200`)
        const runLog = await kv.get('scheduler:run:r33-auto-promotion:2027-02-08', 'json') as SchedulerRunLogEntry | null
        assert.equal(runLog?.status, tc.expectedSchedulerStatus, `[${tc.name}] scheduler run log status`)
        assert.equal(alertsSent.length, 0, `[${tc.name}] must send 0 operatorAlerts`)
      })
    }
  } finally {
    globalThis.fetch = origFetch
  }
})

test('r33-auto-promotion fails closed and alerts on controller HTTP 500 or non-JSON body', async () => {
  const origFetch = globalThis.fetch
  try {
    for (const [label, responder] of [
      ['http_500', () => new Response('internal_error', { status: 500 })],
      ['invalid_json', () => new Response('<html>bad gateway</html>', { status: 200 })],
    ] as const) {
      const alertsSent: string[] = []
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        if (url === `${CONTROLLER_URL}/r33/auto_promotion/run`) return responder()
        if (url === DISCORD_WEBHOOK_URL) {
          alertsSent.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
          return new Response(null, { status: 204 })
        }
        throw new Error(`unexpected fetch url: ${url}`)
      }) as typeof fetch

      await withTestEnv({}, async ({ env }) => {
        const routes = createAdminTriggerRoutes({
          buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
        })
        const response = await routes.request(
          '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1',
          {
            method: 'POST',
            headers: { Authorization: `Bearer ${SERVICE_TOKEN}` },
          },
          env,
        )
        assert.equal(response.status, 500, `[${label}] must return 500`)
        assert.equal(alertsSent.length, 1, `[${label}] must alert operator`)
      })
    }
  } finally {
    globalThis.fetch = origFetch
  }
})

test('scheduler-callback path for r33-auto-promotion alerts on status=error and stays silent on success/skipped', async () => {
  const origFetch = globalThis.fetch
  try {
    for (const [status, summary, expectedAlerts] of [
      ['error', 'r33-auto-promotion status=error outcome=hold cohort=2027-02 mode=on as_of=2027-02-08 reason=opb_warm_start_disabled', 1],
      ['error', 'r33-auto-promotion status=error severity=critical outcome=rollback_failed cohort=2027-02 mode=on as_of=2027-02-08 reason=reinstate_rejected', 1],
      ['success', 'r33-auto-promotion outcome=verified cohort=2027-02 mode=on as_of=2027-02-08', 0],
      ['skipped', 'status=skipped r33-auto-promotion outcome=off mode=off as_of=2027-02-08', 0],
    ] as const) {
      const alertsSent: string[] = []
      globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
        if (String(input) === DISCORD_WEBHOOK_URL) {
          alertsSent.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
          return new Response(null, { status: 204 })
        }
        throw new Error(`unexpected fetch url: ${String(input)}`)
      }) as typeof fetch

      await withTestEnv({}, async ({ env }) => {
        const res = await withOpsRuntimeScope(env, () =>
          adminControlRoutes.request(
            '/api/admin/scheduler-callback',
            {
              method: 'POST',
              headers: {
                Authorization: `Bearer ${SERVICE_TOKEN}`,
                'Content-Type': 'application/json',
              },
              body: JSON.stringify({
                task: 'r33-auto-promotion',
                status,
                summary,
                duration_ms: 1200,
                run_date: '2027-02-08',
              }),
            },
            env,
          ),
        )
        assert.equal(res.status, 200, `scheduler-callback status=${status} must return 200`)
        assert.equal(alertsSent.length, expectedAlerts, `scheduler-callback status=${status} alert count`)
      })
    }
  } finally {
    globalThis.fetch = origFetch
  }
})

test('r33-auto-promotion rejects async trigger without sync=1 and honors trading-day calendar policy + PAUSED manifest contract', async () => {
  await withTestEnv({ 'holiday:2027-02-09': 'Lunar New Year' }, async ({ env, kv }) => {
    const routes = createAdminTriggerRoutes({
      buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
    })
    const asyncResp = await routes.request(
      '/api/admin/trigger/r33-auto-promotion?date=2027-02-08&force=1',
      {
        method: 'POST',
        headers: { Authorization: `Bearer ${SERVICE_TOKEN}` },
      },
      env,
    )
    assert.equal(asyncResp.status, 409, 'r33-auto-promotion must require sync=1')

    // Policy: weekday trading day runs; weekend & TWSE holiday skip (protects prior sealed L3 before next premarket).
    assert.deepEqual(TASK_POLICIES['r33-auto-promotion']?.kind, 'trading_day')
    assert.equal(TASK_POLICIES['r33-auto-promotion']?.holidayGated, true)
    const weekdayRun = await shouldRunScheduledTask({
      task: 'r33-auto-promotion',
      kv: kv as any,
      nowTw: new Date('2027-02-08T20:30:00Z'), // Monday 2027-02-08 20:30 TW wall clock
    })
    assert.equal(weekdayRun.shouldRun, true)
    const holidaySkip = await shouldRunScheduledTask({
      task: 'r33-auto-promotion',
      kv: kv as any,
      nowTw: new Date('2027-02-09T20:30:00Z'), // Tuesday holiday
    })
    assert.equal(holidaySkip.shouldRun, false)
    const weekendSkip = await shouldRunScheduledTask({
      task: 'r33-auto-promotion',
      kv: kv as any,
      nowTw: new Date('2027-02-07T20:30:00Z'), // Sunday
    })
    assert.equal(weekendSkip.shouldRun, false)

    // Manifest + dependency map + display name contracts
    const manifest = JSON.parse(fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
      jobs: Array<{ id: string; task: string; schedule: string; query?: string; attemptDeadline?: string; desiredState?: string }>
    }
    const job = manifest.jobs.find((entry) => entry.id === 'r33-auto-promotion')
    assert.ok(job, 'r33-auto-promotion must exist in infra/gcp-scheduler-jobs.json')
    assert.equal(job!.task, 'r33-auto-promotion')
    assert.equal(job!.schedule, '30 12 * * 1-5')
    assert.equal(job!.query, 'sync=1')
    assert.equal(job!.attemptDeadline, '300s')
    assert.equal(job!.desiredState, 'PAUSED')
    assert.ok(SCHEDULER_DEPENDENCY_MAP['r33-auto-promotion'])
    assert.equal(getTaskDisplayName('r33-auto-promotion'), 'R33 Auto Promotion')

    // S1: wait summary carries reason (bundle_not_sealed / outside_window / lock_busy) without alerting
    const waitOutcome = classifyR33AutoPromotionOutcome(
      { status: 'wait', cohort_id: '2027-02', mode: 'on', reason: 'bundle_not_sealed' },
      '2027-02-08',
    )
    assert.equal(waitOutcome.notification, 'none')
    assert.equal(waitOutcome.schedulerStatus, 'skipped')
    assert.match(waitOutcome.summary, /\breason=bundle_not_sealed\b/)
    assertCleanChineseSummary(waitOutcome.summary)

    // Direct logSchedulerRunResult smoke check for non-alerting status never writes alert dedup key
    await logSchedulerRunResult(kv as any, 'r33-auto-promotion', {
      status: 'success',
      summary: 'r33-auto-promotion outcome=verified cohort=2027-02 mode=on as_of=2027-02-08',
      duration_ms: 500,
      run_date: '2027-02-08',
    }, env)
    assert.equal(kv.store.get('cron:alert:r33-auto-promotion:2027-02-08'), undefined)
  })
})

test('F1 (SPEC §14-7): async 202 Cloud Run Job dispatch settles ticket as triggered, enqueues 45m watchdog, and closes via scheduler-callback', async () => {
  const origFetch = globalThis.fetch
  const alertsSent: string[] = []
  let runCalls = 0
  let statusCalls = 0
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (url === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
      runCalls += 1
      const body = JSON.parse(String(init?.body ?? '{}'))
      return new Response(JSON.stringify({
        status: 'triggered',
        backend: 'cloud_run_job',
        run_id: body.run_id,
        execution_id: 'exec-r33-001',
      }), { status: 202, headers: { 'Content-Type': 'application/json' } })
    }
    if (url === `${CONTROLLER_URL}/r33/auto_promotion/status`) {
      statusCalls += 1
      return new Response(JSON.stringify({ mode: 'on', cohort_id: '2027-02', record: { status: 'verified' } }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      })
    }
    if (url === DISCORD_WEBHOOK_URL) {
      alertsSent.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
      return new Response(null, { status: 204 })
    }
    throw new Error(`unexpected fetch url: ${url}`)
  }) as typeof fetch

  try {
    await withTestEnv({}, async ({ env, kv, opsDb, queued }) => {
      const routes = createAdminTriggerRoutes({
        buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
      })
      const triggerResp = await withOpsRuntimeScope(env, () =>
        routes.request(
          '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1',
          { method: 'POST', headers: { Authorization: `Bearer ${SERVICE_TOKEN}` } },
          env,
        ),
      )
      assert.equal(triggerResp.status, 200)
      const triggerJson = await triggerResp.json() as any
      assert.equal(runCalls, 1)
      assert.equal(alertsSent.length, 0)
      assertCleanChineseSummary(triggerJson.result)

      const ticketAfterTrigger = await opsDb.prepare(
        'SELECT status, run_id FROM scheduler_execution_tickets_v1 WHERE ticket_id=?',
      ).bind(triggerJson.ticket_id).first<{ status: string; run_id: string }>()
      assert.equal(ticketAfterTrigger?.status, 'triggered', 'ticket must remain triggered until callback')

      const runLogAfterTrigger = await kv.get('scheduler:run:r33-auto-promotion:2027-02-08', 'json') as SchedulerRunLogEntry | null
      assert.equal(runLogAfterTrigger?.status, 'triggered')

      assert.equal(queued.length, 1, 'must enqueue 45m callback timeout watchdog')
      assert.equal(queued[0].message.type, 'r33_auto_promotion_timeout_check')
      assert.equal(queued[0].message.schedulerTicketId, triggerJson.ticket_id)
      assert.equal(queued[0].message.schedulerRunId, triggerJson.run_id)
      assert.equal(queued[0].options?.delaySeconds, R33_AUTO_PROMO_CALLBACK_TIMEOUT_SECONDS)

      // Callback closes ticket with engine_result -> verified -> success, 0 alerts
      const cbResp = await withOpsRuntimeScope(env, () =>
        adminControlRoutes.request(
          '/api/admin/scheduler-callback',
          {
            method: 'POST',
            headers: { Authorization: `Bearer ${SERVICE_TOKEN}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({
              task: 'r33-auto-promotion',
              status: 'success',
              run_date: '2027-02-08',
              run_id: triggerJson.run_id,
              scheduler_ticket_id: triggerJson.ticket_id,
              scheduler_run_id: triggerJson.run_id,
              duration_ms: 95_000,
              metadata: {
                engine_result: { status: 'verified', cohort_id: '2027-02', mode: 'on' },
              },
            }),
          },
          env,
        ),
      )
      assert.equal(cbResp.status, 200)
      assert.equal(alertsSent.length, 0)
      const ticketAfterCb = await opsDb.prepare(
        'SELECT status FROM scheduler_execution_tickets_v1 WHERE ticket_id=?',
      ).bind(triggerJson.ticket_id).first<{ status: string }>()
      assert.equal(ticketAfterCb?.status, 'success')

      // When 45m watchdog fires after callback already settled, it is a no-op (0 status probes, 0 alerts)
      await processUpdateBatch(queued[0].message, env, {} as any)
      assert.equal(statusCalls, 0, 'watchdog must not probe controller after callback settled ticket')
      assert.equal(alertsSent.length, 0)
    })
  } finally {
    globalThis.fetch = origFetch
  }
})

test('F1 (SPEC §14-7): 45m callback timeout probes GET /r33/auto_promotion/status and alerts outcome=controller_timeout', async () => {
  const origFetch = globalThis.fetch
  const alertsSent: string[] = []
  let statusCalls = 0
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (url === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
      const body = JSON.parse(String(init?.body ?? '{}'))
      return new Response(JSON.stringify({
        status: 'triggered',
        run_id: body.run_id,
        execution_id: 'exec-r33-stalled',
      }), { status: 202, headers: { 'Content-Type': 'application/json' } })
    }
    if (url === `${CONTROLLER_URL}/r33/auto_promotion/status`) {
      statusCalls += 1
      return new Response(JSON.stringify({
        mode: 'on',
        cohort_id: '2027-02',
        record: { cohort_id: '2027-02', status: 'applying', current_step: 3 },
      }), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }
    if (url === DISCORD_WEBHOOK_URL) {
      alertsSent.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
      return new Response(null, { status: 204 })
    }
    throw new Error(`unexpected fetch url: ${url}`)
  }) as typeof fetch

  try {
    await withTestEnv({}, async ({ env, opsDb, queued }) => {
      const routes = createAdminTriggerRoutes({
        buildTaskMap: (c, schedulerContext) => buildAdminGcpTriggerTaskMap(c, {} as any, schedulerContext),
      })
      const triggerResp = await withOpsRuntimeScope(env, () =>
        routes.request(
          '/api/admin/trigger/r33-auto-promotion?sync=1&date=2027-02-08&force=1',
          { method: 'POST', headers: { Authorization: `Bearer ${SERVICE_TOKEN}` } },
          env,
        ),
      )
      assert.equal(triggerResp.status, 200)
      const triggerJson = await triggerResp.json() as any
      assert.equal(queued.length, 1)

      // No callback arrives within 45m -> watchdog fires
      const result = await checkR33AutoPromotionCallbackTimeout(env, queued[0].message)
      assert.equal(result.timedOut, true)
      assert.equal(statusCalls, 1)
      assert.equal(alertsSent.length, 1)
      assert.match(alertsSent[0], /outcome=controller_timeout/)
      assert.doesNotMatch(alertsSent[0], /outcome=controller_unreachable/)
      assert.match(alertsSent[0], /controller_status=applying/)
      assert.match(alertsSent[0], /cohort=2027-02/)
      assertCleanChineseSummary(result.summary!)

      const ticketAfterTimeout = await opsDb.prepare(
        'SELECT status, last_error FROM scheduler_execution_tickets_v1 WHERE ticket_id=?',
      ).bind(triggerJson.ticket_id).first<{ status: string; last_error: string | null }>()
      assert.equal(ticketAfterTimeout?.status, 'error')
      assert.match(String(ticketAfterTimeout?.last_error ?? ''), /outcome=controller_timeout/)

      // F2 + late callback: rollback_failed arrives AFTER 45m timeout alert on the SAME day -> 2nd alert MUST be sent!
      const lateCb = await withOpsRuntimeScope(env, () =>
        adminControlRoutes.request(
          '/api/admin/scheduler-callback',
          {
            method: 'POST',
            headers: { Authorization: `Bearer ${SERVICE_TOKEN}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({
              task: 'r33-auto-promotion',
              status: 'error',
              run_date: '2027-02-08',
              run_id: triggerJson.run_id,
              scheduler_ticket_id: triggerJson.ticket_id,
              scheduler_run_id: triggerJson.run_id,
              duration_ms: 2800_000,
              metadata: {
                engine_result: {
                  status: 'rollback_failed',
                  cohort_id: '2027-02',
                  mode: 'on',
                  error: 'reinstate_rejected',
                },
              },
            }),
          },
          env,
        ),
      )
      assert.equal(lateCb.status, 200)
      assert.equal(alertsSent.length, 2, 'critical rollback_failed after same-day timeout MUST send 2nd alert')
      assert.match(alertsSent[1], /severity=critical/)
      assert.match(alertsSent[1], /outcome=rollback_failed/)
    })
  } finally {
    globalThis.fetch = origFetch
  }
})

test('F1: dispatch HTTP timeout sends POST once (no retry), classifies outcome=controller_timeout (not controller_unreachable), and includes GET /status state in alert', async () => {
  const origFetch = globalThis.fetch
  const alertsSent: string[] = []
  let postCalls = 0
  let statusCalls = 0
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (url === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
      postCalls += 1
      return await new Promise<Response>((_, reject) => {
        // Node's AbortSignal.timeout() uses an unref'd timer; keep the test event loop alive until abort fires.
        const keepAlive = setTimeout(() => reject(new Error('test_timeout_did_not_fire')), 5_000)
        init?.signal?.addEventListener('abort', () => {
          clearTimeout(keepAlive)
          const err = new Error('The operation was aborted due to timeout')
          err.name = 'TimeoutError'
          reject(err)
        }, { once: true })
      })
    }
    if (url === `${CONTROLLER_URL}/r33/auto_promotion/status`) {
      statusCalls += 1
      return new Response(JSON.stringify({
        mode: 'on',
        cohort_id: '2027-02',
        receipts: { decision_present: true, decision_status: 'applied_unverified' },
      }), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }
    if (url === DISCORD_WEBHOOK_URL) {
      alertsSent.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
      return new Response(null, { status: 204 })
    }
    throw new Error(`unexpected fetch url: ${url}`)
  }) as typeof fetch

  try {
    await withTestEnv({}, async ({ env, kv }) => {
      await assert.rejects(
        () => runR33AutoPromotion(env, '2027-02-08', {
          schedulerRunId: 'run-timeout-1',
          dispatchTimeoutMs: 25,
          statusTimeoutMs: 500,
        }),
        (err: Error) => {
          assert.match(err.message, /outcome=controller_timeout/)
          assert.doesNotMatch(err.message, /outcome=controller_unreachable/)
          assert.match(err.message, /controller_status=applied_unverified/)
          assertCleanChineseSummary(err.message)
          return true
        },
      )
      assert.equal(postCalls, 1, 'timeout must NOT retry POST /r33/auto_promotion/run')
      assert.equal(statusCalls, 1, 'timeout must probe GET /r33/auto_promotion/status once')

      // Verify logging that thrown timeout summary emits alert with controller_status
      await logSchedulerRunResult(kv as any, 'r33-auto-promotion', {
        status: 'error',
        summary: 'r33-auto-promotion status=error outcome=controller_timeout cohort=2027-02 mode=on as_of=2027-02-08 run_id=run-timeout-1 controller_status=applied_unverified reason=dispatch_timeout',
        duration_ms: 25,
        run_date: '2027-02-08',
      }, env)
      assert.equal(alertsSent.length, 1)
      assert.match(alertsSent[0], /outcome=controller_timeout/)
      assert.match(alertsSent[0], /controller_status=applied_unverified/)
    })
  } finally {
    globalThis.fetch = origFetch
  }
})

test('F1: already_running (HTTP 200/409) does not resend, enqueues no watchdog, and sends 0 alerts; connection failure stays controller_unreachable', async () => {
  const origFetch = globalThis.fetch
  try {
    for (const statusCode of [200, 409]) {
      let postCalls = 0
      globalThis.fetch = (async (input: RequestInfo | URL) => {
        if (String(input) === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
          postCalls += 1
          return new Response(JSON.stringify({
            status: 'already_running',
            run_id: 'existing-job-1',
            mode: 'on',
          }), { status: statusCode, headers: { 'Content-Type': 'application/json' } })
        }
        throw new Error(`unexpected fetch url: ${String(input)}`)
      }) as typeof fetch

      await withTestEnv({}, async ({ env, queued }) => {
        const summary = await runR33AutoPromotion(env, '2027-02-08')
        assert.equal(postCalls, 1)
        assert.equal(queued.length, 0)
        assert.equal(classifySchedulerRunSummary(summary), 'skipped')
        assert.match(summary, /outcome=already_running/)
        assertCleanChineseSummary(summary)
      })
    }

    // Connection failure (non-timeout) -> controller_unreachable, single attempt, no status probe
    let connCalls = 0
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      if (String(input) === `${CONTROLLER_URL}/r33/auto_promotion/run`) {
        connCalls += 1
        throw new TypeError('fetch failed: ECONNREFUSED')
      }
      throw new Error(`unexpected fetch url: ${String(input)}`)
    }) as typeof fetch

    await withTestEnv({}, async ({ env }) => {
      await assert.rejects(
        () => runR33AutoPromotion(env, '2027-02-08'),
        (err: Error) => {
          assert.match(err.message, /outcome=controller_unreachable/)
          assertCleanChineseSummary(err.message)
          return true
        },
      )
      assert.equal(connCalls, 1)
    })
  } finally {
    globalThis.fetch = origFetch
  }
})

test('F2 (SPEC §14-8): same-day alert then severity=critical (rollback_failed) sends 2 alerts, while duplicate non-critical alerts still dedup to 1', async () => {
  const origFetch = globalThis.fetch
  const alertsSent: string[] = []
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    if (String(input) === DISCORD_WEBHOOK_URL) {
      alertsSent.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
      return new Response(null, { status: 204 })
    }
    throw new Error(`unexpected fetch url: ${String(input)}`)
  }) as typeof fetch

  try {
    await withTestEnv({}, async ({ env, kv }) => {
      // 1. First alert of the day (non-critical timeout)
      await logSchedulerRunResult(kv as any, 'r33-auto-promotion', {
        status: 'error',
        summary: 'r33-auto-promotion status=error outcome=controller_timeout cohort=2027-02 mode=on as_of=2027-02-08 run_id=r1 controller_status=applying reason=callback_timeout_45m',
        duration_ms: 2700_000,
        run_date: '2027-02-08',
      }, env)
      assert.equal(alertsSent.length, 1)

      // 2. Duplicate non-critical alert on the same day -> suppressed by daily dedup
      await logSchedulerRunResult(kv as any, 'r33-auto-promotion', {
        status: 'error',
        summary: 'r33-auto-promotion status=error outcome=hold cohort=2027-02 mode=on as_of=2027-02-08 reason=opb_warm_start_disabled',
        duration_ms: 1000,
        run_date: '2027-02-08',
      }, env)
      assert.equal(alertsSent.length, 1, 'non-critical same-day duplicate must remain deduplicated')

      // 3. Same-day rollback_failed (severity=critical) -> MUST bypass daily dedup and send 2nd alert!
      await logSchedulerRunResult(kv as any, 'r33-auto-promotion', {
        status: 'error',
        summary: 'r33-auto-promotion status=error severity=critical outcome=rollback_failed cohort=2027-02 mode=on as_of=2027-02-08 reason=reinstate_rejected',
        duration_ms: 1200,
        run_date: '2027-02-08',
      }, env)
      assert.equal(alertsSent.length, 2, 'severity=critical must bypass daily dedup')
      assert.match(alertsSent[1], /outcome=rollback_failed/)
      assert.match(alertsSent[1], /severity=critical/)
    })
  } finally {
    globalThis.fetch = origFetch
  }
})
