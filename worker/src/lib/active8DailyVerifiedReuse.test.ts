import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import {
  active8DailyClosureVerifiedKey,
  readReusableActive8DailyClosure,
} from './active8DailyClosureFence'
import {
  enqueueActive8AfterDatasetSnapshot,
  processActive8AfterDatasetSnapshot,
} from './active8SnapshotReadyContinuation'
import { buildAdminGcpTriggerTaskMap } from './adminTriggerGcpTasks'
import { runActive8OofLifecycle } from './controllerResearchWorkflows'
import { readDomainSchema, seedPaperL4PortfolioHead } from './domainSchemaReplay.testSupport'
import { closeEveningChainRootIfComplete } from './eveningChainRootClosure'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { opbIndependentReplayKey, opbReplayAttention } from './opbIndependentReplay'
import {
  admitSchedulerExecutionTicket,
  loadLatestSchedulerChildTicket,
  schedulerDeliveryIdentity,
  updateSchedulerExecutionTicket,
} from './schedulerExecutionTickets'
import { classifySchedulerRunSummary } from './schedulerRunLogger'

const DAY = '2026-12-15'
const id = (c: string) => c.repeat(64)
const L3 = {
  artifact_id: 'l3-r33',
  cohort_id: 'cohort-r33',
  payload_checksum: id('d'),
  base_artifact_set_checksum: id('e'),
}
const MODEL = id('b')
const PLAN_ID = id('3')
const OTHER_PLAN_ID = id('4')

function makePlan(planId: string, signalDate: string, parentPlanId: string | null) {
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    parent_plan_id: parentPlanId,
    plan_id: planId,
    signal_date: signalDate,
    account_anchor: {
      order_watermark: 0,
      cash: 1e6,
      positions: [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    policy_identity: id('a'),
    model_checksum: MODEL,
    account_id: 1,
    nav_at_decision: 1e6,
    l3_identity: L3,
    weights: { A: 0.3, B: 0.2, C: 0 },
    targets: {
      A: { weight: 0.3, current_weight: 0.1, locked: false, expected_return_gross: 0.02 },
      B: { weight: 0.2, current_weight: 0, locked: false, expected_return_gross: -0.001 },
      C: { weight: 0, current_weight: 0.1, locked: false, expected_return_gross: -0.02 },
    },
    constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 2 },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 1e-10,
      tolerance: 1e-8,
      evaluated_candidate_count: 3,
      preselection: false,
    },
    prediction_coverage: { available: 3, candidate_count: 3, unavailable: {} },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
}

function makeNativeClosure(day = DAY, planId = PLAN_ID) {
  return {
    schema_version: 'l4-daily-plan-closure-v1',
    signal_date: day,
    plan_id: planId,
    model_checksum: MODEL,
    legacy_oof_maturity_requested: false,
    training_dispatched: false,
    promoted: false,
  }
}

function sqliteD1(sql: DatabaseSync) {
  function stmt(query: string, args: unknown[] = []): any {
    return {
      bind: (...values: unknown[]) => stmt(query, values),
      first: async () => sql.prepare(query).get(...(args as any[])) ?? null,
      all: async () => ({ results: sql.prepare(query).all(...(args as any[])), meta: { size_after: 0 } }),
      run: async () => {
        const res = sql.prepare(query).run(...(args as any[]))
        return { success: true, meta: { changes: Number(res.changes ?? 0) } }
      },
    }
  }
  return { prepare: (q: string) => stmt(q) } as any
}

function createFixture(options: { day?: string } = {}) {
  const day = options.day ?? DAY
  const sql = new DatabaseSync(':memory:')
  sql.exec(readDomainSchema('paper'))
  seedPaperL4PortfolioHead(sql)
  sql.exec(fs.readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8'))
  sql.exec(`
    CREATE TABLE daily_recommendations(date TEXT, symbol TEXT, alpha_allocation TEXT, has_buy_signal INTEGER, eligible_for_pending_buy INTEGER);
    CREATE TABLE paired_nav_frozen_manifests_v1(snapshot_id TEXT PRIMARY KEY);
    CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT);
    CREATE TABLE pipeline_stage_runs(business_date TEXT, stage TEXT, canonical_run_id TEXT, status TEXT, cursor_key TEXT, last_error TEXT, PRIMARY KEY(business_date, stage));
    CREATE TABLE dataset_snapshots(snapshot_id TEXT PRIMARY KEY, business_date TEXT NOT NULL, kind TEXT NOT NULL, access_tier TEXT NOT NULL, status TEXT NOT NULL);
    CREATE TABLE system_logs(id INTEGER PRIMARY KEY AUTOINCREMENT, level TEXT, category TEXT, message TEXT, metadata TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP);
    CREATE TABLE screener_funnel_runs(date TEXT, run_id TEXT, status TEXT, summary_json TEXT, metadata TEXT, created_at TEXT);
    CREATE TABLE strategy_learning_runs(
      business_date TEXT PRIMARY KEY, canonical_run_id TEXT NOT NULL, producer_run_id TEXT,
      status TEXT NOT NULL, expected_candidates INTEGER NOT NULL, processed_candidates INTEGER NOT NULL,
      expected_decision_rows INTEGER NOT NULL, persisted_decision_rows INTEGER NOT NULL,
      production_authority_intent INTEGER NOT NULL, policy_closure_status TEXT NOT NULL,
      completed_at TEXT, policy_closure_reason TEXT
    );
  `)
  sql.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run(...Object.values(L3))
  const snap = id('c')
  sql.prepare(`INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at)
    VALUES(?,?,?,'allocation_context',?,?,128,1,1,'2026-12-15T10:00:00Z')`)
    .run(snap, day, `run:${day}`, id('f'), `paired-nav-cold/v1/${id('f')}.json.gz`)
  const p = makePlan(PLAN_ID, day, null)
  sql.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,?,?,?,?,?,?)')
    .run(p.plan_id, 1, p.signal_date, p.policy_identity, 1, snap, JSON.stringify(p))
  sql.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(PLAN_ID)
  for (const symbol of ['A', 'B', 'C']) {
    sql.prepare('INSERT INTO daily_recommendations VALUES(?,?,?,0,0)')
      .run(day, symbol, JSON.stringify({ expected_return_owner: 'l4_distribution', plan_id: PLAN_ID }))
  }
  sql.prepare(`INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, cursor_key, last_error) VALUES(?, 'pipeline_execution', ?, 'success', NULL, NULL)`)
    .run(day, `evening-chain-${day}`)

  const receipt = {
    schema_version: 'l4-paper-acceptance-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    checks: Object.fromEntries(
      [...L4_ACCEPTANCE_CHECKS, 'native_l3_baseline_preserved', 'incremental_comparison_contract'].map(k => [k, true]),
    ),
    model_checksum: MODEL,
    acceptance_mode: 'paper_experiment',
    efficacy_status: 'unproven',
    experiment_authorization: { approved: true, scope: 'paper', model_checksum: MODEL, source_reference: 'synthetic-test-only' },
  }
  const tradingConfig = {
    l4Distribution: {
      scope: 'paper',
      artifact: {
        schema_version: 'l4-distribution-v1',
        feature_schema: L4_FEATURE_SCHEMA,
        model_checksum: MODEL,
        l3_identity: L3,
        release: {
          scope: 'paper',
          decision: 'PASS',
          model_checksum: MODEL,
          acceptance_mode: 'paper_experiment',
          efficacy_status: 'unproven',
          validation_receipt: receipt,
          validation_receipt_checksum: id('f'),
        },
      },
    },
  }
  const kvStore = new Map<string, { value: string; options?: any }>()
  kvStore.set('trading:config', { value: JSON.stringify(tradingConfig) })
  const kv: any = {
    get: async (key: string, type?: string) => {
      const entry = kvStore.get(key)
      if (!entry) return null
      return type === 'json' ? JSON.parse(entry.value) : entry.value
    },
    put: async (key: string, value: string, options?: any) => {
      kvStore.set(key, { value: String(value), options })
    },
    delete: async (key: string) => {
      kvStore.delete(key)
    },
    list: async () => ({ keys: [...kvStore.keys()].map(name => ({ name })) }),
  }
  const db = sqliteD1(sql)
  const queued: Array<{ message: any; options?: any }> = []
  const env: any = {
    DB: db,
    OPS_DB: db,
    PAPER_DB: db,
    CORE_DB: db,
    LEARNING_DB: db,
    MARKET_DB: db,
    KV: kv,
    MULTI_D1_ACTIVE_DOMAINS: 'ops,paper,core,learning,market',
    MULTI_D1_STRICT: 'true',
    STOCKVISION_AUTH_TOKEN: 'test-token',
    ENVIRONMENT: 'test',
    ML_CONTROLLER_URL: 'https://isolated-controller.test',
    PAPER_DAILY_PLAN_OWNER: 'premarket_once_v1',
    UPDATE_QUEUE: { send: async (message: any, options?: any) => { queued.push({ message, options }) } },
  }
  const postCallback = (body: Record<string, unknown>) =>
    adminControlRoutes.request('https://local.test/api/admin/scheduler-callback', {
      method: 'POST',
      headers: { Authorization: 'Bearer test-token', 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    }, env, { waitUntil() {}, passThroughOnException() {} } as any)

  return { sql, db, kv, kvStore, env, queued, postCallback }
}

test('T1: verified native L4 callback with refreshed forward data writes closure-verified; unverified/excluded/error do not', async () => {
  const f = createFixture()
  const admitted = await admitSchedulerExecutionTicket(f.db, {
    identity: schedulerDeliveryIdentity(new Headers({
      'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/active8-oof-daily',
      'X-CloudScheduler-ScheduleTime': `${DAY}T17:55:00Z`,
    })),
    task: 'active8-oof-daily',
    requestedRunDate: DAY,
    proposedRunId: `active8-oof-daily:${DAY}:main`,
  })
  await updateSchedulerExecutionTicket(f.db, {
    ticketId: admitted.ticket.ticket_id,
    runId: admitted.ticket.run_id,
    status: 'triggered',
    authority: 'scheduler_http',
    summary: 'job dispatched',
  })

  // 1) refreshed_with_exclusions must NOT write closure-verified.
  const excludedResp = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'success',
    run_date: DAY,
    run_id: `active8-oof-daily:${DAY}:resolve-after-prep`,
    attempt_id: 'exec-excl',
    scheduler_ticket_id: admitted.ticket.ticket_id,
    scheduler_run_id: admitted.ticket.run_id,
    summary: `run_id=active8-oof-daily:${DAY}:resolve-after-prep status=native_l4_daily_accounted`,
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: makeNativeClosure(DAY, PLAN_ID),
      forward_learning_data: { status: 'refreshed_with_exclusions', latest_observed_signal_date: DAY },
    },
  })
  assert.equal(excludedResp.status, 200)
  assert.equal(f.kvStore.has(active8DailyClosureVerifiedKey(DAY)), false, 'refreshed_with_exclusions must not write verified receipt')

  // 2) unverified closure (wrong plan_id) must NOT write closure-verified.
  const badResp = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'success',
    run_date: DAY,
    run_id: `active8-oof-daily:${DAY}:resolve-after-prep`,
    attempt_id: 'exec-bad',
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: makeNativeClosure(DAY, OTHER_PLAN_ID),
      forward_learning_data: { status: 'refreshed', latest_observed_signal_date: DAY },
    },
  })
  assert.equal(badResp.status, 200)
  assert.equal((await badResp.json() as any).status, 'error')
  assert.equal(f.kvStore.has(active8DailyClosureVerifiedKey(DAY)), false, 'unverified closure must not write verified receipt')

  // 3) verified closure + forward_learning_data.status === 'refreshed' writes closure-verified with 14d TTL.
  const okResp = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'success',
    run_date: DAY,
    run_id: `active8-oof-daily:${DAY}:resolve-after-prep`,
    attempt_id: 'exec-ks6bv',
    scheduler_ticket_id: admitted.ticket.ticket_id,
    scheduler_run_id: admitted.ticket.run_id,
    summary: `run_id=active8-oof-daily:${DAY}:resolve-after-prep status=native_l4_daily_accounted`,
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: makeNativeClosure(DAY, PLAN_ID),
      forward_learning_data: {
        status: 'refreshed',
        latest_observed_signal_date: DAY,
        latest_mature_evaluation_date: '2026-12-08',
        latest_training_eligible_date: '2026-12-08',
      },
    },
  })
  assert.equal(okResp.status, 200)
  assert.equal((await okResp.json() as any).status, 'success')
  const stored = f.kvStore.get(active8DailyClosureVerifiedKey(DAY))
  assert.ok(stored, 'verified receipt must be persisted')
  assert.equal(stored.options?.expirationTtl, 14 * 86400)
  const parsed = JSON.parse(stored.value)
  assert.equal(parsed.schema_version, 'active8-daily-closure-verified-v1')
  assert.equal(parsed.attempt_id, 'exec-ks6bv')
  assert.equal(parsed.ticket_id, admitted.ticket.ticket_id)
  assert.equal(parsed.forward_data.status, 'refreshed')
  assert.equal(parsed.forward_data.latest_observed_signal_date, DAY)
})

test('T2 & T3: same-day dispatch reuses verified closure without Cloud Run, and fails open when head/KV/re-verify breaks', async () => {
  const f = createFixture()
  const okResp = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'success',
    run_date: DAY,
    run_id: `active8-oof-daily:${DAY}:resolve-after-prep`,
    attempt_id: 'exec-ks6bv',
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: makeNativeClosure(DAY, PLAN_ID),
      forward_learning_data: { status: 'refreshed', latest_observed_signal_date: DAY, latest_mature_evaluation_date: '2026-12-08' },
    },
  })
  assert.equal(okResp.status, 200)
  // Seed OPB independent replay marker to verify read-only attention visibility without dispatching.
  await f.kv.put(opbIndependentReplayKey(DAY), JSON.stringify({
    status: 'capped',
    capped: true,
    warm_start: { status: 'ok', rejected_dates: ['2026-09-24'], failed_dates: ['2026-09-23'], deferred_dates: [] },
  }))

  const prevFetch = globalThis.fetch
  let dispatches = 0
  globalThis.fetch = async () => {
    dispatches++
    return Response.json({ status: 'spawned', cohort_id: 'c' })
  }
  try {
    // T2: reuse without Cloud Run call, classified as success.
    const reused = await runActive8OofLifecycle(f.env, DAY, 'daily')
    assert.equal(dispatches, 0, 'verified closure must not dispatch Cloud Run')
    assert.equal(classifySchedulerRunSummary(reused), 'success')
    assert.match(reused, /status=native_l4_daily_accounted/)
    assert.match(reused, /evidence=reused_verified_daily_closure/)
    assert.match(reused, /source_attempt=exec-ks6bv/)
    assert.match(reused, /job_dispatched=false/)
    assert.match(reused, /attention=.*opb_warm_rejected:1,opb_warm_failed:1/)

    // T3a: KV read failure fails open -> dispatches Cloud Run.
    const realKv = f.env.KV
    f.env.KV = {
      ...realKv,
      get: (k: string, t?: string) => k === active8DailyClosureVerifiedKey(DAY)
        ? Promise.reject(new Error('KV 503')) : realKv.get(k, t),
    }
    const afterKvFail = await runActive8OofLifecycle(f.env, DAY, 'daily')
    assert.equal(dispatches, 1, 'unreadable verified receipt must fail open to dispatch')
    assert.match(afterKvFail, /status=spawned/)
    f.env.KV = realKv

    // T3b: Head plan changed -> re-verification fails -> fail open to dispatch (kills mutation removing re-verify).
    const otherPlan = makePlan(OTHER_PLAN_ID, DAY, PLAN_ID)
    f.sql.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,?,?,?,?,?,?)')
      .run(otherPlan.plan_id, 1, otherPlan.signal_date, otherPlan.policy_identity, 1, id('c'), JSON.stringify(otherPlan))
    f.sql.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(OTHER_PLAN_ID)
    assert.equal(await readReusableActive8DailyClosure(f.env, DAY), null, 're-verification must reject stale head plan')
    const afterHeadChange = await runActive8OofLifecycle(f.env, DAY, 'daily')
    assert.equal(dispatches, 2, 'changed head plan must dispatch instead of reusing stale receipt')
    assert.match(afterHeadChange, /status=spawned/)
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('T4 & T5: snapshot-ready logical child settles success (logical_child) and closes evening-chain root green without Cloud Run', async () => {
  const f = createFixture()
  const snapshotId = `backtest_dataset:${DAY}:fixture`
  f.sql.prepare(`INSERT INTO dataset_snapshots VALUES(?, ?, 'backtest_dataset', 'compute', 'ready')`).run(snapshotId, DAY)
  // Seed evening-chain root + all required sibling stages already closed success.
  const root = await admitSchedulerExecutionTicket(f.db, {
    identity: schedulerDeliveryIdentity(new Headers({
      'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/evening-chain',
      'X-CloudScheduler-ScheduleTime': `${DAY}T13:00:00Z`,
    })),
    task: 'evening-chain',
    requestedRunDate: DAY,
    proposedRunId: `evening-chain-${DAY}`,
  })
  await updateSchedulerExecutionTicket(f.db, {
    ticketId: root.ticket.ticket_id,
    runId: root.ticket.run_id,
    status: 'triggered',
    authority: 'scheduler_http',
    summary: 'pipeline triggered',
  })
  for (const stage of ['pipeline_execution', 'post_pipeline_chain', 'verify_v2', 'screener_v2', 'post_verify_chain']) {
    f.sql.prepare(`INSERT OR REPLACE INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, cursor_key) VALUES(?, ?, ?, 'success', ?)`)
      .run(DAY, stage, root.ticket.run_id, stage === 'screener_v2' ? `screener:${DAY}` : null)
  }
  f.sql.prepare(`INSERT INTO strategy_learning_runs VALUES(?, ?, ?, 'success', 1, 1, 1, 1, 1, 'materialized', datetime('now'), NULL)`)
    .run(DAY, root.ticket.run_id, `screener:${DAY}`)
  const enq = await enqueueActive8AfterDatasetSnapshot(f.env, {
    businessDate: DAY,
    snapshotRunId: 'snapshot-run-1',
    summary: `run_id=snapshot-run-1 backtest=${snapshotId} rows=1`,
  })
  assert.equal(enq.queued, true)
  const msg = f.queued[0].message

  // Record verified daily closure from an earlier morning/main execution.
  const cb = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'success',
    run_date: DAY,
    run_id: `active8-oof-daily:${DAY}:resolve-after-prep`,
    attempt_id: 'exec-ks6bv',
    scheduler_ticket_id: 'ticket-main-1',
    scheduler_run_id: 'run-main-1',
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: makeNativeClosure(DAY, PLAN_ID),
      forward_learning_data: { status: 'refreshed', latest_observed_signal_date: DAY, latest_mature_evaluation_date: '2026-12-08' },
    },
  })
  assert.equal(cb.status, 200)

  const prevFetch = globalThis.fetch
  let dispatches = 0
  globalThis.fetch = async () => {
    dispatches++
    return Response.json({ status: 'spawned' })
  }
  try {
    await processActive8AfterDatasetSnapshot(msg, f.env)
    assert.equal(dispatches, 0, 'snapshot-ready child must reuse verified closure without dispatching Cloud Run')
    const child = await loadLatestSchedulerChildTicket(f.db, {
      task: 'active8-oof-daily',
      businessDate: DAY,
      origin: 'dataset_snapshot_ready',
    })
    assert.equal(child?.status, 'success', 'snapshot-ready child must settle success, NEVER skipped')
    assert.equal(child?.status_authority, 'logical_child')
    assert.match(String(child?.last_summary ?? ''), /evidence=reused_verified_daily_closure/)
    assert.match(String(child?.last_summary ?? ''), /source_attempt=exec-ks6bv/)
    assert.match(String(child?.last_summary ?? ''), /source_ticket=ticket-main-1/)
    assert.match(String(child?.last_summary ?? ''), /source_run=run-main-1/)
    const rootRow = f.sql.prepare('SELECT status FROM scheduler_execution_tickets_v1 WHERE ticket_id=?').get(root.ticket.ticket_id) as any
    assert.equal(rootRow?.status, 'success', 'evening-chain root must close green after logical child reuse')

    // Verify mutation invariant: if active8 child were marked `skipped`, eveningChainRootClosure treats it as terminal failure!
    f.sql.prepare(`UPDATE scheduler_execution_tickets_v1 SET status='running', completed_at=NULL WHERE ticket_id=?`).run(root.ticket.ticket_id)
    f.sql.prepare(`UPDATE scheduler_execution_tickets_v1 SET status='skipped' WHERE ticket_id=?`).run(child?.ticket_id)
    const badClosure = await closeEveningChainRootIfComplete(f.db, { businessDate: DAY })
    assert.equal(badClosure.status, 'closed_error', 'skipped active8 child must be rejected as evening-chain error')
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('T6: manual admin force=1 bypasses closure-verified with forced_redispatch=1; scheduler force=1 still reuses', async () => {
  const f = createFixture()
  const cb = await f.postCallback({
    task: 'active8-oof-daily',
    status: 'success',
    run_date: DAY,
    run_id: `active8-oof-daily:${DAY}:resolve-after-prep`,
    attempt_id: 'exec-ks6bv',
    metadata: {
      cadence: 'daily',
      lifecycle_status: 'native_l4_daily_accounted',
      native_l4_daily_closure: makeNativeClosure(DAY, PLAN_ID),
      forward_learning_data: { status: 'refreshed', latest_observed_signal_date: DAY, latest_mature_evaluation_date: '2026-12-08' },
    },
  })
  assert.equal(cb.status, 200)

  const routes = createAdminTriggerRoutes({
    buildTaskMap: (c, context) => buildAdminGcpTriggerTaskMap(c, {} as any, context),
  })
  const prevFetch = globalThis.fetch
  let dispatches = 0
  globalThis.fetch = async () => {
    dispatches++
    return Response.json({ status: 'spawned', cohort_id: 'c-forced' })
  }
  try {
    // 1) Cloud Scheduler request with ?force=1 MUST NOT bypass closure-verified.
    const schedResp = await routes.request(`https://local.test/api/admin/trigger/active8-oof-daily?date=${DAY}&sync=1&force=1`, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer test-token',
        'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/active8-oof-daily-watchdog',
        'X-CloudScheduler-ScheduleTime': `${DAY}T18:55:00Z`,
      },
    }, f.env, { waitUntil() {}, passThroughOnException() {} } as any)
    const schedText = await schedResp.text()
    assert.equal(schedResp.status, 200, schedText)
    const schedJson = JSON.parse(schedText) as any
    assert.equal(dispatches, 0, 'scheduler request must ignore force=1 and reuse verified closure')
    assert.match(String(schedJson.result ?? schedJson.summary ?? ''), /evidence=reused_verified_daily_closure/)

    // 2) Manual admin trigger with ?force=1 bypasses closure-verified and marks forced_redispatch=1.
    const manualResp = await routes.request(`https://local.test/api/admin/trigger/active8-oof-daily?date=${DAY}&sync=1&force=1`, {
      method: 'POST',
      headers: { Authorization: 'Bearer test-token' },
    }, f.env, { waitUntil() {}, passThroughOnException() {} } as any)
    const manualText = await manualResp.text()
    assert.equal(manualResp.status, 200, manualText)
    const manualJson = JSON.parse(manualText) as any
    assert.equal(dispatches, 1, 'manual force=1 must dispatch Cloud Run')
    assert.match(String(manualJson.result ?? manualJson.summary ?? ''), /forced_redispatch=1/)
  } finally {
    globalThis.fetch = prevFetch
  }
})

test('T8: cross-language parity between Python _opb_attention and Worker opbReplayAttention for opb_warm_* tokens', () => {
  const py = process.env.NAV_TEST_PYTHON || 'python3'
  const cases = [
    {
      py: { status: 'ok', warm_start: { status: 'ok', rejected_dates: ['2026-09-24', '2026-09-29'], failed_dates: ['2026-09-23'], deferred_dates: ['2026-09-21', '2026-09-22'] } },
      ts: { warm: { status: 'ok', rejected: ['2026-09-24', '2026-09-29'], failed: ['2026-09-23'], deferred: ['2026-09-21', '2026-09-22'] } },
    },
    {
      py: { status: 'ok', warm_start: { status: 'failed', failed_dates: ['2026-09-23'] } },
      ts: { warm: { status: 'failed', failed: ['2026-09-23'] } },
    },
    {
      py: { status: 'ok', warm_start: { status: 'running' } },
      ts: { warm: { status: 'running' } },
    },
    {
      py: { status: 'ok', rejected_dates: ['2026-12-01'], warm_start: { status: 'ok', rejected_dates: ['2026-09-24'] } },
      ts: { rejected: ['2026-12-01'], warm: { status: 'ok', rejected: ['2026-09-24'] } },
    },
    {
      py: { status: 'ok', business_date: '2026-12-18', context_identity: '1a2b3c4d' + '0'.repeat(56), deferred_dates: ['2026-11-01', '2026-11-02'] },
      ts: { businessDate: '2026-12-18', contextIdentity: '1a2b3c4d' + '0'.repeat(56), deferred: ['2026-11-01', '2026-11-02'] },
    },
    {
      py: { status: 'ok', business_date: '2026-12-18', deferred_dates: ['2026-11-01'] },
      ts: { businessDate: '2026-12-18', deferred: ['2026-11-01'] },
    },
  ]
  const pyScript = `
import json, sys
sys.path.insert(0, '../ml-controller')
import oof_materialize_job_main as job
cases = json.loads(sys.argv[1])
print(json.dumps([job._opb_attention(c) for c in cases]))
`
  const out = execFileSync(py, ['-B', '-c', pyScript, JSON.stringify(cases.map(c => c.py))], { encoding: 'utf8' })
  const pyTokens: string[] = JSON.parse(out)
  for (let i = 0; i < cases.length; i++) {
    const tsToken = opbReplayAttention(cases[i].ts).trim()
    assert.equal(pyTokens[i], tsToken, `case ${i} token mismatch: py=${pyTokens[i]} ts=${tsToken}`)
    assert.ok(tsToken.startsWith('attention='), `case ${i} must emit attention=`)
  }
})
