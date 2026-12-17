import assert from 'node:assert/strict'
import fs from 'node:fs'
import { Miniflare } from 'miniflare'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import type { Bindings, UpdateQueueMsg } from '../types'
import { active8DailyClosureVerifiedKey } from './active8DailyClosureFence'
import { resumeActive8PremarketTickets } from './active8PremarketWait'
import {
  deferActive8UntilPipelinePublished,
  enqueueActive8AfterDatasetSnapshot,
  processActive8AfterDatasetSnapshot,
} from './active8SnapshotReadyContinuation'
import { runActive8OofLifecycle } from './controllerResearchWorkflows'
import { domainSchemaStatements } from './domainSchemaReplay.testSupport'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import {
  admitSchedulerExecutionTicket,
  loadLatestSchedulerChildTicket,
  loadLatestSchedulerRootTicket,
  schedulerDeliveryIdentity,
  updateSchedulerExecutionTicket,
} from './schedulerExecutionTickets'

const opsMigration = fs.readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8')

async function applySql(db: D1Database, sql: string): Promise<void> {
  for (const statement of sql.replace(/^--.*$/gm, '').split(';').map((value) => value.trim()).filter(Boolean)) {
    await db.prepare(statement).run()
  }
}

async function main(): Promise<void> {
  const mf = new Miniflare({
    modules: true,
    script: 'export default { fetch() { return new Response("ok") } }',
    d1Databases: ['OPS', 'LEARNING'],
  })
  try {
    const opsDb = await mf.getD1Database('OPS')
    const learningDb = await mf.getD1Database('LEARNING')
    await applySql(opsDb, opsMigration)
    await opsDb.prepare(`CREATE TABLE pipeline_stage_runs (
      business_date TEXT, stage TEXT, status TEXT, last_error TEXT,
      PRIMARY KEY(business_date, stage)
    )`).run()
    await learningDb.prepare(`
      CREATE TABLE dataset_snapshots (
        snapshot_id TEXT PRIMARY KEY,
        business_date TEXT NOT NULL,
        kind TEXT NOT NULL,
        access_tier TEXT NOT NULL,
        status TEXT NOT NULL
      )
    `).run()
    const businessDate = '2026-08-28'
    const snapshotId = 'backtest_dataset:2026-08-28:pipeline:snapshot'
    await learningDb.prepare(`
      INSERT INTO dataset_snapshots (snapshot_id, business_date, kind, access_tier, status)
      VALUES (?, ?, 'backtest_dataset', 'compute', 'ready')
    `).bind(snapshotId, businessDate).run()

    const root = await admitSchedulerExecutionTicket(opsDb, {
      identity: schedulerDeliveryIdentity(new Headers({
        'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/evening-chain',
        'X-CloudScheduler-ScheduleTime': '2026-08-28T13:00:00Z',
      })),
      task: 'evening-chain',
      requestedRunDate: businessDate,
      proposedRunId: 'evening-chain-2026-08-28',
    })
    assert.equal(root.shouldExecute, true)

    const sent: UpdateQueueMsg[] = []
    const env = {
      DB: opsDb,
      OPS_DB: opsDb,
      LEARNING_DB: learningDb,
      MULTI_D1_ACTIVE_DOMAINS: 'ops,learning',
      MULTI_D1_STRICT: 'true',
      UPDATE_QUEUE: {
        send: async (message: UpdateQueueMsg) => { sent.push(message) },
      },
    } as unknown as Bindings
    const summary = `run_id=pipeline:snapshot backtest=${snapshotId} rows=2545370 price=price rows=1`
    const first = await enqueueActive8AfterDatasetSnapshot(env, {
      businessDate,
      snapshotRunId: 'pipeline:snapshot',
      summary,
    })
    assert.equal(first.queued, true)
    assert.equal(sent.length, 1)
    assert.equal(sent[0].type, 'active8_oof_after_snapshot')
    assert.equal(sent[0].active8SnapshotId, snapshotId)

    const duplicate = await enqueueActive8AfterDatasetSnapshot(env, {
      businessDate,
      snapshotRunId: 'pipeline:snapshot',
      summary,
    })
    assert.equal(duplicate.queued, false)
    assert.equal(duplicate.reason, 'duplicate_queued')
    assert.equal(sent.length, 1)

    const child = await loadLatestSchedulerChildTicket(opsDb, {
      task: 'active8-oof-daily',
      businessDate,
      origin: 'dataset_snapshot_ready',
    })
    const snapshotChild = await loadLatestSchedulerChildTicket(opsDb, {
      task: 'dataset-snapshot-export',
      businessDate,
      origin: 'dataset_snapshot_ready',
    })
    assert.equal(child?.root_ticket_id, root.ticket.ticket_id)
    assert.equal(child?.parent_ticket_id, snapshotChild?.ticket_id)
    assert.equal(snapshotChild?.status, 'success')
    assert.equal(child?.status, 'queued')
    assert.equal(JSON.parse(child?.metadata_json ?? '{}').snapshot_id, snapshotId)
    await opsDb.prepare(`INSERT INTO pipeline_stage_runs VALUES (?, 'pipeline_execution', 'running', NULL)`)
      .bind(businessDate).run()
    assert.equal(await deferActive8UntilPipelinePublished(sent[0], env), true)
    assert.equal(sent.length, 2)
    assert.equal(sent[1].active8PipelineWaitAttempt, 1)
    assert.equal((await loadLatestSchedulerChildTicket(opsDb, {
      task: 'active8-oof-daily', businessDate, origin: 'dataset_snapshot_ready',
    }))?.status, 'queued', 'the NAV child must stay unclaimed while publication is running')
    await opsDb.prepare(`UPDATE pipeline_stage_runs SET status='success' WHERE business_date=?`)
      .bind(businessDate).run()
    assert.equal(await deferActive8UntilPipelinePublished(sent[1], env), false)
    await opsDb.prepare("UPDATE pipeline_stage_runs SET status='waiting',last_error='awaiting_premarket'").run()
    assert.equal(await deferActive8UntilPipelinePublished({ ...sent[0], active8PipelineWaitAttempt: 72 }, env), true)
    assert.equal(sent.length, 2, 'overnight wait does not poll or exhaust attempts')
    assert.equal(await resumeActive8PremarketTickets(env, businessDate), 0)
    await opsDb.prepare("UPDATE pipeline_stage_runs SET status='success',last_error=NULL").run()
    assert.equal(await resumeActive8PremarketTickets(env, businessDate), 1)
    assert.equal(sent.length, 3)
    assert.equal(sent[2].schedulerTicketId, child?.ticket_id)
    assert.equal(sent[2].active8PipelineWaitAttempt, 0)
    assert.equal(await resumeActive8PremarketTickets(env, businessDate), 0, 'duplicate publication does not enqueue again')
    console.log('active8 snapshot-ready D1/queue integration passed')
  } finally {
    await mf.dispose()
  }
}

async function testReuseAndReplay1216(): Promise<void> {
  const mf = new Miniflare({
    modules: true,
    script: 'export default { fetch() { return new Response("ok") } }',
    d1Databases: ['OPS', 'LEARNING', 'PAPER'],
    kvNamespaces: ['KV'],
  })
  try {
    const opsDb = await mf.getD1Database('OPS')
    const learningDb = await mf.getD1Database('LEARNING')
    const paperDb = await mf.getD1Database('PAPER')
    const kv = await mf.getKVNamespace('KV') as unknown as KVNamespace
    await applySql(opsDb, opsMigration)
    for (const stmt of domainSchemaStatements('paper')) {
      await paperDb.prepare(stmt).run()
    }
    await paperDb.prepare('INSERT OR IGNORE INTO l4_portfolio_head_v1(account_id,plan_id) VALUES(1,NULL)').run()
    await opsDb.prepare(`CREATE TABLE pipeline_stage_runs (
      business_date TEXT, stage TEXT, canonical_run_id TEXT, status TEXT, cursor_key TEXT, last_error TEXT,
      PRIMARY KEY(business_date, stage)
    )`).run()
    await opsDb.prepare(`CREATE TABLE strategy_learning_runs (
      business_date TEXT, canonical_run_id TEXT, producer_run_id TEXT, status TEXT,
      expected_candidates INTEGER, processed_candidates INTEGER,
      expected_decision_rows INTEGER, persisted_decision_rows INTEGER,
      production_authority_intent TEXT, policy_closure_status TEXT, policy_closure_reason TEXT, completed_at TEXT,
      PRIMARY KEY(business_date, canonical_run_id)
    )`).run()
    await opsDb.prepare(`CREATE TABLE daily_recommendations (
      date TEXT, symbol TEXT, alpha_allocation TEXT, has_buy_signal INTEGER, eligible_for_pending_buy INTEGER
    )`).run()
    await learningDb.prepare(`CREATE TABLE dataset_snapshots (
      snapshot_id TEXT PRIMARY KEY, business_date TEXT NOT NULL, kind TEXT NOT NULL, access_tier TEXT NOT NULL, status TEXT NOT NULL
    )`).run()
    await learningDb.prepare(`CREATE TABLE paired_nav_frozen_manifests_v1(snapshot_id TEXT PRIMARY KEY)`).run()
    await learningDb.prepare(`CREATE TABLE active8_ensemble_pointer_v1(
      singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT
    )`).run()

    const businessDate = '2026-12-15'
    const canonicalRunId = 'pipeline-2026-12-15-canon'
    const producerRunId = 'indicator-2026-12-15-prod'
    const snapshotId = `backtest_dataset:${businessDate}:postclose`
    const hex = (c: string) => c.repeat(64)
    const model = hex('b'), planId = hex('3'), frozenSnap = hex('c')
    const l3 = { artifact_id: 'l3-A', cohort_id: 'cohort-A', payload_checksum: hex('d'), base_artifact_set_checksum: hex('e') }
    const plan = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', parent_plan_id: null, plan_id: planId,
      signal_date: businessDate, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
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
    await learningDb.prepare('INSERT INTO dataset_snapshots VALUES(?,?,?,?,?)').bind(snapshotId, businessDate, 'backtest_dataset', 'compute', 'ready').run()
    await learningDb.prepare('INSERT INTO paired_nav_frozen_manifests_v1 VALUES(?)').bind(frozenSnap).run()
    await learningDb.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').bind(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum).run()
    await paperDb.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)')
      .bind(planId, businessDate, plan.policy_identity, frozenSnap, JSON.stringify(plan)).run()
    await paperDb.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').bind(planId).run()
    for (const symbol of ['A', 'B', 'C']) {
      await opsDb.prepare('INSERT INTO daily_recommendations VALUES(?,?,?,0,0)').bind(businessDate, symbol, JSON.stringify({ expected_return_owner: 'l4_distribution', plan_id: planId })).run()
    }
    for (const [stage, runIdVal, cursorKey] of [
      ['pipeline_execution', canonicalRunId, producerRunId],
      ['post_pipeline_chain', canonicalRunId, producerRunId],
      ['verify_v2', canonicalRunId, producerRunId],
      ['screener_v2', producerRunId, producerRunId],
      ['post_verify_chain', canonicalRunId, producerRunId],
    ]) {
      await opsDb.prepare('INSERT INTO pipeline_stage_runs VALUES(?,?,?,?,?,NULL)').bind(businessDate, stage, runIdVal, 'success', cursorKey).run()
    }
    await opsDb.prepare(`INSERT INTO strategy_learning_runs VALUES(?,?,?,'success',3,3,3,3,1,'materialized',NULL,'2026-12-16T00:00:00Z')`)
      .bind(businessDate, canonicalRunId, producerRunId).run()

    const valReceipt = {
      schema_version: 'l4-paper-acceptance-v1', feature_schema: L4_FEATURE_SCHEMA,
      checks: Object.fromEntries([...L4_ACCEPTANCE_CHECKS, 'native_l3_baseline_preserved', 'incremental_comparison_contract'].map(k => [k, true])),
      model_checksum: model, acceptance_mode: 'paper_experiment', efficacy_status: 'unproven',
      experiment_authorization: { approved: true, scope: 'paper', model_checksum: model, source_reference: 'synthetic-test-only' },
    }
    await kv.put('trading:config', JSON.stringify({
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

    const root = await admitSchedulerExecutionTicket(opsDb, {
      identity: schedulerDeliveryIdentity(new Headers({
        'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/evening-chain',
        'X-CloudScheduler-ScheduleTime': `${businessDate}T13:00:00Z`,
      })),
      task: 'evening-chain',
      requestedRunDate: businessDate,
      proposedRunId: canonicalRunId,
    })
    await updateSchedulerExecutionTicket(opsDb, {
      ticketId: root.ticket.ticket_id, runId: root.ticket.run_id, status: 'triggered', authority: 'scheduler_http', summary: 'dispatched',
    })

    const sent: UpdateQueueMsg[] = []
    const env = {
      DB: opsDb, OPS_DB: opsDb, CORE_DB: opsDb, LEARNING_DB: learningDb, PAPER_DB: paperDb, KV: kv,
      MULTI_D1_ACTIVE_DOMAINS: 'ops,core,learning,paper', MULTI_D1_STRICT: 'true',
      STOCKVISION_AUTH_TOKEN: 'route-token', ML_CONTROLLER_URL: 'https://isolated-controller.test',
      PAPER_DAILY_PLAN_OWNER: 'premarket_once_v1',
      UPDATE_QUEUE: { send: async (message: UpdateQueueMsg) => { sent.push(message) } },
    } as unknown as Bindings

    const prevFetch = globalThis.fetch
    let dispatches = 0
    globalThis.fetch = async () => { dispatches++; return Response.json({ status: 'spawned' }) }
    try {
      // T5 Step 1 (07:25 TW watchdog): dispatches Cloud Run once
      const watchdog1 = await admitSchedulerExecutionTicket(opsDb, {
        identity: schedulerDeliveryIdentity(new Headers({
          'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/active8-oof-daily-watchdog',
          'X-CloudScheduler-ScheduleTime': '2026-12-15T23:25:00Z',
        })),
        task: 'active8-oof-daily', requestedRunDate: businessDate, proposedRunId: 'active8-oof-daily-0725',
      })
      const s1 = await runActive8OofLifecycle(env, businessDate, 'daily', {
        schedulerTicketId: watchdog1.ticket.ticket_id, schedulerRunId: watchdog1.ticket.run_id,
      })
      assert.equal(dispatches, 1, '07:25 tick dispatches once')
      assert.match(s1, /\bstatus=spawned\b/)

      // T5 Step 2 (07:26 TW callback): verified native closure + forward refreshed writes KV receipt
      const cb = await adminControlRoutes.request('https://local.test/api/admin/scheduler-callback', {
        method: 'POST',
        headers: { Authorization: 'Bearer route-token', 'Content-Type': 'application/json' },
        body: JSON.stringify({
          task: 'active8-oof-daily', status: 'success', run_date: businessDate,
          run_id: `active8-oof-daily:${businessDate}:resolve-after-prep`, attempt_id: 'wqdmq',
          scheduler_ticket_id: watchdog1.ticket.ticket_id, scheduler_run_id: watchdog1.ticket.run_id,
          metadata: {
            cadence: 'daily', lifecycle_status: 'native_l4_daily_accounted', continuation_attempt: 0, continuation_max_attempts: 12,
            native_l4_daily_closure: {
              schema_version: 'l4-daily-plan-closure-v1', signal_date: businessDate, plan_id: planId,
              model_checksum: model, legacy_oof_maturity_requested: false, training_dispatched: false, promoted: false,
            },
            forward_learning_data: { status: 'refreshed', latest_observed_signal_date: businessDate, latest_mature_evaluation_date: '2026-12-07' },
          },
        }),
      }, env, { waitUntil() {}, passThroughOnException() {} } as any)
      assert.equal(cb.status, 200)
      assert.equal((await cb.json() as any).status, 'success')
      assert.ok(await kv.get(active8DailyClosureVerifiedKey(businessDate)), 'verified receipt stored')

      // T5 Step 3 (07:55 TW watchdog): reuses verified receipt -> 0 additional dispatches
      const s2 = await runActive8OofLifecycle(env, businessDate, 'daily')
      assert.equal(dispatches, 1, '07:55 tick must reuse verified receipt without dispatching')
      assert.match(s2, /\bevidence=reused_verified_daily_closure\b/)

      // T4 + T5 Step 4 (14:33 TW postclose snapshot child): settles child as success (NOT skipped) and closes evening-chain root as closed_success
      const enq = await enqueueActive8AfterDatasetSnapshot(env, {
        businessDate, snapshotRunId: `pipeline-dispatch:${businessDate}:postclose`,
        summary: `run_id=postclose backtest=${snapshotId} rows=10`,
      })
      assert.equal(enq.queued, true)
      assert.equal(sent.length, 1)
      await processActive8AfterDatasetSnapshot(sent[0], env)
      assert.equal(dispatches, 1, '14:33 snapshot child must reuse verified receipt without dispatching')

      const child = await loadLatestSchedulerChildTicket(opsDb, {
        task: 'active8-oof-daily', businessDate, origin: 'dataset_snapshot_ready',
      })
      assert.equal(child?.status, 'success', 'T4: logical child must settle as success, never skipped')
      assert.equal(child?.status_authority, 'logical_child')
      assert.match(String(child?.last_summary ?? ''), /\bevidence=reused_verified_daily_closure\b/)
      assert.match(String(child?.last_summary ?? ''), /\bsource_attempt=wqdmq\b/)

      const closedRoot = await loadLatestSchedulerRootTicket(opsDb, {
        schedulerJobId: 'evening-chain', businessDate,
      })
      assert.equal(closedRoot?.status, 'success', 'T4/T5: evening-chain root must close as success')
      const rootLog = JSON.parse(String(await kv.get(`scheduler:run:evening-chain:${businessDate}`)))
      assert.equal(rootLog.status, 'success')
      console.log('#743 T4/T5 reuse + 12/16 sequence replay passed')
    } finally {
      globalThis.fetch = prevFetch
    }
  } finally {
    await mf.dispose()
  }
}

void main().then(testReuseAndReplay1216).catch((error) => { throw error })
