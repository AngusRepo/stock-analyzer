import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import { runActive8OofLifecycle } from './controllerResearchWorkflows'
import { closeEveningChainRootIfComplete } from './eveningChainRootClosure'
import { l1NoNewEntriesFromFunnelRun, readL1NoNewEntriesDay } from './l1NoNewEntriesDay'
import {
  admitSchedulerExecutionTicket,
  loadLatestSchedulerRootTicket,
  schedulerDeliveryIdentity,
  updateSchedulerExecutionTicket,
} from './schedulerExecutionTickets'
import type { Bindings } from '../types'

// board#519 option A: an empty L1 pool is an explicit no-new-entry session; without the record it stays an error.
const DAY = '2026-12-04'
const pool = (overrides: Record<string, unknown> = {}) => ({
  l1_empty_reason: 'bear_scope_zero_match', regime_family: 'bear', in_scope_strategy_count: 2,
  in_scope_hits_by_strategy: { s1: 0, s2: 0 }, out_of_scope_setup_hits: 7, entry_decision: 'no_new_entries',
  l1_seed_count: 0, ...overrides,
})
const run = (p: unknown, status = 'success') => ({ run_id: 'screener-run-1', status, metadata: JSON.stringify({ strategyCandidatePool: p }) })

test('only the funnel record with entry_decision=no_new_entries makes a no-entry day', () => {
  assert.deepEqual(l1NoNewEntriesFromFunnelRun(DAY, run(pool())), {
    business_date: DAY, screener_run_id: 'screener-run-1', l1_empty_reason: 'bear_scope_zero_match', regime_family: 'bear',
  })
  for (const rejected of [
    null,
    run(pool(), 'error'),
    run(pool({ entry_decision: undefined })),
    run(pool({ l1_empty_reason: '' })),
    run(pool({ l1_empty_reason: 'strategy_label_matrix_missing' })),
    run(pool({ l1_seed_count: 4 })),
    run(pool({ l1_seed_count: undefined })),
    { run_id: 'r', status: 'success', metadata: '{bad json' },
    { run_id: 'r', status: 'success', metadata: '{}' },
  ]) assert.equal(l1NoNewEntriesFromFunnelRun(DAY, rejected), null)
})

const opsMigration = fs.readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8')

async function applySql(db: D1Database, sql: string): Promise<void> {
  for (const statement of sql.replace(/^--.*$/gm, '').split(';').map((value) => value.trim()).filter(Boolean)) {
    await db.prepare(statement).run()
  }
}

test('no-entry day: recommendation rows veto it, and the evening root closes without an Active-8 child', async () => {
  const mf = createLocalBindings({ d1Databases: ['OPS', 'CORE'],
  })
  try {
    const ops = await mf.getD1Database('OPS')
    const core = await mf.getD1Database('CORE')
    await applySql(ops, opsMigration)
    await ops.prepare(`CREATE TABLE screener_funnel_runs (run_id TEXT PRIMARY KEY, date TEXT NOT NULL, status TEXT NOT NULL,
      metadata TEXT, created_at TEXT NOT NULL)`).run()
    await ops.prepare(`CREATE TABLE pipeline_stage_runs (business_date TEXT NOT NULL, stage TEXT NOT NULL,
      canonical_run_id TEXT NOT NULL, status TEXT NOT NULL, cursor_key TEXT, PRIMARY KEY (business_date, stage))`).run()
    await ops.prepare(`CREATE TABLE strategy_learning_runs (business_date TEXT PRIMARY KEY, canonical_run_id TEXT NOT NULL,
      producer_run_id TEXT, status TEXT NOT NULL, expected_candidates INTEGER NOT NULL, processed_candidates INTEGER NOT NULL,
      expected_decision_rows INTEGER NOT NULL, persisted_decision_rows INTEGER NOT NULL,
      production_authority_intent INTEGER NOT NULL, policy_closure_status TEXT NOT NULL, completed_at TEXT, policy_closure_reason TEXT)`).run()
    await core.prepare('CREATE TABLE daily_recommendations (date TEXT NOT NULL, symbol TEXT NOT NULL)').run()
    const env = { DB: core, CORE_DB: core, OPS_DB: ops, MULTI_D1_ACTIVE_DOMAINS: 'core,ops', MULTI_D1_STRICT: 'true' } as unknown as Bindings

    // An older error run and a newer explicit success run: the latest success run is the one that counts.
    await ops.prepare("INSERT INTO screener_funnel_runs VALUES ('old', ?, 'error', '{}', '2026-12-04 12:00:00')").bind(DAY).run()
    await ops.prepare("INSERT INTO screener_funnel_runs VALUES ('screener-run-1', ?, 'success', ?, '2026-12-04 13:40:00')")
      .bind(DAY, JSON.stringify({ strategyCandidatePool: pool() })).run()

    const canonicalRunId = `pipeline-dispatch:${DAY}:no-entry`
    const root = await admitSchedulerExecutionTicket(ops, {
      identity: schedulerDeliveryIdentity(new Headers({
        'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/evening-chain',
        'X-CloudScheduler-ScheduleTime': '2026-12-04T13:00:00Z',
      })),
      task: 'evening-chain', requestedRunDate: DAY, proposedRunId: `evening-chain:${DAY}`,
    })
    await updateSchedulerExecutionTicket(ops, {
      ticketId: root.ticket.ticket_id, runId: root.ticket.run_id, status: 'triggered', authority: 'scheduler_http', summary: 'pipeline triggered',
    })
    for (const stage of ['pipeline_execution', 'post_pipeline_chain', 'verify_v2', 'post_verify_chain']) {
      await ops.prepare("INSERT INTO pipeline_stage_runs VALUES (?,?,?,'success',NULL)").bind(DAY, stage, canonicalRunId).run()
    }
    await ops.prepare("INSERT INTO pipeline_stage_runs VALUES (?, 'screener_v2', 'indicator-run', 'success', 'screener-producer')").bind(DAY).run()
    await ops.prepare(`INSERT INTO strategy_learning_runs VALUES (?, ?, 'screener-producer', 'success', 3, 3, 3, 3, 0,
      'evidence_only', '2026-12-04T15:00:00Z', 'historical_excluded=none')`).bind(DAY, canonicalRunId).run()

    // Fail closed first: a funnel without the explicit record keeps the Active-8 blocker.
    await ops.prepare("UPDATE screener_funnel_runs SET metadata=? WHERE run_id='screener-run-1'")
      .bind(JSON.stringify({ strategyCandidatePool: pool({ entry_decision: undefined }) })).run()
    const pending = await closeEveningChainRootIfComplete(ops, { businessDate: DAY })
    assert.equal(pending.status, 'pending')
    assert.deepEqual(pending.blockers, ['active8_oof_daily:missing'])

    await ops.prepare("UPDATE screener_funnel_runs SET metadata=? WHERE run_id='screener-run-1'")
      .bind(JSON.stringify({ strategyCandidatePool: pool() })).run()
    const closed = await closeEveningChainRootIfComplete(ops, { businessDate: DAY })
    assert.equal(closed.status, 'closed_success', closed.summary)
    assert.deepEqual(closed.blockers, [])
    assert.match(closed.summary, /entry_decision=no_new_entries l1_empty_reason=bear_scope_zero_match/)
    assert.match(closed.summary, /active8_oof_daily=not_applicable/)
    assert.equal((await loadLatestSchedulerRootTicket(ops, { schedulerJobId: 'evening-chain', businessDate: DAY }))?.status, 'success')

    // The post-pipeline and Active-8 owners also require zero recommendation rows (nothing Paper could act on).
    assert.equal((await readL1NoNewEntriesDay(env, DAY))?.screener_run_id, 'screener-run-1')

    // The daily Active-8 owner dispatches no closure job on a no-entry day (it could only end plan-pending).
    const previousFetch = globalThis.fetch
    const dispatched: string[] = []
    const testContextId = 'a'.repeat(64)
    globalThis.fetch = async (input) => {
      if (String(input).endsWith('/l4_distribution/opb-arm-replay/context')) {
        return Response.json({ status: 'ok', context_identity: testContextId })
      }
      dispatched.push(String(input))
      throw new Error('must not dispatch')
    }
    try {
      const kv = {
        get: async (key: string) => key.startsWith('opb:arm-replay:independent:')
          ? JSON.stringify({ status: 'success', context_identity: testContextId }) : null,
      }
      const active8Env = { ...env, KV: kv, ML_CONTROLLER_URL: 'https://controller.invalid' } as unknown as Bindings
      const summary = await runActive8OofLifecycle(active8Env, DAY, 'daily')
      assert.match(summary, /^active8_oof_lifecycle status=skipped reason=l1_no_new_entries signal_date=2026-12-04 l1_empty_reason=bear_scope_zero_match job_dispatched=false/)
      assert.deepEqual(dispatched, [])
    } finally {
      globalThis.fetch = previousFetch
    }

    await core.prepare("INSERT INTO daily_recommendations VALUES (?, '2330')").bind(DAY).run()
    assert.equal(await readL1NoNewEntriesDay(env, DAY), null)
  } finally {
    await mf.dispose()
  }
})
