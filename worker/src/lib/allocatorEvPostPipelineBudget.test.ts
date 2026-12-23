import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { runAllocatorEvLifecycleWatchdog } from './allocatorEvDailyLifecycle'
import { schedulerSummaryZh } from './schedulerSummaryZh'

const NOW = Date.parse('2026-11-24T14:00:00Z')
const id = (c: string) => c.repeat(64)
const P1120 = id('2')
const P1123 = id('3')
const SNAPSHOT = id('c')
const run = (day: string) => `pipeline-dispatch:${day}:run`

function domainDb(domain: string, files?: (name: string) => boolean) {
  const sqlite = new DatabaseSync(':memory:')
  const dir = new URL(`../../domain-migrations/${domain}/`, import.meta.url)
  for (const file of readdirSync(dir).filter((name) => name.endsWith('.sql') && (files?.(name) ?? true)).sort()) {
    sqlite.exec(readFileSync(new URL(file, dir), 'utf8'))
  }
  const db = {
    prepare(sql: string) {
      let args: unknown[] = []
      const st = {
        bind(...values: unknown[]) { args = values; return st },
        async first() { return sqlite.prepare(sql).get(...args as any[]) ?? null },
        async all() { return { results: sqlite.prepare(sql).all(...args as any[]), success: true } },
        async run() { return { success: true, meta: { changes: Number(sqlite.prepare(sql).run(...args as any[]).changes) } } },
      }
      return st
    },
  }
  return { sqlite, db }
}

function plan(planId: string, signalDate: string, targets: Record<string, number | null>) {
  return {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', parent_plan_id: null, plan_id: planId, signal_date: signalDate,
    account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    policy_identity: id('a'), model_checksum: id('b'), account_id: 1, nav_at_decision: 1e6,
    l3_identity: { artifact_id: 'l3-A', cohort_id: 'cohort-A', payload_checksum: id('d'), base_artifact_set_checksum: id('e') },
    weights: Object.fromEntries(Object.keys(targets).map((symbol) => [symbol, 0])),
    targets: Object.fromEntries(Object.entries(targets).map(([symbol, er]) =>
      [symbol, { weight: 0, current_weight: 0, locked: false, expected_return_gross: er }])),
    constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 2 },
    proof: { within_tolerance: true, absolute_objective_gap: 1e-10, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length, preselection: false },
    prediction_coverage: { available: Object.values(targets).filter((er) => er !== null).length, candidate_count: Object.keys(targets).length, unavailable: {} },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
}

const UNSCORED_3718 = {
  engine: 'sparse_tangent_inverse_risk', expected_return_owner: 'l4_distribution', expected_return: null,
  selected: false, allocation_weight: 0, selection_reason: 'l3_evidence_unavailable',
  prediction_blockers: ['r33_unscored:no_model_available'], plan_id: P1123,
}

type StageMode = 'missing' | 'waiting_fresh' | 'waiting_stale' | 'running_live' | 'running_expired' | 'error'

function makeFixture(mode: StageMode) {
  const ops = domainDb('ops')
  const learning = domainDb('learning')
  const paper = domainDb('paper')
  const core = domainDb('core', (name) => name.startsWith('0001_'))
  const kv = new Map<string, string>()
  const KV = {
    get: async (key: string, type?: string) => {
      const value = kv.get(key) ?? null
      return value != null && type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { kv.set(key, value) },
    delete: async (key: string) => { kv.delete(key) },
  }
  kv.set('trading:config', JSON.stringify({ l4Distribution: { scope: 'paper' } }))
  const enqueued: any[] = []
  const env = {
    DB: core.db, CORE_DB: core.db, OPS_DB: ops.db, LEARNING_DB: learning.db, PAPER_DB: paper.db, KV,
    MULTI_D1_ACTIVE_DOMAINS: 'core,ops,learning,paper', MULTI_D1_STRICT: 'true',
    UPDATE_QUEUE: { send: async (value: any) => { enqueued.push(value) } },
  } as any

  const addPlan = (p: ReturnType<typeof plan>) => {
    paper.sqlite.prepare(`INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json)
      VALUES(?,1,?,?,1,?,?)`).run(p.plan_id, p.signal_date, p.policy_identity, SNAPSHOT, JSON.stringify(p))
  }
  addPlan(plan(P1120, '2026-11-20', { A: 0.02 }))
  addPlan(plan(P1123, '2026-11-23', { A: 0.02, B: -0.001, '3718': null }))
  paper.sqlite.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(P1123)
  paper.sqlite.prepare(`INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at)
    VALUES(?,?,?,'allocation_context',?,?,128,1,1,'2026-11-24T00:00:00Z')`)
    .run(SNAPSHOT, '2026-11-23', run('2026-11-23'), id('f'), `paired-nav-cold/v1/${id('f')}.json.gz`)
  for (const sym of ['A', 'B']) {
    core.sqlite.prepare(`INSERT INTO daily_recommendations(date,symbol,name,rank,score,reason,alpha_allocation,has_buy_signal,eligible_for_pending_buy)
      VALUES('2026-11-23',?,?,1,1,'test',?,0,0)`).run(sym, sym, JSON.stringify({ expected_return_owner: 'l4_distribution', plan_id: P1123 }))
  }
  core.sqlite.prepare(`INSERT INTO daily_recommendations(date,symbol,name,rank,score,reason,alpha_allocation,has_buy_signal,eligible_for_pending_buy)
    VALUES('2026-11-23','3718','3718',1,1,'test',?,0,1)`).run(JSON.stringify(UNSCORED_3718))

  const stage = (day: string, name: string, status: string, extra: Record<string, unknown> = {}) => {
    const row = { business_date: day, stage: name, canonical_run_id: run(day), status, ...extra }
    const keys = Object.keys(row)
    ops.sqlite.prepare(`INSERT INTO pipeline_stage_runs(${keys.join(',')}) VALUES(${keys.map(() => '?').join(',')})`)
      .run(...Object.values(row) as any[])
  }
  for (const day of ['2026-11-18', '2026-11-20']) {
    stage(day, 'pipeline_execution', 'success')
    stage(day, 'post_pipeline_chain', 'success')
    learning.sqlite.prepare(`INSERT INTO allocator_ev_daily_lifecycle(business_date,state,upstream_run_id,attempt_count,updated_at)
      VALUES(?,'replay_complete',?,1,'2026-11-20 10:00:00')`).run(day, run(day))
  }
  stage('2026-11-23', 'pipeline_execution', 'success')
  stage('2026-11-24', 'pipeline_execution', 'waiting', { last_error: 'awaiting_premarket' })
  kv.set('scheduler:run:evening-chain:2026-11-23', JSON.stringify({ status: 'success', run_id: run('2026-11-23'), summary: 'ok' }))
  kv.set('scheduler:run:pipeline:2026-11-23', JSON.stringify({ status: 'success', run_id: run('2026-11-23'), summary: 'ok' }))
  kv.set('scheduler:run:ml-predict:2026-11-23', JSON.stringify({ status: 'success', run_id: run('2026-11-23'), summary: 'ok active_model_closure=true' }))
  ops.sqlite.prepare(`INSERT INTO legacy_migration_cursors(task_name,status,cursor_date,cursor_key,updated_at)
    VALUES('allocator_ev_lifecycle_post_pipeline_gap_scan','complete','2026-11-17','2026-11-24',CURRENT_TIMESTAMP)`).run()

  if (mode === 'waiting_fresh') {
    stage('2026-11-23', 'post_pipeline_chain', 'waiting', { updated_at: '2026-11-24 13:55:00' })
  } else if (mode === 'waiting_stale') {
    stage('2026-11-23', 'post_pipeline_chain', 'waiting', { updated_at: '2026-11-24 10:00:00' })
  } else if (mode === 'running_live') {
    stage('2026-11-23', 'post_pipeline_chain', 'running', {
      lease_owner: 'worker-1', lease_expires_at: '2099-01-01 00:00:00', updated_at: '2026-11-24 13:55:00',
    })
  } else if (mode === 'running_expired') {
    stage('2026-11-23', 'post_pipeline_chain', 'running', {
      lease_owner: 'worker-1', lease_expires_at: '2026-11-24 00:00:00', updated_at: '2026-11-24 00:00:00',
    })
  } else if (mode === 'error') {
    stage('2026-11-23', 'post_pipeline_chain', 'error', { last_error: 'D1_ERROR: overloaded', updated_at: '2026-11-24 10:00:00' })
  }

  const budgetKey = `allocator-ev-lifecycle:post-pipeline-redispatches:2026-11-23:${run('2026-11-23')}`
  const close = () => {
    ops.sqlite.close()
    learning.sqlite.close()
    paper.sqlite.close()
    core.sqlite.close()
  }
  return { ops, kv, env, enqueued, budgetKey, close }
}

test('T5 (B8-2): normal post-pipeline states (missing, waiting, running_live) never charge redispatch budget or loop-queue', async () => {
  // 1. missing: first tick creates stage once (q=1) with 0 budget charge; ticks 2..7 observe queued stage (q=0, budget=0)
  {
    const f = makeFixture('missing')
    try {
      const queuedPerTick: number[] = []
      const budgetPerTick: number[] = []
      for (let tick = 1; tick <= 7; tick++) {
        const before = f.enqueued.length
        const summary = await runAllocatorEvLifecycleWatchdog(f.env, undefined, { nowMs: NOW })
        queuedPerTick.push(f.enqueued.length - before)
        budgetPerTick.push(Number(f.kv.get(f.budgetKey) ?? '0'))
        assert.doesNotMatch(summary, /manual_redispatch_required/)
        if (tick === 1) assert.match(summary, /recovery_dispatch=post_pipeline_queued/)
        else assert.match(summary, /recovery_observation=post_pipeline_current.*downstream_status:queued/)
      }
      assert.deepEqual(queuedPerTick, [1, 0, 0, 0, 0, 0, 0])
      assert.deepEqual(budgetPerTick, [0, 0, 0, 0, 0, 0, 0])
      assert.equal(f.kv.has(f.budgetKey), false, 'first-create must not write post-pipeline-redispatches KV key')
    } finally {
      f.close()
    }
  }

  // 2. waiting_fresh (updated_at = NOW - 5min, inside 15-min callback grace): observe without re-queuing or charging budget
  {
    const f = makeFixture('waiting_fresh')
    try {
      for (let tick = 1; tick <= 7; tick++) {
        const before = f.enqueued.length
        const summary = await runAllocatorEvLifecycleWatchdog(f.env, undefined, { nowMs: NOW })
        assert.equal(f.enqueued.length - before, 0, `waiting_fresh tick ${tick} must not re-enqueue`)
        assert.equal(f.kv.has(f.budgetKey), false, `waiting_fresh tick ${tick} must not charge budget`)
        assert.match(summary, /recovery_observation=post_pipeline_current.*downstream_status:waiting/)
        assert.doesNotMatch(summary, /manual_redispatch_required/)
      }
    } finally {
      f.close()
    }
  }

  // 3. running_live: observes running with live lease without re-queuing or charging budget
  {
    const f = makeFixture('running_live')
    try {
      for (let tick = 1; tick <= 7; tick++) {
        const before = f.enqueued.length
        const summary = await runAllocatorEvLifecycleWatchdog(f.env, undefined, { nowMs: NOW })
        assert.equal(f.enqueued.length - before, 0, `running_live tick ${tick} must not re-enqueue`)
        assert.equal(f.kv.has(f.budgetKey), false, `running_live tick ${tick} must not charge budget`)
        assert.match(summary, /recovery_observation=post_pipeline_current.*downstream_status:running/)
      }
    } finally {
      f.close()
    }
  }
})

test('T5 (B8-2): incomplete post-pipeline states (waiting_stale with ready closure, error, running_expired) charge 1 per redispatch and exhaust on tick 7', async () => {
  for (const mode of ['waiting_stale', 'running_expired', 'error'] as const) {
    const f = makeFixture(mode)
    try {
      for (let tick = 1; tick <= 7; tick++) {
        const before = f.enqueued.length
        const summary = await runAllocatorEvLifecycleWatchdog(f.env, undefined, { nowMs: NOW })
        const queued = f.enqueued.length - before
        const budget = Number(f.kv.get(f.budgetKey) ?? '0')
        if (tick <= 6) {
          assert.equal(queued, 1, `${mode} tick ${tick} should redispatch`)
          assert.equal(budget, tick, `${mode} tick ${tick} should charge budget to ${tick}`)
          assert.match(summary, /post-pipeline_dispatch_incomplete.*recovery_dispatch=post_pipeline_queued/)
          assert.doesNotMatch(summary, /manual_redispatch_required/)
          // Simulate consumer failing/stalling again before next watchdog tick.
          if (mode === 'waiting_stale') {
            f.ops.sqlite.prepare(`UPDATE pipeline_stage_runs SET status='waiting', updated_at='2026-11-24 10:00:00' WHERE business_date='2026-11-23' AND stage='post_pipeline_chain'`).run()
          } else if (mode === 'running_expired') {
            f.ops.sqlite.prepare(`UPDATE pipeline_stage_runs SET status='running', lease_expires_at='2026-11-24 00:00:00' WHERE business_date='2026-11-23' AND stage='post_pipeline_chain'`).run()
          } else {
            f.ops.sqlite.prepare(`UPDATE pipeline_stage_runs SET status='error', last_error='D1_ERROR: overloaded' WHERE business_date='2026-11-23' AND stage='post_pipeline_chain'`).run()
          }
        } else {
          assert.equal(queued, 0, `${mode} tick 7 must stop redispatching`)
          assert.equal(budget, 6)
          assert.match(summary, /post-pipeline_redispatch_exhausted.*manual_redispatch_required/)
        }
      }
    } finally {
      f.close()
    }
  }
})

test('T5 (B8-2): return strings preserve schedulerSummaryZh translation keys', () => {
  assert.match(
    schedulerSummaryZh('allocator-ev-lifecycle-watchdog', 'status=success allocator EV lifecycle recovery_observation=post_pipeline_current date=2026-11-23 downstream_status=waiting run_id=r1') ?? '',
    /已是最新/,
  )
  assert.match(
    schedulerSummaryZh('allocator-ev-lifecycle-watchdog', 'status=success allocator EV lifecycle recovery_dispatch=post_pipeline_queued date=2026-11-23 attempt=0 run_id=r1') ?? '',
    /重新排入/,
  )
  assert.match(
    schedulerSummaryZh('allocator-ev-lifecycle-watchdog', 'status=failed allocator EV lifecycle post-pipeline redispatch exhausted date=2026-11-23 run_id=r1 redispatches=6') ?? '',
    /次數已用完/,
  )
})
