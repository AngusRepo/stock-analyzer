import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { ensurePremarketEventChain, premarketUnpublishedRunReason, processPremarketEvent } from './premarketEventChain'
import { premarketWork } from './premarketEventWork'
import { readPremarketNoEntryDay, recordL1EntryDecision } from './l1NoNewEntriesDay'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { databaseForDataDomain } from './dataDomainRegistry'
import type { UpdateQueueMsg } from '../types'

// board#519 option A, next morning: a no-entry signal day publishes "no new entries" without an L3 seal;
// a seal that is simply missing still waits until the 08:45 cutoff and then fails visibly.
const date = '2026-09-14', signal = '2026-09-11', pipelineRun = 'fixture-2026-09-11'
const noEntryPool = { entry_decision: 'no_new_entries', l1_empty_reason: 'bear_scope_zero_match', regime_family: 'bear', l1_seed_count: 0 }

function fixture() {
  const f = l4NativeFixture(), messages: UpdateQueueMsg[] = []
  f.env.UPDATE_QUEUE = { send: async (msg: UpdateQueueMsg) => { messages.push(msg) } }
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.ML_CONTROLLER_URL = 'https://controller.test'
  f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0011_scheduler_execution_tickets.sql', import.meta.url), 'utf8'))
  const controllerCalls: string[] = []
  // TWSE closure feeds announce nothing; the controller has no seal for the signal day.
  globalThis.fetch = (async (url: string) => {
    if (new URL(String(url)).host === 'controller.test') {
      controllerCalls.push(String(url))
      return Response.json({ status: 'waiting', receipt: null, publication: null })
    }
    return { ok: true, status: 200, json: async () => String(url).includes('newsList') ? [{ Title: 'unrelated' }] : [] }
  }) as typeof fetch
  const sourceTime = new Date(Date.now() - 3600_000).toISOString()
  const us = { date, gspc_close: 1, sox_close: 1, vix_close: 1, source_times: { sox: sourceTime, gspc: sourceTime, vix: sourceTime } }
  const calls: string[] = [], delistingRefreshes: string[] = []
  const forbidden = (name: string) => async () => { calls.push(name); throw new Error(`${name}_must_not_run`) }
  const work = premarketWork(f.env, date, {
    fetchAndStoreUSLeading: async () => us as any, runDailyNewsAnalysis: async () => ({}) as any,
    getPrevTradingDay: async () => signal, warmup: async () => 'warm', ensurePaperCorporateSource: async () => ({}) as any,
    refreshDelistingAnnouncementsIfStale: async (_env, day) => { delistingRefreshes.push(day); return { ok: true } as any },
    settle: async () => 'settled' as any, marketHealth: async () => 'status=success market',
    prewarmBoardLotOrderbooks: async () => ({ status: 'ok', requested: 0 }) as any,
    dispatchSinglePlan: forbidden('dispatchSinglePlan') as any, finalizeSinglePlan: forbidden('finalizeSinglePlan') as any,
    recoverPaperMorningSetup: forbidden('recoverPaperMorningSetup') as any, setupMorningPendingBuys: forbidden('setupMorningPendingBuys') as any,
  })
  const seedFunnel = () => f.sqls.ops.prepare('INSERT INTO screener_funnel_runs(run_id,date,status,metadata) VALUES(?,?,?,?)')
    .run('screener-' + signal, signal, 'success', JSON.stringify({ strategyCandidatePool: noEntryPool }))
  const drain = async () => {
    for (let n = 0; messages.length && n < 30; n++) await processPremarketEvent(f.env, messages.shift()!, work, f.ports.nowMs).catch(() => {})
  }
  const chain = () => f.sqls.ops.prepare("SELECT stage,status,cursor_key,last_error FROM pipeline_stage_runs WHERE stage LIKE 'premarket_v3:%' ORDER BY rowid").all() as any[]
  const runs = () => f.sqls.paper.prepare('SELECT trade_date,source_reco_date,status,debate_status,candidate_count,error_message FROM pending_buy_runs ORDER BY id').all() as any[]
  return { ...f, messages, calls, delistingRefreshes, controllerCalls, seedFunnel, drain, chain, runs, work }
}

test('no-entry day: premarket completes without the L3 seal, writes no plan and no buys; Paper stays exits-only', async () => {
  const f = fixture()
  try {
    f.seedFunnel()
    await recordL1EntryDecision(databaseForDataDomain(f.env, 'ops'), { businessDate: signal, runId: pipelineRun, l1EmptyReason: 'bear_scope_zero_match' })
    f.ports.nowMs = Date.parse(date + 'T08:31:00+08:00')
    await ensurePremarketEventChain(f.env, date, f.ports.nowMs)
    await f.drain()
    assert.deepEqual(f.calls, [], 'no plan dispatch, finalize or pending-buy setup')
    assert.deepEqual(f.controllerCalls, [], 'the L3 seal is never awaited')
    assert.deepEqual(f.delistingRefreshes, [date], 'delisting announcements are refreshed before the open')
    const rows = f.chain()
    assert.deepEqual(rows.map(r => [r.stage, r.status]), [
      ['premarket_v3:context', 'success'], ['premarket_v3:setup', 'success'], ['premarket_v3:allocate', 'success'],
      ['premarket_v3:market-health', 'success'], ['premarket_v3:publish:0', 'success']])
    const output = JSON.parse(rows.find(r => r.stage === 'premarket_v3:publish:0').cursor_key).output
    assert.equal(output.ready, true); assert.equal(output.entry_decision, 'no_new_entries')
    assert.equal(output.plan_id, null); assert.deepEqual(output.symbols, [])
    assert.equal(output.pipeline_run_id, pipelineRun); assert.equal(output.l1_empty_reason, 'bear_scope_zero_match')
    assert.match(await ensurePremarketEventChain(f.env, date, f.ports.nowMs), /^status=success premarket_event_chain .* stage=complete$/)
    // One explicit empty run; no pending items, no L4 plan, no daily head.
    assert.deepEqual(f.runs().map(r => ({ ...r })), [{ trade_date: date, source_reco_date: signal, status: 'empty', debate_status: 'skipped', candidate_count: 0, error_message: null }])
    for (const [db, table] of [['paper', 'pending_buy_items'], ['paper', 'l4_portfolio_plans_v1'], ['paper', 'paper_daily_plan_heads_v1']] as const)
      assert.equal((f.sqls[db].prepare(`SELECT COUNT(*) AS n FROM ${table}`).get() as any).n, 0, table)
    // paperEntryTasks.ts:379-381 turns daily_plan_not_finalized into the holding-exit poll only.
    await assert.rejects(readL4ExecutionPlan(f.env, undefined, date), /daily_plan_not_finalized/)
    // Past the cutoff the day is neither expired nor recorded as a no-decision error.
    f.ports.nowMs = Date.parse(date + 'T09:30:00+08:00')
    assert.equal(await premarketUnpublishedRunReason(f.env, date, f.ports.nowMs), null)
    assert.match(await ensurePremarketEventChain(f.env, date, f.ports.nowMs), /status=skipped premarket_outside_window/)
    assert.equal(f.runs().length, 1)
  } finally { f.close() }
})

for (const scenario of ['no_record', 'funnel_without_callback', 'callback_of_parked_run', 'recommendation_rows'] as const)
test(`missing seal without a complete no-entry record still waits until the cutoff, then errors: ${scenario}`, async () => {
  const f = fixture()
  try {
    if (scenario !== 'no_record') f.seedFunnel()
    if (scenario === 'callback_of_parked_run' || scenario === 'recommendation_rows')
      await recordL1EntryDecision(databaseForDataDomain(f.env, 'ops'), { businessDate: signal, runId: pipelineRun, l1EmptyReason: 'bear_scope_zero_match' })
    // The normal premarket-owner evening run is parked, not terminal.
    if (scenario !== 'recommendation_rows') f.sqls.ops.prepare("UPDATE pipeline_stage_runs SET status='waiting',last_error='awaiting_premarket' WHERE business_date=? AND stage='pipeline_execution'").run(signal)
    else f.sqls.core.prepare("INSERT INTO daily_recommendations(date,symbol,name,rank,score,reason) VALUES(?,'2330','TSMC',1,1,'r')").run(signal)
    assert.equal(await readPremarketNoEntryDay(f.env, signal), null)
    f.ports.nowMs = Date.parse(date + 'T07:00:00+08:00')
    await ensurePremarketEventChain(f.env, date, f.ports.nowMs)
    const msg = f.messages.shift()!
    await assert.rejects(processPremarketEvent(f.env, msg, f.work, f.ports.nowMs), /premarket_wait:l3_seal/)
    assert.equal(f.chain()[0].status, 'waiting')
    assert.equal(f.controllerCalls.length, 1)
    f.ports.nowMs = Date.parse(date + 'T08:45:00+08:00')
    await processPremarketEvent(f.env, msg, f.work, f.ports.nowMs)
    assert.deepEqual(f.chain().map(r => [r.stage, r.status, r.last_error]), [['premarket_v3:context', 'error', 'premarket_session_expired:Error: premarket_wait:l3_seal']])
    assert.deepEqual(f.runs().map(r => [r.status, r.error_message]), [['error', 'premarket_no_decision:context:premarket_session_expired:Error: premarket_wait:l3_seal']])
    assert.match(await ensurePremarketEventChain(f.env, date, f.ports.nowMs), /^status=error premarket_event_chain overdue=true/)
    assert.deepEqual(f.calls, [])
  } finally { f.close() }
})

test('the pipeline callback records entry_decision on the run it closes; other callbacks record nothing', async () => {
  const { adminControlRoutes } = await import('../routes/adminControlRoutes')
  const f = fixture()
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'isolated-no-entry-token'
    f.sqls.ops.prepare("UPDATE pipeline_stage_runs SET status='waiting' WHERE stage='pipeline_execution'").run()
    // D1 batch returns RETURNING rows; the shared fixture's batch only returns run() metadata.
    f.env.OPS_DB.batch = async (statements: any[]) => {
      f.sqls.ops.exec('SAVEPOINT b')
      try { const out = []; for (const s of statements) out.push(await s.all()); f.sqls.ops.exec('RELEASE b'); return out }
      catch (error) { f.sqls.ops.exec('ROLLBACK TO b; RELEASE b'); throw error }
    }
    const post = (day: string, run: string, extra: Record<string, unknown>) => adminControlRoutes.request(
      'https://local.test/api/admin/scheduler-callback', { method: 'POST',
        headers: { Authorization: 'Bearer isolated-no-entry-token', 'Content-Type': 'application/json' },
        body: JSON.stringify({ task: 'pipeline', status: 'success', run_date: day, run_id: run, summary: 'ok', ...extra }) }, f.env, { waitUntil() {}, passThroughOnException() {}, props: {} } as any)
    const marker = () => f.sqls.ops.prepare("SELECT business_date,canonical_run_id,status,cursor_key FROM pipeline_stage_runs WHERE stage='l1_entry_decision' ORDER BY business_date").all() as any[]
    await post('2026-09-14', 'fixture-2026-09-14', {})
    await post(signal, 'stale-run', { entry_decision: 'no_new_entries', l1_empty_reason: 'bear_scope_zero_match' })
    assert.deepEqual(marker(), [], 'a plain success and a stale run leave no decision')
    await post(signal, pipelineRun, { entry_decision: 'no_new_entries', l1_empty_reason: 'bear_scope_zero_match' })
    assert.deepEqual(marker().map(r => ({ ...r })), [{ business_date: signal, canonical_run_id: pipelineRun, status: 'success',
      cursor_key: JSON.stringify({ entry_decision: 'no_new_entries', l1_empty_reason: 'bear_scope_zero_match' }) }])
    f.seedFunnel()
    assert.equal((await readPremarketNoEntryDay(f.env, signal))?.pipeline_run_id, pipelineRun)
    // A rerun of the day under another canonical run no longer matches the recorded decision.
    f.sqls.ops.prepare("UPDATE pipeline_stage_runs SET canonical_run_id='rerun' WHERE business_date=? AND stage='pipeline_execution'").run(signal)
    assert.equal(await readPremarketNoEntryDay(f.env, signal), null)
    const plan = f.sqls.ops.prepare(`EXPLAIN QUERY PLAN SELECT e.canonical_run_id FROM pipeline_stage_runs e JOIN pipeline_stage_runs d
      ON d.business_date=e.business_date AND d.stage='l1_entry_decision' AND d.canonical_run_id=e.canonical_run_id AND d.status='success'
      WHERE e.business_date=? AND e.stage='pipeline_execution' AND e.status='success'`).all(signal) as any[]
    assert.ok(plan.every(row => !/\bSCAN\b/.test(row.detail)), JSON.stringify(plan))
  } finally { f.close() }
})
