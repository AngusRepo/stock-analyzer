import assert from 'node:assert/strict'
import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  hasStrategyLearningSuccessReceipt,
  isStrategyLearningRecoveryWindowDate,
  runStrategyLearningRecoveryWatchdog,
  strategyLearningRecoveryWindowStart,
  strategyLearningDeferredBackoffMinutes,
  strategyLearningDeferredRetryGate,
  strategyLearningRecoveryDecision,
  type StrategyLearningRecoveryRow,
} from './strategyLearningRecoveryWatchdog'
import { classifySchedulerSummary } from './schedulerRunLogger'
import { buildAdminWorkerDomainTaskMap } from './adminTriggerWorkerDomainTasks'

const base: StrategyLearningRecoveryRow = {
  business_date: '2026-08-31',
  canonical_run_id: 'pipeline-dispatch:2026-08-31:canonical',
  status: 'running',
  cursor_symbol: '9958',
  expected_candidates: 830,
  processed_candidates: 830,
  expected_decision_rows: 21580,
  persisted_decision_rows: 21580,
  lease_owner: 'expired-owner',
  lease_expires_at: '2026-08-31 16:39:11',
  attempt_count: 38,
  last_error: null,
  updated_at: '2026-08-31 16:38:28',
  production_authority_intent: 1,
  policy_closure_status: 'pending',
  completed_at: null,
  policy_closure_completed_at: null,
}

assert.deepEqual(
  strategyLearningRecoveryDecision(base, Date.parse('2026-08-31T16:40:00Z')),
  { resume: true, reason: 'lease_expired' },
)
assert.deepEqual(
  strategyLearningRecoveryDecision(base, Date.parse('2026-08-31T16:38:00Z')),
  { resume: false, reason: 'active_lease' },
)
assert.deepEqual(
  strategyLearningRecoveryDecision({ ...base, status: 'queued', lease_owner: null, lease_expires_at: null }),
  { resume: true, reason: 'queued_without_lease' },
)
assert.deepEqual(
  strategyLearningRecoveryDecision({
    ...base,
    status: 'queued',
    cursor_symbol: null,
    processed_candidates: 0,
    persisted_decision_rows: 0,
    lease_owner: null,
    lease_expires_at: null,
  }),
  { resume: true, reason: 'queued_without_lease' },
)
assert.equal(
  strategyLearningRecoveryDecision({ ...base, status: 'error', last_error: 'real_data_blocker' }).resume,
  false,
)
assert.equal(
  strategyLearningRecoveryDecision({ ...base, persisted_decision_rows: -1 }).reason,
  'recoverable_progress_invalid',
)

const successfulRun: StrategyLearningRecoveryRow = {
  ...base,
  status: 'success',
  policy_closure_status: 'materialized',
  completed_at: '2026-08-31 17:40:53',
  policy_closure_completed_at: '2026-08-31 17:40:52',
}
assert.equal(hasStrategyLearningSuccessReceipt(successfulRun), true)
assert.equal(hasStrategyLearningSuccessReceipt({ ...successfulRun, completed_at: null }), false)
assert.equal(hasStrategyLearningSuccessReceipt({ ...successfulRun, persisted_decision_rows: 21579 }), false)
assert.equal(hasStrategyLearningSuccessReceipt({ ...successfulRun, policy_closure_status: 'pending' }), false)
assert.equal(hasStrategyLearningSuccessReceipt({ ...successfulRun, policy_closure_status: 'evidence_only' }), false)
assert.equal(hasStrategyLearningSuccessReceipt({ ...successfulRun, production_authority_intent: 0, policy_closure_status: 'evidence_only' }), true)

const source = fs.readFileSync('src/lib/strategyLearningRecoveryWatchdog.ts', 'utf8')
const tasks = fs.readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
const scheduler = fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')
const schedulerPolicy = fs.readFileSync('src/lib/schedulerPolicy.ts', 'utf8')
assert(source.includes("status IN ('queued','running')"), 'watchdog must not auto-retry terminal error runs')
assert(source.includes('business_date BETWEEN ? AND ?'), 'watchdog must resolve the latest cross-midnight incomplete run')
assert(source.includes("status='running' AND (lease_expires_at IS NULL OR lease_expires_at<=CURRENT_TIMESTAMP)"), 'an active newer run must not starve an older expired recovery')
assert(source.includes("stage='post_verify_chain'"), 'watchdog must require post-verify authority')
assert(source.includes('authority?.canonical_run_id !== row.canonical_run_id'), 'watchdog must fence canonical lineage')
assert(source.includes('productionAuthorityIntent: Number(row.production_authority_intent ?? 0) === 1'), 'watchdog must preserve durable live authority intent')
assert(source.includes('authority=revalidate_at_finalizer'), 'watchdog must defer current authority validation to the canonical finalizer')
assert(source.includes('strategy-learning:watchdog-dispatch:'), 'watchdog must fence duplicate queue dispatches')
assert(source.includes('DISPATCH_FENCE_TTL_SECONDS'), 'dispatch fence must expire for bounded retry')
assert(tasks.includes("'strategy-learning-watchdog'"), 'admin task map must expose the dedicated watchdog')
assert(tasks.includes('runStrategyLearningRecoveryWatchdog'), 'scheduled screener watchdog must drain post-verify strategy recovery')
assert(tasks.includes('status=${compositeStatus}'), 'composite watchdog must preserve triggered/running state instead of false-green success')
assert(schedulerPolicy.includes("'screener-v2-watchdog': { kind: 'maintenance', holidayGated: false"), 'cross-midnight parent watchdog must not be Saturday-gated')
assert(schedulerPolicy.includes("'strategy-learning-watchdog': { kind: 'maintenance', holidayGated: false"), 'cross-midnight learning watchdog must rely on canonical authority instead of calendar-day gating')
assert(scheduler.includes('strategy-learning expired-lease recovery'), 'scheduler source must document composite recovery ownership')


// Deferred finalizer failures: backoff 0/20/40/80/160/160 minutes after the last deferral, cap 6.
assert.deepEqual([1, 2, 3, 4, 5, 6, 7].map(strategyLearningDeferredBackoffMinutes), [0, 20, 40, 80, 160, 160, 160])
const deferredRow: StrategyLearningRecoveryRow = {
  ...base, status: 'queued', lease_owner: null, lease_expires_at: null,
  last_error: 'strategy_learning_finalizer_stage_failed:before_promotion:D1 DB is overloaded',
  updated_at: '2026-08-31 16:00:00',
}
const deferredAt = Date.parse('2026-08-31T16:00:00Z')
assert.deepEqual(strategyLearningDeferredRetryGate(deferredRow, 0, deferredAt), { action: 'dispatch' })
assert.deepEqual(strategyLearningDeferredRetryGate(deferredRow, 1, deferredAt + 19 * 60_000), { action: 'backoff', nextDueMs: deferredAt + 20 * 60_000 })
assert.deepEqual(strategyLearningDeferredRetryGate(deferredRow, 1, deferredAt + 20 * 60_000), { action: 'dispatch' })
assert.deepEqual(strategyLearningDeferredRetryGate(deferredRow, 4, deferredAt + 159 * 60_000), { action: 'backoff', nextDueMs: deferredAt + 160 * 60_000 })
assert.deepEqual(strategyLearningDeferredRetryGate(deferredRow, 5, deferredAt + 160 * 60_000), { action: 'dispatch' })
assert.deepEqual(strategyLearningDeferredRetryGate(deferredRow, 6, deferredAt + 86_400_000), { action: 'exhausted' })

const opsSchema = fs.readFileSync('domain-schemas/ops.sql', 'utf8')
const learningSchema = fs.readFileSync('domain-schemas/learning.sql', 'utf8')
const ddl = (schema: string, table: string, index: string) => [
  schema.slice(schema.indexOf(`CREATE TABLE IF NOT EXISTS ${table} (`), schema.indexOf(');', schema.indexOf(`CREATE TABLE IF NOT EXISTS ${table} (`)) + 2),
  schema.slice(schema.indexOf(`CREATE INDEX IF NOT EXISTS ${index}`), schema.indexOf(';', schema.indexOf(`CREATE INDEX IF NOT EXISTS ${index}`)) + 1),
].join('\n')

function watchdogFixture() {
  const sql = new DatabaseSync(':memory:')
  sql.exec(ddl(opsSchema, 'strategy_learning_runs', 'idx_strategy_learning_runs_status'))
  sql.exec(ddl(learningSchema, 'strategy_redundancy_artifacts_v1', 'idx_strategy_redundancy_artifacts_v1_date'))
  sql.exec('CREATE TABLE pipeline_stage_runs (business_date TEXT, stage TEXT, canonical_run_id TEXT, status TEXT, lease_owner TEXT, last_error TEXT, completed_at TEXT, updated_at TEXT)')
  sql.exec(fs.readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8'))
  const db = {
    prepare: (query: string) => ({
      bind: (...params: unknown[]) => ({
        first: async () => sql.prepare(query).get(...(params as any[])) ?? null,
        all: async () => ({ results: sql.prepare(query).all(...(params as any[])) }),
        run: async () => sql.prepare(query).run(...(params as any[])),
      }),
    }),
  }
  const values = new Map<string, string>()
  const seedHolidaySchedule = (year: number) => {
    values.set(
      `market:twse_holiday_schedule:v2:${year}`,
      JSON.stringify({ schemaVersion: 'twse-holiday-schedule-v2', dates: [`${year}-01-01`] }),
    )
  }
  seedHolidaySchedule(2026)
  seedHolidaySchedule(new Date(Date.now() + 8 * 3600_000).getUTCFullYear())
  const kv = {
    get: async (key: string, type?: unknown) => {
      const value = values.get(key) ?? null
      return value != null && (type === 'json' || (type as any)?.type === 'json') ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { values.set(key, value) },
  }
  const sent: any[] = []
  const env = { DB: db, KV: kv, UPDATE_QUEUE: { send: async (message: unknown) => { sent.push(message) } } } as any
  const date = (offsetDays: number) => (sql.prepare(`SELECT date(?, ?) d`).get(
    new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10), `${offsetDays} days`,
  ) as { d: string }).d
  const insertRun = (businessDate: string, fields: Record<string, unknown> = {}) => {
    const row: Record<string, unknown> = {
      business_date: businessDate, canonical_run_id: `run-${businessDate}`, producer_run_id: `producer-${businessDate}`,
      status: 'queued', cursor_symbol: '9958', expected_candidates: 830, processed_candidates: 830, strategy_count: 26,
      expected_decision_rows: 21580, persisted_decision_rows: 21580, attempt_count: 3, production_authority_intent: 1,
      last_error: null, ...fields,
    }
    const updatedAgoMinutes = Number(row.updated_ago_minutes ?? 1)
    delete row.updated_ago_minutes
    const columns = Object.keys(row)
    sql.prepare(`INSERT OR REPLACE INTO strategy_learning_runs (${columns.join(',')}, updated_at) VALUES (${columns.map(() => '?').join(',')}, datetime('now', ?))`)
      .run(...(Object.values(row) as any[]), `-${updatedAgoMinutes} minutes`)
    sql.prepare(`DELETE FROM pipeline_stage_runs WHERE business_date=? AND stage='post_verify_chain'`).run(businessDate)
    sql.prepare(`INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES (?, 'post_verify_chain', ?, 'running')`).run(businessDate, `run-${businessDate}`)
  }
  const insertSuccess = (businessDate: string) => {
    insertRun(businessDate, {
      status: 'success',
      policy_closure_status: 'materialized',
      completed_at: `${businessDate} 07:30:00`,
      policy_closure_completed_at: `${businessDate} 07:30:00`,
      updated_ago_minutes: 60,
    })
    sql.prepare(`UPDATE pipeline_stage_runs SET status='success' WHERE business_date=? AND stage='post_verify_chain'`).run(businessDate)
  }
  const seedOtherDueSuccess = (todayOverride?: string) => {
    const todayStr = todayOverride ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
    let cursor = new Date(`${todayStr}T00:00:00Z`)
    let count = 0
    while (count < 4) {
      cursor = new Date(cursor.getTime() - 86_400_000)
      const dow = cursor.getUTCDay()
      if (dow === 0 || dow === 6) continue
      const iso = cursor.toISOString().slice(0, 10)
      if (values.has(`holiday:${iso}`)) continue
      count += 1
      const existing = sql.prepare(`SELECT 1 FROM strategy_learning_runs WHERE business_date=?`).get(iso)
      if (!existing) insertSuccess(iso)
    }
  }
  const countKey = (businessDate: string) => `strategy-learning:watchdog-deferred-dispatches:${businessDate}:run-${businessDate}`
  const logged = (businessDate: string) => JSON.parse(values.get(`scheduler:run:strategy-learning-watchdog:${businessDate}`) ?? 'null')
  return { sql, env, values, sent, date, insertRun, insertSuccess, seedOtherDueSuccess, seedHolidaySchedule, countKey, logged }
}

const STAGE_FAILED = 'strategy_learning_finalizer_stage_failed:before_promotion:D1 DB is overloaded'

test('a queued run without a deferred finalizer failure resumes immediately and is not counted', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(day, { updated_ago_minutes: 0 })
  f.seedOtherDueSuccess()
  const summary = await runStrategyLearningRecoveryWatchdog(f.env)
  assert.match(summary, /^triggered strategy-learning recovery .*reason=queued_without_lease/)
  assert.equal(f.sent.length, 1)
  assert.equal(f.values.get(f.countKey(day)), undefined)
  f.sql.close()
})

test('deferred failures: first dispatch is immediate, the next waits 20 minutes after the deferral', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(day, { last_error: STAGE_FAILED, updated_ago_minutes: 1 })
  f.seedOtherDueSuccess()
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), /^triggered .*deferred_dispatch=1\/6/)
  assert.equal(f.values.get(f.countKey(day)), '1')
  assert.equal(f.sent.length, 1)

  f.values.delete(`strategy-learning:watchdog-dispatch:${day}:run-${day}`)
  f.sql.prepare(`UPDATE strategy_learning_runs SET updated_at=datetime('now', '-10 minutes') WHERE business_date=?`).run(day)
  const waiting = await runStrategyLearningRecoveryWatchdog(f.env)
  assert.match(waiting, /^running strategy-learning recovery .*reason=deferred_backoff next_due=\d{4}-\d{2}-\d{2}T/)
  assert.equal(classifySchedulerSummary(waiting), 'running')
  assert.equal(f.sent.length, 1, 'backoff must not dispatch')
  assert.equal(f.values.get(f.countKey(day)), '1')

  f.sql.prepare(`UPDATE strategy_learning_runs SET updated_at=datetime('now', '-21 minutes') WHERE business_date=?`).run(day)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), /^triggered .*deferred_dispatch=2\/6/)
  assert.equal(f.sent.length, 2)
  assert.equal(f.values.get(f.countKey(day)), '2')
  f.sql.close()
})

test('deferred failures stop after six dispatches as an error without throwing; the admin override redispatches', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(day, { last_error: `${STAGE_FAILED} upstream status=success`, updated_ago_minutes: 600 })
  f.values.set(f.countKey(day), '6')
  const exhausted = await runStrategyLearningRecoveryWatchdog(f.env, day)
  assert.match(exhausted, /^error strategy-learning recovery exhausted date=\S+ run_id=\S+ attempts=6 attempt_count=3 last_error=strategy_learning_finalizer_stage_failed:before_promotion:D1_DB_is_overloaded_upstream_status:success /)
  assert.doesNotMatch(exhausted, /status=/, 'a status= inside last_error must not reclassify the summary')
  assert.equal(classifySchedulerSummary(exhausted), 'error')
  assert.equal(f.logged(day).status, 'error')
  assert.equal(f.sent.length, 0)

  const overridden = await runStrategyLearningRecoveryWatchdog(f.env, day, { overrideBackoff: true })
  assert.match(overridden, /^triggered .*override_backoff=true/)
  assert.equal(f.sent.length, 1)
  assert.equal(f.values.get(f.countKey(day)), '7')
  // The override still respects the dispatch fence.
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env, day, { overrideBackoff: true }), /reason=dispatch_fenced/)
  assert.equal(f.sent.length, 1)
  f.sql.close()
})

test('the override also bypasses a pending backoff', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(day, { last_error: STAGE_FAILED, updated_ago_minutes: 1 })
  f.values.set(f.countKey(day), '3')
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env, day), /reason=deferred_backoff/)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env, day, { overrideBackoff: true }), /^triggered /)
  assert.equal(f.sent.length, 1)
  f.sql.close()
})

test('no date is dispatched while another date holds a live lease, even with the override', async () => {
  const f = watchdogFixture()
  const older = f.date(-2)
  const newer = f.date(-1)
  f.insertRun(older, { last_error: STAGE_FAILED, updated_ago_minutes: 600 })
  f.insertRun(newer, { status: 'running', lease_owner: 'live', last_error: null })
  f.seedOtherDueSuccess()
  f.sql.prepare(`UPDATE strategy_learning_runs SET lease_expires_at=datetime('now', '+10 minutes') WHERE business_date=?`).run(newer)
  for (const options of [{}, { overrideBackoff: true }]) {
    const summary = await runStrategyLearningRecoveryWatchdog(f.env, undefined, options)
    assert.equal(summary, `running strategy-learning recovery date=${older} reason=other_date_active:${newer}`)
  }
  assert.equal(f.sent.length, 0)
  assert.equal(f.values.get(f.countKey(older)), undefined)

  // An expired lease is recoverable work, not a live owner.
  f.sql.prepare(`UPDATE strategy_learning_runs SET lease_expires_at=datetime('now', '-1 minutes') WHERE business_date=?`).run(newer)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), new RegExp(`^triggered strategy-learning recovery date=${newer} reason=lease_expired`))
  f.sql.close()
})

test('a missing similarity artifact holds the deferred run without dispatching or counting', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(day, {
    last_error: `strategy_learning_finalizer_stage_failed:before_promotion:evening_chain_similarity_artifact_incomplete:${day}`,
    updated_ago_minutes: 60,
  })
  f.values.set(f.countKey(day), '2')
  const insertArtifact = f.sql.prepare(`INSERT INTO strategy_redundancy_artifacts_v1 (
    artifact_id, as_of_date, status, source_contract, strategy_count, paired_date_count, edge_count, graph_json,
    evidence_artifact_id, created_at
  ) VALUES (?, ?, ?, 'test', 26, 20, 0, '{}', ?, ?)`)
  insertArtifact.run('other-date', f.date(-2), 'pass', 'evidence', '2026-01-01 00:00:00')
  insertArtifact.run('no-evidence', day, 'pass', null, '2026-01-01 00:00:00')
  for (let tick = 0; tick < 2; tick += 1) {
    assert.equal(
      await runStrategyLearningRecoveryWatchdog(f.env, day),
      `running strategy-learning recovery date=${day} reason=awaiting_similarity_artifact attempts=2`,
    )
  }
  assert.equal(f.sent.length, 0)
  assert.equal(f.values.get(f.countKey(day)), '2')

  insertArtifact.run('ready', day, 'pending_maturity', 'evidence', '2026-01-02 00:00:00')
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env, day), /^triggered .*deferred_dispatch=3\/6/)
  assert.equal(f.sent.length, 1)
  assert.equal(f.values.get(f.countKey(day)), '3')
  f.sql.close()
})

test('an expired leftover lease on another date does not block dispatch', async () => {
  const f = watchdogFixture()
  const older = f.date(-2)
  const newer = f.date(-1)
  f.insertRun(older, { updated_ago_minutes: 30 })
  f.insertRun(newer, { lease_owner: 'gone' })
  f.seedOtherDueSuccess()
  f.sql.prepare(`UPDATE strategy_learning_runs SET lease_expires_at=datetime('now', '-1 minutes') WHERE business_date=?`).run(newer)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), new RegExp(`^triggered strategy-learning recovery date=${older} `))
  f.sql.prepare(`UPDATE strategy_learning_runs SET lease_expires_at=datetime('now', '+5 minutes') WHERE business_date=?`).run(newer)
  f.values.clear()
  f.seedHolidaySchedule(2026)
  f.seedHolidaySchedule(new Date(Date.now() + 8 * 3600_000).getUTCFullYear())
  assert.equal(await runStrategyLearningRecoveryWatchdog(f.env), `running strategy-learning recovery date=${older} reason=other_date_active:${newer}`)
  assert.equal(f.sent.length, 1)
  f.sql.close()
})

test('a gated newest date does not starve an older recoverable date', async () => {
  for (const [label, fields, count] of [
    ['backing off', { last_error: STAGE_FAILED, updated_ago_minutes: 1 }, '1'],
    ['exhausted', { last_error: STAGE_FAILED, updated_ago_minutes: 600 }, '6'],
    ['awaiting artifact', { last_error: `${STAGE_FAILED}:evening_chain_similarity_artifact_incomplete:x`, updated_ago_minutes: 60 }, '0'],
  ] as const) {
    const f = watchdogFixture()
    const older = f.date(-2)
    const newer = f.date(-1)
    f.insertRun(older, { updated_ago_minutes: 30 })
    f.insertRun(newer, fields)
    f.seedOtherDueSuccess()
    f.values.set(f.countKey(newer), count)
    const summary = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.match(summary, new RegExp(`^triggered strategy-learning recovery date=${older} reason=queued_without_lease`), label)
    assert.equal(f.sent.length, 1, label)
    assert.equal(f.sent[0].triggerTime, older, label)
    assert.equal(f.values.get(f.countKey(newer)), count, `${label}: the gated date is not counted`)

    // With the older date fenced, one summary names every candidate; red only when one is exhausted.
    const next = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.equal(f.sent.length, 1, label)
    assert.match(next, new RegExp(`candidates=${newer}:\\S+,${older}:dispatch_fenced$`), label)
    assert.equal(classifySchedulerSummary(next), label === 'exhausted' ? 'error' : 'running', label)
    if (label === 'exhausted') assert.match(next, new RegExp(`^error strategy-learning recovery exhausted date=${newer} `))
    f.sql.close()
  }
})

test('an exhausted older date is the red primary behind a newer backing-off date', async () => {
  const f = watchdogFixture()
  const older = f.date(-2)
  const newer = f.date(-1)
  f.insertRun(older, { last_error: STAGE_FAILED, updated_ago_minutes: 600 })
  f.insertRun(newer, { last_error: STAGE_FAILED, updated_ago_minutes: 1 })
  f.seedOtherDueSuccess()
  f.values.set(f.countKey(older), '6')
  f.values.set(f.countKey(newer), '1')
  const summary = await runStrategyLearningRecoveryWatchdog(f.env)
  assert.match(summary, new RegExp(`^error strategy-learning recovery exhausted date=${older} `))
  assert.match(summary, new RegExp(`candidates=${newer}:deferred_backoff,${older}:exhausted$`))
  assert.equal(classifySchedulerSummary(summary), 'error')
  assert.equal(f.logged(older).status, 'error')
  assert.equal(f.sent.length, 0)
  f.sql.close()
})

test('an older denied or invalid date is recorded and the walk reaches the next date', async () => {
  for (const label of ['authority denied', 'progress invalid'] as const) {
    const f = watchdogFixture()
    const oldest = f.date(-3)
    const middle = f.date(-2)
    const newest = f.date(-1)
    f.insertRun(oldest, { updated_ago_minutes: 30 })
    f.insertRun(middle, label === 'progress invalid' ? { persisted_decision_rows: 99_999 } : {})
    f.insertRun(newest, { last_error: STAGE_FAILED, updated_ago_minutes: 1 })
    f.seedOtherDueSuccess()
    f.values.set(f.countKey(newest), '1')
    if (label === 'authority denied') {
      f.sql.prepare(`UPDATE pipeline_stage_runs SET status='error' WHERE business_date=?`).run(middle)
    }
    const summary = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.match(summary, new RegExp(`^triggered strategy-learning recovery date=${oldest} `), label)
    assert.equal(f.sent.length, 1, label)

    const next = await runStrategyLearningRecoveryWatchdog(f.env)
    const token = label === 'authority denied' ? 'authority_denied' : 'recoverable_progress_invalid'
    assert.match(next, new RegExp(`^error strategy-learning recovery ${label === 'authority denied' ? 'authority denied' : 'blocked'} date=${middle} `), label)
    assert.match(next, new RegExp(`candidates=${newest}:deferred_backoff,${middle}:${token},${oldest}:dispatch_fenced$`), label)
    assert.equal(f.sent.length, 1, label)
    f.sql.close()
  }
  // The newest candidate keeps the hard failure.
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(f.date(-2), { updated_ago_minutes: 30 })
  f.insertRun(day)
  f.seedOtherDueSuccess()
  f.sql.prepare(`UPDATE pipeline_stage_runs SET status='error' WHERE business_date=?`).run(day)
  await assert.rejects(runStrategyLearningRecoveryWatchdog(f.env), new RegExp(`^Error: strategy-learning recovery authority denied date=${day} post_verify_status=error`))
  assert.equal(f.sent.length, 0)
  f.sql.close()
})

test('an explicit date keeps single-date behaviour', async () => {
  const f = watchdogFixture()
  const older = f.date(-2)
  const newer = f.date(-1)
  f.insertRun(older, { updated_ago_minutes: 30 })
  f.insertRun(newer, { last_error: STAGE_FAILED, updated_ago_minutes: 1 })
  f.values.set(f.countKey(newer), '1')
  const summary = await runStrategyLearningRecoveryWatchdog(f.env, newer)
  assert.match(summary, new RegExp(`^running strategy-learning recovery date=${newer} reason=deferred_backoff next_due=\\S+ attempts=1$`))
  assert.equal(f.sent.length, 0)
  f.sql.close()
})

test('a missing similarity artifact turns red after six hours and still blocks the override', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  f.insertRun(day, {
    last_error: `${STAGE_FAILED}:evening_chain_similarity_artifact_incomplete:${day}`,
    updated_ago_minutes: 5 * 60 + 59,
  })
  f.values.set(f.countKey(day), '6')
  const held = await runStrategyLearningRecoveryWatchdog(f.env, day, { overrideBackoff: true })
  assert.equal(held, `running strategy-learning recovery date=${day} reason=awaiting_similarity_artifact attempts=6`)
  f.sql.prepare(`UPDATE strategy_learning_runs SET updated_at=datetime('now', '-361 minutes')`).run()
  const overdue = await runStrategyLearningRecoveryWatchdog(f.env, day, { overrideBackoff: true })
  assert.match(overdue, new RegExp(`^error strategy-learning recovery date=${day} reason=awaiting_similarity_artifact_overdue since=\\d{4}-\\d{2}-\\d{2}T\\S+Z attempts=6$`))
  assert.equal(classifySchedulerSummary(overdue), 'error')
  assert.equal(f.logged(day).status, 'error')
  assert.equal(f.sent.length, 0)
  assert.equal(f.values.get(f.countKey(day)), '6')
  f.sql.close()
})

test('a recorded failure is acknowledged only inside the watchdog lookback of four trading days', async () => {
  const holidays = new Set<string>()
  const env = { DB: null, CORE_DB: {}, MULTI_D1_ACTIVE_DOMAINS: 'core', MULTI_D1_STRICT: 'true',
    KV: { get: async (key: string) => holidays.has(key) ? '1' : null } } as any
  // Thursday 11/12: Wed, Tue, Mon, then Friday 11/6 (the weekend does not count).
  assert.equal(await isStrategyLearningRecoveryWindowDate(env, '2026-11-12', '2026-11-12'), true)
  assert.equal(await isStrategyLearningRecoveryWindowDate(env, '2026-11-08', '2026-11-12'), true)
  assert.equal(await isStrategyLearningRecoveryWindowDate(env, '2026-11-06', '2026-11-12'), true)
  assert.equal(await isStrategyLearningRecoveryWindowDate(env, '2026-11-05', '2026-11-12'), false)
  assert.equal(await isStrategyLearningRecoveryWindowDate(env, '2026-11-13', '2026-11-12'), false)
  // Monday 3/2 reaches back to Tuesday 2/24; a holiday:* closure (2/27) extends it one more session.
  assert.equal(await strategyLearningRecoveryWindowStart(env, '2026-03-02'), '2026-02-24')
  holidays.add('holiday:2026-02-27')
  assert.equal(await strategyLearningRecoveryWindowStart(env, '2026-03-02'), '2026-02-23')
})

test('the candidate and serialization reads are index searches on ops-db', () => {
  const ops = new DatabaseSync(':memory:')
  ops.exec(opsSchema)
  const query = (marker: string) => {
    const start = source.indexOf('SELECT', source.indexOf(marker))
    return source.slice(start, source.indexOf('`)', start)).replace('${RECOVERY_RUN_COLUMNS}', 'business_date')
  }
  const candidates = query('const { results } = await db.prepare(`')
  const leases = query('async function loadActiveLeaseDate')
  const staleRunning = query('const { results: staleRunning } = await db.prepare(`')
  assert.match(candidates, /LIMIT \?\s*$/)
  assert.match(staleRunning, /LIMIT \?\s*$/)
  assert.match(leases, /status IN \('queued','running'\)\s+AND lease_expires_at>CURRENT_TIMESTAMP/)
  for (const [sqlText, binds] of [[candidates, ['2026-11-06', '2026-11-12', 5]], [leases, ['2026-11-12']],
    [staleRunning, ['2026-11-06', 1]]] as const) {
    const plan = (ops.prepare(`EXPLAIN QUERY PLAN ${sqlText}`).all(...binds) as { detail: string }[]).map((row) => row.detail).join(' | ')
    assert.match(plan, /SEARCH strategy_learning_runs USING INDEX idx_strategy_learning_runs_status/, plan)
    assert.doesNotMatch(plan, /SCAN strategy_learning_runs/, plan)
  }
  ops.close()
})

test('the similarity precondition is one index seek on learning-db', () => {
  const f = watchdogFixture()
  const similarityQuery = source.slice(source.indexOf('FROM strategy_redundancy_artifacts_v1') - 60, source.indexOf('LIMIT 1', source.indexOf('FROM strategy_redundancy_artifacts_v1')) + 7)
  const plan = (f.sql.prepare(`EXPLAIN QUERY PLAN ${similarityQuery.slice(similarityQuery.indexOf('SELECT'))}`).all('2026-11-11') as { detail: string }[])
    .map((row) => row.detail).join(' | ')
  assert.match(plan, /SEARCH strategy_redundancy_artifacts_v1 USING INDEX idx_strategy_redundancy_artifacts_v1_date \(as_of_date=\?\)/, plan)
  assert.doesNotMatch(plan, /SCAN strategy_redundancy_artifacts_v1/, plan)
  const closure = fs.readFileSync('src/lib/eveningChainEvidenceClosure.ts', 'utf8')
  const normalize = (text: string) => text.replace(/\s+/g, ' ').trim()
  assert(normalize(closure).includes(normalize(similarityQuery.slice(similarityQuery.indexOf('SELECT')))), 'precondition must read the row the finalizer checks')
  assert(closure.includes("['pass', 'pending_maturity', 'fail'].includes(String(similarity.status))"))
  assert(source.includes("['pass', 'pending_maturity', 'fail'].includes(String(similarity?.status))"))
  f.sql.close()
})

test('PV1105: a failed run whose post-verify still waits is propagated by the scheduled watchdog', async () => {
  const f = watchdogFixture()
  const oldNow = Date.now
  Date.now = () => Date.parse('2026-12-10T14:00:00Z') // TW Thu 2026-12-10 22:00
  try {
    const stuck = '2026-12-08'
    f.insertRun(stuck, { status: 'error', last_error: 'D1_ERROR: D1 DB is overloaded' })
    f.sql.prepare(`UPDATE pipeline_stage_runs SET status='waiting' WHERE business_date=?`).run(stuck)
    const newer = '2026-12-09'
    f.insertRun(newer, { updated_ago_minutes: 0 })
    f.seedOtherDueSuccess('2026-12-10')
    await assert.rejects(runStrategyLearningRecoveryWatchdog(f.env),
      new RegExp(`^Error: strategy-learning recovery blocked date=${stuck} reason=run_error:D1_ERROR: D1 DB is overloaded`))
    const stage = f.sql.prepare(`SELECT status, last_error FROM pipeline_stage_runs WHERE business_date=?`).get(stuck) as any
    assert.deepEqual({ ...stage }, { status: 'error', last_error: 'D1_ERROR: D1 DB is overloaded' })
    assert.equal(f.sent.length, 0)
    // Closed: the next tick no longer re-throws blockTerminalRun and still recovers the newer run,
    // while keeping the in-window error date visible as run_error (Card #83 Q1).
    const next = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.match(next, new RegExp(`^error strategy-learning recovery run_error=${stuck} then=\\{triggered strategy-learning recovery date=${newer} reason=queued_without_lease`))
    assert.equal(classifySchedulerSummary(next), 'error')
    assert.equal(f.sent.length, 1)
  } finally {
    Date.now = oldNow
    f.sql.close()
  }
})

test('PV1105: a failed run whose post-verify already failed is not reselected for throw, but stays red in window', async () => {
  const f = watchdogFixture()
  const oldNow = Date.now
  Date.now = () => Date.parse('2026-12-10T14:00:00Z') // TW Thu 2026-12-10 22:00
  try {
    const day = '2026-12-09'
    f.insertRun(day, { status: 'error', last_error: 'real_data_blocker' })
    f.sql.prepare(`UPDATE pipeline_stage_runs SET status='error' WHERE business_date=?`).run(day)
    f.seedOtherDueSuccess('2026-12-10')
    const summary = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.match(summary, new RegExp(`^error strategy-learning recovery run_error=${day} then=\\{success strategy-learning recovery date=2026-12-08 reason=run_success`))
    assert.equal(classifySchedulerSummary(summary), 'error')
    assert.equal(f.sent.length, 0)
  } finally {
    Date.now = oldNow
    f.sql.close()
  }
})

test('PV1105: a released materialize page waits for its delayed retry; the watchdog redispatches only an overdue one', async () => {
  const f = watchdogFixture()
  const day = f.date(-1)
  const releasedAt = (minutesAgo: number) => `strategy_learning_materialize_transient_retry:2/6:at=${Date.now() - minutesAgo * 60_000}:D1_ERROR: D1 DB is overloaded`
  // updated_at is fresh (a later delivery touched the row); the gate keys on the recorded release time.
  f.insertRun(day, { last_error: releasedAt(10), updated_ago_minutes: 0 })
  f.seedOtherDueSuccess()
  const held = await runStrategyLearningRecoveryWatchdog(f.env)
  assert.match(held, new RegExp(`^running strategy-learning recovery date=${day} reason=materialize_transient_backoff next_due=\\S+ retry=2/6$`))
  assert.equal(f.sent.length, 0)
  // 20-minute delay plus 15 minutes of grace: the queued retry was lost.
  f.sql.prepare(`UPDATE strategy_learning_runs SET last_error=? WHERE business_date=?`).run(releasedAt(36), day)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), /^triggered strategy-learning recovery .*reason=queued_without_lease/)
  assert.equal(f.sent.length, 1)
  f.sql.close()
})

test('PV1105: after midnight the composite watchdog recovers the D-1 learning run instead of the evening date', async () => {
  const f = watchdogFixture()
  // TW Thursday 2026-11-19 00:30: the evening root is 11/18, whose learning run starts 11/19 afternoon.
  const oldNow = Date.now
  Date.now = () => Date.parse('2026-11-18T16:30:00Z')
  try {
    f.insertRun('2026-11-17', { status: 'running', lease_owner: 'dead', lease_expires_at: '2026-11-17 07:00:00' })
    f.insertSuccess('2026-11-16')
    f.insertSuccess('2026-11-13')
    assert.equal(await runStrategyLearningRecoveryWatchdog(f.env, '2026-11-18'), 'SKIPPED strategy-learning recovery recoverable_run_missing')
    f.sql.exec(`CREATE TABLE screener_funnel_runs(run_id TEXT, date TEXT, status TEXT, universe_count INTEGER);
      INSERT INTO screener_funnel_runs VALUES('funnel-18','2026-11-18','success',10)`)
    const context: any = { businessDate: '2026-11-18' }
    const taskMap = buildAdminWorkerDomainTaskMap({ env: f.env, req: { query: () => undefined } },
      { runScreenerV2: async () => 'unused' } as any, context)
    const summary = String(await taskMap['screener-v2-watchdog']())
    assert.match(summary, /strategy_learning=\{triggered strategy-learning recovery date=2026-11-17 reason=lease_expired/)
    assert.equal(f.sent.length, 1)
    assert.equal(f.sent[0].triggerTime, '2026-11-17')
  } finally {
    Date.now = oldNow
    f.sql.close()
  }
})

test('PV1105: the lookback counts trading days, so a Monday reaches the previous Wednesday', async () => {
  const f = watchdogFixture()
  const oldNow = Date.now
  Date.now = () => Date.parse('2026-11-22T16:30:00Z') // TW Monday 2026-11-23 00:30
  try {
    f.insertRun('2026-11-18')
    f.insertSuccess('2026-11-19')
    f.insertSuccess('2026-11-17')
    assert.match(await runStrategyLearningRecoveryWatchdog(f.env), /^triggered strategy-learning recovery date=2026-11-18 reason=queued_without_lease/)
    f.sql.prepare(`DELETE FROM strategy_learning_runs`).run()
    f.values.clear()
    f.seedHolidaySchedule(2026)
    f.insertRun('2026-11-16')
    const outside = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.match(outside, /^error strategy-learning recovery run_missing=2026-11-19,2026-11-18,2026-11-17 then=\{SKIPPED strategy-learning recovery recoverable_run_missing\}$/)
    assert.equal(f.sent.length, 1, '2026-11-16 outside lookback must not be dispatched')
  } finally {
    Date.now = oldNow
    f.sql.close()
  }
})

assert(tasks.includes("overrideBackoff: c.req.query('override_backoff') === '1'"), 'only the admin trigger can override deferred backoff')
const compositeWatchdog = tasks.slice(tasks.indexOf("'screener-v2-watchdog': async () =>"), tasks.indexOf("update: () =>"))
assert.doesNotMatch(compositeWatchdog, /overrideBackoff/, 'the scheduled composite watchdog never overrides backoff')

console.log('strategy learning recovery watchdog tests passed')

// 10-29 (11/23): every row written but the producer died with its lease, so post-verify waited with
// no owner; the date was older than the four-trading-day lookback.
function staleRunningOutsideWindow(f: ReturnType<typeof watchdogFixture>, businessDate: string, fields: Record<string, unknown> = {}) {
  f.insertRun(businessDate, { status: 'running', lease_owner: 'dead', production_authority_intent: 0, updated_ago_minutes: 600, ...fields })
  f.sql.prepare(`UPDATE strategy_learning_runs SET lease_expires_at=datetime('now', '-9 hours') WHERE business_date=?`).run(businessDate)
  f.sql.prepare(`UPDATE pipeline_stage_runs SET status='waiting', lease_owner=NULL WHERE business_date=?`).run(businessDate)
}
const staleKey = (businessDate: string) => `strategy-learning:watchdog-stale-running-dispatches:${businessDate}:run-${businessDate}`

test('an expired running run outside the lookback with post-verify waiting is redispatched once per fence and counted', async () => {
  const f = watchdogFixture()
  const old = f.date(-25)
  staleRunningOutsideWindow(f, old)
  f.seedOtherDueSuccess()
  const summary = await runStrategyLearningRecoveryWatchdog(f.env)
  assert.match(summary, new RegExp(`^triggered strategy-learning recovery date=${old} reason=lease_expired attempts=3 outside_window_dispatch=1/6 cursor=9958 production_authority_intent=false`))
  assert.deepEqual(f.sent.map((message) => [message.type, message.triggerTime, message.cursorKey, message.runId]),
    [['strategy_learning_materialize', old, '9958', `run-${old}`]])
  assert.equal(f.values.get(staleKey(old)), '1')
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), new RegExp(`date=${old} reason=dispatch_fenced`))
  assert.equal(f.sent.length, 1)
  // Same backoff and cap as a deferred failure; the explicit-date override still reaches it.
  f.values.delete(`strategy-learning:watchdog-dispatch:${old}:run-${old}`)
  f.values.set(staleKey(old), '6')
  const exhausted = await runStrategyLearningRecoveryWatchdog(f.env)
  assert.match(exhausted, new RegExp(`^error strategy-learning recovery exhausted date=${old} `))
  assert.equal(f.sent.length, 1)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env, old, { overrideBackoff: true }), /^triggered .*override_backoff=true/)
  assert.equal(f.sent.length, 2)
  f.sql.close()
})

test('only running rows with an owned, waiting post-verify are recovered outside the lookback', async () => {
  for (const [label, setup] of [
    ['post-verify running', (f: any, day: string) => f.sql.prepare(`UPDATE pipeline_stage_runs SET status='running' WHERE business_date=?`).run(day)],
    ['post-verify success', (f: any, day: string) => f.sql.prepare(`UPDATE pipeline_stage_runs SET status='success' WHERE business_date=?`).run(day)],
    ['post-verify leased', (f: any, day: string) => f.sql.prepare(`UPDATE pipeline_stage_runs SET lease_owner='live' WHERE business_date=?`).run(day)],
    ['other canonical run', (f: any, day: string) => f.sql.prepare(`UPDATE pipeline_stage_runs SET canonical_run_id='run-other' WHERE business_date=?`).run(day)],
    ['queued deferred failure', (f: any, day: string) => f.sql.prepare(`UPDATE strategy_learning_runs SET status='queued', lease_owner=NULL, lease_expires_at=NULL, last_error=? WHERE business_date=?`).run(STAGE_FAILED, day)],
    ['live lease', (f: any, day: string) => f.sql.prepare(`UPDATE strategy_learning_runs SET lease_expires_at=datetime('now', '+5 minutes') WHERE business_date=?`).run(day)],
    ['invalid progress', (f: any, day: string) => f.sql.prepare(`UPDATE strategy_learning_runs SET persisted_decision_rows=99999 WHERE business_date=?`).run(day)],
  ] as const) {
    const f = watchdogFixture()
    const old = f.date(-25)
    staleRunningOutsideWindow(f, old)
    setup(f, old)
    const summary = await runStrategyLearningRecoveryWatchdog(f.env)
    assert.match(summary, /then=\{SKIPPED strategy-learning recovery recoverable_run_missing\}$/, label)
    assert.equal(f.sent.length, 0, label)
    f.sql.close()
  }
})

test('the stale date waits behind in-window work, goes ahead of in-window success rows, and its lease serializes the window', async () => {
  const f = watchdogFixture()
  const old = f.date(-25)
  const recent = f.date(-1)
  staleRunningOutsideWindow(f, old)
  f.insertRun(recent, { updated_ago_minutes: 30 })
  f.seedOtherDueSuccess()
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), new RegExp(`^triggered strategy-learning recovery date=${recent} reason=queued_without_lease`))
  f.sql.prepare(`UPDATE strategy_learning_runs SET status='success', completed_at=CURRENT_TIMESTAMP, policy_closure_status='materialized',
    policy_closure_completed_at=CURRENT_TIMESTAMP WHERE business_date=?`).run(recent)
  assert.match(await runStrategyLearningRecoveryWatchdog(f.env), new RegExp(`^triggered strategy-learning recovery date=${old} reason=lease_expired`))
  assert.deepEqual(f.sent.map((message) => message.triggerTime), [recent, old])
  // The redispatched old run holds a live lease: newer recoverable work waits for it.
  const newer = f.date(-2)
  f.insertRun(newer, { updated_ago_minutes: 30 })
  f.sql.prepare(`UPDATE strategy_learning_runs SET lease_owner='finalizer', lease_expires_at=datetime('now', '+5 minutes') WHERE business_date=?`).run(old)
  assert.equal(await runStrategyLearningRecoveryWatchdog(f.env), `running strategy-learning recovery date=${newer} reason=other_date_active:${old}`)
  assert.equal(f.sent.length, 2)
  f.sql.close()
})

// ── Card #83 due-date audit red-light tests (Design §1.1 (a)–(f)) ─────────────

async function withFixedNow<T>(isoUtc: string, fn: () => Promise<T>): Promise<T> {
  const prev = Date.now
  Date.now = () => Date.parse(isoUtc)
  try {
    return await fn()
  } finally {
    Date.now = prev
  }
}

test('Card #83 (a): missing newer due date (12/09) with older success (12/08) must report error run_missing', async () => {
  await withFixedNow('2026-12-10T14:00:00Z', async () => { // TW Thu 2026-12-10 22:00
    const f = watchdogFixture()
    try {
      f.insertSuccess('2026-12-08')
      f.insertSuccess('2026-12-07')
      f.insertSuccess('2026-12-04')
      const summary = await runStrategyLearningRecoveryWatchdog(f.env)
      assert.match(summary, /^error strategy-learning recovery run_missing=2026-12-09 then=\{success strategy-learning recovery date=2026-12-08 reason=run_success/)
      assert.equal(classifySchedulerSummary(summary), 'error')
      assert.equal(f.logged('2026-12-08')?.status, 'error')
    } finally {
      f.sql.close()
    }
  })
})

test('Card #83 (b): empty window reports error run_missing for all 4 due trading days, never skipped', async () => {
  await withFixedNow('2026-12-10T14:00:00Z', async () => { // TW Thu 2026-12-10 22:00
    const f = watchdogFixture()
    try {
      const summary = await runStrategyLearningRecoveryWatchdog(f.env)
      assert.equal(
        summary,
        'error strategy-learning recovery run_missing=2026-12-09,2026-12-08,2026-12-07,2026-12-04 then={SKIPPED strategy-learning recovery recoverable_run_missing}',
      )
      assert.equal(classifySchedulerSummary(summary), 'error')
      assert.equal(f.logged('2026-12-10')?.status, 'error')
    } finally {
      f.sql.close()
    }
  })
})

test('Card #83 (c): failed learning row whose post-verify already failed stays red on consecutive ticks (Q1)', async () => {
  await withFixedNow('2026-12-10T14:00:00Z', async () => { // TW Thu 2026-12-10 22:00
    const f = watchdogFixture()
    try {
      f.insertRun('2026-12-09', { status: 'error', last_error: 'real_data_blocker' })
      f.sql.prepare(`UPDATE pipeline_stage_runs SET status='error' WHERE business_date='2026-12-09'`).run()
      f.insertSuccess('2026-12-08')
      f.insertSuccess('2026-12-07')
      f.insertSuccess('2026-12-04')
      const tick1 = await runStrategyLearningRecoveryWatchdog(f.env)
      const tick2 = await runStrategyLearningRecoveryWatchdog(f.env)
      for (const summary of [tick1, tick2]) {
        assert.match(summary, /^error strategy-learning recovery run_error=2026-12-09 then=\{/)
        assert.equal(classifySchedulerSummary(summary), 'error')
      }
      assert.equal(f.logged('2026-12-08')?.status, 'error')
      assert.equal(f.sent.length, 0)
    } finally {
      f.sql.close()
    }
  })
})

test('Card #83 (d): before evening-closure expected_by (14:00 TW), p1 (12/09) is not due and does not turn red', async () => {
  await withFixedNow('2026-12-10T06:00:00Z', async () => { // TW Thu 2026-12-10 14:00 (< 15:30)
    const f = watchdogFixture()
    try {
      f.insertSuccess('2026-12-08')
      f.insertSuccess('2026-12-07')
      f.insertSuccess('2026-12-04')
      const summary = await runStrategyLearningRecoveryWatchdog(f.env)
      assert.match(summary, /^success strategy-learning recovery date=2026-12-08 reason=run_success/)
      assert.equal(classifySchedulerSummary(summary), 'success')
      assert.equal(f.logged('2026-12-08')?.status, 'success')
    } finally {
      f.sql.close()
    }
  })
})

test('Card #83 (e): missing older due date (12/08) does not block dispatching queued 12/09, and tick stays error', async () => {
  await withFixedNow('2026-12-10T14:00:00Z', async () => { // TW Thu 2026-12-10 22:00
    const f = watchdogFixture()
    try {
      f.insertRun('2026-12-09', { updated_ago_minutes: 0 })
      f.insertSuccess('2026-12-07')
      f.insertSuccess('2026-12-04')
      const summary = await runStrategyLearningRecoveryWatchdog(f.env)
      assert.match(summary, /^error strategy-learning recovery run_missing=2026-12-08 then=\{triggered strategy-learning recovery date=2026-12-09 reason=queued_without_lease/)
      assert.equal(classifySchedulerSummary(summary), 'error')
      assert.equal(f.logged('2026-12-09')?.status, 'error')
      assert.equal(f.sent.length, 1)
      assert.equal(f.sent[0].triggerTime, '2026-12-09')
    } finally {
      f.sql.close()
    }
  })
})

test('Card #83 (f): composite screener-v2-watchdog surfaces status=error when strategy-learning has run_missing', async () => {
  await withFixedNow('2026-12-10T14:00:00Z', async () => { // TW Thu 2026-12-10 22:00
    const f = watchdogFixture()
    try {
      f.insertSuccess('2026-12-08')
      f.insertSuccess('2026-12-07')
      f.insertSuccess('2026-12-04')
      f.sql.exec(`CREATE TABLE screener_funnel_runs(run_id TEXT, date TEXT, status TEXT, universe_count INTEGER);
        INSERT INTO screener_funnel_runs VALUES('funnel-10','2026-12-10','success',10)`)
      const context: any = { businessDate: '2026-12-10' }
      const taskMap = buildAdminWorkerDomainTaskMap(
        { env: f.env, req: { query: () => undefined } },
        { runScreenerV2: async () => 'unused' } as any,
        context,
      )
      const composite = String(await taskMap['screener-v2-watchdog']())
      assert.match(composite, /^status=error screener=\{.*\} strategy_learning=\{error strategy-learning recovery run_missing=2026-12-09 /)
      assert.equal(classifySchedulerSummary(composite), 'error')
    } finally {
      f.sql.close()
    }
  })
})
