import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  INDICATOR_FINALIZE_STAGES,
  MATURE_EVIDENCE_PHASES,
  QUEUE_CONSUMER_WALL_LIMIT_MS,
  describeIndicatorFinalizerWait,
  emptyIndicatorFinalizeProgress,
  indicatorFinalizeProgressKey,
  mergeIndicatorFinalizeProgress,
  nextIndicatorFinalizeStage,
  normalizeIndicatorFinalizeStage,
  parseIndicatorFinalizeProgress,
  stageAfter,
} from './indicatorFinalizeStages'
import { loadIndicatorFinalizerWait } from './indicatorFinalizerWait'
import { indicatorFinalizeLeaseActive, withIndicatorFinalizeLease } from './indicatorFinalizeLease'
import { indicatorFinalizeDeferredKey } from './indicatorQueueRecovery'
import { processUpdateBatch } from './updateOrchestrator'

const date = '2026-12-03'
const runId = `${date}-stages`
const lockKey = `indicator-finalize:${date}:${runId}`
const finalizedKey = `cron:indicator-queue:${date}:${runId}:finalized`

// Real SQLite under the production ops schema; only the D1 call surface is adapted.
function fixture() {
  const sql = new DatabaseSync(':memory:')
  sql.exec(readFileSync('domain-schemas/ops.sql', 'utf8'))
  const statement = (query: string, args: any[] = []): any => ({
    bind: (...values: any[]) => statement(query, values),
    first: async () => sql.prepare(query).get(...args) ?? null,
    all: async () => ({ results: sql.prepare(query).all(...args) }),
    run: async () => ({ meta: { changes: Number(sql.prepare(query).run(...args).changes) } }),
  })
  const values = new Map<string, string>()
  const sent: Array<{ message: any; options: any }> = []
  const kv = {
    get: async (key: string, type?: string) => {
      const value = values.get(key)
      return value == null ? null : type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { values.set(key, value) },
    delete: async (key: string) => { values.delete(key) },
  }
  const env = { DB: { prepare: statement }, KV: kv,
    UPDATE_QUEUE: { send: async (message: any, options: any) => { sent.push({ message, options }) } } } as any
  // One shard, already done: every finalize_update below reaches the finalizer.
  sql.prepare(`INSERT INTO scheduler_locks(lock_key,owner,run_date,run_id,created_at,expires_at)
    VALUES(?,'indicator_shard_done',?,?,'now','later')`).run(`indicator-shard-done:${date}:${runId}:0`, date, runId)
  const lease = () => sql.prepare('SELECT owner,expires_at FROM scheduler_locks WHERE lock_key=?').get(lockKey) as
    { owner: string; expires_at: string } | undefined
  const setLease = (owner: string, expiresInMs: number, runDate = date) => {
    sql.prepare(`INSERT INTO scheduler_locks(lock_key,owner,run_date,run_id,created_at,expires_at) VALUES(?,?,?,?,?,?)
      ON CONFLICT(lock_key) DO UPDATE SET owner=excluded.owner,run_date=excluded.run_date,expires_at=excluded.expires_at`)
      .run(lockKey, owner, runDate, runId, new Date().toISOString(), new Date(Date.now() + expiresInMs).toISOString())
  }
  return { sql, env, values, sent, lease, setLease }
}

const hopMessage = (stage: string, leaseOwner: string, progress: unknown = null) => ({
  type: 'finalize_update', cursor: 0, triggerTime: date, runId, shardCount: 1, attempt: 1, continuationAttempt: 1,
  finalizeStage: stage, finalizeLeaseOwner: leaseOwner, finalizeProgress: progress,
}) as any

test('stage order: regime, the three mature phases, then sector flow and the screener', () => {
  assert.deepEqual([...INDICATOR_FINALIZE_STAGES], ['pre', 'recover_mature_selection', 'canonical_selection_labels',
    'reward_ledger', 'sector_screener'])
  assert.deepEqual([...MATURE_EVIDENCE_PHASES], ['recover_mature_selection', 'canonical_selection_labels', 'reward_ledger'])
  assert.equal(nextIndicatorFinalizeStage({}), 'pre')
  assert.equal(nextIndicatorFinalizeStage({ pre: 'r', recover_mature_selection: 'm' }), 'canonical_selection_labels')
  assert.equal(nextIndicatorFinalizeStage({ pre: 'r', recover_mature_selection: 'm', canonical_selection_labels: 'l' }), 'reward_ledger')
  assert.equal(nextIndicatorFinalizeStage(Object.fromEntries(INDICATOR_FINALIZE_STAGES.map((s) => [s, 'x']))), null)
  assert.equal(stageAfter('canonical_selection_labels'), 'reward_ledger')
  assert.equal(stageAfter('reward_ledger'), 'sector_screener')
  assert.equal(stageAfter('sector_screener'), null)
  assert.equal(normalizeIndicatorFinalizeStage('marginal_edge'), 'reward_ledger')
  assert.equal(normalizeIndicatorFinalizeStage('reward_ledger'), 'reward_ledger')
  assert.equal(normalizeIndicatorFinalizeStage('bogus'), null)
})

test('a malformed record reads as nothing finished, never as a skipped stage', () => {
  assert.equal(parseIndicatorFinalizeProgress(null), null)
  assert.equal(parseIndicatorFinalizeProgress('pre'), null)
  const parsed = parseIndicatorFinalizeProgress({
    done: { pre: 'ok', bogus: 'x', marginal_edge: 42 },
    current: { stage: 'nope', started_at: 'now' },
    mature_started_at: 7,
  })!
  assert.deepEqual(parsed.done, { pre: 'ok' })
  assert.equal(parsed.current, null)
  assert.equal(parsed.mature_started_at, null)
  assert.equal(nextIndicatorFinalizeStage(parsed.done), 'recover_mature_selection')
})

test('the carried record adds to the stored one when KV has not caught up', () => {
  const stored = { ...emptyIndicatorFinalizeProgress('2026-12-03T14:20:00.000Z'), done: { pre: 'regime' } }
  const carried = { done: { recover_mature_selection: 'mature_recovery=ok' }, current: null,
    mature_started_at: '2026-12-03T14:21:00.000Z', updated_at: '2026-12-03T14:25:00.000Z' }
  const merged = mergeIndicatorFinalizeProgress(stored, carried)
  assert.deepEqual(merged.done, { pre: 'regime', recover_mature_selection: 'mature_recovery=ok' })
  assert.equal(merged.mature_started_at, '2026-12-03T14:21:00.000Z')
  assert.equal(merged.updated_at, '2026-12-03T14:25:00.000Z')
  assert.deepEqual(mergeIndicatorFinalizeProgress(null, null).done, {})
})

test('screener wait text: stage in progress, cut off, or retry queued', () => {
  const now = Date.parse('2026-12-03T14:40:00.000Z')
  const at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000).toISOString()
  const progress = (current: string | null, startedMinutesAgo = 1) => ({
    done: { pre: 'r', recover_mature_selection: 'm' }, mature_started_at: at(10), updated_at: at(1),
    current: current ? { stage: current as any, started_at: at(startedMinutesAgo) } : null,
  })
  const live = new Date(now + 10 * 60_000).toISOString()
  assert.deepEqual(describeIndicatorFinalizerWait({ progress: progress('canonical_selection_labels'), finalized: false,
    deferred: false, leaseExpiresAt: live, nowMs: now }), { text: '等待收尾 3/5（成熟證據 2/3）', interrupted: false })
  // Between two hops: nothing current, lease kept for the queued next stage.
  assert.deepEqual(describeIndicatorFinalizerWait({ progress: progress(null), finalized: false,
    deferred: false, leaseExpiresAt: live, nowMs: now }), { text: '等待收尾 3/5（成熟證據 2/3）', interrupted: false })
  // A stage older than one invocation can last was cut off; the lease clock says when the takeover comes.
  const overran = describeIndicatorFinalizerWait({ progress: progress('canonical_selection_labels', QUEUE_CONSUMER_WALL_LIMIT_MS / 60_000 + 1),
    finalized: false, deferred: false, leaseExpiresAt: '2026-12-03T14:51:34.000Z', nowMs: now })
  assert.deepEqual(overran, { text: '收尾中斷於 3/5（成熟證據 2/3），22:51 lease 到期後接手', interrupted: true })
  assert.deepEqual(describeIndicatorFinalizerWait({ progress: progress(null), finalized: false, deferred: false,
    leaseExpiresAt: at(1), nowMs: now }), { text: '收尾中斷於 3/5（成熟證據 2/3），等待接手', interrupted: true })
  assert.deepEqual(describeIndicatorFinalizerWait({ progress: progress('canonical_selection_labels'), finalized: false,
    deferred: true, leaseExpiresAt: null, nowMs: now }), { text: '收尾 3/5（成熟證據 2/3） 等待重試', interrupted: false })
  // The marker outlives the retry's start: while an owner holds the lease, its stage decides the reading.
  assert.deepEqual(describeIndicatorFinalizerWait({ progress: progress('canonical_selection_labels'), finalized: false,
    deferred: true, leaseExpiresAt: live, nowMs: now }), { text: '等待收尾 3/5（成熟證據 2/3）', interrupted: false })
  assert.equal(describeIndicatorFinalizerWait({ progress: progress(null), finalized: true, deferred: false,
    leaseExpiresAt: null, nowMs: now }), null)
  // No stage recorded yet and no lease: the finalizer has not started, which is not an interruption.
  assert.deepEqual(describeIndicatorFinalizerWait({ progress: null, finalized: false, deferred: false,
    leaseExpiresAt: null, nowMs: now }), { text: '等待收尾 1/5（HMM 市場狀態）', interrupted: false })
})

test('the scheduler page reads progress, lease and markers from their stores', async () => {
  const { env, values, setLease } = fixture()
  values.set(indicatorFinalizeProgressKey(date, runId), JSON.stringify({
    done: { pre: 'r' }, current: { stage: 'recover_mature_selection', started_at: new Date().toISOString() },
    mature_started_at: null, updated_at: new Date().toISOString(),
  }))
  setLease('owner-a', 10 * 60_000)
  assert.deepEqual(await loadIndicatorFinalizerWait(env, date, runId, Date.now()),
    { text: '等待收尾 2/5（成熟證據 1/3）', interrupted: false })
  values.set(finalizedKey, '1')
  assert.equal(await loadIndicatorFinalizerWait(env, date, runId, Date.now()), null)
  const broken = { ...env, KV: { get: async () => { throw new Error('KV down') } } }
  assert.equal(await loadIndicatorFinalizerWait(broken, date, runId, Date.now()), null, 'display falls back to plain waiting')
})

test('a stage that hands off keeps the lease for the queued hop; any other outcome releases it', async () => {
  const { env, setLease } = fixture()
  setLease('owner-a', 10 * 60_000)
  assert.equal(await withIndicatorFinalizeLease(env, date, runId, 'owner-a', async () => 'handed_off',
    (outcome) => outcome === 'handed_off'), 'handed_off')
  assert.equal(await indicatorFinalizeLeaseActive(env, date, runId), true)
  assert.equal(await withIndicatorFinalizeLease(env, date, runId, 'owner-a', async () => 'finalized',
    (outcome) => outcome === 'handed_off'), 'finalized')
  assert.equal(await indicatorFinalizeLeaseActive(env, date, runId), false)
  setLease('owner-a', 10 * 60_000)
  await assert.rejects(withIndicatorFinalizeLease(env, date, runId, 'owner-a', async () => { throw new Error('boom') },
    () => true), /boom/)
  assert.equal(await indicatorFinalizeLeaseActive(env, date, runId), false, 'a thrown stage never keeps the lease')
})

test('a hop takes the lease under a new owner; a duplicate delivery waits as a lease waiter', async () => {
  const { env, values, sent, lease, setLease } = fixture()
  setLease('owner-a', 10 * 60_000)
  // The pipeline already ran, so the stage closes at once; the hop path up to it is real.
  values.set(`scheduler:run:pipeline:${date}`, JSON.stringify({ status: 'success' }))
  await processUpdateBatch(hopMessage('reward_ledger', 'owner-a'), env, {} as any)
  assert.equal(values.get(finalizedKey), '1')
  const after = lease()!
  assert.notEqual(after.owner, 'owner-a', 'the hop ran under its own owner id')
  assert.ok(Date.parse(after.expires_at) <= Date.now(), 'the closing owner released the lease')
  assert.deepEqual(sent, [])

  // Same hop delivered again after another owner took it (or redelivered after being cut off): it runs nothing,
  // and waits out the live lease so a cut-off owner is still taken over from the recorded stages.
  values.delete(finalizedKey)
  setLease('owner-b', 10 * 60_000)
  const carried = { done: { pre: 'r' }, current: null, mature_started_at: null, updated_at: 'x' }
  await processUpdateBatch(hopMessage('reward_ledger', 'owner-a', carried), env, {} as any)
  assert.equal(lease()!.owner, 'owner-b')
  assert.equal(values.get(finalizedKey), undefined)
  assert.equal(sent.length, 1)
  assert.equal(sent[0].message.finalizeStage, undefined, 'a waiter, not a second runner of the stage')
  assert.deepEqual(sent[0].message.finalizeProgress.done, { pre: 'r' })
  assert.ok(sent[0].options.delaySeconds >= 600, `waits for the lease to lapse (${sent[0].options.delaySeconds}s)`)
})

test('in-flight deploy guard: legacy marginal_edge hop forwards cleanly to reward_ledger without stalling or crashing', async () => {
  // 1) Takeover succeeds and completes cleanly (pipeline already ran): lease is taken over under a new owner and finalized.
  const first = fixture()
  first.setLease('owner-a', 10 * 60_000)
  first.values.set(`scheduler:run:pipeline:${date}`, JSON.stringify({ status: 'success' }))
  const legacyCarried = {
    done: { pre: 'r', recover_mature_selection: 'm', canonical_selection_labels: 'l', marginal_edge: 'edge=shadow' },
    current: { stage: 'marginal_edge', started_at: '2026-12-03T14:20:00.000Z' },
    mature_started_at: '2026-12-03T14:15:00.000Z',
    updated_at: '2026-12-03T14:21:00.000Z',
    stage_times: { marginal_edge: { started_at: '2026-12-03T14:20:00.000Z', finished_at: null } },
  }
  await processUpdateBatch(hopMessage('marginal_edge', 'owner-a', legacyCarried), first.env, {} as any)
  assert.equal(first.values.get(finalizedKey), '1')
  assert.notEqual(first.lease()!.owner, 'owner-a', 'legacy marginal_edge hop must take over the lease immediately')
  assert.deepEqual(first.sent, [])

  // 2) If the takeover write does not land, the retry preserves the normalized active stage (reward_ledger)
  //    and strips retired marginal_edge fields from carried progress.
  const retry = fixture()
  retry.setLease('owner-a', 10 * 60_000, '2026-12-02')
  await processUpdateBatch(hopMessage('marginal_edge', 'owner-a', legacyCarried), retry.env, {} as any)
  assert.equal(retry.sent.length, 1)
  assert.equal(retry.sent[0].message.finalizeStage, 'reward_ledger')
  assert.equal(retry.sent[0].message.finalizeLeaseOwner, 'owner-a')
  assert.deepEqual(retry.sent[0].message.finalizeProgress.done, {
    pre: 'r', recover_mature_selection: 'm', canonical_selection_labels: 'l',
  })
  assert.equal(retry.sent[0].message.finalizeProgress.current, null)
  assert.equal(nextIndicatorFinalizeStage(retry.sent[0].message.finalizeProgress.done), 'reward_ledger')
})

test('a hop whose takeover write does not land retries the same hop instead of waiting the lease out', async () => {
  const { env, values, sent, lease, setLease } = fixture()
  // Same owner and live, but the row's run_date does not match, so the conditional UPDATE changes nothing.
  setLease('owner-a', 10 * 60_000, '2026-12-02')
  await processUpdateBatch(hopMessage('reward_ledger', 'owner-a'), env, {} as any)
  assert.equal(lease()!.owner, 'owner-a')
  assert.equal(sent.length, 1)
  assert.equal(sent[0].message.type, 'finalize_update')
  assert.equal(sent[0].message.finalizeStage, 'reward_ledger')
  assert.equal(sent[0].message.finalizeLeaseOwner, 'owner-a', 'the handing owner kept its lease for this hop')
  assert.equal(sent[0].options.delaySeconds, 120)
  assert.equal(sent[0].message.continuationAttempt, 2)
  assert.ok(values.get(indicatorFinalizeDeferredKey(date, runId)), 'the watchdog sees a queued retry')
})

test('scheduler status: a screener with no receipt after the indicator queue says where the finalizer is', async () => {
  const { getSchedulerStatus } = await import('./schedulerStatus')
  const { env, values, setLease } = fixture()
  const kvEnv = { ...env, OPS_DB: env.DB, KV: { ...env.KV,
    get: async (key: string, type?: string) => {
      const value = values.get(key)
      return value == null ? null : type === 'json' ? JSON.parse(value) : value
    } } }
  const nowMs = Date.parse('2026-12-03T14:40:00.000Z')
  const at = (minutesAgo: number) => new Date(nowMs - minutesAgo * 60_000).toISOString()
  values.set(`scheduler:run:daily:${date}`, JSON.stringify({
    'indicator-queue': { task: 'indicator-queue', status: 'success', summary: 'indicator queue complete', duration_ms: 1000, run_date: date,
      run_id: runId, timestamp: at(23) },
  }))
  values.set(indicatorFinalizeProgressKey(date, runId), JSON.stringify({
    done: { pre: 'r', recover_mature_selection: 'm', canonical_selection_labels: 'l', marginal_edge: 'e' },
    current: { stage: 'reward_ledger', started_at: at(20) }, mature_started_at: at(21), updated_at: at(20),
  }))
  setLease('owner-a', 5 * 60_000)
  const screener = (await getSchedulerStatus(kvEnv, date, nowMs)).jobs.find((job) => job.id === 'screener')!
  assert.equal(screener.lastStatus, 'waiting')
  assert.equal(screener.finalizerWait?.interrupted, true)
  assert.equal(screener.summaryZh, undefined, 'the page falls back to the summary, which is the wait sentence')
  assert.match(screener.summary, /^收尾中斷於 4\/5（成熟證據 3\/3），\d{2}:\d{2} lease 到期後接手$/)
})

test('a stage that fails releases its lease and retries from the carried record', async () => {
  const { env, sent, lease, setLease } = fixture()
  setLease('owner-a', 10 * 60_000)
  // No core tables in this fixture: the stage's pipeline-evidence read throws, standing in for any stage error.
  const carried = { done: { pre: 'r', recover_mature_selection: 'm' }, current: null, mature_started_at: 'y', updated_at: 'x' }
  await processUpdateBatch(hopMessage('canonical_selection_labels', 'owner-a', carried), env, {} as any)
  assert.ok(Date.parse(lease()!.expires_at) <= Date.now(), 'the failed owner released the lease')
  assert.equal(sent.length, 1)
  assert.equal(sent[0].message.finalizeStage, undefined)
  assert.deepEqual(sent[0].message.finalizeProgress.done, carried.done, 'a lost KV checkpoint does not rerun finished stages')
  assert.equal(sent[0].options.delaySeconds, 120)
})
