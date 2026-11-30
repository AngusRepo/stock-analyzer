import assert from 'node:assert/strict'
import test from 'node:test'
import {
  durableTaskRecoveryDelaySeconds,
  externalEvidenceRecommendationWait,
  processDurableSchedulerTask,
  runExternalEvidenceDurableTask,
  scheduleDurableTaskLeaseRecovery,
} from './durableSchedulerTask'
import type { MaintenanceLeaseBusy } from './maintenanceLease'
import type { Bindings, UpdateQueueMsg } from '../types'

interface FenceRow {
  owner: string
  runId: string
  expiresAtMs: number
}

class RecoveryStatement {
  private values: unknown[] = []

  constructor(
    readonly sql: string,
    private readonly owner: RecoveryDb,
  ) {}

  bind(...values: unknown[]): RecoveryStatement {
    const bound = new RecoveryStatement(this.sql, this.owner)
    bound.values = values
    return bound
  }

  async first<T>(): Promise<T | null> {
    if (this.sql.includes('INSERT INTO scheduler_locks')) {
      const [key, owner, , runId, modifier] = this.values.map(String)
      const current = this.owner.fences.get(key)
      if (current && current.expiresAtMs > this.owner.nowMs) return null
      const seconds = Number(/^\+(\d+) seconds$/.exec(modifier)?.[1] ?? 0)
      this.owner.fences.set(key, {
        owner,
        runId,
        expiresAtMs: this.owner.nowMs + seconds * 1000,
      })
      return { lock_key: key } as T
    }
    if (this.sql.includes('SELECT owner, run_id')) {
      const [key] = this.values.map(String)
      const current = this.owner.fences.get(key)
      if (!current || current.expiresAtMs <= this.owner.nowMs) return null
      return { owner: current.owner, run_id: current.runId } as T
    }
    if (this.sql.includes('DELETE FROM scheduler_locks') && this.sql.includes('RETURNING lock_key')) {
      const [key, owner, runId] = this.values.map(String)
      const current = this.owner.fences.get(key)
      if (!current || current.owner !== owner || current.runId !== runId) return null
      this.owner.fences.delete(key)
      return { lock_key: key } as T
    }
    throw new Error('unexpected first SQL: ' + this.sql)
  }

  async run(): Promise<{ meta: { changes: number } }> {
    if (!this.sql.includes('DELETE FROM scheduler_locks')) throw new Error('unexpected run SQL')
    if (this.owner.failDelete) throw new Error('injected_fence_cleanup_failure')
    const [key, owner, runId] = this.values.map(String)
    const current = this.owner.fences.get(key)
    if (current && current.owner === owner && current.runId === runId) {
      this.owner.fences.delete(key)
      return { meta: { changes: 1 } }
    }
    return { meta: { changes: 0 } }
  }
}

class RecoveryDb {
  fences = new Map<string, FenceRow>()
  failDelete = false

  constructor(public nowMs: number) {}

  prepare(sql: string): RecoveryStatement {
    return new RecoveryStatement(sql, this)
  }
}

class RecoveryQueue {
  sent: Array<{ body: UpdateQueueMsg; delaySeconds: number | null }> = []
  fail = false

  async send(body: UpdateQueueMsg, options?: { delaySeconds?: number }): Promise<void> {
    if (this.fail) throw new Error('injected_queue_send_failure')
    this.sent.push({ body, delaySeconds: options?.delaySeconds ?? null })
  }

  async sendBatch(): Promise<void> {}
}

class MemoryKv {
  values = new Map<string, string>()

  async get(key: string, type?: string): Promise<unknown> {
    const value = this.values.get(key)
    if (value == null) return null
    return type === 'json' ? JSON.parse(value) : value
  }

  async put(key: string, value: string): Promise<void> {
    this.values.set(key, value)
  }
}

const runDate = '2026-08-23'
const runId = 's12-smcvwap-calibration-test-run'
const nowMs = Date.parse('2026-08-23T21:30:00.000Z')
const busy: MaintenanceLeaseBusy = {
  skipped: true,
  reason: 'maintenance_lease_busy:s12-smcvwap-calibration:2026-08-23:2026-08-23 21:33:23',
  leaseGroup: 's12_smcvwap_calibration:2026-08-23',
  holderTaskName: 's12-smcvwap-calibration:2026-08-23',
  holderOwnerId: 'holder-a',
  leaseExpiresAt: '2026-08-23 21:33:23',
}
const message: UpdateQueueMsg = {
  type: 'scheduled_admin_task',
  cursor: 0,
  triggerTime: runDate,
  runId,
  scheduledTask: 's12-smcvwap-calibration',
}

function env(db: RecoveryDb, queue: RecoveryQueue, kv = new MemoryKv()): {
  bindings: Bindings
  kv: MemoryKv
} {
  return {
    bindings: {
      DB: db as unknown as D1Database,
      KV: kv as unknown as KVNamespace,
      UPDATE_QUEUE: queue as unknown as Queue<UpdateQueueMsg>,
    } as Bindings,
    kv,
  }
}

test('uses UTC lease timestamps and bounds recovery delays', () => {
  assert.equal(durableTaskRecoveryDelaySeconds('2026-08-23 21:33:23', nowMs), 208)
  assert.equal(durableTaskRecoveryDelaySeconds('2026-08-23 21:29:00', nowMs), 5)
  assert.equal(durableTaskRecoveryDelaySeconds('2026-08-25 21:30:00', nowMs), 43_200)
})

test('deduplicates an active fence, reclaims it after expiry, and cleans it on enqueue failure', async () => {
  const db = new RecoveryDb(nowMs)
  const queue = new RecoveryQueue()
  const first = await scheduleDurableTaskLeaseRecovery(
    db as unknown as D1Database,
    queue as unknown as Queue<UpdateQueueMsg>,
    message,
    busy,
    nowMs,
  )
  assert.equal(first.reason, 'scheduled')
  assert.equal(first.delaySeconds, 208)
  assert.equal(queue.sent.length, 1)
  assert.equal(db.fences.size, 1)

  const duplicate = await scheduleDurableTaskLeaseRecovery(
    db as unknown as D1Database,
    queue as unknown as Queue<UpdateQueueMsg>,
    { ...message, runId: runId + '-different-delivery' },
    busy,
    nowMs,
  )
  assert.equal(duplicate.reason, 'deduplicated')
  assert.equal(queue.sent.length, 1)

  db.nowMs += 1_200_000
  const reclaimed = await scheduleDurableTaskLeaseRecovery(
    db as unknown as D1Database,
    queue as unknown as Queue<UpdateQueueMsg>,
    message,
    busy,
    db.nowMs,
  )
  assert.equal(reclaimed.reason, 'scheduled')
  assert.equal(queue.sent.length, 2)

  const failingDb = new RecoveryDb(nowMs)
  const failingQueue = new RecoveryQueue()
  failingQueue.fail = true
  await assert.rejects(
    scheduleDurableTaskLeaseRecovery(
      failingDb as unknown as D1Database,
      failingQueue as unknown as Queue<UpdateQueueMsg>,
      message,
      busy,
      nowMs,
    ),
    /durable recovery enqueue failed: injected_queue_send_failure/,
  )
  assert.equal(failingDb.fences.size, 0)
})

test('resumes a same-run recovery fence after claim-to-send crash and after cleanup failure', async () => {
  const fenceKey = 'durable_task_recovery:s12-smcvwap-calibration:2026-08-23:holder-a:1'
  const db = new RecoveryDb(nowMs)
  db.fences.set(fenceKey, {
    owner: 'durable_scheduler_lease_recovery',
    runId,
    expiresAtMs: nowMs + 900_000,
  })
  const queue = new RecoveryQueue()
  const resumed = await scheduleDurableTaskLeaseRecovery(
    db as unknown as D1Database,
    queue as unknown as Queue<UpdateQueueMsg>,
    message,
    busy,
    nowMs,
  )
  assert.equal(resumed.reason, 'scheduled')
  assert.equal(resumed.scheduled, true)
  assert.equal(queue.sent.length, 1)

  const cleanupFailureDb = new RecoveryDb(nowMs)
  cleanupFailureDb.failDelete = true
  cleanupFailureDb.fences.set(fenceKey, {
    owner: 'durable_scheduler_lease_recovery',
    runId,
    expiresAtMs: nowMs + 900_000,
  })
  const initiallyFailingQueue = new RecoveryQueue()
  initiallyFailingQueue.fail = true
  await assert.rejects(
    scheduleDurableTaskLeaseRecovery(
      cleanupFailureDb as unknown as D1Database,
      initiallyFailingQueue as unknown as Queue<UpdateQueueMsg>,
      message,
      busy,
      nowMs,
    ),
    /durable recovery enqueue failed: injected_queue_send_failure/,
  )
  assert.equal(cleanupFailureDb.fences.size, 1)
  initiallyFailingQueue.fail = false
  const redelivered = await scheduleDurableTaskLeaseRecovery(
    cleanupFailureDb as unknown as D1Database,
    initiallyFailingQueue as unknown as Queue<UpdateQueueMsg>,
    message,
    busy,
    nowMs,
  )
  assert.equal(redelivered.scheduled, true)
  assert.equal(initiallyFailingQueue.sent.length, 1)
})

test('holder A to B replacement schedules against B instead of dropping calibration', async () => {
  const db = new RecoveryDb(nowMs)
  const queue = new RecoveryQueue()
  const replacementBusy: MaintenanceLeaseBusy = {
    ...busy,
    holderOwnerId: 'holder-b',
    leaseExpiresAt: '2026-08-23 21:40:00',
  }
  const recovery = await scheduleDurableTaskLeaseRecovery(
    db as unknown as D1Database,
    queue as unknown as Queue<UpdateQueueMsg>,
    {
      ...message,
      durableTaskRecoveryAttempt: 1,
      durableTaskExpectedLeaseOwner: 'holder-a',
    },
    replacementBusy,
    nowMs,
  )
  assert.equal(recovery.reason, 'holder_replaced_scheduled')
  assert.equal(recovery.scheduled, true)
  assert.equal(recovery.attempt, 2)
  assert.equal(queue.sent.length, 1)
  assert.equal(queue.sent[0].body.durableTaskExpectedLeaseOwner, 'holder-b')
  assert.equal(queue.sent[0].body.durableTaskRecoveryAttempt, 2)
})

test('busy delivery schedules one delayed successor, ACKs running, then successor closes and releases its fence', async () => {
  const db = new RecoveryDb(nowMs)
  const queue = new RecoveryQueue()
  const setup = env(db, queue)
  await processDurableSchedulerTask(message, setup.bindings, {
    runTask: async () => busy,
  })
  assert.equal(queue.sent.length, 1)
  assert(Number(queue.sent[0].delaySeconds) >= 5)
  assert(Number(queue.sent[0].delaySeconds) <= 43_200)
  const running = JSON.parse(String(setup.kv.values.get(
    'scheduler:run:s12-smcvwap-calibration:2026-08-23',
  )))
  assert.equal(running.status, 'running')
  assert.match(running.summary, /recovery=scheduled/)
  assert.equal(setup.kv.values.has(
    'scheduler:terminal:s12-smcvwap-calibration:2026-08-23',
  ), false)
  assert.equal(db.fences.size, 1)

  const successor = queue.sent[0].body
  await processDurableSchedulerTask(successor, setup.bindings, {
    runTask: async () => ({ summary: 's12_tw_calibration status=frozen written=0' }),
  })
  const success = JSON.parse(String(setup.kv.values.get(
    'scheduler:run:s12-smcvwap-calibration:2026-08-23',
  )))
  assert.equal(success.status, 'success')
  assert.equal(setup.kv.values.has(
    'scheduler:terminal:s12-smcvwap-calibration:2026-08-23',
  ), true)
  assert.equal(db.fences.size, 0)
})

test('attempt limit is terminal error, ACKed, and never writes a success receipt', async () => {
  const db = new RecoveryDb(nowMs)
  const queue = new RecoveryQueue()
  const setup = env(db, queue)
  await processDurableSchedulerTask({
    ...message,
    durableTaskRecoveryAttempt: 3,
    durableTaskExpectedLeaseOwner: busy.holderOwnerId,
  }, setup.bindings, {
    runTask: async () => busy,
  })
  assert.equal(queue.sent.length, 0)
  const terminal = JSON.parse(String(setup.kv.values.get(
    'scheduler:run:s12-smcvwap-calibration:2026-08-23',
  )))
  assert.equal(terminal.status, 'error')
  assert.match(terminal.summary, /durable_recovery_exhausted/)
  assert.equal(setup.kv.values.has(
    'scheduler:terminal:s12-smcvwap-calibration:2026-08-23',
  ), false)
})

test('continuation persists running without consuming or resetting recovery budget, then closes only after all pages', async () => {
  const db=new RecoveryDb(nowMs),queue=new RecoveryQueue(),setup=env(db,queue)
  let delivery={...message,durableTaskRecoveryAttempt:3}
  for(let revision=1;revision<=5;revision++) {
    await processDurableSchedulerTask(delivery,setup.bindings,{
      runTask:async()=>({summary:'collecting frozen input',continuation:{workId:'frozen-attempt',revision}}),
    })
    assert.equal(queue.sent.length,revision)
    const current=JSON.parse(String(setup.kv.values.get('scheduler:run:s12-smcvwap-calibration:'+runDate)))
    assert.equal(current.status,'running')
    assert.equal(setup.kv.values.has('scheduler:terminal:s12-smcvwap-calibration:'+runDate),false)
    assert.equal(queue.sent.at(-1)?.delaySeconds,1)
    assert.equal(queue.sent.at(-1)?.body.runId,runId)
    assert.equal(queue.sent.at(-1)?.body.durableTaskRecoveryAttempt,3)
    delivery=queue.sent.at(-1)!.body as typeof delivery
  }
  await processDurableSchedulerTask(delivery,setup.bindings,{
    runTask:async()=>({summary:'s12_tw_calibration status=frozen written=0'}),
  })
  assert.equal(queue.sent.length,5)
  assert.equal(setup.kv.values.has('scheduler:terminal:s12-smcvwap-calibration:'+runDate),true)
})

test('continuation send failure is retryable, retains running and does not acknowledge terminal completion',async()=>{
  const db=new RecoveryDb(nowMs),queue=new RecoveryQueue(),setup=env(db,queue)
  queue.fail=true
  const runner=async()=>({summary:'page stored',continuation:{workId:'frozen-attempt',revision:1}})
  await assert.rejects(processDurableSchedulerTask(message,setup.bindings,{runTask:runner}),/continuation enqueue failed/)
  assert.equal(queue.sent.length,0)
  const current=JSON.parse(String(setup.kv.values.get('scheduler:run:s12-smcvwap-calibration:'+runDate)))
  assert.equal(current.status,'running')
  assert.equal(setup.kv.values.has('scheduler:terminal:s12-smcvwap-calibration:'+runDate),false)
  queue.fail=false
  await processDurableSchedulerTask(message,setup.bindings,{runTask:runner})
  assert.equal(queue.sent.length,1)
})
// External evidence waits for daily_recommendations (11/26-27: the 23:15 TW tick ran before the
// evening chain wrote them, materialized 0 stock_theme_features and reported ready).
const evidenceMessage: UpdateQueueMsg = {
  type: 'scheduled_admin_task',
  cursor: 0,
  triggerTime: '2026-11-26',
  runId: 'external-evidence-run-1126',
  scheduledTask: 'external-evidence',
}
const tick2315Tw = Date.parse('2026-11-26T15:15:05.000Z')

test('external evidence re-checks recommendations at 00:00, 02:00 and 08:00 TW, then stops', () => {
  const at = (iso: string) => externalEvidenceRecommendationWait('2026-11-26', Date.parse(iso))?.leaseExpiresAt ?? null
  assert.equal(at('2026-11-26T15:15:05.000Z'), '2026-11-26 16:00:00')
  assert.equal(at('2026-11-26T16:00:05.000Z'), '2026-11-26 18:00:00')
  assert.equal(at('2026-11-26T18:00:05.000Z'), '2026-11-27 00:00:00')
  assert.equal(at('2026-11-27T00:00:05.000Z'), null)
  const first = externalEvidenceRecommendationWait('2026-11-26', tick2315Tw)!
  assert.equal(durableTaskRecoveryDelaySeconds(first.leaseExpiresAt, tick2315Tw), 2700)
  assert.match(first.reason, /^awaiting_daily_recommendations:2026-11-26:next_check=2026-11-26T16:00:00Z$/)
})

test('external evidence without recommendations waits instead of materializing', async () => {
  let materialized = 0
  const materialize = async () => {
    materialized += 1
    return { summary: 'external evidence receipt=ready', targetDate: '2026-11-26', receipt: { status: 'ready' },
      d1Stats: {}, controllerDurationMs: 0 }
  }
  const waiting = await runExternalEvidenceDurableTask({} as Bindings, '2026-11-26', {
    countRecommendations: async () => 0, materialize, nowMs: tick2315Tw,
  })
  assert.equal((waiting as MaintenanceLeaseBusy).skipped, true)
  assert.equal(materialized, 0)

  const raced = await runExternalEvidenceDurableTask({} as Bindings, '2026-11-26', {
    countRecommendations: async () => 651,
    materialize: async () => ({ ...(await materialize()), awaitingRecommendations: true }),
    nowMs: tick2315Tw,
  })
  assert.equal((raced as MaintenanceLeaseBusy).skipped, true)

  const ready = await runExternalEvidenceDurableTask({} as Bindings, '2026-11-26', {
    countRecommendations: async () => 651, materialize, nowMs: tick2315Tw,
  })
  assert.equal((ready as { summary: string }).summary, 'external evidence receipt=ready')

  await assert.rejects(runExternalEvidenceDurableTask({} as Bindings, '2026-11-26', {
    countRecommendations: async () => 0, materialize, nowMs: Date.parse('2026-11-27T02:00:00.000Z'),
  }), /daily_recommendations missing past last checkpoint target=2026-11-26/)
})

test('external evidence wait is a running ticket with one delayed successor, never success', async () => {
  const db = new RecoveryDb(Date.now())
  const queue = new RecoveryQueue()
  const setup = env(db, queue)
  await processDurableSchedulerTask(evidenceMessage, setup.bindings, {
    runTask: async (_task, scoped, runDate) => runExternalEvidenceDurableTask(scoped, runDate, {
      countRecommendations: async () => 0, nowMs: tick2315Tw,
    }),
  })
  assert.equal(queue.sent.length, 1)
  assert.equal(queue.sent[0].body.durableTaskRecoveryAttempt, 1)
  assert.equal(queue.sent[0].body.durableTaskExpectedLeaseOwner, 'daily_recommendations:2026-11-26')
  const running = JSON.parse(String(setup.kv.values.get('scheduler:run:external-evidence:2026-11-26')))
  assert.equal(running.status, 'running')
  assert.match(running.summary, /^durable_dependency_wait awaiting_daily_recommendations:2026-11-26/)
  assert.equal(setup.kv.values.has('scheduler:terminal:external-evidence:2026-11-26'), false)

  // Third re-check still without recommendations: bounded, terminal error.
  await processDurableSchedulerTask({ ...queue.sent[0].body, durableTaskRecoveryAttempt: 3 }, setup.bindings, {
    runTask: async (_task, scoped, runDate) => runExternalEvidenceDurableTask(scoped, runDate, {
      countRecommendations: async () => 0, nowMs: Date.parse('2026-11-26T23:00:00.000Z'),
    }),
  })
  const terminal = JSON.parse(String(setup.kv.values.get('scheduler:run:external-evidence:2026-11-26')))
  assert.equal(terminal.status, 'error')
  assert.match(terminal.summary, /durable_recovery_exhausted awaiting_daily_recommendations/)
  assert.equal(setup.kv.values.has('scheduler:terminal:external-evidence:2026-11-26'), false)
})

test('a second delivery the same night joins the existing wait instead of scheduling its own re-check', async () => {
  const db = new RecoveryDb(Date.now())
  const queue = new RecoveryQueue()
  const setup = env(db, queue)
  const waitAt2315 = async (_task: unknown, scoped: Bindings, date: string) =>
    runExternalEvidenceDurableTask(scoped, date, { countRecommendations: async () => 0, nowMs: tick2315Tw })
  await processDurableSchedulerTask(evidenceMessage, setup.bindings, { runTask: waitAt2315 })
  await processDurableSchedulerTask({ ...evidenceMessage, runId: 'external-evidence-manual-1126' }, setup.bindings, {
    runTask: waitAt2315,
  })
  assert.equal(queue.sent.length, 1)
  assert.equal(queue.sent[0].body.runId, 'external-evidence-run-1126')
  const second = JSON.parse(String(setup.kv.values.get('scheduler:manual:external-evidence:external-evidence-manual-1126')))
  assert.equal(second.status, 'running')
  assert.match(second.summary, /recovery=deduplicated/)
  assert.equal(setup.kv.values.has('scheduler:terminal:external-evidence:2026-11-26'), false)
})

test('the 08:00 TW re-check without recommendations ends in error with no further re-check', async () => {
  const db = new RecoveryDb(Date.now())
  const queue = new RecoveryQueue()
  const setup = env(db, queue)
  const last = { ...evidenceMessage, durableTaskRecoveryAttempt: 3, durableTaskExpectedLeaseOwner: 'daily_recommendations:2026-11-26' }
  await assert.rejects(processDurableSchedulerTask(last, setup.bindings, {
    runTask: async (_task, scoped, date) => runExternalEvidenceDurableTask(scoped, date, {
      countRecommendations: async () => 0, nowMs: Date.parse('2026-11-27T00:00:05.000Z'),
    }),
  }), /daily_recommendations missing past last checkpoint target=2026-11-26/)
  assert.equal(queue.sent.length, 0)
  const terminal = JSON.parse(String(setup.kv.values.get('scheduler:run:external-evidence:2026-11-26')))
  assert.equal(terminal.status, 'error')
  assert.equal(setup.kv.values.has('scheduler:terminal:external-evidence:2026-11-26'), false)
})

test('a Friday wait re-checks on Saturday for the Friday date; the consumer has no holiday gate', async () => {
  const friday2315 = Date.parse('2026-11-27T15:15:05.000Z')
  assert.equal(externalEvidenceRecommendationWait('2026-11-27', friday2315)?.leaseExpiresAt, '2026-11-27 16:00:00')
  const db = new RecoveryDb(Date.now())
  const queue = new RecoveryQueue()
  const setup = env(db, queue)
  const counted: string[] = []
  await processDurableSchedulerTask({
    ...evidenceMessage, triggerTime: '2026-11-27', runId: 'external-evidence-run-1127',
    durableTaskRecoveryAttempt: 1, durableTaskExpectedLeaseOwner: 'daily_recommendations:2026-11-27',
  }, setup.bindings, {
    runTask: async (_task, scoped, date) => runExternalEvidenceDurableTask(scoped, date, {
      countRecommendations: async (_env, day) => { counted.push(day); return 594 },
      materialize: async () => ({ summary: 'external evidence receipt=ready target=2026-11-27', targetDate: '2026-11-27',
        receipt: { status: 'ready' }, d1Stats: {}, controllerDurationMs: 0 }),
      nowMs: Date.parse('2026-11-27T16:00:05.000Z'),
    }),
  })
  assert.deepEqual(counted, ['2026-11-27'])
  const done = JSON.parse(String(setup.kv.values.get('scheduler:run:external-evidence:2026-11-27')))
  assert.equal(done.status, 'success')
  assert.equal(setup.kv.values.has('scheduler:terminal:external-evidence:2026-11-27'), true)
})
