import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { D1_CAPACITY_MARKERS } from './d1CapacityErrors'
import {
  NONRETRYABLE_PREFIXES,
  PREMARKET_TRANSIENT_BACKOFF_BASE_SECONDS,
  PREMARKET_TRANSIENT_BACKOFF_CAP_SECONDS,
  PREMARKET_TRANSIENT_RETRY_LIMIT,
  classifyPremarketFailure,
  ensurePremarketEventChain,
  processPremarketEvent,
  type PremarketPayload,
  type PremarketWork,
} from './premarketEventChain'
import type { UpdateQueueMsg } from '../types'

const date = '2026-09-14'
const D1E = 'D1_ERROR: D1 DB is overloaded. Requests queued for too long.'

function fixture() {
  const f = l4NativeFixture()
  const messages: UpdateQueueMsg[] = []
  const delays: number[] = []
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.ports.nowMs = Date.parse(`${date}T07:20:00+08:00`)
  f.env.UPDATE_QUEUE = {
    send: async (msg: UpdateQueueMsg, o: any) => {
      messages.push(msg)
      delays.push(o?.delaySeconds ?? 0)
    },
  }
  globalThis.fetch = (async (url: string) => ({
    ok: true,
    status: 200,
    json: async () => (String(url).includes('newsList') ? [{ Title: 'unrelated' }] : []),
  })) as typeof fetch
  return {
    ...f,
    messages,
    delays,
    now: () => f.ports.nowMs,
    stageRow: (stage: string) =>
      f.sqls.ops
        .prepare('SELECT stage,status,attempt_count,last_error,cursor_key FROM pipeline_stage_runs WHERE stage=?')
        .get(`premarket_v3:${stage}`) as
        | { stage: string; status: string; attempt_count: number; last_error: string | null; cursor_key: string | null }
        | undefined,
    chainRows: () =>
      f.sqls.ops
        .prepare("SELECT stage,status,attempt_count,last_error,cursor_key FROM pipeline_stage_runs WHERE stage LIKE 'premarket_v3:%' ORDER BY stage")
        .all() as Array<{ stage: string; status: string; attempt_count: number; last_error: string | null; cursor_key: string | null }>,
  }
}

test('(a) transient D1 error retries with backoff without burning attempts and succeeds on retry', async () => {
  const f = fixture()
  let calls = 0
  const work: PremarketWork = async () => {
    calls++
    if (calls <= 2) throw new Error(D1E)
    return { next: 'setup', receipt: {} }
  }
  try {
    await ensurePremarketEventChain(f.env, date, f.now())
    let msg = f.messages.shift()!
    const retryDelays: number[] = []

    await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()), /overloaded/)
    retryDelays.push(f.delays.at(-1)!)
    const afterFirst = f.stageRow('context')!
    assert.equal(afterFirst.status, 'waiting')
    assert.equal(afterFirst.attempt_count, 0)
    assert.match(afterFirst.last_error ?? '', /^transient_retries=1 Error: D1_ERROR/)

    f.ports.nowMs += retryDelays.at(-1)! * 1000 + 1000
    msg = f.messages.shift()!
    await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()), /overloaded/)
    retryDelays.push(f.delays.at(-1)!)
    const afterSecond = f.stageRow('context')!
    assert.equal(afterSecond.status, 'waiting')
    assert.equal(afterSecond.attempt_count, 0)
    assert.match(afterSecond.last_error ?? '', /^transient_retries=2 /)

    assert.deepEqual(retryDelays, [60, 120])

    f.ports.nowMs += retryDelays.at(-1)! * 1000 + 1000
    msg = f.messages.shift()!
    await processPremarketEvent(f.env, msg, work, f.now())

    const done = f.stageRow('context')!
    assert.equal(done.status, 'success')
    assert.equal(done.attempt_count, 1)
    assert.equal(done.last_error, null)
    const setups = f.chainRows().filter((r) => r.stage === 'premarket_v3:setup')
    assert.equal(setups.length, 1)
    assert.equal(setups[0].status, 'queued')
  } finally {
    f.close()
  }
})

test('(b) transient D1 error stops at 6 transient retries + 3 attempts (9 total) and stays terminal', async () => {
  const f = fixture()
  let calls = 0
  const work: PremarketWork = async () => {
    calls++
    throw new Error(D1E)
  }
  try {
    assert.equal(PREMARKET_TRANSIENT_RETRY_LIMIT, 6)
    assert.equal(PREMARKET_TRANSIENT_BACKOFF_BASE_SECONDS, 60)
    assert.equal(PREMARKET_TRANSIENT_BACKOFF_CAP_SECONDS, 300)

    await ensurePremarketEventChain(f.env, date, f.now())
    let msg = f.messages.shift()!
    const retryDelays: number[] = []

    for (let i = 0; i < 10; i++) {
      const beforeDelayCount = f.delays.length
      if (i < 9) {
        await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()), /overloaded/)
      } else {
        await processPremarketEvent(f.env, msg, work, f.now())
      }
      if (f.delays.length > beforeDelayCount) {
        const d = f.delays.at(-1)!
        retryDelays.push(d)
        msg = f.messages.shift()!
        f.ports.nowMs += d * 1000 + 1000
      } else {
        f.ports.nowMs += 121_000
      }
    }

    assert.equal(calls, 9)
    assert.deepEqual(retryDelays, [60, 120, 240, 300, 300, 300, 120, 120])
    const finalRow = f.stageRow('context')!
    assert.equal(finalRow.status, 'error')
    assert.equal(finalRow.attempt_count, 3)
    assert.match(finalRow.last_error ?? '', /^transient_retries=6 Error: D1_ERROR/)

    await ensurePremarketEventChain(f.env, date, f.now())
    f.ports.nowMs += 600_000
    await ensurePremarketEventChain(f.env, date, f.now())
    while (f.messages.length) {
      await processPremarketEvent(f.env, f.messages.shift()!, work, f.now())
    }
    await processPremarketEvent(f.env, msg, work, f.now())
    assert.equal(calls, 9)
  } finally {
    f.close()
  }
})

test('(c) transient retry clamps before 08:45 cutoff and never runs work at/after 08:45', async () => {
  const f = fixture()
  let calls = 0
  const work: PremarketWork = async () => {
    calls++
    throw new Error(D1E)
  }
  try {
    f.ports.nowMs = Date.parse(`${date}T08:43:30+08:00`)
    await ensurePremarketEventChain(f.env, date, f.now())
    const msg = f.messages.shift()!
    await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()), /overloaded/)
    assert.equal(calls, 1)
    assert.equal(f.delays.at(-1), 30, '90s left minus 60s margin = 30s')

    const retryMsg = f.messages.shift()!
    f.ports.nowMs = Date.parse(`${date}T08:45:00+08:00`)
    await processPremarketEvent(f.env, retryMsg, work, f.now())
    assert.equal(calls, 1)
    const expired = f.stageRow('context')!
    assert.equal(expired.status, 'error')
    assert.equal(expired.last_error, `premarket_session_expired:transient_retries=1 Error: ${D1E}`)

    const beforeMsgs = f.messages.length
    f.ports.nowMs = Date.parse(`${date}T08:50:00+08:00`)
    const overdue = await ensurePremarketEventChain(f.env, date, f.now())
    assert.match(overdue, /overdue=true/)
    assert.equal(f.messages.length, beforeMsgs)
  } finally {
    f.close()
  }

  const f2 = fixture()
  try {
    f2.ports.nowMs = Date.parse(`${date}T08:44:40+08:00`)
    await ensurePremarketEventChain(f2.env, date, f2.now())
    const msg2 = f2.messages.shift()!
    await assert.rejects(
      processPremarketEvent(f2.env, msg2, async () => { throw new Error(D1E) }, f2.now()),
      /overloaded/,
    )
    assert.equal(f2.delays.at(-1), 30, 'floor of 30s at 08:44:40')
  } finally {
    f2.close()
  }
})

const nonretryableCases: ReadonlyArray<[string, string]> = [
  ['lineage guard 409', 'Controller /pipeline/v2/premarket-resume HTTP 409: {"detail":"premarket_signal_date_invalid"}'],
  ['seal mismatch 409', 'Controller /pipeline/v2/premarket-resume HTTP 409: {"detail":"premarket_seal_mismatch"}'],
  ['state 403', 'Controller /pipeline/v2/premarket-state?date=x HTTP 403: '],
  ['409 status wins over overloaded body', 'Controller /x HTTP 409: {"detail":"D1 DB is overloaded"}'],
  ...NONRETRYABLE_PREFIXES.map((prefix): [string, string] => [`prefix ${prefix}`, `${prefix}x`]),
]

for (const [label, errorMessage] of nonretryableCases) {
  test(`(d) nonretryable terminates immediately without retry: ${label}`, async () => {
    const f = fixture()
    let calls = 0
    const work: PremarketWork = async () => {
      calls++
      throw new Error(errorMessage)
    }
    try {
      await ensurePremarketEventChain(f.env, date, f.now())
      const msg = f.messages.shift()!
      await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()))
      assert.equal(calls, 1)
      const row = f.stageRow('context')!
      assert.equal(row.status, 'error')
      assert.equal(row.attempt_count, 1)
      assert.ok((row.last_error ?? '').startsWith('premarket_nonretryable:'), `unexpected last_error: ${row.last_error}`)
      assert.equal(f.messages.some((m) => m.premarketStage === 'context'), false)

      f.ports.nowMs += 600_000
      await ensurePremarketEventChain(f.env, date, f.now())
      while (f.messages.length) {
        await processPremarketEvent(f.env, f.messages.shift()!, work, f.now())
      }
      await processPremarketEvent(f.env, msg, work, f.now())
      assert.equal(calls, 1)
    } finally {
      f.close()
    }
  })
}

for (const errorMessage of [
  'premarket_dispatch_outcome_unknown',
  'provider failed',
  'D1_ERROR: no such table: x',
]) {
  test(`(e) other errors keep existing 3-attempt behavior with no new prefix: ${errorMessage}`, async () => {
    const f = fixture()
    let calls = 0
    const work: PremarketWork = async () => {
      calls++
      throw new Error(errorMessage)
    }
    try {
      await ensurePremarketEventChain(f.env, date, f.now())
      let msg = f.messages.shift()!
      for (let i = 0; i < 3; i++) {
        await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()))
        if (i < 2) {
          assert.equal(f.delays.at(-1), 120)
          msg = f.messages.shift()!
          f.ports.nowMs += 121_000
        }
      }
      assert.equal(calls, 3)
      const row = f.stageRow('context')!
      assert.equal(row.status, 'error')
      assert.equal(row.attempt_count, 3)
      assert.doesNotMatch(row.last_error ?? '', /^(transient_retries=|premarket_nonretryable:)/)
      assert.equal(row.last_error, `Error: ${errorMessage}`)
    } finally {
      f.close()
    }
  })
}

test('(f) watchdog recovers a lost delayed queue send after transient retry', async () => {
  const f = fixture()
  let calls = 0
  const work: PremarketWork = async () => {
    calls++
    if (calls === 1) throw new Error(D1E)
    return { next: 'setup', receipt: { ok: true } }
  }
  try {
    await ensurePremarketEventChain(f.env, date, f.now())
    const msg = f.messages.shift()!
    const realSend = f.env.UPDATE_QUEUE.send
    f.env.UPDATE_QUEUE.send = async () => {
      throw new Error('queue send failed')
    }

    await assert.rejects(processPremarketEvent(f.env, msg, work, f.now()), /overloaded/)
    assert.equal(f.messages.length, 0)
    const waiting = f.stageRow('context')!
    assert.equal(waiting.status, 'waiting')
    assert.equal(waiting.attempt_count, 0)

    f.env.UPDATE_QUEUE.send = realSend
    f.ports.nowMs += 61_000
    await ensurePremarketEventChain(f.env, date, f.now())

    const requeued = f.stageRow('context')!
    assert.equal(requeued.status, 'queued')
    assert.equal(requeued.attempt_count, 0)
    assert.equal(f.messages.length, 1)
    assert.equal(f.messages[0].premarketStage, 'context')

    await processPremarketEvent(f.env, f.messages.shift()!, work, f.now())
    const done = f.stageRow('context')!
    assert.equal(done.status, 'success')
    assert.equal(done.attempt_count, 1)
    assert.equal(done.last_error, null)
    assert.equal(calls, 2)
  } finally {
    f.close()
  }
})

test('(g) retry success produces identical rows, pending_buy_runs count, KV status, and frozen input', async () => {
  const runChain = async (injectFaults: boolean) => {
    const f = fixture()
    const seenCounts: Record<string, number> = {}
    const allocateInputs: PremarketPayload[] = []
    const work: PremarketWork = async (stage, input) => {
      seenCounts[stage] = (seenCounts[stage] ?? 0) + 1
      if (stage === 'allocate') {
        allocateInputs.push(structuredClone(input))
        if (injectFaults && seenCounts[stage] === 1) throw new Error(D1E)
        return { next: 'publish:0', receipt: { ...input, plan_id: 'p'.repeat(64) } }
      }
      if (stage === 'publish:0') {
        if (injectFaults && seenCounts[stage] === 1) throw new Error('Network connection lost.')
        return { next: null, receipt: { ...input, ready: true } }
      }
      if (stage === 'context') {
        return {
          next: 'setup',
          receipt: {
            signal_date: '2026-09-11',
            context_hash: 'h'.repeat(64),
            l3_receipt: { run_id: 'sealed-run-1', run_date: '2026-09-11', checksum: 'c'.repeat(64) },
          },
        }
      }
      if (stage === 'setup') {
        return { next: 'allocate', receipt: { ...input, warmup: 'ok' } }
      }
      throw new Error(`unexpected stage: ${stage}`)
    }
    try {
      await ensurePremarketEventChain(f.env, date, f.now())
      for (let step = 0; f.messages.length > 0 && step < 20; step++) {
        const msg = f.messages.shift()!
        const beforeDelayLen = f.delays.length
        try {
          await processPremarketEvent(f.env, msg, work, f.now())
        } catch {
          const d = f.delays.length > beforeDelayLen ? f.delays.at(-1)! : 120
          f.ports.nowMs += d * 1000 + 1000
        }
      }
      const rows = f.chainRows()
      const pendingBuyCount = (f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM pending_buy_runs').get() as { n: number }).n
      const warmupStatus = JSON.parse(f.kvs.get(`scheduler:run:pre-market-warmup:${date}`)!).status
      return { rows, pendingBuyCount, warmupStatus, allocateInputs, seenCounts }
    } finally {
      f.close()
    }
  }

  const clean = await runChain(false)
  const retried = await runChain(true)

  assert.equal(retried.seenCounts['allocate'], 2)
  assert.equal(retried.seenCounts['publish:0'], 2)
  assert.deepEqual(retried.rows, clean.rows)
  assert.equal(retried.pendingBuyCount, clean.pendingBuyCount)
  assert.equal(retried.warmupStatus, clean.warmupStatus)
  assert.equal(retried.warmupStatus, 'success')
  assert.equal(retried.allocateInputs.length, 2)
  assert.deepEqual(retried.allocateInputs[1], retried.allocateInputs[0])
})

test('(h) classifyPremarketFailure table covers markers, precedence, HTTP codes, and non-Error inputs', () => {
  for (const marker of D1_CAPACITY_MARKERS) {
    assert.equal(classifyPremarketFailure(new Error(`D1_ERROR: ${marker}`)), 'transient', `marker: ${marker}`)
  }
  assert.equal(classifyPremarketFailure(new Error('D1 request failed: HTTP 429: Too Many Requests')), 'transient')
  assert.equal(classifyPremarketFailure(new Error('D1 request failed: HTTP 503: Service Unavailable')), 'transient')

  assert.equal(
    classifyPremarketFailure(new Error('premarket_wait:controller_unavailable:Controller /x HTTP 503: D1 DB is overloaded')),
    'wait',
  )
  assert.equal(classifyPremarketFailure(new Error('premarket_wait:l4_completion')), 'wait')

  assert.equal(classifyPremarketFailure(new Error('Controller /x HTTP 429: ')), 'other')
  assert.equal(classifyPremarketFailure(new Error('Controller /x HTTP 408: ')), 'other')
  assert.equal(classifyPremarketFailure(new Error('Controller /x HTTP 404: ')), 'nonretryable')
  assert.equal(classifyPremarketFailure(new Error('Controller /x HTTP 409: {"detail":"D1 DB is overloaded"}')), 'nonretryable')
  assert.equal(classifyPremarketFailure(new Error('D1_ERROR: no such table: x')), 'other')

  assert.equal(classifyPremarketFailure('D1 DB is overloaded'), 'transient')
  assert.equal(classifyPremarketFailure('Controller /x HTTP 403: forbidden'), 'nonretryable')
  assert.equal(classifyPremarketFailure('premarket_wait:l3_seal'), 'wait')
  assert.equal(classifyPremarketFailure(undefined), 'other')
  assert.equal(classifyPremarketFailure(null), 'other')
  assert.equal(classifyPremarketFailure(42), 'other')
})
