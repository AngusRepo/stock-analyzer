import test from 'node:test'
import assert from 'node:assert/strict'
import {
  PG_MIRROR_PARITY_DAILY_TTL_SECONDS,
  PG_MIRROR_PARITY_MAX_DIFF_TABLES,
  PG_MIRROR_PARITY_SUMMARY_DAILY_KEY,
  PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION,
  PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY,
  PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS,
  buildPgMirrorParitySummary,
  parsePgMirrorParitySummary,
  pgMirrorParitySummaryKey,
  readPgMirrorParitySummary,
  writePgMirrorParitySummary,
} from './pgMirrorParitySummary'
import {
  PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL,
  PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL,
  pgMirrorParityStateKvKey,
  runPgMirrorParityTask,
  type PgMirrorParityKvState,
} from './pgMirrorTriggerTasks'
import { processUpdateBatch } from './updateOrchestrator'
import { buildSchedulerAlertDedupKey, logSchedulerResult } from './schedulerRunLogger'

const TEST_HMAC_KEY = 's1-5-r3-parity-summary-test-hmac-key-32b'
const TEST_TS = 1798245000 // 2026-12-26T00:30:00Z (Sat 08:30 TW)

class MemoryKv {
  readonly store = new Map<string, { value: string; ttl?: number }>()
  readonly putCounts = new Map<string, number>()
  failPut = false
  failGet = false

  async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
    if (this.failPut) throw new Error('kv_put_boom_secret_token_xyz')
    this.store.set(key, { value, ttl: options?.expirationTtl })
    this.putCounts.set(key, (this.putCounts.get(key) ?? 0) + 1)
  }

  async get(key: string, typeOrOptions?: any): Promise<any> {
    if (this.failGet) throw new Error('kv_get_boom')
    const val = this.store.get(key)?.value ?? null
    const reqType = typeof typeOrOptions === 'string' ? typeOrOptions : typeOrOptions?.type
    if (val !== null && reqType === 'json') {
      return JSON.parse(val)
    }
    return val
  }

  async list(options?: { prefix?: string }): Promise<{ keys: Array<{ name: string }> }> {
    const prefix = options?.prefix ?? ''
    const keys = Array.from(this.store.keys())
      .filter((k) => k.startsWith(prefix))
      .map((name) => ({ name }))
    return { keys }
  }
}

function makeWorkerEnv(kv: MemoryKv, enqueued: Array<{ msg: any; opts: any }> = []): any {
  return {
    KV: kv as unknown as KVNamespace,
    ML_CONTROLLER_URL: 'https://controller.example.test',
    PG_MIRROR_HMAC_KEY: TEST_HMAC_KEY,
    UPDATE_QUEUE: {
      send: async (msg: any, opts?: any) => {
        enqueued.push({ msg, opts })
      },
    },
  }
}

test('F5: keys stay outside pg_mirror:lost:* and daily/weekly have separate keys & TTLs', () => {
  assert.equal(pgMirrorParitySummaryKey('daily'), PG_MIRROR_PARITY_SUMMARY_DAILY_KEY)
  assert.equal(pgMirrorParitySummaryKey('weekly'), PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY)
  assert.notEqual(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY, PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY)
  assert.equal(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY.startsWith('pg_mirror:lost:'), false)
  assert.equal(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY.startsWith('pg_mirror:lost:'), false)
  assert.equal(PG_MIRROR_PARITY_DAILY_TTL_SECONDS, 129_600)
  assert.equal(PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS, 691_200)
})

test('N2 (§11-2/§12-2) + F5: runPgMirrorParityTask 3-segment completion writes KV summary once with exact TTL', async () => {
  const kv = new MemoryKv()
  const enqueued: Array<{ msg: any; opts: any }> = []
  const env = makeWorkerEnv(kv, enqueued)
  const seenPayloads: Array<Record<string, unknown>> = []
  let callIdx = 0

  const fetchImpl: typeof fetch = async (_input, init) => {
    seenPayloads.push(JSON.parse(String(init?.body ?? '{}')))
    callIdx += 1
    if (callIdx === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'meta_shadow_decisions',
        tables_checked: 50,
        tables_skipped: 1,
        skipped_tables: ['orphan_table_a'],
        tables_with_diff: 0,
        diff_count: 0,
        reconcile_enqueued: 0,
        rows_read: 30_000,
      }), { status: 200 })
    }
    if (callIdx === 2) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 50,
        tables_skipped: 0,
        tables_with_diff: 0,
        diff_count: 0,
        reconcile_enqueued: 0,
        rows_read: 40_000,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 45,
      tables_skipped: 0,
      tables_with_diff: 0,
      diff_count: 0,
      reconcile_enqueued: 0,
      rows_read: 25_000,
    }), { status: 200 })
  }

  // Segment 1 -> partial (does NOT write final summary KV yet)
  const s1 = await runPgMirrorParityTask(env, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl })
  assert.match(s1, /status=partial mode=weekly/)
  assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY) ?? 0, 0)

  // Segment 2 -> partial (carries cumulative rows_read_so_far=30000 and alert_dedup_scope=weekly)
  const s2 = await runPgMirrorParityTask(env, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: TEST_TS + 15, fetchImpl })
  assert.match(s2, /status=partial mode=weekly/)
  assert.equal(seenPayloads[1].cursor, 'meta_shadow_decisions')
  assert.equal(seenPayloads[1].rows_read_so_far, 30_000)
  assert.equal(seenPayloads[1].alert_dedup_scope, 'weekly')
  assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY) ?? 0, 0)

  // Segment 3 -> complete -> writes KV summary EXACTLY ONCE
  const s3 = await runPgMirrorParityTask(env, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: TEST_TS + 30, fetchImpl })
  assert.match(s3, /status=complete mode=weekly/)
  assert.equal(seenPayloads[2].cursor, 'predictions')
  assert.equal(seenPayloads[2].rows_read_so_far, 70_000)
  assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY), 1)

  const stored = kv.store.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY)
  assert.ok(stored)
  assert.equal(stored.ttl, PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS)
  const readBack = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'weekly', { nowMs: (TEST_TS + 60) * 1000 })
  assert.equal(readBack.state, 'ok')
  assert.ok(readBack.summary)
  assert.equal(readBack.summary.schema_version, PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION)
  assert.equal(readBack.summary.tables_checked, 145)
  assert.equal(readBack.summary.tables_skipped, 1)
  assert.deepEqual(readBack.summary.skipped_tables, ['orphan_table_a'])
  assert.equal(readBack.summary.rows_read, 95_000)
  assert.equal(readBack.summary.diff_count, 0)
  assert.equal(readBack.summary.error_class, null)
})

test('N2 + N4: segment 2 timeout writes error/timeout KV summary, throws with mode=weekly, and dedup key contains :weekly:', async () => {
  const kv = new MemoryKv()
  const env = makeWorkerEnv(kv)
  let callIdx = 0
  const fetchImpl: typeof fetch = async () => {
    callIdx += 1
    if (callIdx === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 30,
        rows_read: 12_000,
        diff_count: 0,
      }), { status: 200 })
    }
    const err = new Error('The operation was aborted due to timeout')
    err.name = 'TimeoutError'
    throw err
  }

  await runPgMirrorParityTask(env, {
    mode: 'weekly',
    runDate: '2026-12-26',
    nowSeconds: TEST_TS,
    fetchImpl,
  })

  let caughtMsg = ''
  await assert.rejects(
    async () => {
      try {
        await runPgMirrorParityTask(env, {
          mode: 'weekly',
          runDate: '2026-12-26',
          nowSeconds: TEST_TS + 20,
          fetchImpl,
        })
      } catch (e: any) {
        caughtMsg = e?.message ?? String(e)
        throw e
      }
    },
    /mode=weekly.*error_class=timeout/,
  )

  const readBack = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'weekly', { nowMs: (TEST_TS + 30) * 1000 })
  assert.equal(readBack.state, 'error')
  assert.ok(readBack.summary)
  assert.equal(readBack.summary.error_class, 'timeout')
  assert.equal(readBack.summary.tables_checked, 30)
  assert.equal(readBack.summary.rows_read, 12_000)

  // N4: timeout error dedup key carries :weekly: both via structured scope and fallback message match
  const keyExplicit = buildSchedulerAlertDedupKey('pg-mirror-parity', '2026-12-26', {
    scopeOnlyEnv: false,
    isCritical: false,
    error: caughtMsg,
    alertDedupScope: 'weekly',
  })
  const keyFromMsg = buildSchedulerAlertDedupKey('pg-mirror-parity', '2026-12-26', {
    scopeOnlyEnv: false,
    isCritical: false,
    error: caughtMsg,
  })
  assert.equal(keyExplicit, 'cron:alert:pg-mirror-parity:weekly:2026-12-26')
  assert.equal(keyFromMsg, 'cron:alert:pg-mirror-parity:weekly:2026-12-26')
})

test('N2 + N3: 2-segment cumulative rows_read > cap writes budget_exhausted summary (stopped) and throws', async () => {
  const kv = new MemoryKv()
  const env = makeWorkerEnv(kv)
  let callIdx = 0
  const fetchImpl: typeof fetch = async () => {
    callIdx += 1
    if (callIdx === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 60,
        rows_read: 120_000,
        diff_count: 0,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'budget_exhausted',
      error_class: 'budget_exhausted',
      complete: false,
      next_cursor: 'strategy_decision_log',
      tables_checked: 20,
      rows_read: 85_000,
      diff_count: 0,
    }), { status: 200 })
  }

  await runPgMirrorParityTask(env, {
    mode: 'daily',
    runDate: '2026-12-26',
    nowSeconds: TEST_TS,
    fetchImpl,
  })

  await assert.rejects(
    () => runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-26',
      nowSeconds: TEST_TS + 15,
      fetchImpl,
      maxRowsReadTotal: PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL,
    }),
    /mode=daily.*status=budget_exhausted.*error_class=budget_exhausted.*rows_read=205000/,
  )

  const readBack = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 30) * 1000 })
  assert.equal(readBack.state, 'stopped')
  assert.ok(readBack.summary)
  assert.equal(readBack.summary.error_class, 'budget_exhausted')
  assert.equal(readBack.summary.rows_read, 205_000)
  assert.equal(readBack.summary.tables_checked, 80)
  assert.equal(kv.store.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY)?.ttl, PG_MIRROR_PARITY_DAILY_TTL_SECONDS)
})

test('N2 + F5: weekly diff across segments writes diff summary (pg_extra + diff_tables) and throws with mode=weekly', async () => {
  const kv = new MemoryKv()
  const env = makeWorkerEnv(kv)
  let callIdx = 0
  const fetchImpl: typeof fetch = async () => {
    callIdx += 1
    if (callIdx === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 50,
        tables_with_diff: 1,
        diff_count: 1,
        reconcile_enqueued: 1,
        rows_read: 25_000,
        diff_tables: ['predictions'],
        weekly_diff_direction: 'pg_extra',
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 95,
      tables_with_diff: 0,
      diff_count: 0,
      reconcile_enqueued: 0,
      rows_read: 30_000,
    }), { status: 200 })
  }

  await runPgMirrorParityTask(env, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl })
  await assert.rejects(
    () => runPgMirrorParityTask(env, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: TEST_TS + 10, fetchImpl }),
    /mode=weekly.*status=diff.*error_class=parity_diff_detected/,
  )

  const readBack = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'weekly', { nowMs: (TEST_TS + 20) * 1000 })
  assert.equal(readBack.state, 'diff')
  assert.ok(readBack.summary)
  assert.deepEqual(readBack.summary.diff_tables, ['predictions'])
  assert.equal(readBack.summary.weekly_diff_direction, 'pg_extra')
  assert.equal(readBack.summary.tables_checked, 145)
  assert.equal(readBack.summary.tables_with_diff, 1)
  assert.equal(readBack.summary.reconcile_enqueued, 1)
})

test('F5: secret/token-shaped error strings and invalid table names never leak into KV, and >20 diff_tables truncates', async () => {
  const kv = new MemoryKv()
  const secretToken = `Bearer ${['tok', 'fakeExampleSecret12345'].join('_')} host=10.0.0.9`
  const manyTables = Array.from({ length: 25 }, (_, i) => `table_${i}`)
  manyTables.push('DROP TABLE users;--', 'bad table name')

  const { summary } = await writePgMirrorParitySummary(kv, {
    mode: 'daily',
    run_id: 'parity-secret-guard',
    run_date: '2026-12-26',
    status: 'error',
    error_class: secretToken,
    diff_tables: manyTables,
  })

  const rawJson = kv.store.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY)!.value
  assert.equal(rawJson.includes('fakeExampleSecret12345'), false)
  assert.equal(rawJson.includes('10.0.0.9'), false)
  assert.equal(rawJson.includes('DROP TABLE'), false)
  assert.equal(summary.error_class, 'unknown_error')
  assert.equal(summary.diff_tables.length, PG_MIRROR_PARITY_MAX_DIFF_TABLES)
  assert.equal(summary.diff_tables_truncated, 5)
})

test('F5: KV put failure logs warning only and never throws', async () => {
  const kv = new MemoryKv()
  kv.failPut = true
  const res = await writePgMirrorParitySummary(kv, {
    mode: 'daily',
    run_id: 'parity-kv-fail',
    status: 'ok',
  })
  assert.equal(res.written, false)
  assert.equal(res.summary.status, 'ok')
})

test('F5 + S2: fail-closed reader enforces literal freshness boundaries (daily 25h ok / 27h stale; weekly 7d+5h ok / 7d+7h stale)', async () => {
  const kv = new MemoryKv()
  const baseMs = Date.parse('2026-12-26T00:00:00.000Z')
  const HOUR_MS = 3_600_000

  // Missing / corrupt / bad schema / bad status
  assert.equal((await readPgMirrorParitySummary(kv, 'daily', { nowMs: baseMs })).state, 'unknown')
  assert.equal(parsePgMirrorParitySummary('{not-json', 'daily', { nowMs: baseMs }).state, 'unknown')

  const validDaily = buildPgMirrorParitySummary({
    mode: 'daily',
    run_id: 'r1',
    run_date: '2026-12-26',
    finished_at: new Date(baseMs).toISOString(),
    status: 'ok',
  })
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify({ ...validDaily, schema_version: 2 }), 'daily', { nowMs: baseMs }).state,
    'unknown',
  )
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify({ ...validDaily, status: 'bogus' }), 'daily', { nowMs: baseMs }).state,
    'unknown',
  )

  // S2 literal boundary assertions (kills CR M4 mutation 26h -> 96h)
  const daily25h = parsePgMirrorParitySummary(JSON.stringify(validDaily), 'daily', { nowMs: baseMs + 25 * HOUR_MS })
  assert.equal(daily25h.state, 'ok')
  const daily27h = parsePgMirrorParitySummary(JSON.stringify(validDaily), 'daily', { nowMs: baseMs + 27 * HOUR_MS })
  assert.equal(daily27h.state, 'unknown')
  assert.equal(daily27h.reason, 'stale')

  const validWeekly = buildPgMirrorParitySummary({
    mode: 'weekly',
    run_id: 'w1',
    run_date: '2026-12-26',
    finished_at: new Date(baseMs).toISOString(),
    status: 'diff',
    error_class: 'parity_diff_detected',
  })
  const weekly7d5h = parsePgMirrorParitySummary(JSON.stringify(validWeekly), 'weekly', {
    nowMs: baseMs + (7 * 24 + 5) * HOUR_MS,
  })
  assert.equal(weekly7d5h.state, 'diff')
  const weekly7d7h = parsePgMirrorParitySummary(JSON.stringify(validWeekly), 'weekly', {
    nowMs: baseMs + (7 * 24 + 7) * HOUR_MS,
  })
  assert.equal(weekly7d7h.state, 'unknown')
  assert.equal(weekly7d7h.reason, 'stale')
})

test('N4 (§11-3/§12-3): scheduler alert dedup separates daily and weekly via alert_dedup_scope even on opaque timeout errors', async () => {
  const kv = new MemoryKv()
  const alertEnv = { KV: kv as unknown as KVNamespace, DISCORD_WEBHOOK_URL: 'https://discord.example.test/hook' } as any
  const origFetch = globalThis.fetch
  globalThis.fetch = (async () => new Response('ok', { status: 204 })) as typeof fetch
  try {
    await logSchedulerResult(kv as unknown as KVNamespace, 'pg-mirror-parity', {
      status: 'error',
      summary: 'failed: /internal/pg-mirror/learning/parity error_class=timeout',
      duration_ms: 15_000,
      run_date: '2026-12-26',
      alert_dedup_scope: 'daily',
    }, alertEnv)
    await logSchedulerResult(kv as unknown as KVNamespace, 'pg-mirror-parity', {
      status: 'error',
      summary: 'failed: /internal/pg-mirror/learning/parity error_class=timeout',
      duration_ms: 15_000,
      run_date: '2026-12-26',
      alert_dedup_scope: 'weekly',
    }, alertEnv)
    assert.equal(await kv.get('cron:alert:pg-mirror-parity:daily:2026-12-26'), '1')
    assert.equal(await kv.get('cron:alert:pg-mirror-parity:weekly:2026-12-26'), '1')
  } finally {
    globalThis.fetch = origFetch
  }
})

test('P1 (§13-1): continuation terminal diff does not rethrow, duplicate delivery preserves KV summary (diff_count=3) and maintenance stopped resumes cleanly', async () => {
  // 1) Segment 1 partial (150k) -> Queue continuation -> Segment 2 diff (40k, diff_count=3)
  //    Redelivery of same Queue message MUST NOT call controller again or overwrite KV summary to stopped/budget_exhausted!
  const kv = new MemoryKv()
  const enqueued: Array<{ msg: any; opts: any }> = []
  const env = makeWorkerEnv(kv, enqueued)
  let controllerCalls = 0
  const origFetch = globalThis.fetch
  globalThis.fetch = (async () => {
    controllerCalls += 1
    if (controllerCalls === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 70,
        tables_skipped: 0,
        tables_with_diff: 0,
        diff_count: 0,
        reconcile_enqueued: 0,
        rows_read: 150_000,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'diff',
      error_class: 'parity_diff_detected',
      complete: true,
      next_cursor: null,
      tables_checked: 75,
      tables_skipped: 0,
      tables_with_diff: 1,
      diff_count: 3,
      reconcile_enqueued: 3,
      rows_read: 40_000,
      diff_tables: ['predictions'],
    }), { status: 200 })
  }) as typeof fetch

  try {
    const s1 = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-26',
      nowSeconds: TEST_TS,
    })
    assert.match(s1, /status=partial mode=daily/)
    assert.equal(controllerCalls, 1)
    assert.equal(enqueued.length, 1)
    assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY) ?? 0, 0)

    const contMsg = enqueued[0].msg
    // Delivery #1 via updateOrchestrator continuation branch -> terminal diff MUST NOT rethrow!
    await processUpdateBatch(contMsg, env, {} as any)
    assert.equal(controllerCalls, 2)
    assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY), 1)
    const afterFirst = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', {
      nowMs: Date.now() + 1000,
    })
    assert.equal(afterFirst.state, 'diff')
    assert.ok(afterFirst.summary)
    assert.equal(afterFirst.summary.diff_count, 3)
    assert.equal(afterFirst.summary.reconcile_enqueued, 3)
    assert.equal(afterFirst.summary.tables_checked, 145)
    assert.equal(afterFirst.summary.rows_read, 190_000)
    assert.deepEqual(afterFirst.summary.diff_tables, ['predictions'])

    // Delivery #2 (duplicate Queue delivery of exact same message) -> pure no-op, KV summary untouched!
    await processUpdateBatch(contMsg, env, {} as any)
    assert.equal(controllerCalls, 2)
    assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY), 1)
    const afterDup = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', {
      nowMs: Date.now() + 2000,
    })
    assert.equal(afterDup.state, 'diff')
    assert.ok(afterDup.summary)
    assert.equal(afterDup.summary.diff_count, 3)
    assert.equal(afterDup.summary.reconcile_enqueued, 3)
    assert.equal(afterDup.summary.rows_read, 190_000)
    assert.notEqual(afterDup.summary.error_class, 'budget_exhausted')
  } finally {
    globalThis.fetch = origFetch
  }

  // 2) CR r3 Suggestion 1: Saturday maintenance window `stopped/saturday_maintenance_window` preserves cursor
  //    in KV without rethrowing in Queue, ignores duplicate continuation, and resumes via Scheduler `resumeStopped: true`.
  const kvMaint = new MemoryKv()
  const enqueuedMaint: Array<{ msg: any; opts: any }> = []
  const envMaint = makeWorkerEnv(kvMaint, enqueuedMaint)
  let maintCalls = 0
  const maintSeenCursors: Array<string | null> = []
  globalThis.fetch = (async (_input, init) => {
    const body = JSON.parse(String(init?.body ?? '{}'))
    maintSeenCursors.push(body.cursor ?? null)
    maintCalls += 1
    if (maintCalls === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 60,
        rows_read: 200_000,
        diff_count: 0,
      }), { status: 200 })
    }
    if (maintCalls === 2) {
      return new Response(JSON.stringify({
        status: 'stopped',
        error_class: 'saturday_maintenance_window',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 0,
        rows_read: 0,
        diff_count: 0,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 85,
      rows_read: 500_000,
      diff_count: 0,
    }), { status: 200 })
  }) as typeof fetch

  try {
    await runPgMirrorParityTask(envMaint, { mode: 'weekly', runDate: '2026-12-26', nowSeconds: TEST_TS })
    assert.equal(maintCalls, 1)
    assert.equal(enqueuedMaint.length, 1)

    // Maintenance window hits on segment 2 -> terminal stopped, NO rethrow, cursor preserved, summary = stopped
    const maintMsg = enqueuedMaint[0].msg
    await processUpdateBatch(maintMsg, envMaint, {} as any)
    assert.equal(maintCalls, 2)
    const stoppedState = JSON.parse((await kvMaint.get(pgMirrorParityStateKvKey('weekly', '2026-12-26')))!) as PgMirrorParityKvState
    assert.equal(stoppedState.status, 'stopped')
    assert.equal(stoppedState.cursor, 'predictions')
    const stoppedSummary = await readPgMirrorParitySummary(kvMaint as unknown as KVNamespace, 'weekly', {
      nowMs: Date.now() + 1000,
    })
    assert.equal(stoppedSummary.state, 'stopped')
    assert.equal(stoppedSummary.summary?.error_class, 'saturday_maintenance_window')
    const summaryPutCountAfterStop = kvMaint.putCounts.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY) ?? 0
    assert.equal(summaryPutCountAfterStop, 1)

    // Duplicate continuation during/after stopped -> pure no-op
    await processUpdateBatch(maintMsg, envMaint, {} as any)
    assert.equal(maintCalls, 2)
    assert.equal(kvMaint.putCounts.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY), summaryPutCountAfterStop)

    // Next Scheduler trigger (`resumeStopped: true`) resumes from `predictions` and completes KV summary as `ok`
    const resumed = await runPgMirrorParityTask(envMaint, {
      mode: 'weekly',
      runDate: '2026-12-26',
      resumeStopped: true,
      nowSeconds: TEST_TS + 7200,
    })
    assert.match(resumed, /status=complete mode=weekly/)
    assert.equal(maintCalls, 3)
    assert.equal(maintSeenCursors[2], 'predictions')
    const finalSummary = await readPgMirrorParitySummary(kvMaint as unknown as KVNamespace, 'weekly', {
      nowMs: (TEST_TS + 7260) * 1000,
    })
    assert.equal(finalSummary.state, 'ok')
    assert.equal(finalSummary.summary?.tables_checked, 145)
    assert.equal(finalSummary.summary?.rows_read, 700_000)
  } finally {
    globalThis.fetch = origFetch
  }
})

test('P2 (§13-2): daily sends 200k cap while weekly sends 10M cap so >400k predictions COUNT does not starve trailing tables', async () => {
  // 1) Daily sends 200,000 by default and trips budget_exhausted on >200k
  const kvDaily = new MemoryKv()
  const envDaily = makeWorkerEnv(kvDaily)
  const dailyPayloads: Array<Record<string, unknown>> = []
  const dailyFetch: typeof fetch = async (_input, init) => {
    dailyPayloads.push(JSON.parse(String(init?.body ?? '{}')))
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 10,
      rows_read: 250_000,
      diff_count: 0,
    }), { status: 200 })
  }
  await assert.rejects(
    () => runPgMirrorParityTask(envDaily, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: dailyFetch }),
    /mode=daily.*status=budget_exhausted/,
  )
  assert.equal(dailyPayloads[0].max_rows_read_total, PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL)
  assert.equal(dailyPayloads[0].max_rows_read_total, 200_000)

  // 2) Weekly sends 10,000,000 by default: segment 1 reads predictions (>400k rows!) -> partial (NO breaker!),
  //    segment 2 finishes tables alphabetically AFTER `predictions` and writes `pg_mirror:parity:v1:weekly`!
  const kvWeekly = new MemoryKv()
  const enqueuedWeekly: Array<{ msg: any; opts: any }> = []
  const envWeekly = makeWorkerEnv(kvWeekly, enqueuedWeekly)
  const weeklyPayloads: Array<Record<string, unknown>> = []
  let wCall = 0
  const weeklyFetch: typeof fetch = async (_input, init) => {
    weeklyPayloads.push(JSON.parse(String(init?.body ?? '{}')))
    wCall += 1
    if (wCall === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 80,
        tables_skipped: 0,
        tables_with_diff: 0,
        diff_count: 0,
        reconcile_enqueued: 0,
        rows_read: 450_000, // exceeds 200k daily cap (predictions full COUNT >= 405,524 rows)
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 65, // trailing tables after `predictions` (e.g., strategy_decision_log, trade_performance)
      tables_skipped: 0,
      tables_with_diff: 0,
      diff_count: 0,
      reconcile_enqueued: 0,
      rows_read: 350_000,
    }), { status: 200 })
  }

  const w1 = await runPgMirrorParityTask(envWeekly, {
    mode: 'weekly',
    runDate: '2026-12-26',
    nowSeconds: TEST_TS,
    fetchImpl: weeklyFetch,
  })
  assert.match(w1, /status=partial mode=weekly.*next_cursor=predictions.*rows_read=450000/)
  assert.equal(weeklyPayloads[0].max_rows_read_total, PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL)
  assert.equal(weeklyPayloads[0].max_rows_read_total, 10_000_000)
  assert.equal(enqueuedWeekly.length, 1)
  assert.equal(enqueuedWeekly[0].msg.cursorKey, 'predictions')

  const w2 = await runPgMirrorParityTask(envWeekly, {
    mode: 'weekly',
    runDate: '2026-12-26',
    cursor: enqueuedWeekly[0].msg.cursorKey,
    segmentIndex: enqueuedWeekly[0].msg.cursor,
    fromContinuation: true,
    nowSeconds: TEST_TS + 20,
    fetchImpl: weeklyFetch,
  })
  assert.match(w2, /status=complete mode=weekly.*tables_checked=145.*rows_read=800000/)
  assert.equal(weeklyPayloads[1].max_rows_read_total, 10_000_000)
  assert.equal(weeklyPayloads[1].rows_read_so_far, 450_000)
  assert.equal(weeklyPayloads[1].cursor, 'predictions')

  const stored = kvWeekly.store.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY)
  assert.ok(stored)
  assert.equal(stored.ttl, PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS)
  const weeklyReadBack = await readPgMirrorParitySummary(kvWeekly as unknown as KVNamespace, 'weekly', {
    nowMs: (TEST_TS + 60) * 1000,
  })
  assert.equal(weeklyReadBack.state, 'ok')
  assert.ok(weeklyReadBack.summary)
  assert.equal(weeklyReadBack.summary.tables_checked, 145)
  assert.equal(weeklyReadBack.summary.rows_read, 800_000)
  assert.equal(weeklyReadBack.summary.diff_count, 0)
})
