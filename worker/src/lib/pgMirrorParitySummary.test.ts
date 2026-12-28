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
  PG_MIRROR_DUAL_WRITE_MODE,
  PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL,
  PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL,
  PG_MIRROR_ROUTING_KV_KEY,
  PgMirrorParityTerminalError,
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

function makeWorkerEnv(
  kv: MemoryKv,
  enqueued: Array<{ msg: any; opts: any }> = [],
  opts: { routingMode?: string | null } = {},
): any {
  const mode = opts.routingMode === undefined ? PG_MIRROR_DUAL_WRITE_MODE : opts.routingMode
  if (mode !== null && !kv.store.has(PG_MIRROR_ROUTING_KV_KEY)) {
    kv.store.set(PG_MIRROR_ROUTING_KV_KEY, { value: JSON.stringify({ mode }) })
  }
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
        rows_read: 600_000,
        diff_count: 0,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'budget_exhausted',
      error_class: 'budget_exhausted',
      complete: false,
      next_cursor: 'strategy_decision_log',
      tables_checked: 20,
      rows_read: 450_000,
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
    /mode=daily.*status=budget_exhausted.*error_class=budget_exhausted.*rows_read=1050000/,
  )

  const readBack = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 30) * 1000 })
  assert.equal(readBack.state, 'stopped')
  assert.ok(readBack.summary)
  assert.equal(readBack.summary.error_class, 'budget_exhausted')
  assert.equal(readBack.summary.rows_read, 1_050_000)
  assert.equal(readBack.summary.tables_checked, 80)
  assert.equal(readBack.summary.acceptance, false)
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

test('P2 (§14-8/§14-9): daily sends 1M cap while weekly sends 10M cap so >400k predictions COUNT does not starve trailing tables', async () => {
  // 1) Daily sends 1,000,000 by default (§14-8) and trips budget_exhausted on >1M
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
      rows_read: 1_050_000,
      diff_count: 0,
    }), { status: 200 })
  }
  await assert.rejects(
    () => runPgMirrorParityTask(envDaily, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: dailyFetch }),
    /mode=daily.*status=budget_exhausted/,
  )
  assert.equal(dailyPayloads[0].max_rows_read_total, PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL)
  assert.equal(dailyPayloads[0].max_rows_read_total, 1_000_000)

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
  assert.equal(weeklyReadBack.summary.acceptance, true)
})

test('CR r4 F3: zero tables_checked or missing_tables MUST fail closed (error + acceptance=false, never ok)', async () => {
  // 1) Controller returns ok with tables_checked=0 -> Worker flips to error/zero_tables_checked
  const kvZero = new MemoryKv()
  const envZero = makeWorkerEnv(kvZero)
  const zeroFetch: typeof fetch = async () => new Response(JSON.stringify({
    status: 'ok',
    complete: true,
    next_cursor: null,
    tables_checked: 0,
    diff_count: 0,
    rows_read: 0,
  }), { status: 200 })

  await assert.rejects(
    () => runPgMirrorParityTask(envZero, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: zeroFetch }),
    /status=error.*error_class=zero_tables_checked/,
  )
  const zeroSummary = await readPgMirrorParitySummary(kvZero as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 10) * 1000 })
  assert.equal(zeroSummary.state, 'error')
  assert.equal(zeroSummary.summary?.error_class, 'zero_tables_checked')
  assert.equal(zeroSummary.summary?.acceptance, false)

  // 2) Controller returns missing_tables=['predictions'] -> Worker flips to error/missing_tables
  const kvMissing = new MemoryKv()
  const envMissing = makeWorkerEnv(kvMissing)
  const missingFetch: typeof fetch = async () => new Response(JSON.stringify({
    status: 'ok',
    complete: true,
    next_cursor: null,
    tables_checked: 144,
    missing_tables: ['predictions'],
    diff_count: 0,
    rows_read: 1000,
  }), { status: 200 })

  await assert.rejects(
    () => runPgMirrorParityTask(envMissing, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: missingFetch }),
    /status=error.*error_class=missing_tables/,
  )
  const missingSummary = await readPgMirrorParitySummary(kvMissing as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 10) * 1000 })
  assert.equal(missingSummary.state, 'error')
  assert.equal(missingSummary.summary?.error_class, 'missing_tables')
  assert.deepEqual(missingSummary.summary?.missing_tables, ['predictions'])
  assert.equal(missingSummary.summary?.acceptance, false)
})

test('CR r4 F4 (§14-5): reload_pending in ANY segment forces acceptance=false across entire run & in fail-closed parser', async () => {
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
        tables_checked: 70,
        diff_count: 0,
        rows_read: 10_000,
        reload_pending: {
          active: true,
          marker_run_id: 'activate-2026-12-26',
          enable_at: '2026-12-26T00:00:00Z',
          needs_weekend_reload_tables: ['cohort_t'],
          needs_weekend_reload_truncated: 0,
          read_error: null,
        },
        acceptance: false,
      }), { status: 200 })
    }
    // Segment 2 has reload_pending=null and status=ok, but segment 1's reload_pending MUST stick!
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 75,
      diff_count: 0,
      rows_read: 12_000,
      reload_pending: null,
      acceptance: true,
    }), { status: 200 })
  }

  await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl })
  const res2 = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS + 15, fetchImpl })
  assert.match(res2, /status=complete.*acceptance=false/)

  const summaryRes = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 30) * 1000 })
  assert.equal(summaryRes.state, 'ok')
  assert.ok(summaryRes.summary)
  assert.equal(summaryRes.summary.acceptance, false)
  assert.ok(summaryRes.summary.reload_pending)
  assert.equal(summaryRes.summary.reload_pending.marker_run_id, 'activate-2026-12-26')
  assert.deepEqual(summaryRes.summary.reload_pending.needs_weekend_reload_tables, ['cohort_t'])

  // Fail-closed parser refuses forged acceptance=true when reload_pending is non-null or tables_checked === 0
  const forgedReload = parsePgMirrorParitySummary(
    JSON.stringify({ ...summaryRes.summary, acceptance: true }),
    'daily',
    { nowMs: (TEST_TS + 30) * 1000 },
  )
  assert.equal(forgedReload.state, 'ok')
  assert.equal(forgedReload.summary?.acceptance, false)

  const forgedZero = parsePgMirrorParitySummary(
    JSON.stringify({ ...summaryRes.summary, reload_pending: null, tables_checked: 0, acceptance: true }),
    'daily',
    { nowMs: (TEST_TS + 30) * 1000 },
  )
  assert.equal(forgedZero.state, 'ok')
  assert.equal(forgedZero.summary?.acceptance, false)
})

test('CR r4 F5 (§14-7 & #748 F3): d1_only skips with 0 fetches + summary skipped_routing_off/acceptance=false; KV read failure fails closed; HTTP 200 error continues & finalizes error summary', async () => {
  // 1) d1_only -> 0 fetches, writes skipped_routing_off summary with acceptance=false
  const kvOff = new MemoryKv()
  kvOff.store.set(PG_MIRROR_ROUTING_KV_KEY, { value: JSON.stringify({ mode: 'd1_only' }) })
  const envOff = makeWorkerEnv(kvOff, [], { routingMode: null })
  let offCalls = 0
  const offFetch: typeof fetch = async () => {
    offCalls += 1
    return new Response('{}', { status: 200 })
  }
  const offRes = await runPgMirrorParityTask(envOff, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: offFetch })
  assert.match(offRes, /status=skipped_routing_off.*acceptance=false/)
  assert.equal(offCalls, 0)
  const offSummary = await readPgMirrorParitySummary(kvOff as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 10) * 1000 })
  assert.equal(offSummary.state, 'skipped_routing_off')
  assert.equal(offSummary.summary?.acceptance, false)
  assert.equal(offSummary.summary?.error_class, null)

  // 2) Routing KV read failure -> throws routing_kv_read_failed, writes error summary (acceptance=false)
  const kvBad = new MemoryKv()
  kvBad.store.set(PG_MIRROR_ROUTING_KV_KEY, { value: '{corrupt-json' })
  const envBad = makeWorkerEnv(kvBad, [], { routingMode: null })
  await assert.rejects(
    () => runPgMirrorParityTask(envBad, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: offFetch }),
    /error_class=routing_kv_read_failed/,
  )
  const badSummary = await readPgMirrorParitySummary(kvBad as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 10) * 1000 })
  assert.equal(badSummary.state, 'error')
  assert.equal(badSummary.summary?.error_class, 'routing_kv_read_failed')
  assert.equal(badSummary.summary?.acceptance, false)

  // 3) Inherit #748 F3: HTTP 200 status=error + next_cursor continues to segment 2 and writes final KV summary status=error
  const kvErr = new MemoryKv()
  const envErr = makeWorkerEnv(kvErr)
  let errCalls = 0
  const errFetch: typeof fetch = async () => {
    errCalls += 1
    if (errCalls === 1) {
      return new Response(JSON.stringify({
        status: 'error',
        error_class: 'd1_sql_error',
        complete: false,
        next_cursor: 'predictions',
        tables_checked: 69,
        tables_skipped: 1,
        diff_count: 0,
        rows_read: 5_000,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 75,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 6_000,
    }), { status: 200 })
  }
  const e1 = await runPgMirrorParityTask(envErr, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: errFetch })
  assert.match(e1, /status=partial.*had_error=1.*error_class=d1_sql_error/)
  await assert.rejects(
    () => runPgMirrorParityTask(envErr, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS + 10, fetchImpl: errFetch }),
    /status=error.*error_class=d1_sql_error/,
  )
  const errSummary = await readPgMirrorParitySummary(kvErr as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 20) * 1000 })
  assert.equal(errSummary.state, 'error')
  assert.equal(errSummary.summary?.error_class, 'd1_sql_error')
  assert.equal(errSummary.summary?.tables_checked, 144)
  assert.equal(errSummary.summary?.acceptance, false)
})

test('CR r5 F2 (§15-7) + S1: HTTP 429 rate-limit preserves cursor/skipped_reason_counts/reload_pending, enqueues delaySeconds=300 continuation, and completes; 7429 overload still stops terminally', async () => {
  // 1) Segment 1 checks 23 tables (skipping 3), sees reload_pending, then hits HTTP 429 rate-limit ->
  //    MUST NOT throw, MUST NOT write terminal KV summary yet, MUST enqueue 300s continuation with cursor='tbl_23'!
  const kv = new MemoryKv()
  const enqueued: Array<{ msg: any; opts: any }> = []
  const env = makeWorkerEnv(kv, enqueued)
  let callIdx = 0
  const seenCursors: Array<string | null> = []
  const fetchImpl: typeof fetch = async (_input, init) => {
    const body = JSON.parse(String(init?.body ?? '{}'))
    seenCursors.push(body.cursor ?? null)
    callIdx += 1
    if (callIdx === 1) {
      return new Response(JSON.stringify({
        status: 'rate_limited',
        error_class: 'd1_http_429_rate_limited',
        retry_after_sec: 300,
        complete: false,
        next_cursor: 'tbl_23',
        tables_checked: 20,
        tables_skipped: 3,
        skipped_tables: ['skip_a', 'skip_b', 'skip_c'],
        skipped_reason_counts: { no_indexed_window: 3 },
        diff_count: 0,
        rows_read: 120_000,
        reload_pending: {
          active: true,
          marker_run_id: 'act-429-test',
          enable_at: '2026-12-26T00:00:00Z',
          needs_weekend_reload_tables: [],
          needs_weekend_reload_truncated: 0,
          read_error: null,
        },
        acceptance: false,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 89,
      tables_skipped: 33,
      skipped_tables: ['skip_d'],
      skipped_reason_counts: { no_indexed_window: 33 },
      diff_count: 0,
      rows_read: 500_000,
      reload_pending: null,
      acceptance: true,
    }), { status: 200 })
  }

  const s1 = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl })
  assert.match(s1, /status=partial.*error_class=d1_http_429_rate_limited.*delay_sec=300/)
  assert.equal(enqueued.length, 1)
  assert.equal(enqueued[0].opts?.delaySeconds, 300)
  assert.equal(enqueued[0].msg.cursorKey, 'tbl_23')
  assert.equal(enqueued[0].msg.cursor, 2)
  // MUST NOT write premature terminal summary while paused for 429 backoff
  assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY) ?? 0, 0)

  // Segment 2 resumes from tbl_23 after 5m backoff and finishes all 145 tables (109 checked + 36 skipped)!
  const s2 = await runPgMirrorParityTask(env, {
    mode: 'daily',
    runDate: '2026-12-26',
    cursor: enqueued[0].msg.cursorKey,
    segmentIndex: enqueued[0].msg.cursor,
    fromContinuation: true,
    nowSeconds: TEST_TS + 300,
    fetchImpl,
  })
  assert.match(s2, /status=complete.*tables_checked=109.*tables_skipped=36/)
  assert.equal(seenCursors[1], 'tbl_23')

  const finalSummary = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', {
    nowMs: (TEST_TS + 310) * 1000,
  })
  assert.equal(finalSummary.state, 'ok')
  assert.ok(finalSummary.summary)
  assert.equal(finalSummary.summary.tables_checked, 109)
  assert.equal(finalSummary.summary.tables_skipped, 36)
  assert.deepEqual(finalSummary.summary.skipped_reason_counts, { no_indexed_window: 36 })
  // Segment 1's reload_pending MUST survive across the 429 backoff and keep acceptance=false!
  assert.equal(finalSummary.summary.reload_pending?.marker_run_id, 'act-429-test')
  assert.equal(finalSummary.summary.acceptance, false)

  // 2) Contrast: D1 7429 overload STILL stops terminally (throws PgMirrorParityTerminalError & writes stopped summary)
  const kv7429 = new MemoryKv()
  const enqueued7429: Array<{ msg: any; opts: any }> = []
  const env7429 = makeWorkerEnv(kv7429, enqueued7429)
  const fetch7429: typeof fetch = async () => new Response(JSON.stringify({
    status: 'stopped',
    error_class: 'd1_overload_7429',
    complete: false,
    next_cursor: 'tbl_10',
    tables_checked: 10,
    diff_count: 0,
    rows_read: 5_000,
  }), { status: 200 })
  await assert.rejects(
    () => runPgMirrorParityTask(env7429, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: fetch7429 }),
    /status=stopped.*error_class=d1_overload_7429/,
  )
  assert.equal(enqueued7429.length, 0)
  const sum7429 = await readPgMirrorParitySummary(kv7429 as unknown as KVNamespace, 'daily', {
    nowMs: (TEST_TS + 10) * 1000,
  })
  assert.equal(sum7429.state, 'stopped')
  assert.equal(sum7429.summary?.error_class, 'd1_overload_7429')
  assert.equal(sum7429.summary?.acceptance, false)
})

test('CR r6 F1: vacuous daily outcome never reports ok/acceptance=true across segments, preserves vacuous_reason_counts, and parser refuses forged acceptance=true', async () => {
  // 1) Multi-segment run where segment 1 has 1 unexpected vacuous table (partial) and segment 2 finishes ok ->
  //    final state MUST be `vacuous`, acceptance=false, and duplicate redelivery is a clean no-op!
  const kv = new MemoryKv()
  const enqueued: Array<{ msg: any; opts: any }> = []
  const env = makeWorkerEnv(kv, enqueued)
  let callIdx = 0
  const fetchImpl: typeof fetch = async () => {
    callIdx += 1
    if (callIdx === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'mid_table',
        tables_checked: 60,
        tables_vacuous: 2,
        vacuous_tables: ['empty_unexp_tbl', 'unwritten_tbl'],
        unexpected_vacuous_tables: ['empty_unexp_tbl'],
        expected_empty_tables: ['unwritten_tbl'],
        vacuous_reason_counts: { window_empty_both_sides: 1, unwritten_table: 1 },
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 50_000,
        acceptance: false,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 80,
      tables_vacuous: 0,
      tables_skipped: 3,
      diff_count: 0,
      rows_read: 40_000,
      acceptance: true,
    }), { status: 200 })
  }

  const s1 = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl })
  assert.match(s1, /status=partial/)
  const s2 = await runPgMirrorParityTask(env, {
    mode: 'daily',
    runDate: '2026-12-26',
    cursor: 'mid_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 20,
    fetchImpl,
  })
  assert.match(s2, /status=vacuous.*acceptance=false.*tables_vacuous=2.*unexpected_vacuous=1/)

  // Duplicate delivery after terminal `vacuous` MUST no-op without calling controller or overwriting KV summary
  const summaryPutsBefore = kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY) ?? 0
  const dup = await runPgMirrorParityTask(env, {
    mode: 'daily',
    runDate: '2026-12-26',
    cursor: 'mid_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 40,
    fetchImpl,
  })
  assert.match(dup, /status=vacuous.*noop=1/)
  assert.equal(callIdx, 2)
  assert.equal(kv.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY), summaryPutsBefore)

  const sumRes = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', {
    nowMs: (TEST_TS + 50) * 1000,
  })
  assert.equal(sumRes.state, 'vacuous')
  assert.ok(sumRes.summary)
  assert.equal(sumRes.summary.acceptance, false)
  assert.equal(sumRes.summary.error_class, 'vacuous_window')
  assert.equal(sumRes.summary.tables_checked, 140)
  assert.equal(sumRes.summary.tables_vacuous, 2)
  assert.deepEqual(sumRes.summary.unexpected_vacuous_tables, ['empty_unexp_tbl'])
  assert.deepEqual(sumRes.summary.expected_empty_tables, ['unwritten_tbl'])
  assert.deepEqual(sumRes.summary.vacuous_reason_counts, { window_empty_both_sides: 1, unwritten_table: 1 })

  // Fail-closed parser refuses forged acceptance=true on `vacuous` OR on `ok` with unexpected_vacuous_tables
  const forgedVac = parsePgMirrorParitySummary(
    JSON.stringify({ ...sumRes.summary, acceptance: true }),
    'daily',
    { nowMs: (TEST_TS + 50) * 1000 },
  )
  assert.equal(forgedVac.state, 'vacuous')
  assert.equal(forgedVac.summary?.acceptance, false)

  const forgedOkWithUnexp = parsePgMirrorParitySummary(
    JSON.stringify({ ...sumRes.summary, status: 'ok', error_class: null, acceptance: true }),
    'daily',
    { nowMs: (TEST_TS + 50) * 1000 },
  )
  assert.equal(forgedOkWithUnexp.state, 'ok')
  assert.equal(forgedOkWithUnexp.summary?.acceptance, false)

  // 2) Multi-segment run where ALL vacuous tables have expected_empty_reason (0 unexpected) -> status='ok', acceptance=true!
  const kvOk = new MemoryKv()
  const envOk = makeWorkerEnv(kvOk)
  let okIdx = 0
  const okFetch: typeof fetch = async () => {
    okIdx += 1
    if (okIdx === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'mid_table',
        tables_checked: 60,
        tables_vacuous: 1,
        vacuous_tables: ['unwritten_tbl'],
        unexpected_vacuous_tables: [],
        expected_empty_tables: ['unwritten_tbl'],
        vacuous_reason_counts: { unwritten_table: 1 },
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 50_000,
        acceptance: false,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 80,
      tables_vacuous: 0,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 40_000,
      acceptance: true,
    }), { status: 200 })
  }
  await runPgMirrorParityTask(envOk, { mode: 'daily', runDate: '2026-12-26', nowSeconds: TEST_TS, fetchImpl: okFetch })
  const okFinal = await runPgMirrorParityTask(envOk, {
    mode: 'daily',
    runDate: '2026-12-26',
    cursor: 'mid_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 20,
    fetchImpl: okFetch,
  })
  assert.match(okFinal, /status=complete.*acceptance=true.*tables_vacuous=1/)
  const okSummary = await readPgMirrorParitySummary(kvOk as unknown as KVNamespace, 'daily', {
    nowMs: (TEST_TS + 30) * 1000,
  })
  assert.equal(okSummary.state, 'ok')
  assert.equal(okSummary.summary?.acceptance, true)
  assert.equal(okSummary.summary?.tables_vacuous, 1)
  assert.deepEqual(okSummary.summary?.expected_empty_tables, ['unwritten_tbl'])
})

test('CR r7 F1 + S2: preserves no_new_rows_since:<date> reason keys and aborts terminally after 12 consecutive zero-progress HTTP 429s', async () => {
  // 1) F1 reason keys with `:` and `-` (`no_new_rows_since:2026-12-10`) survive build + parse cleanly
  const kvReasons = new MemoryKv()
  const envReasons = makeWorkerEnv(kvReasons)
  const fetchReasons: typeof fetch = async () => new Response(JSON.stringify({
    status: 'ok',
    complete: true,
    next_cursor: null,
    tables_checked: 91,
    tables_vacuous: 47,
    vacuous_tables: ['strategy_marginal_edge_dates_v4', 'ga_optimizer_shadow_runs_v1'],
    unexpected_vacuous_tables: [],
    expected_empty_tables: ['strategy_marginal_edge_dates_v4', 'ga_optimizer_shadow_runs_v1'],
    vacuous_reason_counts: {
      table_empty: 29,
      unwritten_table: 7,
      'no_new_rows_since:2026-12-10': 2,
      'no_new_rows_since:2026-12-07': 1,
    },
    tables_skipped: 7,
    diff_count: 0,
    rows_read: 839_547,
    acceptance: true,
  }), { status: 200 })

  const r1 = await runPgMirrorParityTask(envReasons, {
    mode: 'daily',
    runDate: '2026-12-18',
    nowSeconds: TEST_TS,
    fetchImpl: fetchReasons,
  })
  assert.match(r1, /status=complete.*acceptance=true/)
  const sumReasons = await readPgMirrorParitySummary(kvReasons as unknown as KVNamespace, 'daily', {
    nowMs: (TEST_TS + 10) * 1000,
  })
  assert.equal(sumReasons.state, 'ok')
  assert.equal(sumReasons.summary?.acceptance, true)
  assert.deepEqual(sumReasons.summary?.vacuous_reason_counts, {
    table_empty: 29,
    unwritten_table: 7,
    'no_new_rows_since:2026-12-10': 2,
    'no_new_rows_since:2026-12-07': 1,
  })

  // 2) S2: 11 consecutive zero-progress HTTP 429s schedule 300s backoff; 12th aborts terminally & writes error summary!
  const kv429 = new MemoryKv()
  const enqueued429: Array<{ msg: any; opts: any }> = []
  const env429 = makeWorkerEnv(kv429, enqueued429)
  let calls = 0
  const fetchStuck429: typeof fetch = async () => {
    calls += 1
    return new Response(JSON.stringify({
      status: 'rate_limited',
      error_class: 'd1_http_429_rate_limited',
      retry_after_sec: 300,
      complete: false,
      next_cursor: 'stuck_table',
      tables_checked: 0,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 0,
    }), { status: 200 })
  }

  // Call 1 advances from null -> 'stuck_table' (madeProgress=true -> consecutive_429=0),
  // then calls 2..12 have startCursor='stuck_table' and next_cursor='stuck_table' (11 zero-progress 429s -> backoff),
  // and call 13 is the 12th consecutive zero-progress 429 -> MUST throw PgMirrorParityTerminalError!
  const firstRes = await runPgMirrorParityTask(env429, {
    mode: 'daily',
    runDate: '2026-12-26',
    nowSeconds: TEST_TS,
    fetchImpl: fetchStuck429,
  })
  assert.match(firstRes, /status=partial.*delay_sec=300/)
  assert.equal(enqueued429.length, 1)

  for (let i = 1; i <= 11; i += 1) {
    const res = await runPgMirrorParityTask(env429, {
      mode: 'daily',
      runDate: '2026-12-26',
      cursor: 'stuck_table',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + i * 300,
      fetchImpl: fetchStuck429,
    })
    assert.match(res, /status=partial.*delay_sec=300/)
  }
  assert.equal(enqueued429.length, 12)
  assert.equal(kv429.putCounts.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY) ?? 0, 0)

  // 12th zero-progress 429 -> terminal abort, 0 new continuations, error KV summary written!
  await assert.rejects(
    () => runPgMirrorParityTask(env429, {
      mode: 'daily',
      runDate: '2026-12-26',
      cursor: 'stuck_table',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + 12 * 300,
      fetchImpl: fetchStuck429,
    }),
    /status=error.*error_class=d1_http_429_consecutive_limit_exceeded.*consecutive_429=12/,
  )
  assert.equal(enqueued429.length, 12)

  const sum429 = await readPgMirrorParitySummary(kv429 as unknown as KVNamespace, 'daily', {
    nowMs: (TEST_TS + 12 * 300 + 10) * 1000,
  })
  assert.equal(sum429.state, 'error')
  assert.equal(sum429.summary?.error_class, 'd1_http_429_consecutive_limit_exceeded')
  assert.equal(sum429.summary?.acceptance, false)

  // Duplicate delivery after terminal 429 limit MUST no-op cleanly without extra controller call!
  const callsBeforeDup = calls
  const dupRes = await runPgMirrorParityTask(env429, {
    mode: 'daily',
    runDate: '2026-12-26',
    cursor: 'stuck_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 13 * 300,
    fetchImpl: fetchStuck429,
  })
  assert.match(dupRes, /status=error.*noop=1.*error_class=d1_http_429_consecutive_limit_exceeded/)
  assert.equal(calls, callsBeforeDup)
})

test('CR r8 F2: segment-1 503 and timeout retry cleanly to acceptance=true (incl. manual rerun), and segment-2 503 preserves prior unexpected_vacuous_tables + acceptance', async () => {
  // 1a) Segment 1 returns HTTP 503 -> retry succeeds -> acceptance=true (NOT noop=1!)
  const kv503 = new MemoryKv()
  const env503 = makeWorkerEnv(kv503)
  let s1Calls = 0
  const fetch503: typeof fetch = async () => {
    s1Calls += 1
    if (s1Calls === 1) {
      return new Response(JSON.stringify({ status: 'error', error_class: 'service_unavailable' }), { status: 503 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 91,
      tables_vacuous: 47,
      tables_skipped: 7,
      diff_count: 0,
      rows_read: 800_000,
      acceptance: true,
    }), { status: 200 })
  }
  await assert.rejects(
    () => runPgMirrorParityTask(env503, { mode: 'daily', runDate: '2026-12-15', nowSeconds: TEST_TS, fetchImpl: fetch503 }),
    /http=503.*mode=daily|mode=daily.*http=503/,
  )
  const mid503 = await readPgMirrorParitySummary(kv503 as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 5) * 1000 })
  assert.equal(mid503.state, 'error')
  assert.equal(mid503.summary?.acceptance, false)

  // Retry (same trigger / manual rerun without forceRestart) MUST call controller and succeed with acceptance=true!
  const retry503 = await runPgMirrorParityTask(env503, {
    mode: 'daily',
    runDate: '2026-12-15',
    nowSeconds: TEST_TS + 30,
    fetchImpl: fetch503,
  })
  assert.equal(s1Calls, 2)
  assert.doesNotMatch(retry503, /noop=1/)
  assert.match(retry503, /status=complete mode=daily.*acceptance=true/)
  const final503 = await readPgMirrorParitySummary(kv503 as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 40) * 1000 })
  assert.equal(final503.state, 'ok')
  assert.equal(final503.summary?.acceptance, true)

  // 1b) Segment 1 times out (TimeoutError) -> retry succeeds -> acceptance=true (NOT noop=1!)
  const kvTimeout = new MemoryKv()
  const envTimeout = makeWorkerEnv(kvTimeout)
  let t1Calls = 0
  const fetchTimeout: typeof fetch = async () => {
    t1Calls += 1
    if (t1Calls === 1) {
      const err = new Error('The operation was aborted due to timeout')
      err.name = 'TimeoutError'
      throw err
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 91,
      tables_vacuous: 47,
      tables_skipped: 7,
      diff_count: 0,
      rows_read: 800_000,
      acceptance: true,
    }), { status: 200 })
  }
  await assert.rejects(
    () => runPgMirrorParityTask(envTimeout, { mode: 'daily', runDate: '2026-12-15', nowSeconds: TEST_TS, fetchImpl: fetchTimeout }),
    /mode=daily.*error_class=timeout/,
  )
  const midTimeout = await readPgMirrorParitySummary(kvTimeout as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 5) * 1000 })
  assert.equal(midTimeout.state, 'error')
  assert.equal(midTimeout.summary?.acceptance, false)

  const retryTimeout = await runPgMirrorParityTask(envTimeout, {
    mode: 'daily',
    runDate: '2026-12-15',
    resumeStopped: true,
    nowSeconds: TEST_TS + 30,
    fetchImpl: fetchTimeout,
  })
  assert.equal(t1Calls, 2)
  assert.doesNotMatch(retryTimeout, /noop=1/)
  assert.match(retryTimeout, /status=complete mode=daily.*acceptance=true/)
  const finalTimeout = await readPgMirrorParitySummary(kvTimeout as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 40) * 1000 })
  assert.equal(finalTimeout.state, 'ok')
  assert.equal(finalTimeout.summary?.acceptance, true)

  // 2a) Segment 1 has an unexpected vacuous table -> Segment 2 returns 503 -> Segment 2 retry succeeds ->
  //     MUST NOT forget segment 1's unexpected vacuous table (`acceptance=false`, status='vacuous')!
  const kvUnexp = new MemoryKv()
  const enqueuedUnexp: Array<{ msg: any; opts: any }> = []
  const envUnexp = makeWorkerEnv(kvUnexp, enqueuedUnexp)
  let uCalls = 0
  const fetchUnexp: typeof fetch = async () => {
    uCalls += 1
    if (uCalls === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'mid_table',
        tables_checked: 40,
        tables_vacuous: 2,
        vacuous_tables: ['price_horizon_labels_v2', 'ga_optimizer_shadow_runs_v1'],
        unexpected_vacuous_tables: ['price_horizon_labels_v2'],
        expected_empty_tables: ['ga_optimizer_shadow_runs_v1'],
        vacuous_reason_counts: { table_empty: 1 },
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 100_000,
        acceptance: false,
      }), { status: 200 })
    }
    if (uCalls === 2) {
      return new Response(JSON.stringify({ status: 'error', error_class: 'service_unavailable' }), { status: 503 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 50,
      tables_vacuous: 0,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 120_000,
      acceptance: true,
    }), { status: 200 })
  }

  await runPgMirrorParityTask(envUnexp, { mode: 'daily', runDate: '2026-12-15', nowSeconds: TEST_TS, fetchImpl: fetchUnexp })
  await assert.rejects(
    () => runPgMirrorParityTask(envUnexp, {
      mode: 'daily',
      runDate: '2026-12-15',
      cursor: 'mid_table',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + 20,
      fetchImpl: fetchUnexp,
    }),
    /http=503/,
  )
  // Human-facing summary during transient 503 records error + acceptance=false
  const midUnexp = await readPgMirrorParitySummary(kvUnexp as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 25) * 1000 })
  assert.equal(midUnexp.state, 'error')
  assert.equal(midUnexp.summary?.acceptance, false)

  // Segment 2 retries and returns ok -> MUST still finalize vacuous with acceptance=false and preserved vacuous fields!
  const finalUnexpRes = await runPgMirrorParityTask(envUnexp, {
    mode: 'daily',
    runDate: '2026-12-15',
    cursor: 'mid_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 50,
    fetchImpl: fetchUnexp,
  })
  assert.equal(uCalls, 3)
  assert.match(finalUnexpRes, /status=vacuous.*acceptance=false.*tables_vacuous=2/)
  const finalUnexp = await readPgMirrorParitySummary(kvUnexp as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 60) * 1000 })
  assert.equal(finalUnexp.state, 'vacuous')
  assert.equal(finalUnexp.summary?.acceptance, false)
  assert.deepEqual(finalUnexp.summary?.unexpected_vacuous_tables, ['price_horizon_labels_v2'])
  assert.deepEqual(finalUnexp.summary?.expected_empty_tables, ['ga_optimizer_shadow_runs_v1'])
  assert.equal(finalUnexp.summary?.tables_vacuous, 2)
  assert.deepEqual(finalUnexp.summary?.vacuous_reason_counts, { table_empty: 1 })

  // 2b) Segment 1 clean (`partial`) -> Segment 2 gets 503 -> Segment 2 retry succeeds -> acceptance=true (NOT poisoned!)
  const kvClean = new MemoryKv()
  const envClean = makeWorkerEnv(kvClean)
  let cCalls = 0
  const fetchClean: typeof fetch = async () => {
    cCalls += 1
    if (cCalls === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'mid_table',
        tables_checked: 45,
        tables_vacuous: 1,
        vacuous_tables: ['ga_optimizer_shadow_runs_v1'],
        unexpected_vacuous_tables: [],
        expected_empty_tables: ['ga_optimizer_shadow_runs_v1'],
        vacuous_reason_counts: { table_empty: 1 },
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 100_000,
        acceptance: false,
      }), { status: 200 })
    }
    if (cCalls === 2) {
      return new Response(JSON.stringify({ status: 'error', error_class: 'service_unavailable' }), { status: 503 })
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 46,
      tables_vacuous: 0,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 120_000,
      acceptance: true,
    }), { status: 200 })
  }
  await runPgMirrorParityTask(envClean, { mode: 'daily', runDate: '2026-12-15', nowSeconds: TEST_TS, fetchImpl: fetchClean })
  await assert.rejects(
    () => runPgMirrorParityTask(envClean, {
      mode: 'daily',
      runDate: '2026-12-15',
      cursor: 'mid_table',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + 20,
      fetchImpl: fetchClean,
    }),
    /http=503/,
  )
  const cleanRes = await runPgMirrorParityTask(envClean, {
    mode: 'daily',
    runDate: '2026-12-15',
    cursor: 'mid_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 50,
    fetchImpl: fetchClean,
  })
  assert.match(cleanRes, /status=complete.*acceptance=true/)
  const finalClean = await readPgMirrorParitySummary(kvClean as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 60) * 1000 })
  assert.equal(finalClean.state, 'ok')
  assert.equal(finalClean.summary?.acceptance, true)
  assert.deepEqual(finalClean.summary?.expected_empty_tables, ['ga_optimizer_shadow_runs_v1'])
})

test('CR r8 S1 + S2: trailing expected-empty vacuous segment finalizes complete/acceptance=true from whole-day tables_checked; consecutive-429 stop allows manual admin resume', async () => {
  // S1: Segment 1 checks 91 tables cleanly; final segment 2 has ONLY 3 expected-empty tables (segStatus='vacuous', acceptance=false)
  //     -> whole day MUST finalize complete with acceptance=true!
  const kvS1 = new MemoryKv()
  const envS1 = makeWorkerEnv(kvS1)
  let s1Call = 0
  const fetchS1: typeof fetch = async () => {
    s1Call += 1
    if (s1Call === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'trailing_empty_start',
        tables_checked: 91,
        tables_vacuous: 0,
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 700_000,
        acceptance: false,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'vacuous',
      complete: true,
      next_cursor: null,
      tables_checked: 0,
      tables_vacuous: 3,
      vacuous_tables: ['z_empty_1', 'z_empty_2', 'z_empty_3'],
      unexpected_vacuous_tables: [],
      expected_empty_tables: ['z_empty_1', 'z_empty_2', 'z_empty_3'],
      vacuous_reason_counts: { table_empty: 3 },
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 3,
      acceptance: false,
    }), { status: 200 })
  }
  await runPgMirrorParityTask(envS1, { mode: 'daily', runDate: '2026-12-15', nowSeconds: TEST_TS, fetchImpl: fetchS1 })
  const s1Final = await runPgMirrorParityTask(envS1, {
    mode: 'daily',
    runDate: '2026-12-15',
    cursor: 'trailing_empty_start',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 20,
    fetchImpl: fetchS1,
  })
  assert.match(s1Final, /status=complete.*acceptance=true.*tables_checked=91/)
  const sumS1 = await readPgMirrorParitySummary(kvS1 as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 30) * 1000 })
  assert.equal(sumS1.state, 'ok')
  assert.equal(sumS1.summary?.acceptance, true)
  assert.equal(sumS1.summary?.tables_checked, 91)
  assert.equal(sumS1.summary?.tables_vacuous, 3)

  // S2: After 12 consecutive zero-progress 429s, Queue continuation no-ops while manual admin trigger
  //     (`resumeStopped: true` without continuation/cursor) resumes from preserved cursor and completes!
  const kvS2 = new MemoryKv()
  const enqueuedS2: Array<{ msg: any; opts: any }> = []
  const envS2 = makeWorkerEnv(kvS2, enqueuedS2)
  let s2Calls = 0
  let s2ForceSuccess = false
  const s2SeenCursors: Array<string | null> = []
  const fetchS2: typeof fetch = async (_input, init) => {
    const body = JSON.parse(String(init?.body ?? '{}'))
    s2SeenCursors.push(body.cursor ?? null)
    s2Calls += 1
    if (s2ForceSuccess) {
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 60,
        tables_vacuous: 0,
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 200_000,
        acceptance: true,
      }), { status: 200 })
    }
    return new Response(JSON.stringify({
      status: 'rate_limited',
      error_class: 'd1_http_429_rate_limited',
      retry_after_sec: 300,
      complete: false,
      next_cursor: 'resume_here',
      tables_checked: s2Calls === 1 ? 31 : 0,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: s2Calls === 1 ? 100_000 : 0,
    }), { status: 200 })
  }

  await runPgMirrorParityTask(envS2, { mode: 'daily', runDate: '2026-12-15', nowSeconds: TEST_TS, fetchImpl: fetchS2 })
  for (let i = 1; i <= 11; i += 1) {
    await runPgMirrorParityTask(envS2, {
      mode: 'daily',
      runDate: '2026-12-15',
      cursor: 'resume_here',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + i * 300,
      fetchImpl: fetchS2,
    })
  }
  await assert.rejects(
    () => runPgMirrorParityTask(envS2, {
      mode: 'daily',
      runDate: '2026-12-15',
      cursor: 'resume_here',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + 12 * 300,
      fetchImpl: fetchS2,
    }),
    /error_class=d1_http_429_consecutive_limit_exceeded/,
  )

  // Queue continuation still no-ops
  const callsAfterCap = s2Calls
  const contNoop = await runPgMirrorParityTask(envS2, {
    mode: 'daily',
    runDate: '2026-12-15',
    cursor: 'resume_here',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 13 * 300,
    fetchImpl: fetchS2,
  })
  assert.match(contNoop, /noop=1.*d1_http_429_consecutive_limit_exceeded/)
  assert.equal(s2Calls, callsAfterCap)

  // Manual admin trigger (`resumeStopped: true`) resumes cleanly from 'resume_here' and completes!
  s2ForceSuccess = true
  const adminRes = await runPgMirrorParityTask(envS2, {
    mode: 'daily',
    runDate: '2026-12-15',
    resumeStopped: true,
    nowSeconds: TEST_TS + 14 * 300,
    fetchImpl: fetchS2,
  })
  assert.equal(s2Calls, callsAfterCap + 1)
  assert.equal(s2SeenCursors[s2SeenCursors.length - 1], 'resume_here')
  assert.match(adminRes, /status=complete.*acceptance=true.*tables_checked=91/)
  const sumS2 = await readPgMirrorParitySummary(kvS2 as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 14 * 300 + 10) * 1000 })
  assert.equal(sumS2.state, 'ok')
  assert.equal(sumS2.summary?.acceptance, true)
  assert.equal(sumS2.summary?.tables_checked, 91)
})

test('CR r9 F1 (SPEC 12/23 Appendix): HTTP 503 transient errors retry cleanly from original cursor; terminal 200 errors do not retry; layer_error blocks auto-retry but allows manual admin rerun', async () => {
  // 1) `holiday_kv_unavailable` (HTTP 503) on Segment 1 -> retry succeeds -> acceptance=true
  {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'error',
          error_class: 'holiday_kv_unavailable',
          acceptance: false,
          tables_checked: 0,
          diff_count: 0,
          rows_read: 0,
        }), { status: 503 })
      }
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        tables_vacuous: 47,
        tables_skipped: 7,
        diff_count: 0,
        rows_read: 800_000,
        acceptance: true,
      }), { status: 200 })
    }
    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
      (err: unknown) => !(err instanceof PgMirrorParityTerminalError) && /http=503.*holiday_kv_unavailable/.test(String(err)),
    )
    const retried = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS + 30, fetchImpl })
    assert.equal(calls, 2)
    assert.doesNotMatch(retried, /noop=1/)
    assert.match(retried, /status=complete mode=daily.*acceptance=true/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 40) * 1000 })
    assert.equal(sum.state, 'ok')
    assert.equal(sum.summary?.acceptance, true)
  }

  // 2) `holiday_kv_unavailable`, `routing_kv_read_failed`, and `rows_read_unavailable` (all HTTP 503)
  //    on Segment 2 -> discard half-segment data, retry WHOLE segment from original cursor ('mid_table'), -> acceptance=true!
  for (const errCls of ['holiday_kv_unavailable', 'routing_kv_read_failed', 'rows_read_unavailable'] as const) {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const seenPayloads: Array<Record<string, unknown>> = []
    const fetchImpl: typeof fetch = async (_input, init) => {
      seenPayloads.push(JSON.parse(String(init?.body ?? '{}')))
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'partial',
          complete: false,
          next_cursor: 'mid_table',
          tables_checked: 45,
          tables_vacuous: 0,
          tables_skipped: 0,
          diff_count: 0,
          rows_read: 300_000,
          acceptance: false,
        }), { status: 200 })
      }
      if (calls === 2) {
        // Deliberately include half-segment cursor/rows_read/tables_checked on 503 to verify Worker discards them!
        return new Response(JSON.stringify({
          status: 'error',
          error_class: errCls,
          complete: false,
          next_cursor: 'halfway_table',
          tables_checked: 12,
          diff_count: 0,
          rows_read: 900_000,
          acceptance: false,
        }), { status: 503 })
      }
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 46,
        tables_vacuous: 0,
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 350_000,
        acceptance: true,
      }), { status: 200 })
    }

    await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl })
    await assert.rejects(
      () => runPgMirrorParityTask(env, {
        mode: 'daily',
        runDate: '2026-12-18',
        cursor: 'mid_table',
        segmentIndex: 2,
        fromContinuation: true,
        nowSeconds: TEST_TS + 20,
        fetchImpl,
      }),
      (err: unknown) => !(err instanceof PgMirrorParityTerminalError) && new RegExp(`http=503.*${errCls}`).test(String(err)),
    )
    const seg2Retry = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      cursor: 'mid_table',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + 50,
      fetchImpl,
    })
    assert.equal(calls, 3, `expected 3 calls for ${errCls}`)
    // Whole segment 2 retried from ORIGINAL cursor ('mid_table') with UNCHANGED rows_read_so_far (300_000)!
    assert.equal(seenPayloads[2].cursor, 'mid_table', `${errCls}: must retry from original cursor`)
    assert.equal(seenPayloads[2].rows_read_so_far, 300_000, `${errCls}: must discard half-segment rows_read`)
    assert.match(seg2Retry, /status=complete mode=daily.*acceptance=true.*tables_checked=91.*rows_read=650000/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 60) * 1000 })
    assert.equal(sum.state, 'ok')
    assert.equal(sum.summary?.acceptance, true)
    assert.equal(sum.summary?.tables_checked, 91)
    assert.equal(sum.summary?.rows_read, 650_000)
  }

  // 3) Terminal HTTP 200 config errors & parity verdicts MUST NOT auto-retry and MUST no-op on subsequent triggers!
  const terminalCases: Array<{
    name: string
    payload: Record<string, unknown>
    expectsThrow: boolean
  }> = [
    {
      name: 'overrides_missing',
      payload: { status: 'error', error_class: 'overrides_missing', complete: false, next_cursor: null, tables_checked: 0, diff_count: 0, rows_read: 0, acceptance: false },
      expectsThrow: true,
    },
    {
      name: 'missing_tables',
      payload: { status: 'error', error_class: 'missing_tables', complete: true, next_cursor: null, tables_checked: 144, missing_tables: ['predictions'], diff_count: 0, rows_read: 1000, acceptance: false },
      expectsThrow: true,
    },
    {
      name: 'zero_tables_checked',
      payload: { status: 'error', error_class: 'zero_tables_checked', complete: true, next_cursor: null, tables_checked: 0, diff_count: 0, rows_read: 0, acceptance: false },
      expectsThrow: true,
    },
    {
      name: 'parity_diff_detected',
      payload: { status: 'diff', error_class: 'parity_diff_detected', complete: true, next_cursor: null, tables_checked: 91, tables_with_diff: 1, diff_count: 3, diff_tables: ['predictions'], rows_read: 10_000, acceptance: false },
      expectsThrow: true,
    },
    {
      name: 'budget_exhausted',
      payload: { status: 'budget_exhausted', error_class: 'budget_exhausted', complete: false, next_cursor: 'tbl_80', tables_checked: 80, diff_count: 0, rows_read: 1_000_001, acceptance: false },
      expectsThrow: true,
    },
    {
      name: 'vacuous_window',
      payload: { status: 'vacuous', error_class: 'vacuous_window', complete: true, next_cursor: null, tables_checked: 0, tables_vacuous: 10, unexpected_vacuous_tables: ['predictions'], diff_count: 0, rows_read: 100, acceptance: false },
      expectsThrow: false,
    },
  ]
  for (const tc of terminalCases) {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      return new Response(JSON.stringify(tc.payload), { status: 200 })
    }
    if (tc.expectsThrow) {
      await assert.rejects(
        () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
        (err: unknown) => err instanceof PgMirrorParityTerminalError,
        `${tc.name} must throw PgMirrorParityTerminalError (no auto-retry)`,
      )
    } else {
      const res = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl })
      assert.match(res, /status=vacuous.*acceptance=false/)
    }
    assert.equal(calls, 1)
    // Subsequent trigger (even with resumeStopped: true) MUST no-op cleanly without calling controller!
    const dup = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      resumeStopped: true,
      nowSeconds: TEST_TS + 30,
      fetchImpl,
    })
    assert.match(dup, /noop=1/, `${tc.name} must stay noop=1 without explicit forceRestart`)
    assert.equal(calls, 1)
  }

  // 4) Single-table `layer_error` (both literal `layer_error` & underlying `d1_sql_error` on HTTP 200):
  //    - Automatic Queue throws PgMirrorParityTerminalError (does NOT auto-retry) & auto retry returns noop=1.
  //    - Manual admin rerun (`resumeStopped: true` without continuation/cursor) MUST re-run from scratch and succeed -> acceptance=true!
  for (const layerErrCls of ['layer_error', 'd1_sql_error'] as const) {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const seenPayloads: Array<Record<string, unknown>> = []
    const fetchImpl: typeof fetch = async (_input, init) => {
      seenPayloads.push(JSON.parse(String(init?.body ?? '{}')))
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'error',
          error_class: layerErrCls,
          complete: true,
          next_cursor: null,
          tables_checked: 90,
          tables_skipped: 1,
          skipped_tables: ['flaky_tbl'],
          skipped_reason_counts: { layer_error: 1 },
          diff_count: 0,
          rows_read: 700_000,
          acceptance: false,
        }), { status: 200 })
      }
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 710_000,
        acceptance: true,
      }), { status: 200 })
    }

    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
      (err: unknown) => err instanceof PgMirrorParityTerminalError,
    )
    assert.equal(calls, 1)

    // Automatic delivery (without resumeStopped) MUST no-op (no auto-retry)
    const autoDup = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      nowSeconds: TEST_TS + 20,
      fetchImpl,
    })
    assert.match(autoDup, /noop=1/)
    assert.equal(calls, 1)

    // Manual admin rerun (`resumeStopped: true`, as sent by adminTriggerGcpTasks.ts) MUST re-run cleanly!
    const adminRerun = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      resumeStopped: true,
      nowSeconds: TEST_TS + 60,
      fetchImpl,
    })
    assert.equal(calls, 2, `${layerErrCls}: manual admin rerun must call controller`)
    assert.equal(seenPayloads[1].cursor, null)
    assert.equal(seenPayloads[1].rows_read_so_far, 0)
    assert.doesNotMatch(adminRerun, /noop=1/)
    assert.match(adminRerun, /status=complete mode=daily.*acceptance=true.*tables_checked=91/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 70) * 1000 })
    assert.equal(sum.state, 'ok')
    assert.equal(sum.summary?.acceptance, true)
    assert.equal(sum.summary?.tables_checked, 91)
  }
})

test('CR r9 S2: segment-2 timeout preserves unexpected_vacuous_tables in KV state and finalizes vacuous/acceptance=false after retry', async () => {
  const kv = new MemoryKv()
  const env = makeWorkerEnv(kv)
  let calls = 0
  const fetchImpl: typeof fetch = async () => {
    calls += 1
    if (calls === 1) {
      return new Response(JSON.stringify({
        status: 'partial',
        complete: false,
        next_cursor: 'mid_table',
        tables_checked: 40,
        tables_vacuous: 1,
        vacuous_tables: ['price_horizon_labels_v2'],
        unexpected_vacuous_tables: ['price_horizon_labels_v2'],
        expected_empty_tables: [],
        vacuous_reason_counts: {},
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 100_000,
        acceptance: false,
      }), { status: 200 })
    }
    if (calls === 2) {
      const err = new Error('The operation was aborted due to timeout')
      err.name = 'TimeoutError'
      throw err
    }
    return new Response(JSON.stringify({
      status: 'ok',
      complete: true,
      next_cursor: null,
      tables_checked: 50,
      tables_vacuous: 0,
      tables_skipped: 0,
      diff_count: 0,
      rows_read: 120_000,
      acceptance: true,
    }), { status: 200 })
  }

  await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl })
  await assert.rejects(
    () => runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      cursor: 'mid_table',
      segmentIndex: 2,
      fromContinuation: true,
      nowSeconds: TEST_TS + 20,
      fetchImpl,
    }),
    /mode=daily.*error_class=timeout/,
  )

  // Inspect raw KV state directly after timeout: MUST preserve unexpected_vacuous_tables!
  const rawState = kv.store.get('pg_mirror:parity:state:daily:2026-12-18')?.value
  assert.ok(rawState)
  const parsedState = JSON.parse(rawState)
  assert.deepEqual(parsedState.unexpected_vacuous_tables, ['price_horizon_labels_v2'])
  assert.equal(parsedState.tables_vacuous_total, 1)

  // Retry segment 2 succeeds -> whole day MUST still finalize vacuous/acceptance=false with preserved table name!
  const finalRes = await runPgMirrorParityTask(env, {
    mode: 'daily',
    runDate: '2026-12-18',
    cursor: 'mid_table',
    segmentIndex: 2,
    fromContinuation: true,
    nowSeconds: TEST_TS + 50,
    fetchImpl,
  })
  assert.equal(calls, 3)
  assert.match(finalRes, /status=vacuous.*acceptance=false/)
  const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 60) * 1000 })
  assert.equal(sum.state, 'vacuous')
  assert.equal(sum.summary?.acceptance, false)
  assert.deepEqual(sum.summary?.unexpected_vacuous_tables, ['price_horizon_labels_v2'])
})

test('CR r10 F1 (SPEC 12/23 Appendix): unexpected_vacuous + layer_error MUST NOT reset on manual admin rerun; diff + 503 rerun preserves diff verdict', async () => {
  // 1) `unexpected_vacuous_tables` + `layer_error` -> manual admin rerun (`resumeStopped: true`) MUST NOT reset (noop=1, acceptance stays false)!
  {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'error',
          error_class: 'd1_sql_error',
          complete: true,
          next_cursor: null,
          tables_checked: 89,
          tables_vacuous: 1,
          vacuous_tables: ['price_horizon_labels_v2'],
          unexpected_vacuous_tables: ['price_horizon_labels_v2'],
          expected_empty_tables: [],
          tables_skipped: 1,
          skipped_tables: ['flaky_tbl'],
          skipped_reason_counts: { layer_error: 1 },
          diff_count: 0,
          rows_read: 650_000,
          acceptance: false,
        }), { status: 200 })
      }
      // If Worker mistakenly reset and called controller again, controller would return ok/acceptance=true!
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        tables_vacuous: 0,
        tables_skipped: 0,
        diff_count: 0,
        rows_read: 700_000,
        acceptance: true,
      }), { status: 200 })
    }

    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
      (err: unknown) => err instanceof PgMirrorParityTerminalError,
    )
    assert.equal(calls, 1)

    // Manual admin rerun (`resumeStopped: true`) MUST refuse to reset and return noop=1!
    const adminRerun = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      resumeStopped: true,
      nowSeconds: TEST_TS + 60,
      fetchImpl,
    })
    assert.equal(calls, 1, 'unexpected_vacuous + layer_error must NOT reset or re-invoke controller')
    assert.match(adminRerun, /noop=1/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 70) * 1000 })
    assert.equal(sum.state, 'error')
    assert.equal(sum.summary?.acceptance, false)
    assert.deepEqual(sum.summary?.unexpected_vacuous_tables, ['price_horizon_labels_v2'])
  }

  // 2) `diff` + `rows_read_unavailable` (HTTP 503): retry runs controller, which enforces prior same-day diff
  //    from PG `sv_mirror.parity_runs_v1` and returns `status='diff'` -> Worker finalizes `diff` & `acceptance=false`!
  {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'error',
          error_class: 'rows_read_unavailable',
          complete: false,
          next_cursor: null,
          tables_checked: 1,
          diff_count: 14,
          diff_tables: ['a_tbl'],
          rows_read: 5000,
          acceptance: false,
        }), { status: 503 })
      }
      // On retry after reconcile, controller checks `sv_mirror.parity_runs_v1` and returns terminal `diff`!
      return new Response(JSON.stringify({
        status: 'diff',
        error_class: 'parity_diff_detected',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        tables_with_diff: 1,
        diff_count: 14,
        diff_tables: ['a_tbl'],
        rows_read: 700_000,
        acceptance: false,
      }), { status: 200 })
    }

    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
      (err: unknown) => !(err instanceof PgMirrorParityTerminalError) && /http=503.*rows_read_unavailable/.test(String(err)),
    )
    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS + 30, fetchImpl }),
      (err: unknown) => err instanceof PgMirrorParityTerminalError && /status=diff/.test(String(err)),
    )
    assert.equal(calls, 2)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 40) * 1000 })
    assert.equal(sum.state, 'diff')
    assert.equal(sum.summary?.acceptance, false)
    assert.deepEqual(sum.summary?.diff_tables, ['a_tbl'])
  }
})

test('CR r11 F2 + S2 + S3 + S4 (SPEC 12/23 Appendix #6): 503 preserves unexpected_vacuous_tables; parity_ledger_read_failed 503 retries; segmented diff_count not double-counted; first-table 429 recovers acceptance=true', async () => {
  // 1) S4 (SPEC #6): `unexpected_vacuous_tables` + `rows_read_unavailable` (HTTP 503) in the SAME segment ->
  //    Worker MUST preserve `unexpected_vacuous_tables` across 503 retry so rerun CANNOT become `acceptance=true`!
  {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'error',
          error_class: 'rows_read_unavailable',
          complete: false,
          next_cursor: null,
          tables_checked: 1,
          tables_vacuous: 1,
          unexpected_vacuous_tables: ['price_horizon_labels_v2'],
          diff_count: 0,
          rows_read: 5000,
          acceptance: false,
        }), { status: 503 })
      }
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        tables_vacuous: 0,
        unexpected_vacuous_tables: [],
        diff_count: 0,
        rows_read: 700_000,
        acceptance: true,
      }), { status: 200 })
    }

    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
      (err: unknown) => !(err instanceof PgMirrorParityTerminalError) && /http=503.*rows_read_unavailable/.test(String(err)),
    )
    const rawAfter503 = kv.store.get('pg_mirror:parity:state:daily:2026-12-18')?.value
    assert.ok(rawAfter503)
    const stateAfter503 = JSON.parse(rawAfter503)
    assert.deepEqual(stateAfter503.unexpected_vacuous_tables, ['price_horizon_labels_v2'])

    const retryRes = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS + 30, fetchImpl })
    assert.equal(calls, 2)
    assert.match(retryRes, /status=vacuous.*acceptance=false/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 40) * 1000 })
    assert.equal(sum.state, 'vacuous')
    assert.equal(sum.summary?.acceptance, false)
    assert.deepEqual(sum.summary?.unexpected_vacuous_tables, ['price_horizon_labels_v2'])
  }

  // 2) F2: `parity_ledger_read_failed` (HTTP 503) retries cleanly from original cursor -> acceptance=true!
  {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'error',
          error_class: 'parity_ledger_read_failed',
          complete: false,
          next_cursor: null,
          tables_checked: 91,
          diff_count: 0,
          rows_read: 700_000,
          acceptance: false,
        }), { status: 503 })
      }
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        diff_count: 0,
        rows_read: 700_000,
        acceptance: true,
      }), { status: 200 })
    }
    await assert.rejects(
      () => runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl }),
      (err: unknown) => !(err instanceof PgMirrorParityTerminalError) && /http=503.*parity_ledger_read_failed/.test(String(err)),
    )
    const retryOk = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS + 30, fetchImpl })
    assert.equal(calls, 2)
    assert.match(retryOk, /status=complete.*acceptance=true/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 40) * 1000 })
    assert.equal(sum.state, 'ok')
    assert.equal(sum.summary?.acceptance, true)
  }

  // 3) S2: Segmented run where segment 2 merges prior same-day diff from PG ledger MUST NOT double-count diff_count or tables_with_diff!
  {
    const kv = new MemoryKv()
    const env = makeWorkerEnv(kv)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'partial',
          complete: false,
          next_cursor: 'mid_table',
          tables_checked: 45,
          tables_with_diff: 1,
          diff_count: 30,
          diff_tables: ['a_tbl'],
          rows_read: 300_000,
          acceptance: false,
        }), { status: 200 })
      }
      // Segment 2 has 0 new diffs, so controller merges same-day PG ledger returning `a_tbl` (diff_count=30)!
      return new Response(JSON.stringify({
        status: 'diff',
        error_class: 'parity_diff_detected',
        complete: true,
        next_cursor: null,
        tables_checked: 46,
        tables_with_diff: 1,
        diff_count: 30,
        diff_tables: ['a_tbl'],
        rows_read: 350_000,
        acceptance: false,
      }), { status: 200 })
    }
    await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl })
    await assert.rejects(
      () => runPgMirrorParityTask(env, {
        mode: 'daily',
        runDate: '2026-12-18',
        cursor: 'mid_table',
        segmentIndex: 2,
        fromContinuation: true,
        nowSeconds: TEST_TS + 20,
        fetchImpl,
      }),
      /status=diff.*diff_count=30/,
    )
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 30) * 1000 })
    assert.equal(sum.state, 'diff')
    assert.equal(sum.summary?.diff_count, 30)
    assert.equal(sum.summary?.tables_with_diff, 1)
    assert.deepEqual(sum.summary?.diff_tables, ['a_tbl'])
  }

  // 4) S3: First-table HTTP 429 (`status='rate_limited'`, `next_cursor=null`, `acceptance=false`) ->
  //    continuation succeeds cleanly -> MUST finalize `complete` with `acceptance=true`!
  {
    const kv = new MemoryKv()
    const enqueued: Array<{ msg: any; opts: any }> = []
    const env = makeWorkerEnv(kv, enqueued)
    let calls = 0
    const fetchImpl: typeof fetch = async () => {
      calls += 1
      if (calls === 1) {
        return new Response(JSON.stringify({
          status: 'rate_limited',
          error_class: 'd1_http_429_rate_limited',
          retry_after_sec: 300,
          complete: false,
          next_cursor: null,
          tables_checked: 0,
          diff_count: 0,
          rows_read: 0,
          acceptance: false,
        }), { status: 200 })
      }
      return new Response(JSON.stringify({
        status: 'ok',
        complete: true,
        next_cursor: null,
        tables_checked: 91,
        diff_count: 0,
        rows_read: 700_000,
        acceptance: true,
      }), { status: 200 })
    }
    const r1 = await runPgMirrorParityTask(env, { mode: 'daily', runDate: '2026-12-18', nowSeconds: TEST_TS, fetchImpl })
    assert.match(r1, /status=partial.*error_class=d1_http_429_rate_limited.*delay_sec=300/)
    assert.equal(enqueued.length, 1)
    const r2 = await runPgMirrorParityTask(env, {
      mode: 'daily',
      runDate: '2026-12-18',
      cursor: null,
      segmentIndex: 1,
      fromContinuation: true,
      nowSeconds: TEST_TS + 300,
      fetchImpl,
    })
    assert.equal(calls, 2)
    assert.match(r2, /status=complete.*acceptance=true/)
    const sum = await readPgMirrorParitySummary(kv as unknown as KVNamespace, 'daily', { nowMs: (TEST_TS + 310) * 1000 })
    assert.equal(sum.state, 'ok')
    assert.equal(sum.summary?.acceptance, true)
  }
})
