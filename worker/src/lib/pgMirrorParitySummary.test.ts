import test from 'node:test'
import assert from 'node:assert/strict'
import {
  PG_MIRROR_PARITY_DAILY_FRESHNESS_MS,
  PG_MIRROR_PARITY_DAILY_TTL_SECONDS,
  PG_MIRROR_PARITY_MAX_DIFF_TABLES,
  PG_MIRROR_PARITY_SUMMARY_DAILY_KEY,
  PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION,
  PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY,
  PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS,
  PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS,
  buildPgMirrorParitySummary,
  parsePgMirrorParitySummary,
  pgMirrorParitySummaryKey,
  readPgMirrorParitySummary,
  runPgMirrorParitySegmentsWithSummary,
  writePgMirrorParitySummary,
} from './pgMirrorParitySummary'
import { buildSchedulerAlertDedupKey } from './schedulerRunLogger'

class MemoryKv {
  readonly store = new Map<string, { value: string; ttl?: number }>()
  failPut = false
  failGet = false

  async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
    if (this.failPut) throw new Error('kv_put_boom_secret_token_xyz')
    this.store.set(key, { value, ttl: options?.expirationTtl })
  }

  async get(key: string): Promise<string | null> {
    if (this.failGet) throw new Error('kv_get_boom')
    return this.store.get(key)?.value ?? null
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

test('F5: ok, diff, error, and timeout outcomes all write allowlisted v1 JSON to KV', async () => {
  const kv = new MemoryKv()
  const nowMs = Date.parse('2026-12-26T00:35:00.000Z') // 2026-12-26 08:35 TW

  // 1. ok
  const resOk = await runPgMirrorParitySegmentsWithSummary({
    kv,
    mode: 'daily',
    runId: 'parity-daily-ok1',
    runDate: '2026-12-26',
    nowMs: () => nowMs,
    callSegment: async () => ({
      statusCode: 200,
      ok: true,
      parsed: {
        status: 'ok',
        error_class: null,
        tables_checked: 145,
        tables_skipped: 0,
        tables_with_diff: 0,
        diff_count: 0,
        reconcile_enqueued: 0,
        rows_read: 12345,
        complete: true,
      },
    }),
  })
  assert.equal(resOk.summary.status, 'ok')
  assert.equal(resOk.summary.error_class, null)
  const storedDaily = kv.store.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY)
  assert.ok(storedDaily)
  assert.equal(storedDaily.ttl, PG_MIRROR_PARITY_DAILY_TTL_SECONDS)
  const parsedDaily = JSON.parse(storedDaily.value)
  assert.equal(parsedDaily.schema_version, PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION)
  assert.equal(parsedDaily.tables_checked, 145)
  assert.equal(parsedDaily.rows_read, 12345)

  // 2. diff (weekly)
  const resDiff = await runPgMirrorParitySegmentsWithSummary({
    kv,
    mode: 'weekly',
    runId: 'parity-weekly-diff1',
    runDate: '2026-12-26',
    nowMs: () => nowMs,
    callSegment: async () => ({
      statusCode: 200,
      ok: true,
      parsed: {
        status: 'diff',
        error_class: 'parity_diff_detected',
        tables_checked: 145,
        tables_skipped: 0,
        tables_with_diff: 1,
        diff_count: 1,
        reconcile_enqueued: 1,
        rows_read: 55000,
        diff_tables: ['predictions'],
        weekly_diff_direction: 'pg_extra',
        complete: true,
      },
    }),
  })
  assert.equal(resDiff.summary.status, 'diff')
  assert.deepEqual(resDiff.summary.diff_tables, ['predictions'])
  assert.equal(resDiff.summary.weekly_diff_direction, 'pg_extra')
  assert.equal(kv.store.get(PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY)?.ttl, PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS)

  // 3. HTTP error
  const resErr = await runPgMirrorParitySegmentsWithSummary({
    kv,
    mode: 'daily',
    runId: 'parity-daily-http502',
    runDate: '2026-12-26',
    nowMs: () => nowMs,
    callSegment: async () => ({ statusCode: 502, ok: false, parsed: null }),
  })
  assert.equal(resErr.summary.status, 'error')
  assert.equal(resErr.summary.error_class, 'http_502')
  assert.equal(JSON.parse(kv.store.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY)!.value).error_class, 'http_502')

  // 4. Timeout
  const resTimeout = await runPgMirrorParitySegmentsWithSummary({
    kv,
    mode: 'daily',
    runId: 'parity-daily-timeout',
    runDate: '2026-12-26',
    nowMs: () => nowMs,
    callSegment: async () => {
      const err = new Error('The operation was aborted due to timeout')
      err.name = 'TimeoutError'
      throw err
    },
  })
  assert.equal(resTimeout.summary.status, 'error')
  assert.equal(resTimeout.summary.error_class, 'timeout')
  assert.equal(JSON.parse(kv.store.get(PG_MIRROR_PARITY_SUMMARY_DAILY_KEY)!.value).error_class, 'timeout')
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

test('F5: fail-closed reader returns unknown on missing, corrupt, wrong schema, bad status, or stale entry', async () => {
  const kv = new MemoryKv()
  const baseMs = Date.parse('2026-12-26T00:00:00.000Z')

  // Missing
  assert.equal((await readPgMirrorParitySummary(kv, 'daily', { nowMs: baseMs })).state, 'unknown')
  // Corrupt JSON
  assert.equal(parsePgMirrorParitySummary('{not-json', 'daily', { nowMs: baseMs }).state, 'unknown')
  // Wrong schema_version
  const valid = buildPgMirrorParitySummary({
    mode: 'daily',
    run_id: 'r1',
    run_date: '2026-12-26',
    finished_at: new Date(baseMs).toISOString(),
    status: 'ok',
  })
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify({ ...valid, schema_version: 2 }), 'daily', { nowMs: baseMs }).state,
    'unknown',
  )
  // Invalid status
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify({ ...valid, status: 'bogus' }), 'daily', { nowMs: baseMs }).state,
    'unknown',
  )
  // Fresh daily (25h59m) -> ok; stale daily (26h01m) -> unknown
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify(valid), 'daily', {
      nowMs: baseMs + PG_MIRROR_PARITY_DAILY_FRESHNESS_MS - 60_000,
    }).state,
    'ok',
  )
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify(valid), 'daily', {
      nowMs: baseMs + PG_MIRROR_PARITY_DAILY_FRESHNESS_MS + 60_000,
    }).state,
    'unknown',
  )
  // Weekly freshness (7d+6h)
  const validWeekly = buildPgMirrorParitySummary({
    mode: 'weekly',
    run_id: 'w1',
    run_date: '2026-12-26',
    finished_at: new Date(baseMs).toISOString(),
    status: 'diff',
    error_class: 'parity_diff_detected',
  })
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify(validWeekly), 'weekly', {
      nowMs: baseMs + PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS - 60_000,
    }).state,
    'diff',
  )
  assert.equal(
    parsePgMirrorParitySummary(JSON.stringify(validWeekly), 'weekly', {
      nowMs: baseMs + PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS + 60_000,
    }).state,
    'unknown',
  )
})

test('F4: segmented continuation loops cursor -> next_cursor -> complete and aggregates counts', async () => {
  const kv = new MemoryKv()
  const seenCursors: Array<string | undefined> = []
  const res = await runPgMirrorParitySegmentsWithSummary({
    kv,
    mode: 'daily',
    runId: 'parity-seg-1',
    runDate: '2026-12-26',
    timeBudgetSecPerSegment: 40,
    callSegment: async (payload, idx) => {
      seenCursors.push(payload.cursor as string | undefined)
      if (idx === 0) {
        return {
          statusCode: 200,
          ok: true,
          parsed: {
            status: 'ok',
            tables_checked: 50,
            tables_skipped: 1,
            rows_read: 4000,
            complete: false,
            next_cursor: 'meta_shadow_decisions',
          },
        }
      }
      if (idx === 1) {
        return {
          statusCode: 200,
          ok: true,
          parsed: {
            status: 'diff',
            error_class: 'parity_diff_detected',
            tables_checked: 50,
            tables_with_diff: 1,
            diff_count: 2,
            reconcile_enqueued: 2,
            rows_read: 6000,
            diff_tables: ['predictions'],
            complete: false,
            next_cursor: 'predictions',
          },
        }
      }
      return {
        statusCode: 200,
        ok: true,
        parsed: {
          status: 'ok',
          tables_checked: 45,
          rows_read: 3000,
          complete: true,
          next_cursor: null,
        },
      }
    },
  })

  assert.deepEqual(seenCursors, [undefined, 'meta_shadow_decisions', 'predictions'])
  assert.equal(res.segmentsExecuted, 3)
  assert.equal(res.complete, true)
  assert.equal(res.summary.status, 'diff')
  assert.equal(res.summary.tables_checked, 145)
  assert.equal(res.summary.tables_skipped, 1)
  assert.equal(res.summary.tables_with_diff, 1)
  assert.equal(res.summary.diff_count, 2)
  assert.equal(res.summary.rows_read, 13000)
  assert.deepEqual(res.summary.diff_tables, ['predictions'])
})

test('F4: scheduler alert dedup key separates pg-mirror-parity daily and weekly on Saturday', () => {
  const dailyKey = buildSchedulerAlertDedupKey('pg-mirror-parity', '2026-12-26', {
    scopeOnlyEnv: false,
    isCritical: false,
    error: 'failed: pg-mirror-parity mode=daily trigger_id=t1 status=diff error_class=parity_diff_detected',
  })
  const weeklyKey = buildSchedulerAlertDedupKey('pg-mirror-parity', '2026-12-26', {
    scopeOnlyEnv: false,
    isCritical: false,
    error: 'failed: pg-mirror-parity mode=weekly trigger_id=t2 status=diff error_class=parity_diff_detected',
  })
  assert.equal(dailyKey, 'cron:alert:pg-mirror-parity:daily:2026-12-26')
  assert.equal(weeklyKey, 'cron:alert:pg-mirror-parity:weekly:2026-12-26')
  assert.notEqual(dailyKey, weeklyKey)

  // Unrelated tasks retain legacy dedup key format
  const otherKey = buildSchedulerAlertDedupKey('pg-mirror-catchup', '2026-12-26', {
    scopeOnlyEnv: false,
    isCritical: false,
    summary: 'failed',
  })
  assert.equal(otherKey, 'cron:alert:pg-mirror-catchup:2026-12-26')
})
