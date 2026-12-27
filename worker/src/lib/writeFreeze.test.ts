import assert from 'node:assert/strict'
import { performance } from 'node:perf_hooks'
import { test } from 'node:test'
import workerEntrypoint, { app } from '../index'
import { handleScheduledCron } from './cronOrchestrator'
import {
  checkWriteFreeze,
  clearWriteFreezeFlag,
  invalidateWriteFreezeCache,
  parseWriteFreezeRaw,
  WRITE_FREEZE_CACHE_TTL_MS,
  WRITE_FREEZE_ERROR_CODE,
  WRITE_FREEZE_KV_KEY,
} from './writeFreeze'
import type { Bindings, UpdateQueueMsg } from '../types'

function createTrackingDb() {
  const queries: Array<{ sql: string; kind: 'first' | 'all' | 'run' | 'batch' }> = []
  const db = {
    prepare(sql: string) {
      const stmt = {
        bind() {
          return stmt
        },
        async first() {
          queries.push({ sql, kind: 'first' })
          return null
        },
        async all() {
          queries.push({ sql, kind: 'all' })
          return { results: [] }
        },
        async run() {
          queries.push({ sql, kind: 'run' })
          return { success: true, meta: { changes: 1 } }
        },
      }
      return stmt
    },
    async batch() {
      queries.push({ sql: 'BATCH', kind: 'batch' })
      return []
    },
  } as unknown as D1Database
  return { db, queries }
}

function createMockKv(initial: Record<string, string> = {}, options: { throwOnGet?: Error } = {}) {
  const store = new Map<string, string>(Object.entries(initial))
  let getCalls = 0
  let putCalls = 0
  const kv = {
    async get(key: string, type?: string) {
      getCalls += 1
      if (options.throwOnGet && key === WRITE_FREEZE_KV_KEY) {
        throw options.throwOnGet
      }
      const raw = store.get(key)
      if (raw == null) return null
      return type === 'json' ? JSON.parse(raw) : raw
    },
    async put(key: string, value: string) {
      putCalls += 1
      store.set(key, value)
    },
    async delete(key: string) {
      store.delete(key)
    },
  } as unknown as KVNamespace
  return {
    kv,
    store,
    getGetCalls: () => getCalls,
    getPutCalls: () => putCalls,
  }
}

function makeTestEnv(kv: KVNamespace, db: D1Database): Bindings {
  return {
    DB: db,
    DB_CORE: db,
    DB_MARKET: db,
    DB_LEARNING: db,
    DB_RESEARCH: db,
    DB_PAPER: db,
    DB_EXECUTION: db,
    DB_OPS: db,
    KV: kv,
    STOCKVISION_AUTH_TOKEN: 'test-service-token-1019',
    JWT_SECRET: 'test-jwt-secret-1019-padding-bytes-0000',
    CF_VERSION_METADATA: {
      id: 'ver-1019',
      tag: '0123456789abcdef0123456789abcdef01234567',
      timestamp: '2026-12-27T16:00:00Z',
    },
    ENABLE_CLOUDFLARE_CRON: '1',
  } as unknown as Bindings
}

test('parseWriteFreezeRaw aligns with p5_freeze_writes.py JSON and scalar formats', () => {
  assert.equal(parseWriteFreezeRaw(null).frozen, false)
  assert.equal(parseWriteFreezeRaw('').frozen, false)
  assert.equal(parseWriteFreezeRaw('{"frozen":true,"at":"2026-12-27T16:00:00Z"}').frozen, true)
  assert.equal(parseWriteFreezeRaw('{"frozen":true,"at":"2026-12-27T16:00:00Z"}').rawState, 'json_frozen_true')
  assert.equal(parseWriteFreezeRaw('{"frozen":false,"at":"2026-12-27T16:00:00Z"}').frozen, false)
  assert.equal(parseWriteFreezeRaw('{"active":true}').frozen, true)
  assert.equal(parseWriteFreezeRaw('true').frozen, true)
  assert.equal(parseWriteFreezeRaw('1').frozen, true)
  assert.equal(parseWriteFreezeRaw('false').frozen, false)
  assert.equal(parseWriteFreezeRaw('0').frozen, false)

  const malformed = parseWriteFreezeRaw('{not-valid-json')
  assert.equal(malformed.frozen, false)
  assert.equal(malformed.malformed, true)
  assert.equal(malformed.rawState, 'malformed_value')
})

test('checkWriteFreeze uses per-isolate TTL cache and fails open with warning on KV error', async () => {
  invalidateWriteFreezeCache()
  let now = 1_700_000_000_000
  const { kv, getGetCalls } = createMockKv({
    [WRITE_FREEZE_KV_KEY]: JSON.stringify({ frozen: true, at: '2026-12-27T16:00:00Z' }),
  })

  const first = await checkWriteFreeze({ KV: kv }, { nowMs: () => now })
  assert.equal(first.frozen, true)
  assert.equal(first.cacheHit, false)
  assert.equal(getGetCalls(), 1)

  now += 5_000
  const second = await checkWriteFreeze({ KV: kv }, { nowMs: () => now })
  assert.equal(second.frozen, true)
  assert.equal(second.cacheHit, true)
  assert.equal(getGetCalls(), 1)

  now += WRITE_FREEZE_CACHE_TTL_MS
  const third = await checkWriteFreeze({ KV: kv }, { nowMs: () => now })
  assert.equal(third.frozen, true)
  assert.equal(third.cacheHit, false)
  assert.equal(getGetCalls(), 2)

  // Fail-open on KV read failure + structured warning emitted.
  const warnings: string[] = []
  const failing = createMockKv({}, { throwOnGet: new TypeError('kv_network_glitch') })
  const failOpen = await checkWriteFreeze(
    { KV: failing.kv },
    {
      nowMs: () => now,
      logger: { warn: (msg?: unknown) => warnings.push(String(msg ?? '')) },
    },
  )
  assert.equal(failOpen.frozen, false)
  assert.equal(failOpen.rawState, 'kv_error')
  assert.equal(failOpen.kvError, 'TypeError')
  assert.equal(warnings.length, 1)
  assert.match(warnings[0], /write_freeze_kv_read_failed/)
  assert.match(warnings[0], /fail_open_allow_write/)
})

test('Worker Admin API, Queue, and Scheduled entrypoints perform 0 DB writes when write_freeze is ON', async () => {
  invalidateWriteFreezeCache()
  const { db, queries } = createTrackingDb()
  const { kv } = createMockKv({
    [WRITE_FREEZE_KV_KEY]: JSON.stringify({ frozen: true, at: '2026-12-27T16:00:00Z' }),
  })
  const env = makeTestEnv(kv, db)
  const authHeaders = { Authorization: 'Bearer test-service-token-1019' }

  // 1. Worker Admin API write routes -> 503 maintenance_write_freeze, 0 DB writes.
  for (const [method, path] of [
    ['POST', '/api/admin/update'],
    ['POST', '/api/admin/costs/manual'],
    ['POST', '/api/admin/trigger/pipeline'],
    ['PUT', '/api/admin/config'],
    ['POST', '/api/paper/sell'],
  ] as const) {
    const res = await app.request(path, { method, headers: authHeaders }, env)
    assert.equal(res.status, 503, `${method} ${path} must return 503 when frozen`)
    const body = await res.json() as Record<string, any>
    assert.equal(body.ok, false)
    assert.equal(body.error, WRITE_FREEZE_ERROR_CODE)
    assert.equal(body.write_freeze?.active, true)
    assert.equal(res.headers.get('Retry-After'), '60')
  }
  assert.equal(queries.length, 0, 'HTTP write routes must execute 0 DB queries while frozen')

  // 2. Worker Queue consumer -> ack without retry or DB writes.
  const acked: string[] = []
  const retried: string[] = []
  const batch = {
    queue: 'update-queue',
    messages: [
      {
        id: 'msg-1',
        timestamp: new Date(),
        attempts: 1,
        body: { type: 'update_batch', stockIds: [1], triggerTime: '2026-12-27' } as unknown as UpdateQueueMsg,
        ack: () => acked.push('msg-1'),
        retry: () => retried.push('msg-1'),
      },
      {
        id: 'msg-2',
        timestamp: new Date(),
        attempts: 1,
        body: { type: 'active8_callback_settlement', triggerTime: '2026-12-27' } as unknown as UpdateQueueMsg,
        ack: () => acked.push('msg-2'),
        retry: () => retried.push('msg-2'),
      },
    ],
    ackAll() {},
    retryAll() {},
  } as unknown as MessageBatch<UpdateQueueMsg>

  const waitUntilPromises: Promise<unknown>[] = []
  const ctx = {
    waitUntil(p: Promise<unknown>) { waitUntilPromises.push(p) },
    passThroughOnException() {},
  } as unknown as ExecutionContext

  await workerEntrypoint.queue(batch, env, ctx)
  assert.deepEqual(acked, ['msg-1', 'msg-2'])
  assert.deepEqual(retried, [])
  assert.equal(queries.length, 0, 'Queue consumer must execute 0 DB queries while frozen')

  // 3. Worker Scheduled / Cron -> skip cleanly with 0 DB writes & 0 waitUntil tasks.
  const cronEvent = { cron: '*/1 1-5 * * 1-5', scheduledTime: Date.now() } as ScheduledEvent
  await workerEntrypoint.scheduled(cronEvent, env, ctx)
  await handleScheduledCron(cronEvent, env, ctx)
  assert.equal(waitUntilPromises.length, 0, 'Scheduled cron must enqueue 0 background tasks while frozen')
  assert.equal(queries.length, 0, 'Scheduled cron must execute 0 DB queries while frozen')
})

test('Authenticated status endpoint reports live write_freeze state and unfreeze allowlist works while frozen', async () => {
  invalidateWriteFreezeCache()
  const { db, queries } = createTrackingDb()
  const { kv } = createMockKv({
    [WRITE_FREEZE_KV_KEY]: JSON.stringify({ frozen: true, at: '2026-12-27T16:00:00Z' }),
  })
  const env = makeTestEnv(kv, db)

  // Unauthenticated status call MUST fail with 401 (no public leak).
  const unauthRes = await app.request('/api/admin/trigger-health', { method: 'GET' }, env)
  assert.equal(unauthRes.status, 401)

  // Authenticated status call returns exact write_freeze fields + p5 write_freeze_active.
  const authHeaders = { Authorization: 'Bearer test-service-token-1019' }
  const statusRes = await app.request('/api/admin/trigger-health', { method: 'GET', headers: authHeaders }, env)
  assert.equal(statusRes.status, 200)
  const statusBody = await statusRes.json() as Record<string, any>
  assert.equal(statusBody.ok, true)
  assert.equal(statusBody.write_freeze_active, true)
  assert.equal(statusBody.write_freeze.key, WRITE_FREEZE_KV_KEY)
  assert.equal(statusBody.write_freeze.active, true)
  assert.equal(statusBody.write_freeze.frozen, true)
  assert.equal(statusBody.write_freeze.raw_state, 'json_frozen_true')
  assert.equal(statusBody.write_freeze.git_sha, '0123456789abcdef0123456789abcdef01234567')
  assert.ok(typeof statusBody.write_freeze.service_version === 'string' && statusBody.write_freeze.service_version.length > 0)
  assert.ok(typeof statusBody.write_freeze.checked_at_utc === 'string' && statusBody.write_freeze.checked_at_utc.endsWith('Z'))
  assert.equal(statusBody.write_freeze.kv_error, null)
  assert.equal(queries.length, 0)

  // Unauthenticated unfreeze MUST fail with 401.
  const unauthUnfreeze = await app.request('/api/admin/maintenance/write-freeze/unfreeze', { method: 'POST' }, env)
  assert.equal(unauthUnfreeze.status, 401)

  // Authenticated unfreeze MUST succeed even while frozen (hardcoded allowlist).
  const unfreezeRes = await app.request(
    '/api/admin/maintenance/write-freeze/unfreeze',
    { method: 'POST', headers: authHeaders },
    env,
  )
  assert.equal(unfreezeRes.status, 200)
  const unfreezeBody = await unfreezeRes.json() as Record<string, any>
  assert.equal(unfreezeBody.ok, true)
  assert.equal(unfreezeBody.frozen, false)
  assert.equal(unfreezeBody.key, WRITE_FREEZE_KV_KEY)

  // Status immediately reflects unfrozen state.
  const afterRes = await app.request('/api/admin/trigger-health', { method: 'GET', headers: authHeaders }, env)
  assert.equal(afterRes.status, 200)
  const afterBody = await afterRes.json() as Record<string, any>
  assert.equal(afterBody.write_freeze_active, false)
  assert.equal(afterBody.write_freeze.frozen, false)
  assert.equal(afterBody.write_freeze.raw_state, 'json_frozen_false')
})

test('KV read failure allows writes (fail-open) and absent flag leaves intraday sell/stop-loss unaffected', async () => {
  invalidateWriteFreezeCache()
  const { db } = createTrackingDb()
  const failing = createMockKv({}, { throwOnGet: new Error('kv_outage') })
  const failEnv = makeTestEnv(failing.kv, db)
  const authHeaders = { Authorization: 'Bearer test-service-token-1019', 'Content-Type': 'application/json' }

  // KV outage must NOT return 503 maintenance_write_freeze on a write endpoint.
  const resFailOpen = await app.request(
    '/api/paper/sell',
    { method: 'POST', headers: authHeaders, body: JSON.stringify({}) },
    failEnv,
  )
  assert.notEqual(resFailOpen.status, 503)

  // Absent flag: sell/stop-loss endpoint passes write-freeze middleware normally (reaches paper route handler, not 503).
  const absentKv = createMockKv({})
  const normalEnv = makeTestEnv(absentKv.kv, db)
  const resNormal = await app.request(
    '/api/paper/sell',
    { method: 'POST', headers: authHeaders, body: JSON.stringify({}) },
    normalEnv,
  )
  assert.notEqual(resNormal.status, 503)
  assert.ok([400, 409].includes(resNormal.status), `Expected route-level 400/409 from paper/sell, got ${resNormal.status}`)
  assert.equal(absentKv.getGetCalls(), 1)

  // Benchmark cached overhead when flag is absent (5,000 calls, 0 additional KV hits).
  const iterations = 5_000
  const start = performance.now()
  for (let i = 0; i < iterations; i += 1) {
    const s = await checkWriteFreeze(normalEnv)
    if (s.frozen) throw new Error('unexpected frozen')
  }
  const elapsedMs = performance.now() - start
  const avgUs = (elapsedMs * 1000) / iterations
  assert.equal(absentKv.getGetCalls(), 1, 'Cached checks must NOT re-hit KV within TTL')
  assert.ok(avgUs < 200, `Cached write-freeze lookup too slow: ${avgUs.toFixed(2)} us/call`)
})

test('clearWriteFreezeFlag throws when KV binding is missing', async () => {
  await assert.rejects(() => clearWriteFreezeFlag({}), /kv_binding_missing/)
})
