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
  WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_MS,
  WRITE_FREEZE_ERROR_CODE,
  WRITE_FREEZE_KV_KEY,
  WRITE_FREEZE_STALE_HOLD_MAX_MS,
} from './writeFreeze'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { signJWT } from './auth'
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
  let writeFreezeGetCalls = 0
  let putCalls = 0
  const kv = {
    async get(key: string, type?: string) {
      getCalls += 1
      if (key === WRITE_FREEZE_KV_KEY) writeFreezeGetCalls += 1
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
    getWriteFreezeGetCalls: () => writeFreezeGetCalls,
    getPutCalls: () => putCalls,
  }
}

function makeTestEnv(kv: KVNamespace, db: D1Database): Bindings {
  return {
    DB: db,
    CORE_DB: db,
    MARKET_DB: db,
    LEARNING_DB: db,
    RESEARCH_DB: db,
    PAPER_DB: db,
    EXECUTION_DB: db,
    OPS_DB: db,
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

  // 2. Worker Queue consumer -> defer every message via retry({ delaySeconds: 3600 }) with 0 acks and 0 DB writes (SPEC §8.5).
  const queueWarnings: string[] = []
  const origWarn = console.warn
  console.warn = (...args: unknown[]) => { queueWarnings.push(args.map(String).join(' ')) }
  const acked: string[] = []
  const retried: Array<{ id: string; options?: { delaySeconds?: number } }> = []
  const batch = {
    queue: 'update-queue',
    messages: [
      {
        id: 'msg-1',
        timestamp: new Date(),
        attempts: 1,
        body: { type: 'update_batch', stockIds: [1], triggerTime: '2026-12-27' } as unknown as UpdateQueueMsg,
        ack: () => acked.push('msg-1'),
        retry: (options?: { delaySeconds?: number }) => retried.push({ id: 'msg-1', options }),
      },
      {
        id: 'msg-2',
        timestamp: new Date(),
        attempts: 2,
        body: { type: 'active8_callback_settlement', triggerTime: '2026-12-27' } as unknown as UpdateQueueMsg,
        ack: () => acked.push('msg-2'),
        retry: (options?: { delaySeconds?: number }) => retried.push({ id: 'msg-2', options }),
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

  try {
    await workerEntrypoint.queue(batch, env, ctx)
  } finally {
    console.warn = origWarn
  }
  assert.deepEqual(acked, [], 'Frozen queue consumer must call ack() 0 times')
  assert.deepEqual(retried, [
    { id: 'msg-1', options: { delaySeconds: 3600 } },
    { id: 'msg-2', options: { delaySeconds: 3600 } },
  ], 'Frozen queue consumer must defer every message in the batch with retry({ delaySeconds: 3600 })')
  assert.equal(queries.length, 0, 'Queue consumer must execute 0 DB queries while frozen')
  const deferredLog = queueWarnings
    .map((line) => { try { return JSON.parse(line) } catch { return null } })
    .find((entry) => entry?.event === 'write_freeze_queue_deferred')
  assert.ok(deferredLog, 'Queue defer must log structured write_freeze_queue_deferred payload')
  assert.equal(deferredLog.delay_seconds, 3600)
  assert.equal(deferredLog.batch_size, 2)
  assert.deepEqual(deferredLog.messages, [
    { id: 'msg-1', attempts: 1, body: { type: 'update_batch', stockIds: [1], triggerTime: '2026-12-27' } },
    { id: 'msg-2', attempts: 2, body: { type: 'active8_callback_settlement', triggerTime: '2026-12-27' } },
  ])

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
  // Seed trading:config with required swing exit fields so the route reaches parameter validation (400) even during TW trading hours (09:00-13:25).
  const validTradingConfig = {
    ...DEFAULT_TRADING_CONFIG,
    exit: {
      ...DEFAULT_TRADING_CONFIG.exit,
      swingHardStopPct: -0.08,
      swingMaxHoldSessions: 20,
    },
  }
  const absentKv = createMockKv({ 'trading:config': JSON.stringify(validTradingConfig) })
  const normalEnv = makeTestEnv(absentKv.kv, db)
  const resNormal = await app.request(
    '/api/paper/sell',
    { method: 'POST', headers: authHeaders, body: JSON.stringify({}) },
    normalEnv,
  )
  assert.notEqual(resNormal.status, 503)
  assert.ok([400, 409].includes(resNormal.status), `Expected route-level 400/409 from paper/sell, got ${resNormal.status}`)
  assert.equal(absentKv.getWriteFreezeGetCalls(), 1)

  // Benchmark cached overhead when flag is absent (5,000 calls, 0 additional KV hits).
  const iterations = 5_000
  const start = performance.now()
  for (let i = 0; i < iterations; i += 1) {
    const s = await checkWriteFreeze(normalEnv)
    if (s.frozen) throw new Error('unexpected frozen')
  }
  const elapsedMs = performance.now() - start
  const avgUs = (elapsedMs * 1000) / iterations
  assert.equal(absentKv.getWriteFreezeGetCalls(), 1, 'Cached checks must NOT re-hit KV within TTL')
  assert.ok(avgUs < 200, `Cached write-freeze lookup too slow: ${avgUs.toFixed(2)} us/call`)
})

test('clearWriteFreezeFlag throws when KV binding is missing', async () => {
  await assert.rejects(() => clearWriteFreezeFlag({}), /kv_binding_missing/)
})

test('Cached flag plus the 60 s KV edge cache expires inside the 120 s propagation wait', () => {
  assert.ok(WRITE_FREEZE_CACHE_TTL_MS + 60_000 <= 90_000)
})

test('SA #2 & #3: KV outage after reading frozen holds freeze up to 6h, throttles Discord to 30m, expires after 6h, and exposes status fields', async () => {
  invalidateWriteFreezeCache()
  const baseNow = Date.now()
  let now = baseNow
  let failKv = false
  const kv = {
    async get(key: string) {
      if (key !== WRITE_FREEZE_KV_KEY) return null
      if (failKv) throw new TypeError('kv_backend_down')
      return JSON.stringify({ frozen: true, at: '2026-12-28T00:00:00Z' })
    },
    async put() {},
    async delete() {},
  } as unknown as KVNamespace
  const alerts: string[] = []
  const warnings: string[] = []
  const env = {
    ...makeTestEnv(kv, createTrackingDb().db),
    DISCORD_WEBHOOK_URL: 'https://discord.example.test/webhook',
  } as Bindings

  // 0. Never-frozen KV failure fails open with NO Discord alert.
  const neverFrozenKv = createMockKv({}, { throwOnGet: new Error('routine_jitter') }).kv
  const routineFail = await checkWriteFreeze(
    { KV: neverFrozenKv, DISCORD_WEBHOOK_URL: 'https://discord.example.test/webhook' },
    {
      nowMs: () => now,
      logger: { warn: () => {} },
      sendDiscordAlert: (_url, msg) => { alerts.push(msg) },
    },
  )
  assert.equal(routineFail.frozen, false)
  assert.equal(routineFail.lastSuccessfulReadAtUtc, null)
  assert.equal(routineFail.lastError, 'Error')
  assert.equal(alerts.length, 0, 'Routine KV outage without prior freeze must NOT send Discord')

  // 1. Successful read observes frozen=true.
  const initial = await checkWriteFreeze(env, {
    nowMs: () => now,
    logger: { warn: (m) => warnings.push(String(m)) },
    sendDiscordAlert: (_url, msg) => { alerts.push(msg) },
  })
  assert.equal(initial.frozen, true)
  const lastOkUtc = initial.lastSuccessfulReadAtUtc
  assert.ok(lastOkUtc && lastOkUtc.endsWith('Z'))
  assert.equal(initial.lastError, null)

  // 2. KV fails after cache expiry (within 6h) -> MUST hold freeze and send 1 Discord alert.
  failKv = true
  now += WRITE_FREEZE_CACHE_TTL_MS + 1_000
  const held1 = await checkWriteFreeze(env, {
    nowMs: () => now,
    logger: { warn: (m) => warnings.push(String(m)) },
    sendDiscordAlert: (_url, msg) => { alerts.push(msg) },
  })
  assert.equal(held1.frozen, true)
  assert.equal(held1.rawState, 'kv_error_hold_freeze')
  assert.equal(held1.staleFreezeHeld, true)
  assert.equal(held1.lastSuccessfulReadAtUtc, lastOkUtc)
  assert.equal(held1.lastError, 'TypeError')
  assert.ok(held1.lastErrorAtUtc?.endsWith('Z'))
  assert.equal(alerts.length, 1)

  // 3. Another KV failure 10 min later (< 30 min cooldown) -> still frozen, NO 2nd Discord alert.
  now += 10 * 60_000
  const held2 = await checkWriteFreeze(env, {
    nowMs: () => now,
    logger: { warn: (m) => warnings.push(String(m)) },
    sendDiscordAlert: (_url, msg) => { alerts.push(msg) },
  })
  assert.equal(held2.frozen, true)
  assert.equal(alerts.length, 1, 'Discord alerts must be capped to 1 per 30 minutes per service')

  // 4. After 30 min cooldown (still <= 6h) -> still frozen, sends 2nd Discord alert.
  now += WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_MS
  const held3 = await checkWriteFreeze(env, {
    nowMs: () => now,
    logger: { warn: (m) => warnings.push(String(m)) },
    sendDiscordAlert: (_url, msg) => { alerts.push(msg) },
  })
  assert.equal(held3.frozen, true)
  assert.equal(alerts.length, 2)

  // 5. Status endpoint reports last_successful_read_at_utc & last_error while holding freeze (without firing real network fetch).
  const statusEnv = { ...env, DISCORD_WEBHOOK_URL: undefined } as Bindings
  const statusRes = await app.request(
    '/api/admin/trigger-health',
    { method: 'GET', headers: { Authorization: 'Bearer test-service-token-1019' } },
    statusEnv,
  )
  assert.equal(statusRes.status, 200)
  const statusBody = await statusRes.json() as Record<string, any>
  assert.equal(statusBody.write_freeze.last_successful_read_at_utc, lastOkUtc)
  assert.equal(statusBody.write_freeze.last_error, 'TypeError')
  assert.ok(typeof statusBody.write_freeze.last_error_at_utc === 'string')

  // 6. Past 6h cap -> recovers to writable (frozen=false) and emits expiry Discord alert.
  now = baseNow + WRITE_FREEZE_STALE_HOLD_MAX_MS + 60_000
  const expired = await checkWriteFreeze(env, {
    nowMs: () => now,
    logger: { warn: (m) => warnings.push(String(m)) },
    sendDiscordAlert: (_url, msg) => { alerts.push(msg) },
  })
  assert.equal(expired.frozen, false)
  assert.equal(expired.rawState, 'kv_error_freeze_hold_expired')
  assert.equal(expired.staleFreezeHeld, false)
  assert.equal(alerts.length, 3)
  assert.match(alerts[2], /6 小時/)
})

test('SA #5: Home and Holdings pages stay readable with stale data + maintenance marker and 0 DB writes when frozen', async () => {
  invalidateWriteFreezeCache()
  const writeAttempts: string[] = []
  const db = {
    prepare(sql: string) {
      if (/^\s*(INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP)\b/i.test(sql)) {
        writeAttempts.push(sql)
      }
      const stmt = {
        bind() { return stmt },
        async first() {
          if (/FROM paper_accounts/i.test(sql)) {
            return { id: 1, cash: 500000, initial_cash: 1000000 }
          }
          if (/FROM paper_settlements/i.test(sql)) {
            return { unsettled_buy_amount: 0, unsettled_sell_amount: 0, invalid_amount_rows: 0 }
          }
          if (/FROM market_risk/i.test(sql)) {
            return { date: '2026-12-24', risk_level: 'low', twii_close: 23000, twii_ma20: 22800, twii_bias: 0.88 }
          }
          if (/SELECT COUNT\(\*\) as cnt FROM daily_recommendations/i.test(sql)) {
            return { cnt: 0 }
          }
          if (/SELECT date FROM daily_recommendations/i.test(sql)) {
            return { date: '2026-12-24' }
          }
          return null
        },
        async all() {
          if (/FROM paper_positions/i.test(sql)) {
            return {
              success: true,
              results: [{
                symbol: '2330',
                name: '台積電',
                shares: 1000,
                avg_cost: 1000,
                entry_price: 1000,
                entry_date: '2026-12-20',
                tp1_price: null,
                tp2_price: null,
                tp1_hit: 0,
                initial_stop: 950,
                trailing_stop: 960,
                trade_lifecycle_json: null,
              }],
            }
          }
          if (/FROM canonical_market_index_daily/i.test(sql)) {
            return { success: true, results: [{ date: '2026-12-24', close: 23000 }] }
          }
          return { success: true, results: [] }
        },
        async run() {
          writeAttempts.push(`RUN:${sql}`)
          return { success: true, meta: { changes: 0 } }
        },
      }
      return stmt
    },
    async batch() {
      writeAttempts.push('BATCH')
      return []
    },
  } as unknown as D1Database

  const { kv } = createMockKv({
    [WRITE_FREEZE_KV_KEY]: JSON.stringify({ frozen: true, at: '2026-12-28T00:00:00Z' }),
    'trading:config': JSON.stringify({
      ...DEFAULT_TRADING_CONFIG,
      exit: {
        ...DEFAULT_TRADING_CONFIG.exit,
        swingHardStopPct: -0.07,
        swingMaxHoldSessions: 10,
      },
    }),
    // Stale official restriction refresh status (would normally trigger refresh + D1 write).
    'market:trading_restrictions:refresh_status': JSON.stringify({
      status: 'success',
      trade_date: '2026-12-20',
      checked_at: '2026-12-20T00:00:00Z',
    }),
    'market_regime_state:date:2026-12-24': JSON.stringify({
      schema_version: 'market-regime-state-v1',
      label: 'bull_market',
      raw_label: 'bull_market',
      family: 'bull',
      run_date: '2026-12-24',
      computed_at: '2026-12-24T06:00:00Z',
      pushed_at: '2026-12-24T06:05:00Z',
      source: 'hmm',
      regime_index: 0,
      hmm_state: 0,
      label_zh: '多頭',
      regime_surface: {},
      consensus_threshold: 0.5,
      weight_multipliers: {},
      regime_evidence: {},
      transition_guard: {},
      monitors: {},
      downstream_contract: {
        primary_kv_key: 'market_regime_state',
        legacy_mirror_keys: ['ml:regime', 'ml:regime:meta'],
        read_policy: 'market_regime_state_first_legacy_fallback',
      },
    }),
  })
  const env = makeTestEnv(kv, db)
  const authHeaders = { Authorization: 'Bearer test-service-token-1019' }

  // 1. Holdings page (GET /api/paper/positions): returns 200 with existing holding + 維護中 marker.
  const posRes = await app.request('/api/paper/positions', { method: 'GET', headers: authHeaders }, env)
  assert.equal(posRes.status, 200)
  assert.equal(posRes.headers.get('X-Write-Freeze'), '1')
  const posBody = await posRes.json() as Record<string, any>
  assert.equal(posBody.status, 'success')
  assert.equal(posBody.positions.length, 1)
  assert.equal(posBody.positions[0].symbol, '2330')
  assert.equal(posBody.maintenance?.active, true)
  assert.equal(posBody.maintenance?.label, '維護中')

  // 2. Home page (GET /api/market/risk & GET /api/recommendations/daily?view=card): return 200 + stale data + 維護中 marker.
  const riskRes = await app.request('/api/market/risk', { method: 'GET' }, env)
  assert.equal(riskRes.status, 200)
  assert.equal(riskRes.headers.get('X-Write-Freeze'), '1')
  const riskBody = await riskRes.json() as Record<string, any>
  assert.equal(riskBody.maintenance?.active, true)
  assert.equal(riskBody.maintenance?.label, '維護中')

  const userJwt = await signJWT(
    { sub: '1', email: 'viewer@example.test', role: 'user', name: 'Viewer', exp: Math.floor(Date.now() / 1000) + 3600 },
    'test-jwt-secret-1019-padding-bytes-0000',
  )
  const recRes = await app.request(
    '/api/recommendations/daily?view=card',
    { method: 'GET', headers: { Authorization: `Bearer ${userJwt}` } },
    env,
  )
  assert.equal(recRes.status, 200)
  assert.equal(recRes.headers.get('X-Write-Freeze'), '1')
  const recBody = await recRes.json() as Record<string, any>
  assert.equal(recBody.date, '2026-12-24')
  assert.equal(recBody.is_stale, true)
  assert.equal(recBody.maintenance?.active, true)
  assert.equal(recBody.maintenance?.label, '維護中')

  assert.deepEqual(writeAttempts, [], 'Home/Holdings reads must perform 0 D1 writes while frozen')
})

test('SA #2: an unreadable flag value holds a freeze already seen, and still fails open when no freeze was seen', async () => {
  for (const bad of ['{frozen: true}', '{"frozen":"true"}', '{"frozen":1}', '[]', 'null', 'nope']) {
    invalidateWriteFreezeCache()
    let value = '{"frozen":true}'
    let now = 1_000_000_000_000
    const kv = { async get() { return value } } as unknown as KVNamespace
    const read = () => checkWriteFreeze({ KV: kv }, { nowMs: () => now, logger: { warn() {} } })
    assert.equal((await read()).frozen, true)
    value = bad
    now += WRITE_FREEZE_CACHE_TTL_MS + 1
    const held = await read()
    assert.equal(held.frozen, true, bad)
    assert.equal(held.staleFreezeHeld, true, bad)
    value = '{"frozen":false}'
    now += WRITE_FREEZE_CACHE_TTL_MS + 1
    assert.equal((await read()).frozen, false)
    value = bad
    now += WRITE_FREEZE_CACHE_TTL_MS + 1
    assert.equal((await read()).frozen, false, `${bad} after an unfreeze must not re-freeze`)
  }
})

test('SA #3: a slow Discord post never delays the status endpoint, the queue or a request', async () => {
  const realNow = Date.now
  const realFetch = globalThis.fetch
  for (const entry of ['status', 'queue', 'request'] as const) {
    invalidateWriteFreezeCache()
    let fail = false
    const kv = {
      async get(key: string) {
        if (key !== WRITE_FREEZE_KV_KEY) return null
        if (fail) throw new Error('kv_down')
        return '{"frozen":true}'
      },
      async put() {},
    } as unknown as KVNamespace
    const env = { ...makeTestEnv(kv, createTrackingDb().db), DISCORD_WEBHOOK_URL: 'https://discord.example.test/webhook' } as Bindings
    const background: Promise<unknown>[] = []
    const ctx = { waitUntil: (p: Promise<unknown>) => { background.push(p) }, passThroughOnException() {}, props: {} } as any
    const init = { headers: { Authorization: 'Bearer test-service-token-1019' } }
    let release = () => {}
    let posts = 0
    try {
      await checkWriteFreeze(env)
      fail = true
      Date.now = () => realNow() + WRITE_FREEZE_CACHE_TTL_MS + 1_000
      globalThis.fetch = (async () => {
        posts += 1
        await new Promise<void>((resolve) => { release = resolve })
        return new Response('')
      }) as typeof fetch
      const work: Promise<unknown> = entry === 'status'
        ? Promise.resolve(app.request('/api/admin/trigger-health', init, env, ctx))
        : entry === 'queue'
          ? workerEntrypoint.queue({ queue: 'q', messages: [] } as unknown as MessageBatch<UpdateQueueMsg>, env, ctx)
          : Promise.resolve(app.request('/api/paper/buy', { ...init, method: 'POST' }, env, ctx))
      const outcome = await Promise.race([work.then(() => 'done'), new Promise((resolve) => setTimeout(() => resolve('blocked'), 1_000))])
      assert.equal(outcome, 'done', entry)
      assert.equal(posts, 1, entry)
    } finally {
      release()
      Date.now = realNow
      await Promise.allSettled(background)
      globalThis.fetch = realFetch
    }
  }
})

test('Without the flag, home and holdings responses carry no maintenance field or X-Write-Freeze header', async () => {
  invalidateWriteFreezeCache()
  const statement = {
    bind() { return statement },
    async first() { return { id: 1, cash: 1, initial_cash: 1 } },
    async all() { return { success: true, results: [] } },
    async run() { return { success: true, meta: { changes: 0 } } },
  }
  const db = { prepare: () => statement, async batch() { return [] } } as unknown as D1Database
  const env = makeTestEnv(createMockKv({}).kv, db)
  for (const path of [
    '/api/paper/account', '/api/paper/positions', '/api/paper/portfolio-risk', '/api/paper/account-risk-state',
    '/api/paper/bar-health', '/api/paper/drawdown-check', '/api/market/risk', '/api/recommendations/daily?view=card',
  ]) {
    const res = await app.request(path, { headers: { Authorization: 'Bearer test-service-token-1019' } }, env)
    assert.equal(res.headers.get('X-Write-Freeze'), null, path)
    assert.equal('maintenance' in (await res.json() as object), false, path)
  }
})

test('SPEC §8.5 queue write-freeze: multi-message batch defers on active freeze & KV unreadable hold, and processes normally when unfrozen', async () => {
  const realNow = Date.now
  const origWarn = console.warn
  const makeBatch = (ids: string[], bodyFactory: (id: string) => unknown) => {
    const acked: string[] = []
    const retried: Array<{ id: string; options?: { delaySeconds?: number } }> = []
    const batch = {
      queue: 'stockvision-update-queue',
      messages: ids.map((id, idx) => ({
        id,
        timestamp: new Date(),
        attempts: idx + 1,
        body: bodyFactory(id) as UpdateQueueMsg,
        ack: () => acked.push(id),
        retry: (options?: { delaySeconds?: number }) => retried.push({ id, options }),
      })),
      ackAll() {},
      retryAll() {},
    } as unknown as MessageBatch<UpdateQueueMsg>
    return { batch, acked, retried }
  }
  const makeCtx = () => {
    const background: Promise<unknown>[] = []
    const ctx = {
      waitUntil: (p: Promise<unknown>) => { background.push(p) },
      passThroughOnException() {},
      props: {},
    } as unknown as ExecutionContext
    return { ctx, background }
  }

  // 1. Active freeze -> KV becomes unreadable (throw AND malformed) while freeze is held:
  //    every message in the batch MUST be deferred via retry({ delaySeconds: 3600 }), 0 acks, 0 DB writes.
  for (const outageMode of ['throw', 'malformed'] as const) {
    invalidateWriteFreezeCache()
    const { db, queries } = createTrackingDb()
    let mode: 'frozen' | 'outage' = 'frozen'
    const kv = {
      async get(key: string) {
        if (key !== WRITE_FREEZE_KV_KEY) return null
        if (mode === 'frozen') return JSON.stringify({ frozen: true, at: '2026-12-28T04:00:00Z' })
        if (outageMode === 'throw') throw new Error('kv_unreadable_during_freeze')
        return '{not-valid-json'
      },
      async put() {},
      async delete() {},
    } as unknown as KVNamespace
    const env = makeTestEnv(kv, db)
    const warnings: string[] = []
    const { ctx, background } = makeCtx()
    try {
      // Prime the tracker with an observed active freeze, then expire cache and trigger KV outage.
      const primed = await checkWriteFreeze(env)
      assert.equal(primed.frozen, true)
      mode = 'outage'
      Date.now = () => realNow() + WRITE_FREEZE_CACHE_TTL_MS + 1_000
      console.warn = (...args: unknown[]) => { warnings.push(args.map(String).join(' ')) }

      const { batch, acked, retried } = makeBatch(
        ['hold-1', 'hold-2', 'hold-3'],
        (id) => ({ type: 'update_batch', stockIds: [1], runId: id, triggerTime: '2026-12-28' }),
      )
      await workerEntrypoint.queue(batch, env, ctx)

      assert.deepEqual(acked, [], `KV ${outageMode} during held freeze must call ack() 0 times`)
      assert.deepEqual(retried, [
        { id: 'hold-1', options: { delaySeconds: 3600 } },
        { id: 'hold-2', options: { delaySeconds: 3600 } },
        { id: 'hold-3', options: { delaySeconds: 3600 } },
      ], `KV ${outageMode} during held freeze must defer every message with delaySeconds=3600`)
      assert.equal(queries.length, 0, `KV ${outageMode} during held freeze must execute 0 DB queries`)
      const deferredLog = warnings
        .map((line) => { try { return JSON.parse(line) } catch { return null } })
        .find((entry) => entry?.event === 'write_freeze_queue_deferred')
      assert.ok(deferredLog, `KV ${outageMode} during held freeze must emit write_freeze_queue_deferred`)
      assert.equal(deferredLog.batch_size, 3)
      assert.equal(deferredLog.delay_seconds, 3600)
    } finally {
      Date.now = realNow
      console.warn = origWarn
      await Promise.allSettled(background)
    }
  }

  // 2. Unfrozen (absent flag AND explicit frozen=false): normal queue processing is unchanged (acks, 0 retries, no defer log).
  for (const kvSeed of [{}, { [WRITE_FREEZE_KV_KEY]: JSON.stringify({ frozen: false, at: '2026-12-28T05:00:00Z' }) }] as Array<Record<string, string>>) {
    invalidateWriteFreezeCache()
    const { db } = createTrackingDb()
    const { kv } = createMockKv(kvSeed)
    const env = makeTestEnv(kv, db)
    const warnings: string[] = []
    const { ctx, background } = makeCtx()
    try {
      console.warn = (...args: unknown[]) => { warnings.push(args.map(String).join(' ')) }
      const { batch, acked, retried } = makeBatch(
        ['normal-1', 'normal-2'],
        () => ({ type: 'data_domain_shadow_backfill', dataDomain: 'ops', triggerTime: '2026-12-28' }),
      )
      await workerEntrypoint.queue(batch, env, ctx)

      assert.deepEqual(acked, ['normal-1', 'normal-2'], 'Unfrozen queue consumer must still process and ack messages normally')
      assert.deepEqual(retried, [], 'Unfrozen queue consumer must not defer/retry messages')
      const deferredLog = warnings
        .map((line) => { try { return JSON.parse(line) } catch { return null } })
        .find((entry) => entry?.event === 'write_freeze_queue_deferred')
      assert.equal(deferredLog, undefined, 'Unfrozen queue consumer must not emit write_freeze_queue_deferred')
    } finally {
      console.warn = origWarn
      await Promise.allSettled(background)
    }
  }
})
