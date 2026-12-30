import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test, { after, before } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  DB_ROUTING_CACHE_TTL_MS,
  DB_ROUTING_KV_FALLBACK_ALERT_INTERVAL_MS,
  DB_ROUTING_STRICT_KV_KEY,
  PgD1Adapter,
  PgD1AdapterError,
  buildPgRoutingStatus,
  createStaticPgSqlRegistry,
  currentDbRoutingScope,
  parseDbRoutingKvFallback,
  registerPgSqlRegistry,
  resetDbRoutingScopeMissingCounts,
  runWithDbRouting,
  setDbRoutingClockForTesting,
} from './pgD1Adapter'
import { DomainRoutingConfigError, freezeFlowRouting, routedExecute } from './pgNativeRouting'
import { createMonitoringHandler } from '../monitoring/index'
import type { MonitoringEnv } from '../monitoring/env'
import { OUTBOX_ACTIVE_COUNTS_SQL, OUTBOX_OLDEST_PENDING_SQL } from '../monitoring/pgMirror'
import { TEST_AUD, TEST_TEAM, TEST_TOKEN, accessHeaders, accessKeys } from '../monitoring/monitoringAuth.testSupport'
import {
  assertKvFallbackRemovedForRollback,
  validateDbRoutingKvFallbackJson,
  validateWranglerDbRoutingTomlText,
} from '../../../scripts/worker_deploy_preflight.mjs'

import { mock } from 'node:test'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { submitSignedLiveExecutionPacket } from './liveExecutionGatewayClient'
import { buildChampionTradingConfig } from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'
import { withR33LossGuard } from './r33LossGuard.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'

const LIVE_PG_DSN = process.env.PG16_TEST_URL || process.env.PG988_TEST_DSN || process.env.CLOUDSQL_TEST_PG_DSN || ''
const FAKE_DSN = ['postgres://u', 'p@127.0.0.1:5432/db'].join(':')

const VALID_FALLBACK_OBJ = {
  core: 'pg_only',
  market: 'pg_only',
  learning: 'd1_only',
  ops: 'pg_only',
  execution: 'pg_only',
  paper: 'pg_only',
  research: 'pg_only',
} as const

const VALID_FALLBACK_JSON = JSON.stringify(VALID_FALLBACK_OBJ)

function makeCountingD1(label: string, counters: { reads: number; writes: number }): D1Database {
  const bump = (sql: string) => {
    if (/^\s*(SELECT|WITH|EXPLAIN|PRAGMA)\b/i.test(sql)) counters.reads += 1
    else counters.writes += 1
  }
  return {
    __label: label,
    prepare(sql: string) {
      return {
        bind() { return this },
        async first() { bump(sql); return null },
        async all() { bump(sql); return { results: [], success: true, meta: { rows_read: 0 } } },
        async run() { bump(sql); return { results: [], success: true, meta: { changes: 0 } } },
        async raw() { bump(sql); return [] },
      }
    },
    async batch() { counters.writes += 1; return [] },
    async exec() { counters.writes += 1; return { count: 0, duration: 0 } },
  } as unknown as D1Database
}

function makeToggleKv(initial: Record<string, string | null>, isDown: () => boolean): KVNamespace {
  const store = new Map<string, string | null>(Object.entries(initial))
  return {
    async get(key: string) {
      if (isDown()) throw new Error('kv_outage_503')
      return store.has(key) ? store.get(key)! : null
    },
    async put(key: string, value: string) {
      if (isDown()) throw new Error('kv_outage_503')
      store.set(key, value)
    },
    async delete(key: string) {
      if (isDown()) throw new Error('kv_outage_503')
      store.delete(key)
    },
  } as unknown as KVNamespace
}

function makeEnv(kv: KVNamespace, counters: { reads: number; writes: number }, overrides: Partial<Bindings> = {}): Bindings {
  return {
    DB: makeCountingD1('legacy', counters),
    CORE_DB: makeCountingD1('core', counters),
    MARKET_DB: makeCountingD1('market', counters),
    LEARNING_DB: makeCountingD1('learning', counters),
    OPS_DB: makeCountingD1('ops', counters),
    EXECUTION_DB: makeCountingD1('execution', counters),
    PAPER_DB: makeCountingD1('paper', counters),
    RESEARCH_DB: makeCountingD1('research', counters),
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    KV: kv,
    ENVIRONMENT: 'test',
    JWT_SECRET: 'test',
    GOOGLE_CLIENT_ID: 'test',
    GOOGLE_CLIENT_SECRET: 'test',
    FINMIND_TOKEN: 'test',
    ML_SERVICE_URL: 'https://ml.test',
    ADMIN_EMAIL: 'admin@test',
    RESEND_API_KEY: 'test',
    UPDATE_QUEUE: { send: async () => {}, sendBatch: async () => {} },
    NEWS_QUEUE: { send: async () => {}, sendBatch: async () => {} },
    ...overrides,
  } as unknown as Bindings
}

test('Card #1030 #4: malformed, incomplete, extra-domain, or bad-mode DB_ROUTING_KV_FALLBACK fails BOTH pre-deploy validator and runtime', async () => {
  resetDbRoutingScopeMissingCounts()

  // Unset or empty -> null (no-op)
  assert.equal(parseDbRoutingKvFallback(undefined), null)
  assert.equal(parseDbRoutingKvFallback(null), null)
  assert.equal(parseDbRoutingKvFallback(''), null)
  assert.equal(validateDbRoutingKvFallbackJson(undefined), null)
  assert.equal(validateDbRoutingKvFallbackJson(''), null)

  // Valid JSON passes both
  const parsed = parseDbRoutingKvFallback(VALID_FALLBACK_JSON)
  assert.ok(parsed)
  assert.equal(parsed!.paper.engine, 'pg')
  assert.equal(parsed!.learning.engine, 'd1')
  assert.ok(validateDbRoutingKvFallbackJson(VALID_FALLBACK_JSON))

  const badCases: Array<{ name: string; raw: string; runtimeCode: string; predeployRe: RegExp }> = [
    { name: 'whitespace-only', raw: '   ', runtimeCode: 'routing_kv_fallback_invalid_json', predeployRe: /invalid JSON/i },
    { name: 'malformed json', raw: '{not json', runtimeCode: 'routing_kv_fallback_invalid_json', predeployRe: /malformed JSON/i },
    { name: 'json array', raw: '["pg_only"]', runtimeCode: 'routing_kv_fallback_invalid_shape', predeployRe: /JSON object/i },
    { name: 'json primitive', raw: '"pg_only"', runtimeCode: 'routing_kv_fallback_invalid_shape', predeployRe: /JSON object/i },
    {
      name: 'missing domain (paper)',
      raw: JSON.stringify({ core: 'pg_only', market: 'pg_only', learning: 'd1_only', ops: 'pg_only', execution: 'pg_only', research: 'pg_only' }),
      runtimeCode: 'routing_kv_fallback_missing_domain',
      predeployRe: /missing required domain "paper"/i,
    },
    {
      name: 'extra unknown domain',
      raw: JSON.stringify({ ...VALID_FALLBACK_OBJ, billing: 'pg_only' }),
      runtimeCode: 'routing_kv_fallback_unknown_domain',
      predeployRe: /unknown domain "billing"/i,
    },
    {
      name: 'unrecognized mode',
      raw: JSON.stringify({ ...VALID_FALLBACK_OBJ, paper: 'dual_write_read_pg' }),
      runtimeCode: 'routing_kv_fallback_invalid_mode',
      predeployRe: /invalid mode for domain "paper"/i,
    },
    {
      name: 'non-string mode',
      raw: JSON.stringify({ ...VALID_FALLBACK_OBJ, ops: 123 }),
      runtimeCode: 'routing_kv_fallback_invalid_mode',
      predeployRe: /invalid mode for domain "ops"/i,
    },
  ]

  const healthyKv = makeToggleKv(
    Object.fromEntries([
      [DB_ROUTING_STRICT_KV_KEY, 'true'],
      ...DATA_DOMAINS.map((d) => [`db:routing:v1:${d}`, '{"mode":"d1_only"}']),
    ]),
    () => false,
  )

  for (const tc of badCases) {
    assert.throws(
      () => parseDbRoutingKvFallback(tc.raw),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === tc.runtimeCode,
      `runtime parser must reject ${tc.name}`,
    )
    assert.throws(
      () => validateDbRoutingKvFallbackJson(tc.raw, 'test'),
      tc.predeployRe,
      `pre-deploy validator must reject ${tc.name}`,
    )
    const counters = { reads: 0, writes: 0 }
    const env = makeEnv(healthyKv, counters, {
      DB_ROUTING_STRICT: 'true',
      DB_ROUTING_KV_FALLBACK: tc.raw,
    })
    await assert.rejects(
      () => runWithDbRouting(env, 'fetch', async () => 'should_not_run'),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === tc.runtimeCode,
      `runWithDbRouting must fail eagerly at runtime for ${tc.name} even when KV is healthy`,
    )
  }

  // Pre-deploy wrangler TOML validator rejects unquoted boolean DB_ROUTING_STRICT = true
  assert.throws(
    () => validateWranglerDbRoutingTomlText('[vars]\nDB_ROUTING_STRICT = true\n', 'bad.toml'),
    /must be a quoted TOML string/,
  )
  // Valid quoted TOML [vars] passes pre-deploy validator
  const validToml = `[vars]\nDB_ROUTING_STRICT = "true"\nDB_ROUTING_KV_FALLBACK = '${VALID_FALLBACK_JSON}'\n`
  const validated = validateWranglerDbRoutingTomlText(validToml, 'good.toml')
  assert.equal(validated.strict, 'true')
  assert.equal(validated.fallback?.paper, 'pg_only')

  // Current repo wrangler files pass pre-deploy validator cleanly
  validateWranglerDbRoutingTomlText(readFileSync(new URL('../../wrangler.toml', import.meta.url), 'utf8'), 'worker/wrangler.toml')
  validateWranglerDbRoutingTomlText(readFileSync(new URL('../../wrangler.monitoring.toml', import.meta.url), 'utf8'), 'worker/wrangler.monitoring.toml')
  resetDbRoutingScopeMissingCounts()
})

test('Card #1030 #2: KV readable ALWAYS wins over DB_ROUTING_KV_FALLBACK, and readable malformed/missing KV STILL errors', async () => {
  resetDbRoutingScopeMissingCounts()
  const counters = { reads: 0, writes: 0 }
  const discordPosts: string[] = []
  const origFetch = globalThis.fetch
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    if (String(input).includes('discord.invalid')) {
      discordPosts.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
      return new Response(null, { status: 204 })
    }
    return origFetch(input, init)
  }) as typeof fetch

  try {
    // 1. KV readable with DIFFERENT values (all d1_only, while fallback has 6 pg_only) -> KV wins, 0 Discord alerts
    const kvAllD1 = makeToggleKv(
      Object.fromEntries([
        [DB_ROUTING_STRICT_KV_KEY, 'true'],
        ...DATA_DOMAINS.map((d) => [`db:routing:v1:${d}`, '{"mode":"d1_only"}']),
      ]),
      () => false,
    )
    const envDiff = makeEnv(kvAllD1, counters, {
      DB_ROUTING_STRICT: 'true',
      DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON,
      HYPERDRIVE: { connectionString: FAKE_DSN },
      DISCORD_WEBHOOK_URL: 'https://discord.invalid/kv-fallback-test',
    })
    await runWithDbRouting(envDiff, 'fetch', async () => {
      for (const d of DATA_DOMAINS) {
        assert.equal(currentDbRoutingScope()?.getEngine(d), 'd1', `KV must win over fallback for ${d}`)
      }
      assert.strictEqual(databaseForDataDomain(envDiff, 'paper'), envDiff.PAPER_DB)
    })
    assert.equal(discordPosts.length, 0, 'readable KV must never trigger fallback Discord alert')

    // 2. KV readable but MISSING paper domain (strict ON) -> MUST error routing_config_missing, NEVER use fallback
    resetDbRoutingScopeMissingCounts()
    const kvMissingPaper = makeToggleKv(
      Object.fromEntries([
        [DB_ROUTING_STRICT_KV_KEY, 'true'],
        ...DATA_DOMAINS.filter((d) => d !== 'paper').map((d) => [`db:routing:v1:${d}`, '{"mode":"pg_only"}']),
      ]),
      () => false,
    )
    const envMissing = makeEnv(kvMissingPaper, counters, {
      DB_ROUTING_STRICT: 'true',
      DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON,
      HYPERDRIVE: { connectionString: FAKE_DSN },
      DISCORD_WEBHOOK_URL: 'https://discord.invalid/kv-fallback-test',
    })
    await runWithDbRouting(envMissing, 'fetch', async () => {
      await assert.rejects(
        databaseForDataDomain(envMissing, 'paper').prepare('SELECT 1').first(),
        (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_missing',
      )
    })
    assert.equal(discordPosts.length, 0, 'missing domain in readable KV must NOT use fallback')

    // 3. KV readable but MALFORMED JSON on execution -> MUST error routing_config_invalid_json, NEVER use fallback
    resetDbRoutingScopeMissingCounts()
    const kvCorrupt = makeToggleKv(
      Object.fromEntries([
        [DB_ROUTING_STRICT_KV_KEY, 'true'],
        ...DATA_DOMAINS.map((d) => [`db:routing:v1:${d}`, d === 'execution' ? '{corrupt' : '{"mode":"pg_only"}']),
      ]),
      () => false,
    )
    const envCorrupt = makeEnv(kvCorrupt, counters, {
      DB_ROUTING_STRICT: 'true',
      DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON,
      HYPERDRIVE: { connectionString: FAKE_DSN },
      DISCORD_WEBHOOK_URL: 'https://discord.invalid/kv-fallback-test',
    })
    await runWithDbRouting(envCorrupt, 'fetch', async () => {
      await assert.rejects(
        databaseForDataDomain(envCorrupt, 'execution').prepare('SELECT 1').first(),
        (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_invalid_json',
      )
    })
    assert.equal(discordPosts.length, 0, 'corrupt JSON in readable KV must NOT use fallback')
  } finally {
    globalThis.fetch = origFetch
    resetDbRoutingScopeMissingCounts()
  }
})

test('Card #1030 #1/#5/#8: unset DB_ROUTING_KV_FALLBACK keeps exact existing behavior, and rollback guard blocks while kv_fallback is true', async () => {
  resetDbRoutingScopeMissingCounts()
  const counters = { reads: 0, writes: 0 }
  const kvDown = makeToggleKv({}, () => true)
  const envStrictUnset = makeEnv(kvDown, counters, {
    DB_ROUTING_STRICT: 'true',
    HYPERDRIVE: { connectionString: FAKE_DSN },
  })
  assert.deepEqual(buildPgRoutingStatus(envStrictUnset, 'HYPERDRIVE'), {
    strict: true,
    hyperdrive_bound: true,
    kv_fallback: false,
  })
  // Without DB_ROUTING_KV_FALLBACK, cold isolate + KV down + strict ON fails closed with routing_config_unreadable
  await runWithDbRouting(envStrictUnset, 'fetch', async () => {
    await assert.rejects(
      databaseForDataDomain(envStrictUnset, 'paper').prepare('SELECT 1').first(),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_unreadable',
    )
  })
  assert.equal(counters.reads, 0)
  assert.equal(counters.writes, 0)

  // Rollback guard blocks if ANY service still reports kv_fallback !== false
  assert.throws(
    () => assertKvFallbackRemovedForRollback({
      worker: { pg_routing: { strict: true, hyperdrive_bound: true, kv_fallback: true } },
      monitoring: { pg_routing: { strict: true, hyperdrive_bound: true, kv_fallback: false } },
      controller: { pg_routing: { strict: true, kv_fallback: false } },
    }),
    /rollback_blocked:routing_kv_fallback_still_active:worker/,
  )
  assert.throws(
    () => assertKvFallbackRemovedForRollback({
      worker: { pg_routing: { strict: true, hyperdrive_bound: true, kv_fallback: false } },
      monitoring: { pg_routing: { strict: true, hyperdrive_bound: true } },
    }),
    /rollback_blocked:routing_kv_fallback_still_active:monitoring/,
  )
  // Passes only when ALL services report kv_fallback === false
  assert.doesNotThrow(() => assertKvFallbackRemovedForRollback({
    worker: { pg_routing: { strict: true, hyperdrive_bound: true, kv_fallback: false } },
    monitoring: { pg_routing: { strict: true, hyperdrive_bound: true, kv_fallback: false } },
    controller: { pg_routing: { strict: true, kv_fallback: false } },
  }))
  resetDbRoutingScopeMissingCounts()
})

test('KV back up wins at once: a fallback decision is never kept in the 30s cache', async () => {
  resetDbRoutingScopeMissingCounts()
  let paperDown = true
  const kv = {
    async get(key: string) {
      if (key === 'db:routing:v1:paper' && paperDown) throw new Error('kv_503')
      return key === DB_ROUTING_STRICT_KV_KEY ? 'true' : JSON.stringify({ mode: 'd1_only' })
    },
  } as unknown as KVNamespace
  const env = makeEnv(kv, { reads: 0, writes: 0 }, {
    DB_ROUTING_STRICT: 'true', DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON, HYPERDRIVE: { connectionString: FAKE_DSN },
  })
  const paperIsPg = () => runWithDbRouting(env, 'fetch', async () => databaseForDataDomain(env, 'paper') instanceof PgD1Adapter)
  assert.equal(await paperIsPg(), true)
  paperDown = false
  assert.equal(await paperIsPg(), false)
  resetDbRoutingScopeMissingCounts()
})

test('a failed Discord send never throws and is retried after one minute', async () => {
  resetDbRoutingScopeMissingCounts()
  let nowMs = 1_000_000
  setDbRoutingClockForTesting(() => nowMs)
  const origFetch = globalThis.fetch
  let attempts = 0
  globalThis.fetch = (async () => { attempts += 1; throw new Error('discord_down') }) as typeof fetch
  try {
    const env = makeEnv(makeToggleKv({}, () => true), { reads: 0, writes: 0 }, {
      DB_ROUTING_STRICT: 'true', DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON,
      HYPERDRIVE: { connectionString: FAKE_DSN }, DISCORD_WEBHOOK_URL: 'https://discord.invalid/x',
    })
    const run = () => runWithDbRouting(env, 'fetch', async () => 'ran')
    assert.equal(await run(), 'ran')
    nowMs += 30_000
    await run()
    assert.equal(attempts, 1)
    nowMs += 31_000
    await run()
    assert.equal(attempts, 2)
  } finally {
    globalThis.fetch = origFetch
    resetDbRoutingScopeMissingCounts()
  }
})

if (LIVE_PG_DSN) {
  let setupClient: { query: (sql: string) => Promise<unknown>; end: () => Promise<void> } | null = null

  before(async () => {
    const pgMod = await import('pg')
    const c = new pgMod.Client({ connectionString: LIVE_PG_DSN })
    await c.connect()
    setupClient = c
    await c.query(`
      DROP TABLE IF EXISTS kvfb_paper_positions;
      CREATE TABLE kvfb_paper_positions (
        id BIGSERIAL PRIMARY KEY,
        account_id BIGINT NOT NULL,
        symbol TEXT NOT NULL UNIQUE,
        shares BIGINT NOT NULL
      );
      DROP TABLE IF EXISTS kvfb_paper_orders;
      CREATE TABLE kvfb_paper_orders (
        id BIGSERIAL PRIMARY KEY,
        account_id BIGINT NOT NULL,
        symbol TEXT NOT NULL,
        side TEXT NOT NULL,
        shares BIGINT NOT NULL,
        price DOUBLE PRECISION NOT NULL
      );
      DROP TABLE IF EXISTS kvfb_risk_audit;
      CREATE TABLE kvfb_risk_audit (
        id BIGSERIAL PRIMARY KEY,
        symbol TEXT NOT NULL,
        side TEXT NOT NULL,
        decision TEXT NOT NULL
      );
      DROP TABLE IF EXISTS kvfb_outbox_v1;
      CREATE TABLE kvfb_outbox_v1 (
        flush_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        kind TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
    `)
  })

  after(async () => {
    registerPgSqlRegistry(null)
    if (setupClient) {
      await setupClient.query(`
        DROP TABLE IF EXISTS kvfb_paper_positions;
        DROP TABLE IF EXISTS kvfb_paper_orders;
        DROP TABLE IF EXISTS kvfb_risk_audit;
        DROP TABLE IF EXISTS kvfb_outbox_v1;
      `)
      await setupClient.end()
    }
  })

  test('LIVE PG16 Card #1030 #1-#3: KV down + 30s cache expired -> sells execute on PG16 with 0 D1 reads/writes + Discord alert deduped 30m (main + monitoring)', async () => {
    resetDbRoutingScopeMissingCounts()
    await setupClient!.query(`INSERT INTO kvfb_paper_positions (account_id, symbol, shares) VALUES (1, '2330', 1000)`)
    await setupClient!.query(`INSERT INTO kvfb_outbox_v1 (flush_id, state, kind, created_at) VALUES ('kvfb-1', 'pending', 'payload', '2026-12-28 09:00:00')`)

    let nowMs = 1_000_000
    setDbRoutingClockForTesting(() => nowMs)

    let kvOutage = false
    const kv = makeToggleKv(
      Object.fromEntries([
        [DB_ROUTING_STRICT_KV_KEY, 'true'],
        ...DATA_DOMAINS.map((d) => [`db:routing:v1:${d}`, JSON.stringify({ mode: VALID_FALLBACK_OBJ[d] })]),
      ]),
      () => kvOutage,
    )
    const counters = { reads: 0, writes: 0 }
    const discordPosts: string[] = []
    const warnLogs: string[] = []
    const origFetch = globalThis.fetch
    const origWarn = console.warn
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input) === 'https://discord.invalid/kv-fallback-live') {
        discordPosts.push(String(JSON.parse(String(init?.body ?? '{}')).content ?? ''))
        return new Response(null, { status: 204 })
      }
      return origFetch(input, init)
    }) as typeof fetch
    console.warn = (...args: unknown[]) => {
      warnLogs.push(args.map(String).join(' '))
    }

    const D1_SEL_POS = 'SELECT symbol, shares FROM kvfb_paper_positions WHERE account_id = ? AND symbol = ?'
    const D1_INS_SELL = 'INSERT INTO kvfb_paper_orders (account_id, symbol, side, shares, price) VALUES (?, ?, ?, ?, ?)'
    const D1_UPD_POS = 'UPDATE kvfb_paper_positions SET shares = shares - ? WHERE account_id = ? AND symbol = ?'
    const D1_CNT_ORDERS = 'SELECT COUNT(*) AS cnt FROM kvfb_paper_orders WHERE side = ?'
    const registry = createStaticPgSqlRegistry([
      { domain: 'paper', d1Sql: D1_SEL_POS, pgSql: 'SELECT symbol, shares FROM kvfb_paper_positions WHERE account_id = $1 AND symbol = $2', direction: 'read' },
      { domain: 'paper', d1Sql: D1_INS_SELL, pgSql: 'INSERT INTO kvfb_paper_orders (account_id, symbol, side, shares, price) VALUES ($1, $2, $3, $4, $5) RETURNING id', direction: 'write' },
      { domain: 'paper', d1Sql: D1_UPD_POS, pgSql: 'UPDATE kvfb_paper_positions SET shares = shares - $1 WHERE account_id = $2 AND symbol = $3', direction: 'write' },
      { domain: 'paper', d1Sql: D1_CNT_ORDERS, pgSql: 'SELECT COUNT(*) AS cnt FROM kvfb_paper_orders WHERE side = $1', direction: 'read' },
      { domain: 'ops', d1Sql: OUTBOX_ACTIVE_COUNTS_SQL, pgSql: OUTBOX_ACTIVE_COUNTS_SQL.replace(/pg_mirror_outbox_v1/g, 'kvfb_outbox_v1'), direction: 'read' },
      { domain: 'ops', d1Sql: OUTBOX_OLDEST_PENDING_SQL, pgSql: OUTBOX_OLDEST_PENDING_SQL.replace(/pg_mirror_outbox_v1/g, 'kvfb_outbox_v1'), direction: 'read' },
    ])

    const env = makeEnv(kv, counters, {
      DB_ROUTING_STRICT: 'true',
      DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON,
      HYPERDRIVE: { connectionString: LIVE_PG_DSN },
      DISCORD_WEBHOOK_URL: 'https://discord.invalid/kv-fallback-live',
    })

    try {
      // Step 1: Warm the 30s KV cache while KV is healthy
      await runWithDbRouting(env, 'fetch', async () => {
        const pos = await databaseForDataDomain(env, 'paper').prepare(D1_SEL_POS).bind(1, '2330').first<{ symbol: string; shares: number }>()
        assert.deepEqual(pos, { symbol: '2330', shares: 1000 })
      }, { registry })
      assert.equal(discordPosts.length, 0)

      // Step 2: KV goes down AND 30s cache expires!
      kvOutage = true
      nowMs += DB_ROUTING_CACHE_TTL_MS + 1_000

      // Execute sell on paper + execution audit via freezeFlowRouting/routedExecute -> runs on live PG16, 0 D1 reads/writes!
      await runWithDbRouting(env, 'fetch', async () => {
        const paperDb = databaseForDataDomain(env, 'paper')
        assert.ok(paperDb instanceof PgD1Adapter, 'paper must route to live PG16 via DB_ROUTING_KV_FALLBACK')
        const pos = await paperDb.prepare(D1_SEL_POS).bind(1, '2330').first<{ symbol: string; shares: number }>()
        assert.equal(pos?.shares, 1000)
        const ins = await paperDb.prepare(D1_INS_SELL).bind(1, '2330', 'sell', 500, 1050.0).run()
        assert.equal(ins.meta.changes, 1)
        const upd = await paperDb.prepare(D1_UPD_POS).bind(500, 1, '2330').run()
        assert.equal(upd.meta.changes, 1)

        // Bridge check: freezeFlowRouting reuses fallback decision without re-reading KV!
        const flow = await freezeFlowRouting(env, ['execution'])
        assert.equal(flow.getEngine('execution'), 'pg')
        const auditRes = await routedExecute({
          domain: 'execution',
          db: env.EXECUTION_DB!,
          routing: flow,
          sql: {
            d1Sql: 'INSERT INTO kvfb_risk_audit (symbol, side, decision) VALUES (?, ?, ?)',
            pgSql: 'INSERT INTO kvfb_risk_audit (symbol, side, decision) VALUES ($1, $2, $3)',
          },
          params: ['2330', 'sell', 'allow'],
        })
        assert.equal(auditRes.changes, 1)
      }, { registry })

      assert.equal(counters.reads, 0, 'MUST perform 0 D1 reads when PG domains use KV fallback')
      assert.equal(counters.writes, 0, 'MUST perform 0 D1 writes when PG domains use KV fallback')
      assert.equal(discordPosts.length, 1, '1st KV-fallback activation MUST emit 1 Discord alert')
      assert.match(discordPosts[0], /DB Routing KV Fallback/)
      assert.ok(!discordPosts[0].includes('55638'), 'Discord alert must never leak PG port/DSN')
      assert.ok(
        warnLogs.some((line) => line.includes('"event":"db_routing_kv_fallback_active"') && line.includes('"alert_dispatched":true')),
        'structured log must be emitted on KV fallback activation',
      )

      // Step 3: 10 minutes later (within 30m window) -> sell still runs on PG16, Discord alert is DEDUPED!
      nowMs += 10 * 60_000
      await runWithDbRouting(env, 'fetch', async () => {
        const paperDb = databaseForDataDomain(env, 'paper')
        const ins = await paperDb.prepare(D1_INS_SELL).bind(1, '2330', 'sell', 500, 1045.0).run()
        assert.equal(ins.meta.changes, 1)
        const upd = await paperDb.prepare(D1_UPD_POS).bind(500, 1, '2330').run()
        assert.equal(upd.meta.changes, 1)
        const cnt = await paperDb.prepare(D1_CNT_ORDERS).bind('sell').first<number>('cnt')
        assert.equal(cnt, 2)
      }, { registry })
      assert.equal(counters.reads, 0)
      assert.equal(counters.writes, 0)
      assert.equal(discordPosts.length, 1, 'Discord alert MUST be deduped within 30 minutes')

      // Step 4: 30 minutes after 1st alert -> Discord alert fires again (max 1 per 30 min)
      nowMs += DB_ROUTING_KV_FALLBACK_ALERT_INTERVAL_MS
      await runWithDbRouting(env, 'fetch', async () => {
        const pos = await databaseForDataDomain(env, 'paper').prepare(D1_SEL_POS).bind(1, '2330').first<{ symbol: string; shares: number }>()
        assert.equal(pos?.shares, 0)
      }, { registry })
      assert.equal(discordPosts.length, 2, 'Discord alert MUST fire again once 30-minute cooldown elapses')

      // Step 5: Monitoring Worker with KV down + DB_ROUTING_KV_FALLBACK reads PG16 with 0 D1 reads!
      const monCounters = { reads: 0, writes: 0 }
      const keys = await accessKeys()
      const fixedNow = Date.parse('2026-12-28T10:00:00Z')
      const handler = createMonitoringHandler({
        now: () => fixedNow,
        fetch: keys.fetcher,
        cache: null,
        pgSqlRegistry: registry,
      })
      const monEnv = {
        KV: kv,
        OPS_DB: makeCountingD1('mon_ops', monCounters),
        MARKET_DB: makeCountingD1('mon_market', monCounters),
        LEARNING_DB: makeCountingD1('mon_learning', monCounters),
        PAPER_DB: makeCountingD1('mon_paper', monCounters),
        EXECUTION_DB: makeCountingD1('mon_exec', monCounters),
        HYPERDRIVE_MONITORING: { connectionString: LIVE_PG_DSN },
        DB_ROUTING_STRICT: 'true',
        DB_ROUTING_KV_FALLBACK: VALID_FALLBACK_JSON,
        ACCESS_TEAM_DOMAIN: TEST_TEAM,
        ACCESS_AUD: TEST_AUD,
        MONITORING_READ_TOKEN: TEST_TOKEN,
      } as unknown as MonitoringEnv
      const resp = await handler(
        new Request('https://monitoring.test/v1/pg-mirror/learning', { headers: await accessHeaders(keys, fixedNow) }),
        monEnv,
      )
      assert.equal(resp.status, 200)
      const body = await resp.json() as { outbox: { pending: number }; pg_routing: { strict: boolean; hyperdrive_bound: boolean; kv_fallback: boolean } }
      assert.equal(body.outbox.pending, 1)
      assert.deepEqual(body.pg_routing, { strict: true, hyperdrive_bound: true, kv_fallback: true })
      assert.equal(monCounters.reads, 0, 'Monitoring Worker must perform 0 D1 reads when PG domain uses KV fallback')
      assert.equal(monCounters.writes, 0)
    } finally {
      globalThis.fetch = origFetch
      console.warn = origWarn
      resetDbRoutingScopeMissingCounts()
    }
  })

  test('LIVE PG16 Card #1030 CR r1 #3: real pollIntradayStopLoss and runEODExit execute sells into PG16 with 0 D1 reads/writes and 0 buys when ONLY db:routing:* is unreadable', async () => {
    resetDbRoutingScopeMissingCounts()
    registerPgSqlRegistry(null) // use real generated pgSqlRegistry.ts!

    const pgMod = await import('pg')
    const admin = new pgMod.Client({ connectionString: LIVE_PG_DSN })
    await admin.connect()
    const svCompatSql = readFileSync(
      new URL('../../../scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql', import.meta.url),
      'utf8',
    )
    const origFetch = globalThis.fetch
    const origWarn = console.warn
    try {
      await admin.query(`
        CREATE SCHEMA IF NOT EXISTS sv_compat;
        DROP SCHEMA IF EXISTS core CASCADE;
        DROP SCHEMA IF EXISTS market CASCADE;
        DROP SCHEMA IF EXISTS paper CASCADE;
        DROP SCHEMA IF EXISTS ops CASCADE;
        DROP SCHEMA IF EXISTS execution CASCADE;
        DROP SCHEMA IF EXISTS learning CASCADE;
        CREATE SCHEMA core;
        CREATE SCHEMA market;
        CREATE SCHEMA paper;
        CREATE SCHEMA ops;
        CREATE SCHEMA execution;
        CREATE SCHEMA learning;
      `)
      await admin.query(svCompatSql)
      await admin.query(`
        CREATE OR REPLACE FUNCTION sv_compat.typeof(v double precision) RETURNS text LANGUAGE sql IMMUTABLE AS $$
          SELECT CASE WHEN v IS NULL THEN 'null' ELSE 'real' END
        $$;
        CREATE OR REPLACE FUNCTION sv_compat.typeof(v bigint) RETURNS text LANGUAGE sql IMMUTABLE AS $$
          SELECT CASE WHEN v IS NULL THEN 'null' ELSE 'integer' END
        $$;
        CREATE OR REPLACE FUNCTION sv_compat.typeof(v text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
          SELECT CASE WHEN v IS NULL THEN 'null' ELSE 'text' END
        $$;
        CREATE TABLE learning.active8_ensemble_pointer_v1 (
          slot TEXT PRIMARY KEY, signal_date TEXT, artifact_id TEXT, updated_at TEXT
        );
        CREATE TABLE core.stocks (
          id BIGINT PRIMARY KEY, symbol TEXT NOT NULL UNIQUE, name TEXT, market TEXT, listing_market TEXT,
          sector TEXT, in_current_watchlist BIGINT DEFAULT 1, is_active BIGINT DEFAULT 1
        );
        CREATE TABLE core.market_risk (
          date TEXT PRIMARY KEY, risk_score DOUBLE PRECISION, risk_level TEXT, vix DOUBLE PRECISION,
          twii_close DOUBLE PRECISION, twii_vol20 DOUBLE PRECISION, twii_bias DOUBLE PRECISION,
          foreign_consecutive_sell BIGINT, foreign_net_5d DOUBLE PRECISION, margin_ratio DOUBLE PRECISION,
          adl_trend TEXT, bull_alignment_pct DOUBLE PRECISION, calculated_at TEXT
        );
        CREATE TABLE core.market_risk_quality_v1 (
          date TEXT PRIMARY KEY, schema_version TEXT, status TEXT, known_score DOUBLE PRECISION,
          upper_score DOUBLE PRECISION, json TEXT, checksum TEXT, updated_at TEXT
        );
        CREATE TABLE core.recommendations (
          id BIGSERIAL PRIMARY KEY, stock_id BIGINT, symbol TEXT, date TEXT, signal TEXT, score DOUBLE PRECISION,
          reason TEXT, created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        CREATE TABLE core.daily_recommendations (
          date TEXT NOT NULL, symbol TEXT NOT NULL, signal TEXT NOT NULL, confidence DOUBLE PRECISION NOT NULL,
          PRIMARY KEY (date, symbol)
        );
        CREATE TABLE market.technical_indicators (
          stock_id BIGINT, date TEXT, atr14 DOUBLE PRECISION, PRIMARY KEY (stock_id, date)
        );
        CREATE TABLE market.screener_momentum_snapshots (
          date TEXT, pool_definition TEXT, zone TEXT, percentile_rank DOUBLE PRECISION
        );
        CREATE TABLE market.stock_prices (
          stock_id BIGINT, date TEXT, open DOUBLE PRECISION, high DOUBLE PRECISION, low DOUBLE PRECISION,
          close DOUBLE PRECISION, avg_price DOUBLE PRECISION, volume BIGINT, PRIMARY KEY (stock_id, date)
        );
        CREATE TABLE market.trading_restrictions (
          symbol TEXT, restriction_type TEXT, market TEXT, active BIGINT DEFAULT 1, start_date TEXT, end_date TEXT,
          source TEXT, reason TEXT, observed_at TEXT, updated_at TEXT, PRIMARY KEY (symbol, restriction_type, start_date)
        );
        CREATE TABLE ops.pipeline_stage_runs (
          business_date TEXT, stage TEXT, canonical_run_id TEXT, status TEXT, last_error TEXT
        );
        CREATE TABLE execution.risk_audit_log (
          id BIGSERIAL PRIMARY KEY, created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          account_id BIGINT, symbol TEXT, side TEXT, action TEXT, decision TEXT, rule TEXT, reason TEXT,
          detail_json TEXT, trade_date TEXT, severity TEXT, category TEXT
        );
        CREATE TABLE paper.paper_accounts (
          id BIGINT PRIMARY KEY, cash DOUBLE PRECISION NOT NULL, initial_cash DOUBLE PRECISION NOT NULL,
          updated_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        CREATE TABLE paper.paper_positions (
          account_id BIGINT NOT NULL, symbol TEXT NOT NULL, name TEXT, shares BIGINT NOT NULL,
          avg_cost DOUBLE PRECISION NOT NULL, entry_price DOUBLE PRECISION, entry_date TEXT,
          initial_stop DOUBLE PRECISION, trailing_stop DOUBLE PRECISION, highest_since_entry DOUBLE PRECISION,
          stop_multiplier DOUBLE PRECISION, tp1_price DOUBLE PRECISION, tp2_price DOUBLE PRECISION,
          tp1_hit BIGINT DEFAULT 0, original_shares BIGINT, trade_lifecycle_json TEXT,
          updated_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          PRIMARY KEY (account_id, symbol)
        );
        CREATE TABLE paper.paper_orders (
          id BIGSERIAL PRIMARY KEY, account_id BIGINT NOT NULL, symbol TEXT NOT NULL, name TEXT,
          side TEXT NOT NULL, shares BIGINT NOT NULL, price DOUBLE PRECISION NOT NULL,
          total_cost DOUBLE PRECISION, commission DOUBLE PRECISION DEFAULT 0, tax DOUBLE PRECISION DEFAULT 0,
          pnl DOUBLE PRECISION, pnl_pct DOUBLE PRECISION, signal TEXT, confidence DOUBLE PRECISION,
          note TEXT, source TEXT,
          created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        CREATE TABLE paper.paper_settlements (
          id BIGSERIAL PRIMARY KEY, account_id BIGINT NOT NULL, order_id BIGINT, symbol TEXT,
          side TEXT NOT NULL, amount DOUBLE PRECISION NOT NULL, trade_date TEXT, settlement_date TEXT,
          settled BIGINT DEFAULT 0, settled_at TEXT,
          created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        CREATE TABLE paper.paper_execution_events (
          id BIGSERIAL PRIMARY KEY, account_id BIGINT, trade_date TEXT, symbol TEXT, side TEXT,
          event_type TEXT, status TEXT, reason TEXT, detail_json TEXT, order_id BIGINT,
          pending_run_id TEXT, source TEXT,
          created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        CREATE TABLE paper.paper_daily_snapshots (
          account_id BIGINT NOT NULL, date TEXT NOT NULL, total_value DOUBLE PRECISION, cash DOUBLE PRECISION,
          positions_value DOUBLE PRECISION, benchmark_value DOUBLE PRECISION, twii_value DOUBLE PRECISION,
          daily_return DOUBLE PRECISION, cumulative_return DOUBLE PRECISION, max_drawdown DOUBLE PRECISION,
          created_at TEXT DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          PRIMARY KEY (account_id, date)
        );
        CREATE TABLE paper.l4_portfolio_plans_v1 (
          plan_id TEXT PRIMARY KEY, account_id BIGINT, signal_date TEXT, policy_identity TEXT,
          activated BIGINT, payload_json TEXT, created_at TEXT
        );
        CREATE TABLE paper.l4_portfolio_head_v1 (
          account_id BIGINT PRIMARY KEY, active_plan_id TEXT, signal_date TEXT, updated_at TEXT
        );
        CREATE TABLE paper.paper_intraday_nav_risk_v1 (
          account_id BIGINT NOT NULL CHECK(account_id > 0), trade_date TEXT NOT NULL,
          peak_nav DOUBLE PRECISION NOT NULL CHECK(peak_nav > 0), last_nav DOUBLE PRECISION NOT NULL CHECK(last_nav > 0),
          halted BIGINT NOT NULL DEFAULT 0 CHECK(halted IN (0, 1)), updated_at TEXT NOT NULL,
          PRIMARY KEY (account_id, trade_date)
        );
        CREATE TABLE paper.paper_corporate_entitlements_v1 (
          account_id BIGINT NOT NULL REFERENCES paper.paper_accounts(id),
          action_id TEXT NOT NULL, symbol TEXT NOT NULL, kind TEXT NOT NULL,
          ex_date TEXT NOT NULL, eligible_shares BIGINT NOT NULL,
          cash_due DOUBLE PRECISION NOT NULL DEFAULT 0, shares_due DOUBLE PRECISION NOT NULL DEFAULT 0,
          whole_shares_due BIGINT NOT NULL DEFAULT 0, fractional_treatment TEXT,
          cash_rounding TEXT, share_cost_basis DOUBLE PRECISION NOT NULL DEFAULT 0,
          position_basis_json TEXT, rights_json TEXT, payable_date TEXT,
          terms_json TEXT NOT NULL, source_checksum TEXT NOT NULL, recognized_at TEXT NOT NULL,
          settled BIGINT NOT NULL DEFAULT 0, settled_at TEXT,
          PRIMARY KEY (account_id, action_id)
        );
        CREATE TABLE paper.paper_corporate_sessions_v1 (
          account_id BIGINT NOT NULL REFERENCES paper.paper_accounts(id),
          session_date TEXT NOT NULL, source_checksum TEXT NOT NULL, processed_at TEXT NOT NULL,
          PRIMARY KEY (account_id, session_date)
        );
        CREATE TABLE paper.paper_p5_rearms_v1 (
          id BIGSERIAL PRIMARY KEY, request_id TEXT NOT NULL UNIQUE,
          account_id BIGINT NOT NULL REFERENCES paper.paper_accounts(id),
          cutoff_sell_id BIGINT NOT NULL, last_order_id BIGINT NOT NULL,
          previous_rearm_id BIGINT NOT NULL, incident_ref TEXT NOT NULL,
          repair_version TEXT NOT NULL, validation_ref TEXT NOT NULL,
          validation_sha256 TEXT NOT NULL, approved_by TEXT NOT NULL,
          created_at TEXT NOT NULL DEFAULT to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          UNIQUE (account_id, cutoff_sell_id)
        );
      `)

      const redQ = fixtureQuality('2026-09-11', 20, 22000, 22000)
      await admin.query(`
        INSERT INTO core.stocks (id, symbol, name, market, listing_market, sector) VALUES
          (1, '2330', 'TSMC', 'TWSE', 'TWSE', '半導體業'),
          (2, '2454', 'MTK', 'TWSE', 'TWSE', '半導體業');
        INSERT INTO core.market_risk (date, risk_score, risk_level) VALUES ('2026-09-11', 20, 'green');
        INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES
          (1, '2026-09-11', 100, 101, 99, 100, 100, 10000),
          (2, '2026-09-11', 100, 101, 99, 100, 100, 10000);
        INSERT INTO core.recommendations (stock_id, symbol, date, signal, score, reason)
          VALUES (2, '2454', '2026-09-11', 'SELL', 20, 'eod_sell_signal');
        INSERT INTO core.daily_recommendations (date, symbol, signal, confidence)
          VALUES ('2026-09-11', '2454', 'STRONG_SELL', 1.0);
        INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status)
          VALUES ('2026-09-11', 'pipeline_execution', 'run-1030', 'success');
        INSERT INTO paper.paper_accounts (id, cash, initial_cash) VALUES (1, 500000, 1000000);
        INSERT INTO paper.paper_positions
          (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, tp1_price, tp2_price, original_shares)
        VALUES
          (1, '2330', 'TSMC', 1000, 100, 100, '2026-09-01', 95, 95, 102, 115, 125, 1000),
          (1, '2454', 'MTK',  1000, 100, 100, '2026-09-01', 80, 80, 102, 115, 125, 1000);
      `)
      await admin.query(
        `INSERT INTO core.market_risk_quality_v1 (date, schema_version, status, known_score, upper_score, json, checksum, updated_at)
         VALUES ('2026-09-11', $1, $2, 20, 20, $3, $4, '2026-09-11T14:00:00Z')`,
        [redQ.schema_version, redQ.status, redQ.json, redQ.checksum],
      )

      const cfg = withR33LossGuard(withSwingExit(buildChampionTradingConfig({ position: { maxPositions: 5 } })))
      const kvs = new Map<string, string>([
        ['trading:config', JSON.stringify(cfg)],
        ['trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE)],
        ['market_regime_state', JSON.stringify({
          schema_version: 'market-regime-state-v1',
          family: 'bull',
          label: 'bull',
          run_date: '2026-09-11',
          computed_at: '2026-09-11T14:00:00Z',
          regime_evidence: { hmm_provenance: fixtureProvenance('2026-09-11', redQ.checksum) },
        })],
        ['market:corporate_actions:v1:2026-09-14', JSON.stringify({
          schema_version: 'paper-corporate-source-v1',
          session_date: '2026-09-14',
          observed_at: '2026-09-14T00:00:00Z',
          source_checksum: 'a'.repeat(64),
          covered_symbols: ['2330', '2454'],
          actions: [],
          blockers: {},
          tax_basis: 'gross_before_personal_tax',
        })],
        ['market:trading_restrictions:refresh_status', JSON.stringify({ checked_at: '2026-09-14T01:00:00Z', date: '2026-09-14' })],
      ])
      // ONLY db:routing:* keys throw (simulating routing KV outage while trading:config is still available/cached)!
      const routingOnlyBrokenKv = {
        async get(key: string, type?: string) {
          if (key.startsWith('db:routing:')) {
            throw new Error(`kv_routing_outage:${key}`)
          }
          const raw = kvs.get(key) ?? null
          if (raw === null) return null
          return type === 'json' ? JSON.parse(raw) : raw
        },
        async put(key: string, value: string) { kvs.set(key, value) },
        async delete(key: string) { kvs.delete(key) },
        async list() { return { keys: [], list_complete: true } },
      } as unknown as KVNamespace

      const d1Counters = { reads: 0, writes: 0 }
      const makeStrictSpyD1 = (name: string) => ({
        __label: name,
        prepare(sql: string) {
          if (/^\s*(SELECT|WITH|EXPLAIN|PRAGMA)\b/i.test(sql)) d1Counters.reads += 1
          else d1Counters.writes += 1
          throw new Error(`unexpected_d1_call:${name}:${sql.slice(0, 60)}`)
        },
        async batch() {
          d1Counters.writes += 1
          throw new Error(`unexpected_d1_batch:${name}`)
        },
        async exec() {
          d1Counters.writes += 1
          throw new Error(`unexpected_d1_exec:${name}`)
        },
      }) as unknown as D1Database

      const env = {
        KV: routingOnlyBrokenKv,
        DB: makeStrictSpyD1('DB'),
        CORE_DB: makeStrictSpyD1('CORE_DB'),
        MARKET_DB: makeStrictSpyD1('MARKET_DB'),
        LEARNING_DB: makeStrictSpyD1('LEARNING_DB'),
        OPS_DB: makeStrictSpyD1('OPS_DB'),
        EXECUTION_DB: makeStrictSpyD1('EXECUTION_DB'),
        PAPER_DB: makeStrictSpyD1('PAPER_DB'),
        RESEARCH_DB: makeStrictSpyD1('RESEARCH_DB'),
        DB_ROUTING_STRICT: 'true',
        DB_ROUTING_KV_FALLBACK: JSON.stringify({
          core: 'pg_only',
          market: 'pg_only',
          learning: 'pg_only',
          ops: 'pg_only',
          execution: 'pg_only',
          paper: 'pg_only',
          research: 'pg_only',
        }),
        HYPERDRIVE: { connectionString: LIVE_PG_DSN },
        SHIOAJI_PROXY_URL: 'https://shioaji.invalid',
        PROXY_SERVICE_TOKEN: 'test-token',
      } as unknown as Bindings

      // Test-only PG SQL registry shim: translates paperExitTasks / riskChecks D1 SQL to PG16 syntax
      // because PR #1009 branches from W1b before W2-W4 SQL registry entries land.
      const exitTestRegistry = {
        resolve(domain: (typeof DATA_DOMAINS)[number], d1Sql: string, params: readonly unknown[] = []) {
          if (/FROM\s+json_each\(\?\)\s+AS\s+ids\s+CROSS\s+JOIN\s+stock_prices/i.test(d1Sql)) {
            const hasBefore = /recent\.date\s*<\s*\?/i.test(d1Sql)
            const hasOnOrBefore = /recent\.date\s*<=\s*\?/i.test(d1Sql)
            const dateClause = hasBefore ? 'AND recent.date < $2' : hasOnOrBefore ? 'AND recent.date <= $2' : ''
            const limitParam = (hasBefore || hasOnOrBefore) ? '$3' : '$2'
            return {
              pgSql: `
                SELECT sp.stock_id, sp.date, sp.open, sp.high, sp.low, sp.close, sp.avg_price, sp.volume
                  FROM jsonb_array_elements_text($1::jsonb) AS ids(value)
                  CROSS JOIN LATERAL (
                    SELECT recent.stock_id, recent.date, recent.open, recent.high, recent.low, recent.close, recent.avg_price, recent.volume
                      FROM stock_prices AS recent
                     WHERE recent.stock_id = ids.value::bigint
                       ${dateClause}
                     ORDER BY recent.date DESC
                     LIMIT ${limitParam}
                  ) AS sp
                 ORDER BY sp.stock_id, sp.date DESC
              `,
              params: [...params],
              direction: 'read' as const,
              sha8: 'mktprice',
              domain,
              expectedParams: params.length,
            }
          }
          let idx = 0
          let pgSql = d1Sql
            .replace(/\bINSERT\s+OR\s+IGNORE\s+INTO\b/gi, 'INSERT INTO')
            .replace(/\bINSERT\s+OR\s+REPLACE\s+INTO\b/gi, 'INSERT INTO')
            .replace(/\bdatetime\(\s*'now'\s*\)/gi, "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')")
            .replace(/\bCURRENT_TIMESTAMP\b/gi, "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')")
            .replace(/\blast_insert_rowid\(\s*\)/gi, 'lastval()')
            .replace(/\bMAX\s*\(([^()]+,[^()]+)\)/gi, 'GREATEST($1)')
            .replace(/\bMAX\s*\(([^()]+,[\s\S]*?END)\)/gi, 'GREATEST($1)')
            .replace(/\?/g, () => `$${++idx}`)
          if (/^\s*INSERT\s+OR\s+IGNORE\b/i.test(d1Sql) && !/\bON\s+CONFLICT\b/i.test(pgSql)) {
            pgSql = `${pgSql.replace(/;\s*$/, '')} ON CONFLICT DO NOTHING`
          }
          const isRead = /^\s*(SELECT|WITH|EXPLAIN)\b/i.test(d1Sql)
          const isInsert = /^\s*INSERT\b/i.test(d1Sql)
          if (isInsert && !/\bRETURNING\b/i.test(pgSql) && /\bINTO\s+(paper_orders|paper_execution_events|risk_audit_log)\b/i.test(pgSql)) {
            pgSql = `${pgSql.replace(/;\s*$/, '')} RETURNING id`
          }
          return {
            pgSql,
            params: [...params],
            direction: (isRead ? 'read' : 'write') as 'read' | 'write',
            sha8: `test${idx}`,
            domain,
            expectedParams: idx,
          }
        },
      }

      const makeQuotePayload = (tsIso: string) => ({
        data: {
          '2330': {
            symbol: '2330', last: 92, open: 96, high: 97, low: 91.5, close: 92, prev_close: 100,
            volume: 12000, bid_price: [92, 91.9, 91.8, 91.7, 91.6], bid_volume: [50, 50, 50, 50, 50],
            ask_price: [92.1, 92.2, 92.3, 92.4, 92.5], ask_volume: [50, 50, 50, 50, 50],
            source: 'shioaji_orderbook', ts: tsIso, timestamp: tsIso, freshness_ms: 100,
          },
          '2454': {
            symbol: '2454', last: 100, open: 100, high: 101, low: 99.5, close: 100, prev_close: 100,
            volume: 8000, bid_price: [100, 99.9, 99.8, 99.7, 99.6], bid_volume: [50, 50, 50, 50, 50],
            ask_price: [100.1, 100.2, 100.3, 100.4, 100.5], ask_volume: [50, 50, 50, 50, 50],
            source: 'shioaji_orderbook', ts: tsIso, timestamp: tsIso, freshness_ms: 100,
          },
        },
      })

      let currentQuoteTs = '2026-09-14T02:00:00.000Z' // 10:00 TW (intraday continuous session)
      globalThis.fetch = (async (input: RequestInfo | URL) => {
        const url = String(input)
        if (url.startsWith('https://shioaji.invalid')) {
          return Response.json(makeQuotePayload(currentQuoteTs))
        }
        return new Response(null, { status: 204 })
      }) as typeof fetch
      console.warn = () => {}

      const pgClientFactory = async (connStr: string, types: import('./pgD1Adapter').PgCustomTypes) => {
        return new pgMod.Client({
          connectionString: connStr,
          types,
          options: '-c search_path=paper,core,market,ops,execution,learning,sv_compat,public',
        }) as unknown as import('./pgD1Adapter').PgClientLike
      }

      // 1. Real pollIntradayStopLoss at 10:00 TW -> 2330 price 90 <= stop 95 -> MUST execute real sell into PG16!
      mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-09-14T10:00:00+08:00') })
      try {
        await runWithDbRouting(env, 'scheduled', async () => {
          const poll = await pollIntradayStopLoss(env)
          assert.equal(poll.status, 'ok', `pollIntradayStopLoss failed: ${JSON.stringify(poll)}`)
        }, { registry: exitTestRegistry, clientFactory: pgClientFactory })
      } finally {
        mock.timers.reset()
      }

      const intradaySells = await admin.query(
        "SELECT symbol, side, shares, price FROM paper.paper_orders WHERE account_id = 1 AND symbol = '2330' AND side = 'sell'",
      )
      assert.ok(intradaySells.rows.length >= 1, 'pollIntradayStopLoss must write a real sell order for 2330 into PG16')

      // 2. Real runEODExit at 13:20 TW -> 2454 has SELL recommendation -> MUST execute real EOD sell into PG16!
      currentQuoteTs = '2026-09-14T05:20:00.000Z' // 13:20 TW
      mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-09-14T13:20:00+08:00') })
      try {
        await runWithDbRouting(env, 'scheduled', async () => {
          await runEODExit(env)
        }, { registry: exitTestRegistry, clientFactory: pgClientFactory })
      } finally {
        mock.timers.reset()
      }

      const eodSells = await admin.query(
        "SELECT symbol, side, shares, price FROM paper.paper_orders WHERE account_id = 1 AND symbol = '2454' AND side = 'sell'",
      )
      assert.ok(eodSells.rows.length >= 1, 'runEODExit must write a real sell order for 2454 into PG16')

      const buys = await admin.query("SELECT COUNT(*)::int AS cnt FROM paper.paper_orders WHERE side = 'buy'")
      assert.equal(buys.rows[0].cnt, 0, '0 new buy orders allowed')
      assert.equal(d1Counters.reads, 0, '0 D1 reads allowed across all 7 domains')
      assert.equal(d1Counters.writes, 0, '0 D1 writes allowed across all 7 domains')
    } finally {
      globalThis.fetch = origFetch
      console.warn = origWarn
      resetDbRoutingScopeMissingCounts()
      await admin.query(`
        DROP SCHEMA IF EXISTS core CASCADE;
        DROP SCHEMA IF EXISTS market CASCADE;
        DROP SCHEMA IF EXISTS paper CASCADE;
        DROP SCHEMA IF EXISTS ops CASCADE;
        DROP SCHEMA IF EXISTS execution CASCADE;
      `).catch(() => {})
      await admin.end()
    }
  })
}

test('SA (12/30 23:58): strict mode OR rule 4x3 matrix (env DB_ROUTING_STRICT || KV db:routing:strict) across missing / d1_only / pg_only', async () => {
  const combos: Array<[boolean, boolean]> = [
    [false, false],
    [false, true],
    [true, false],
    [true, true],
  ]
  const states: Array<'missing' | 'd1_only' | 'pg_only'> = ['missing', 'd1_only', 'pg_only']

  for (const [envStrict, kvStrict] of combos) {
    for (const domainState of states) {
      resetDbRoutingScopeMissingCounts()
      const entries: Record<string, string> = {
        [DB_ROUTING_STRICT_KV_KEY]: kvStrict ? 'true' : 'false',
      }
      for (const dom of DATA_DOMAINS) {
        if (dom === 'paper') {
          if (domainState === 'd1_only') entries[`db:routing:v1:${dom}`] = JSON.stringify({ mode: 'd1_only' })
          else if (domainState === 'pg_only') entries[`db:routing:v1:${dom}`] = JSON.stringify({ mode: 'pg_only' })
        } else {
          entries[`db:routing:v1:${dom}`] = JSON.stringify({ mode: 'd1_only' })
        }
      }
      const counters = { reads: 0, writes: 0 }
      const kv = makeToggleKv(entries, () => false)
      const env = makeEnv(kv, counters, {
        DB_ROUTING_STRICT: envStrict ? 'true' : 'false',
        HYPERDRIVE: { connectionString: FAKE_DSN },
      })
      const effectiveStrict = envStrict || kvStrict

      await runWithDbRouting(env, 'fetch', async () => {
        const scope = currentDbRoutingScope()
        assert.equal(scope?.strict, effectiveStrict, `env=${envStrict} kv=${kvStrict} state=${domainState}`)
        if (domainState === 'missing' && effectiveStrict) {
          await assert.rejects(
            () => databaseForDataDomain(env, 'paper').prepare('SELECT 1').first(),
            (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_missing' && err.domain === 'paper',
          )
          assert.equal(counters.reads, 0, 'strict + missing key must perform 0 D1 reads')
          assert.equal(counters.writes, 0, 'strict + missing key must perform 0 D1 writes')
          return
        }
        const db = databaseForDataDomain(env, 'paper')
        if (domainState === 'pg_only') {
          assert.ok(db instanceof PgD1Adapter, `pg_only must route to PG (env=${envStrict}, kv=${kvStrict})`)
        } else {
          assert.ok(!(db instanceof PgD1Adapter), `d1_only / non-strict missing must route to D1 (env=${envStrict}, kv=${kvStrict}, state=${domainState})`)
          await db.prepare('SELECT 1').first()
          assert.equal(counters.reads, 1)
        }
      })
    }
  }
  resetDbRoutingScopeMissingCounts()
})

test('SA #2: liveExecutionGatewayClient blocks AND emits console.error + Discord alert when KV admission check throws', async () => {
  const alerts: string[] = []
  const errors: string[] = []
  const origError = console.error
  console.error = (...args: unknown[]) => errors.push(args.map(String).join(' '))
  try {
    const res = await submitSignedLiveExecutionPacket(
      {
        LIVE_EXECUTION_CLIENT_ENABLED: 'true',
        LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: 'true',
        DISCORD_WEBHOOK_URL: 'https://discord.invalid/sa2-worker',
        KV: {
          async get() { throw new Error('kv_outage') },
        },
      } as any,
      {
        schema_version: 'stockvision-live-execution-packet-v1',
        idempotency_key: 'sa2-worker-1030',
        trade_date: '2026-12-30',
        issued_at: '2026-12-30T01:00:00Z',
        expires_at: '2026-12-30T01:00:05Z',
        approval: { approved_by: 'Wei', scope: 'pilot' },
        intent: { symbol: '2330', side: 'sell', quantity: 1000, price: 100, tradeDate: '2026-12-30' } as any,
        broker_truth: { exchange: 'TWSE' } as any,
      } as any,
      (async (input: RequestInfo | URL, init?: RequestInit) => {
        if (String(input) === 'https://discord.invalid/sa2-worker') {
          alerts.push(String(init?.body ?? ''))
          return new Response(null, { status: 204 })
        }
        throw new Error(`unexpected fetch ${String(input)}`)
      }) as typeof fetch,
    )
    assert.equal(res.status, 'blocked')
    assert.equal(res.reason, 'live_execution_strategy_scope_unverified')
    assert.ok(errors.some((e) => e.includes('live_execution_strategy_scope_unverified')))
    assert.equal(alerts.length, 1)
    assert.ok(alerts[0].includes('Live Execution Alert'))
  } finally {
    console.error = origError
  }
})
