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

const LIVE_PG_DSN = process.env.PG988_TEST_DSN || process.env.CLOUDSQL_TEST_PG_DSN || ''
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
      return new Response('ok', { status: 204 })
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
        return new Response('ok', { status: 204 })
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
}
