import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import { isMissingColumnError, isMissingTableError } from './d1ErrorClassification'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  buildPgRoutingStatus,
  createStaticPgSqlRegistry,
  currentDbRoutingScope,
  DB_ROUTING_CACHE_TTL_MS,
  DB_ROUTING_STRICT_KV_KEY,
  DbRoutingScopeMissingError,
  getDbRoutingScopeMissingCounts,
  InvocationPgConnection,
  normalizeDynamicSqlPattern,
  PG_OID,
  PgD1Adapter,
  PgD1AdapterError,
  PgSqlMissingError,
  registerPgSqlRegistry,
  resetDbRoutingScopeMissingCounts,
  runWithDbRouting,
  runWithDurableObjectDbRouting,
  setDbRoutingClockForTesting,
  setDbRoutingStrictForTesting,
  sqlSha8,
  type PgClientLike,
  type PgCustomTypes,
  type PgQueryConfigLike,
  type PgRawQueryResult,
} from './pgD1Adapter'
import { DomainRoutingConfigError, freezeFlowRouting, PgTransportUnavailableError, routedExecute } from './pgNativeRouting'
import { createMemoryKV } from './sqliteTestHarness.testSupport'
import { accessHeaders, accessKeys, TEST_AUD, TEST_TEAM, TEST_TOKEN } from '../monitoring/monitoringAuth.testSupport'
import { createMonitoringHandler } from '../monitoring/index'
import { monitoringDomainDb, withAllowlistedMonitoringKv, type MonitoringEnv } from '../monitoring/env'
import { OUTBOX_ACTIVE_COUNTS_SQL, OUTBOX_OLDEST_PENDING_SQL } from '../monitoring/pgMirror'

function makeFakeD1(label: string): D1Database {
  const db = {
    __label: label,
    prepare(_sql: string) {
      return {
        bind() { return this },
        async first() { return null },
        async all() { return { results: [], success: true, meta: { rows_read: 0 } } },
        async run() { return { results: [], success: true, meta: { changes: 0 } } },
        async raw() { return [] },
      }
    },
    async batch() { return [] },
    async exec() { return { count: 0, duration: 0 } },
  }
  return db as unknown as D1Database
}

function makeBaseEnv(kv: KVNamespace, overrides: Partial<Bindings> = {}): Bindings {
  return {
    DB: makeFakeD1('legacy'),
    CORE_DB: makeFakeD1('core'),
    MARKET_DB: makeFakeD1('market'),
    LEARNING_DB: makeFakeD1('learning'),
    OPS_DB: makeFakeD1('ops'),
    EXECUTION_DB: makeFakeD1('execution'),
    PAPER_DB: makeFakeD1('paper'),
    RESEARCH_DB: makeFakeD1('research'),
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
  } as Bindings
}

// ─── Unit Tests (Zero PG16 dependency — always run in CI) ────────────────────

test('D1 zero regression: returns exact original D1 binding untouched even when HYPERDRIVE is absent', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
  }
  const env = makeBaseEnv(kv) // HYPERDRIVE intentionally undefined

  await runWithDbRouting(env, 'fetch', async () => {
    assert.strictEqual(databaseForDataDomain(env, 'core'), env.CORE_DB)
    assert.strictEqual(databaseForDataDomain(env, 'market'), env.MARKET_DB)
    assert.strictEqual(databaseForDataDomain(env, 'learning'), env.LEARNING_DB)
    assert.strictEqual(databaseForDataDomain(env, 'ops'), env.OPS_DB)
    assert.strictEqual(databaseForDataDomain(env, 'execution'), env.EXECUTION_DB)
    assert.strictEqual(databaseForDataDomain(env, 'paper'), env.PAPER_DB)
    assert.strictEqual(databaseForDataDomain(env, 'research'), env.RESEARCH_DB)
    assert.equal(currentDbRoutingScope()?.connectionsOpened(), 0)
  })
  assert.deepEqual(getDbRoutingScopeMissingCounts(), {})
})

test('runWithDbRouting reads routing ONCE per invocation and never flips mid-request', async () => {
  resetDbRoutingScopeMissingCounts()
  let nowMs = 1_000
  setDbRoutingClockForTesting(() => nowMs)
  let kvGets = 0
  const baseKv = createMemoryKV()
  await baseKv.put('db:routing:v1:core', JSON.stringify({ mode: 'd1_only' }))
  const kv = {
    ...baseKv,
    async get(key: string, opt?: unknown) {
      kvGets += 1
      return (baseKv.get as (k: string, o?: unknown) => Promise<unknown>)(key, opt)
    },
  } as unknown as KVNamespace
  const env = makeBaseEnv(kv, {
    HYPERDRIVE: { connectionString: 'postgres://sv_worker@127.0.0.1:5432/sv_test' },
  })

  await runWithDbRouting(env, 'fetch', async () => {
    const countAfterEnter = kvGets
    assert.strictEqual(databaseForDataDomain(env, 'core'), env.CORE_DB)

    // Mutate KV mid-invocation: routing must stay frozen to d1_only!
    await baseKv.put('db:routing:v1:core', JSON.stringify({ mode: 'pg_only' }))
    assert.strictEqual(databaseForDataDomain(env, 'core'), env.CORE_DB)
    assert.equal(kvGets, countAfterEnter, 'must not re-read KV mid-invocation')
  })

  // Within 30s isolate cache TTL: 2nd invocation does 0 KV reads and uses cached snapshot
  nowMs += DB_ROUTING_CACHE_TTL_MS - 1
  const beforeCached = kvGets
  await runWithDbRouting(env, 'scheduled', async () => {
    assert.strictEqual(databaseForDataDomain(env, 'core'), env.CORE_DB)
  })
  assert.equal(kvGets, beforeCached, 'within 30s TTL: must do 0 KV reads')

  // After 30s TTL expiry: next invocation re-reads KV and sees the new routing ('pg_only')
  nowMs += 1
  await runWithDbRouting(env, 'scheduled', async () => {
    const db = databaseForDataDomain(env, 'core')
    assert.ok(db instanceof PgD1Adapter)
  })
  assert.equal(kvGets, beforeCached + 8, 'after 30s TTL: must re-read all 8 KV keys')
  resetDbRoutingScopeMissingCounts()
})

test('missing scope handling: strict OFF records telemetry and falls back to D1; strict ON throws fail-closed', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } })

  // Strict OFF: returns original D1 binding AND increments db_routing_scope_missing:<entry>
  const db = databaseForDataDomain(env, 'ops', 'unwrapped_cron')
  assert.strictEqual(db, env.OPS_DB)
  assert.equal(getDbRoutingScopeMissingCounts()['db_routing_scope_missing:unwrapped_cron'], 1)

  // Turn db:routing:strict ON in KV and read once via any scoped entrypoint
  await kv.put(DB_ROUTING_STRICT_KV_KEY, 'true')
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
  }
  await runWithDbRouting(env, 'fetch', async () => {
    assert.equal(currentDbRoutingScope()?.strict, true)
  })

  // Now an unscoped call MUST throw immediately
  assert.throws(
    () => databaseForDataDomain(env, 'ops', 'unwrapped_cron'),
    (err: unknown) => err instanceof DbRoutingScopeMissingError && err.message === 'db_routing_scope_missing:unwrapped_cron',
  )
  assert.equal(getDbRoutingScopeMissingCounts()['db_routing_scope_missing:unwrapped_cron'], 2)
  resetDbRoutingScopeMissingCounts()
})

test('strict ON fails closed on missing domain routing KV key; corrupt JSON always fails closed', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  await kv.put(DB_ROUTING_STRICT_KV_KEY, '1')
  await kv.put('db:routing:v1:core', JSON.stringify({ mode: 'd1_only' }))
  // market intentionally missing
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } })

  await runWithDbRouting(env, 'queue', async () => {
    assert.strictEqual(databaseForDataDomain(env, 'core'), env.CORE_DB)
    await assert.rejects(
      databaseForDataDomain(env, 'market').prepare('SELECT 1').first(),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_missing' && err.domain === 'market',
    )
  })

  // Corrupt JSON fails closed even when strict is OFF
  resetDbRoutingScopeMissingCounts()
  const kv2 = createMemoryKV()
  await kv2.put('db:routing:v1:ops', '{not-valid-json')
  const env2 = makeBaseEnv(kv2, { HYPERDRIVE: { connectionString: FAKE_DSN } })
  await runWithDbRouting(env2, 'fetch', async () => {
    await assert.rejects(
      databaseForDataDomain(env2, 'ops').prepare('SELECT 1').first(),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_invalid_json',
    )
  })
  resetDbRoutingScopeMissingCounts()
})

test('Paper sandbox always stays on local SQLite even when strict=ON and KV has pg_only', async () => {
  resetDbRoutingScopeMissingCounts()
  setDbRoutingStrictForTesting(true)
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:paper', JSON.stringify({ mode: 'pg_only' }))
  const env = makeBaseEnv(kv)
  const sandboxPaperDb = makeFakeD1('sandbox_sqlite_paper')

  const res = await withPaperExecutionScope(
    {
      environment: env,
      accountId: 1,
      nowMs: Date.parse('2026-12-27T01:00:00Z'),
      databases: { paper: sandboxPaperDb },
      fetchFrozen: async () => new Response('ok'),
    },
    async () => {
      const db = databaseForDataDomain(env, 'paper')
      assert.strictEqual(db, sandboxPaperDb)
      return 'sandbox_ok'
    },
  )
  assert.equal(res.result, 'sandbox_ok')
  assert.deepEqual(getDbRoutingScopeMissingCounts(), {})
  resetDbRoutingScopeMissingCounts()
})

test('PG mode: missing SQL fails closed with pg_sql_missing:<sha8>; exec/dump throw; connection closes in finally', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:core', JSON.stringify({ mode: 'pg_only' }))
  const syntheticPass = ['FAKE', 'UNIT', 'PASS'].join('_')
  const syntheticDsn = ['postgres://sv_worker', `${syntheticPass}@127.0.0.1:5432/sv_test`].join(':')
  const env = makeBaseEnv(kv, {
    HYPERDRIVE: { connectionString: syntheticDsn },
  })

  let connectCalls = 0
  let endCalls = 0
  const fakeFactory = (_connStr: string, _types: PgCustomTypes): PgClientLike => ({
    async connect() { connectCalls += 1 },
    async query(cfg: string | PgQueryConfigLike): Promise<PgRawQueryResult> {
      const text = typeof cfg === 'string' ? cfg : cfg.text
      if (text.includes('SELECT $1')) {
        return { rows: [{ ok: 1 }], rowCount: 1, fields: [{ name: 'ok', dataTypeID: PG_OID.INT4 }] }
      }
      const err = new Error('relation "secret_table_name" does not exist; value=SUPER_SECRET_PARAM') as Error & { code: string }
      err.code = '42P01'
      throw err
    },
    async end() { endCalls += 1 },
  })

  const d1MissingSql = 'SELECT secret_col FROM nonexistent_table WHERE token = ?'
  const d1KnownSql = 'SELECT ? AS ok'
  const d1FailSql = 'SELECT * FROM missing_pg_table WHERE secret = ?'
  const registry = createStaticPgSqlRegistry([
    { domain: 'core', d1Sql: d1KnownSql, pgSql: 'SELECT $1::int AS ok', direction: 'read' },
    { domain: 'core', d1Sql: d1FailSql, pgSql: 'SELECT * FROM core.missing_pg_table WHERE secret = $1', direction: 'read' },
  ])

  await runWithDurableObjectDbRouting(
    env,
    'test-do',
    async () => {
      const db = databaseForDataDomain(env, 'core') as PgD1Adapter
      assert.ok(db instanceof PgD1Adapter)

      // Missing SQL fails closed with exact sha8, NEVER connects or falls back to D1
      await assert.rejects(
        () => db.prepare(d1MissingSql).bind('top-secret').all(),
        (err: unknown) =>
          err instanceof PgSqlMissingError
          && err.message === `pg_sql_missing:${sqlSha8(d1MissingSql)}`
          && !err.message.includes('secret_col')
          && !err.message.includes('top-secret'),
      )
      assert.equal(connectCalls, 0)

      // exec() and dump() throw explicitly
      await assert.rejects(() => db.exec('SELECT 1'), /pg_exec_not_supported/)
      await assert.rejects(() => db.dump(), /pg_dump_not_supported/)

      // undefined bind parameter throws immediately (matching D1)
      assert.throws(
        () => db.prepare(d1KnownSql).bind(undefined),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_bind_undefined_param',
      )

      // Known SQL connects ONCE and succeeds
      const row = await db.prepare(d1KnownSql).bind(1).first<{ ok: number }>()
      assert.equal(row?.ok, 1)
      assert.equal(connectCalls, 1)

      // PG error 42P01 is strictly redacted (no SQL, no params, no connection string) and matched by isMissingTableError
      await assert.rejects(
        () => db.prepare(d1FailSql).bind('SUPER_SECRET_PARAM').all(),
        (err: unknown) => {
          assert.ok(err instanceof PgD1AdapterError)
          assert.equal(err.code, 'pg_42P01')
          assert.equal(err.sqlstate, '42P01')
          assert.equal(err.domain, 'core')
          assert.equal(err.sha8, sqlSha8(d1FailSql))
          assert.equal(isMissingTableError(err), true)
          assert.equal(isMissingColumnError(err), false)
          assert.ok(!err.message.includes('secret_table_name'))
          assert.ok(!err.message.includes('SUPER_SECRET_PARAM'))
          assert.ok(!err.message.includes(syntheticPass))
          return true
        },
      )
      // Still only 1 connection opened in this invocation
      assert.equal(connectCalls, 1)
      assert.equal(endCalls, 0)
    },
    { clientFactory: fakeFactory, registry },
  )

  // Guaranteed closed in finally!
  assert.equal(connectCalls, 1)
  assert.equal(endCalls, 1)
})

test('isMissingTableError / isMissingColumnError classify both D1 SQLite text and PG SQLSTATE 42P01/42703', () => {
  assert.equal(isMissingTableError(new Error('D1_ERROR: no such table: stocks')), true)
  assert.equal(isMissingTableError(new PgD1AdapterError('pg_42P01', 'paper', 'deadbeef', '42P01')), true)
  assert.equal(isMissingTableError(new Error('pg_execution_error:pg_42P01:paper:abc12345')), true)
  assert.equal(isMissingTableError(new PgD1AdapterError('pg_42703', 'paper', 'deadbeef', '42703')), false)

  assert.equal(isMissingColumnError(new Error('D1_ERROR: no such column: debate_turns_json')), true)
  assert.equal(isMissingColumnError(new PgD1AdapterError('pg_42703', 'paper', 'deadbeef', '42703')), true)
  assert.equal(isMissingColumnError(new Error('pg_execution_error:pg_42703:paper:abc12345')), true)
  assert.equal(isMissingColumnError(new PgD1AdapterError('pg_42P01', 'paper', 'deadbeef', '42P01')), false)
})

test('dynamic template pattern normalization + paramMap remapping hook (W2 contract)', () => {
  assert.equal(
    normalizeDynamicSqlPattern('SELECT * FROM stocks WHERE symbol IN (?, ?, ?)'),
    'SELECT * FROM stocks WHERE symbol IN (?+)',
  )
  assert.equal(
    normalizeDynamicSqlPattern('INSERT INTO t(a,b) VALUES (?, ?), (?, ?), (?, ?)'),
    'INSERT INTO t(a,b) VALUES (?+)+',
  )

  const reg = createStaticPgSqlRegistry(
    [
      {
        domain: 'core',
        d1Sql: 'SELECT * FROM t WHERE a = ? AND b = ?',
        pgSql: 'SELECT * FROM core.t WHERE b = $1 AND a = $2',
        direction: 'read',
        paramMap: [1, 0],
      },
    ],
    [
      {
        id: 'core.stocks.by_symbols',
        domain: 'core',
        direction: 'read',
        pattern: 'SELECT symbol FROM stocks WHERE symbol IN (?, ?)',
        render: (_d1Sql, params) => ({
          pgSql: `SELECT symbol FROM core.stocks WHERE symbol IN (${params.map((_, i) => `$${i + 1}`).join(', ')})`,
          params,
        }),
      },
    ],
  )

  const remapped = reg.resolve('core', 'SELECT * FROM t WHERE a = ? AND b = ?', ['first', 'second'])
  assert.deepEqual(remapped?.params, ['second', 'first'])

  const dyn3 = reg.resolve('core', 'SELECT symbol FROM stocks WHERE symbol IN (?, ?, ?)', ['2330', '2317', '2454'])
  assert.equal(dyn3?.pgSql, 'SELECT symbol FROM core.stocks WHERE symbol IN ($1, $2, $3)')
  assert.deepEqual(dyn3?.params, ['2330', '2317', '2454'])
})

// ─── Live PG16 Integration Tests (run against ephemeral PG16 on port 55535) ──

// ─── CR r1 (PR #969): zero change before cutover, fail closed after it ───────

const FAKE_DSN = ['postgres://u', 'p@127.0.0.1:5432/sv_test'].join(':')

function kvFailing(values: Record<string, string>, failing: (key: string) => boolean, state = { reads: 0 }): KVNamespace {
  return {
    async get(key: string) {
      state.reads += 1
      if (failing(key)) throw new Error('kv_503')
      return values[key] ?? null
    },
  } as unknown as KVNamespace
}

function countingClient(log: string[], fail?: (text: string) => Error | null) {
  return (): PgClientLike => ({
    async connect() { log.push('connect') },
    async query(cfg: string | PgQueryConfigLike): Promise<PgRawQueryResult> {
      const text = typeof cfg === 'string' ? cfg : cfg.text
      log.push(text)
      const err = fail?.(text)
      if (err) throw err
      return { rows: [{ ok: 1 }], rowCount: 1, fields: [{ name: 'ok', dataTypeID: PG_OID.INT4 }] }
    },
    async end() { log.push('end') },
  })
}

test('CR r1: KV unreadable keeps D1 only while no PG marker is deployed; with a marker it fails closed', async () => {
  resetDbRoutingScopeMissingCounts()
  const before = makeBaseEnv(kvFailing({}, () => true))
  await runWithDbRouting(before, 'fetch', async () => {
    for (const domain of DATA_DOMAINS) assert.ok(databaseForDataDomain(before, domain) === before[`${domain.toUpperCase()}_DB` as 'OPS_DB'])
  })
  for (const marker of [{ HYPERDRIVE: { connectionString: FAKE_DSN } }, { DB_ROUTING_STRICT: 'true' }]) {
    resetDbRoutingScopeMissingCounts()
    const cutover = makeBaseEnv(kvFailing({}, () => true), marker as Partial<Bindings>)
    await runWithDbRouting(cutover, 'fetch', async () => {
      const db = databaseForDataDomain(cutover, 'execution')
      assert.notStrictEqual(db, cutover.EXECUTION_DB)
      await assert.rejects(db.prepare('SELECT 1').bind(1).run(), /routing_config_unreadable:execution/)
      await assert.rejects(db.batch([db.prepare('SELECT 1')]), /routing_config_unreadable:execution/)
    })
  }
  resetDbRoutingScopeMissingCounts()
})

test('CR r1: one failed KV read is retried; a longer outage keeps the last PG decision, never D1', async () => {
  resetDbRoutingScopeMissingCounts()
  let nowMs = 1_000
  setDbRoutingClockForTesting(() => nowMs)
  let mode: 'ok' | 'once' | 'down' = 'once'
  let failed = false
  const env = makeBaseEnv(kvFailing({ 'db:routing:v1:ops': '{"mode":"pg_only"}' }, (key) => {
    if (key !== 'db:routing:v1:ops' || mode === 'ok') return false
    if (mode === 'down') return true
    if (failed) return false
    failed = true
    return true
  }), { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const read = () => runWithDbRouting(env, 'fetch', async () => databaseForDataDomain(env, 'ops') instanceof PgD1Adapter)
  assert.equal(await read(), true)
  assert.equal(failed, true)
  mode = 'down'
  nowMs += DB_ROUTING_CACHE_TTL_MS + 1
  assert.equal(await read(), true)
  resetDbRoutingScopeMissingCounts()
  await runWithDbRouting(env, 'fetch', async () => {
    await assert.rejects(databaseForDataDomain(env, 'ops').prepare('SELECT 1').first(), /routing_config_unreadable:ops/)
  })
  resetDbRoutingScopeMissingCounts()
})

test('CR r1: an unknown strict value is strict, and unscoped lookups refresh strict at most once a minute', async () => {
  resetDbRoutingScopeMissingCounts()
  const env = makeBaseEnv(
    kvFailing({ [DB_ROUTING_STRICT_KV_KEY]: 'enabled!' }, () => false),
    { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>,
  )
  await runWithDbRouting(env, 'fetch', async () => assert.equal(currentDbRoutingScope()?.strict, true))
  resetDbRoutingScopeMissingCounts()
  const state = { reads: 0 }
  const unbound = makeBaseEnv(kvFailing({}, () => false, state))
  assert.strictEqual(databaseForDataDomain(unbound, 'ops'), unbound.OPS_DB)
  await new Promise((resolve) => setImmediate(resolve)) // the refresh starts in a microtask
  assert.equal(state.reads, 0, 'no Hyperdrive binding: PG cannot be active, so no KV read')
  const job = makeBaseEnv(kvFailing({}, () => false, state), { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  for (let i = 0; i < 50; i += 1) {
    assert.strictEqual(databaseForDataDomain(job, 'ops'), job.OPS_DB)
    await new Promise((resolve) => setImmediate(resolve))
  }
  assert.equal(state.reads, 1)
  resetDbRoutingScopeMissingCounts()
})

test('Card #988 SA: unbound PG performs 0 KV reads; bound PG reads all 8 keys in 1 parallel batch, caches 30s, never serves stale on failure, and stays immutable mid-request', async () => {
  resetDbRoutingScopeMissingCounts()
  let nowMs = 10_000
  setDbRoutingClockForTesting(() => nowMs)

  // 1. Unbound PG (no HYPERDRIVE, no DB_ROUTING_STRICT): 0 KV reads in both runWithDbRouting and unscoped lookups!
  const unboundState = { reads: 0 }
  const unboundEnv = makeBaseEnv(kvFailing({}, () => false, unboundState))
  await runWithDbRouting(unboundEnv, 'fetch', async () => {
    for (const domain of DATA_DOMAINS) {
      assert.strictEqual(databaseForDataDomain(unboundEnv, domain), unboundEnv[`${domain.toUpperCase()}_DB` as 'OPS_DB'])
    }
  })
  assert.strictEqual(databaseForDataDomain(unboundEnv, 'core'), unboundEnv.CORE_DB)
  assert.equal(unboundState.reads, 0, 'unbound PG must perform 0 KV reads')

  // 2. Bound PG: all 8 KV keys (db:routing:strict + 7 domains) are dispatched concurrently in ONE Promise.all batch
  const store: Record<string, string> = {
    [DB_ROUTING_STRICT_KV_KEY]: 'true',
    ...Object.fromEntries(DATA_DOMAINS.map((d) => [`db:routing:v1:${d}`, JSON.stringify({ mode: 'd1_only' })])),
  }
  let failKv = false
  let totalReads = 0
  let inFlight = 0
  let peakInFlight = 0
  const batchKeys: string[] = []
  const deferredResolvers: Array<() => void> = []

  const parallelKv = {
    async get(key: string) {
      totalReads += 1
      batchKeys.push(key)
      inFlight += 1
      if (inFlight > peakInFlight) peakInFlight = inFlight
      try {
        // Yield on a gate that only releases once all 8 concurrent keys arrive (proves 1 batch, NOT 1 then 7)
        if (!failKv && deferredResolvers.length < 7) {
          await new Promise<void>((resolve) => {
            deferredResolvers.push(resolve)
          })
        } else {
          while (deferredResolvers.length > 0) deferredResolvers.shift()!()
        }
        if (failKv) throw new Error('kv_503')
        return store[key] ?? null
      } finally {
        inFlight -= 1
      }
    },
  } as unknown as KVNamespace

  const boundEnv = makeBaseEnv(parallelKv, { HYPERDRIVE: { connectionString: FAKE_DSN } })

  // Request 1 at t=10_000: reads all 8 keys in 1 concurrent batch
  await runWithDbRouting(boundEnv, 'fetch', async () => {
    assert.equal(currentDbRoutingScope()?.strict, true)
    assert.strictEqual(databaseForDataDomain(boundEnv, 'core'), boundEnv.CORE_DB)
  })
  assert.equal(totalReads, 8, 'first request must read exactly 8 KV keys')
  assert.equal(peakInFlight, 8, 'all 8 KV keys must be read concurrently in ONE Promise.all batch')
  assert.equal(new Set(batchKeys).size, 8)
  assert.ok(batchKeys.includes(DB_ROUTING_STRICT_KV_KEY))

  // Request 2 at t=39_999 (within 30s TTL): 0 KV reads!
  nowMs = 10_000 + DB_ROUTING_CACHE_TTL_MS - 1
  await runWithDbRouting(boundEnv, 'scheduled', async () => {
    assert.strictEqual(databaseForDataDomain(boundEnv, 'core'), boundEnv.CORE_DB)
  })
  assert.equal(totalReads, 8, '2nd request within 30s TTL must perform 0 KV reads')

  // Request A starts at t=39_999 (cached d1_only) and stays open across TTL expiry & KV flip!
  let releaseReqA!: () => void
  const reqAGate = new Promise<void>((resolve) => { releaseReqA = resolve })
  let reqAEntered!: () => void
  const reqAStarted = new Promise<void>((resolve) => { reqAEntered = resolve })

  const reqAPromise = runWithDbRouting(boundEnv, 'fetch', async () => {
    assert.strictEqual(databaseForDataDomain(boundEnv, 'core'), boundEnv.CORE_DB)
    reqAEntered()
    await reqAGate
    // Even after cache expired and Request B refreshed to pg_only, Request A MUST stay on its frozen snapshot!
    assert.strictEqual(databaseForDataDomain(boundEnv, 'core'), boundEnv.CORE_DB)
    assert.equal(currentDbRoutingScope()?.getEngine('core'), 'd1')
  })
  await reqAStarted

  // Advance clock past 30s TTL, flip KV core -> pg_only, run Request B
  nowMs = 10_000 + DB_ROUTING_CACHE_TTL_MS
  store['db:routing:v1:core'] = JSON.stringify({ mode: 'pg_only' })
  peakInFlight = 0
  await runWithDbRouting(boundEnv, 'queue', async () => {
    assert.ok(databaseForDataDomain(boundEnv, 'core') instanceof PgD1Adapter)
    assert.equal(currentDbRoutingScope()?.getEngine('core'), 'pg')
  })
  assert.equal(totalReads, 16, 'after 30s TTL expiry, Request B must re-read all 8 keys')
  assert.equal(peakInFlight, 8, 'post-TTL refresh must also read all 8 keys in 1 parallel batch')

  // Now finish Request A and confirm mid-request immutability held
  releaseReqA()
  await reqAPromise

  // 4. KV failure after TTL expiry: NEVER serve stale expired d1_only cache as success!
  //    (market was cached as d1_only at t=40_000; at t=70_000 KV fails -> must fail closed!)
  nowMs += DB_ROUTING_CACHE_TTL_MS
  failKv = true
  await runWithDbRouting(boundEnv, 'fetch', async () => {
    await assert.rejects(
      databaseForDataDomain(boundEnv, 'market').prepare('SELECT 1').first(),
      /routing_config_unreadable:market/,
    )
  })
  // Failed read must NOT be cached: once KV recovers immediately (same timestamp!), next request succeeds!
  failKv = false
  peakInFlight = 0
  await runWithDbRouting(boundEnv, 'fetch', async () => {
    assert.strictEqual(databaseForDataDomain(boundEnv, 'market'), boundEnv.MARKET_DB)
    assert.ok(databaseForDataDomain(boundEnv, 'core') instanceof PgD1Adapter)
  })
  assert.equal(peakInFlight, 8, 'recovery after KV outage must re-read KV immediately without waiting 30s')

  resetDbRoutingScopeMissingCounts()
})

test('CR r4: without a PG binding, one failed KV read does not stop routed helpers; two still fail closed', async () => {
  resetDbRoutingScopeMissingCounts()
  let failures = 0
  const env = makeBaseEnv(kvFailing({ 'db:routing:v1:execution': '{"mode":"d1_only"}' }, () => failures-- > 0))
  await runWithDbRouting(env, 'scheduled', async () => {
    failures = 1
    assert.equal((await freezeFlowRouting(env, ['execution'])).getEngine('execution'), 'd1')
    failures = 2
    await assert.rejects(freezeFlowRouting(env, ['execution']), /routing_config_unreadable:execution/)
  })
})

test('CR r4: a snapshot read while the strict key was unreadable is not cached', async () => {
  resetDbRoutingScopeMissingCounts()
  const state = { reads: 0 }
  let strictDown = true
  const env = makeBaseEnv(
    kvFailing(
      Object.fromEntries(DATA_DOMAINS.map((domain) => [`db:routing:v1:${domain}`, '{"mode":"d1_only"}'])),
      (key) => strictDown && key === DB_ROUTING_STRICT_KV_KEY,
      state,
    ),
    { HYPERDRIVE: { connectionString: FAKE_DSN } },
  )
  await runWithDbRouting(env, 'fetch', () => undefined)
  strictDown = false
  state.reads = 0
  await runWithDbRouting(env, 'fetch', () => assert.equal(currentDbRoutingScope()?.strict, false))
  assert.equal(state.reads, 8)
  resetDbRoutingScopeMissingCounts()
})

test('CR r4: the monitoring Worker shares the 30s routing cache across requests', async () => {
  resetDbRoutingScopeMissingCounts()
  const state = { reads: 0 }
  const env = makeBaseEnv(kvFailing({}, () => false, state)) as unknown as MonitoringEnv
  const hyperdriveBinding = { connectionString: FAKE_DSN }
  for (let i = 0; i < 3; i += 1) {
    await runWithDbRouting(
      withAllowlistedMonitoringKv(env) as unknown as Partial<Bindings>, 'monitoring:fetch', () => undefined,
      { hyperdriveBinding, readOnly: true },
    )
  }
  assert.equal(state.reads, 8)
})

test('CR r4: a slow older routing read never replaces a newer cached snapshot', async () => {
  resetDbRoutingScopeMissingCounts()
  let nowMs = 0
  setDbRoutingClockForTesting(() => nowMs)
  let mode = 'd1_only'
  let release!: () => void
  let gate: Promise<void> | null = new Promise((resolve) => { release = resolve })
  const kv = {
    async get(key: string) {
      const value = key === DB_ROUTING_STRICT_KV_KEY ? null : JSON.stringify({ mode })
      if (gate) await gate
      return value
    },
  } as unknown as KVNamespace
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } })
  const engine = () => runWithDbRouting(env, 'fetch', () => currentDbRoutingScope()?.getEngine('core'))
  const slow = engine()
  await new Promise((resolve) => setImmediate(resolve))
  gate = null
  mode = 'pg_only'
  nowMs = 5_000
  assert.equal(await engine(), 'pg')
  nowMs = 20_000
  release()
  assert.equal(await slow, 'd1')
  assert.equal(await engine(), 'pg')
  resetDbRoutingScopeMissingCounts()
})

test('CR r4 SA #2: DB_ROUTING_STRICT=true without Hyperdrive fails closed on PG-routed domains and never writes/reads D1 (main + monitoring Workers)', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, '{"mode":"d1_only"}')
  }
  await kv.put('db:routing:v1:ops', '{"mode":"pg_only"}')
  await kv.put('db:routing:v1:execution', '{"mode":"pg_only"}')

  let mainOpsCalls = 0
  let mainExecCalls = 0
  const spyD1 = (onCall: () => void): D1Database => ({
    prepare() {
      onCall()
      return {
        bind() { return this },
        async first() { return null },
        async all() { return { results: [], success: true, meta: { rows_read: 0 } } },
        async run() { return { results: [], success: true, meta: { changes: 1 } } },
        async raw() { return [] },
      }
    },
    async batch() { onCall(); return [] },
  } as unknown as D1Database)

  // Main Worker: DB_ROUTING_STRICT='true', HYPERDRIVE intentionally unbound
  const mainEnv = makeBaseEnv(kv, {
    DB_ROUTING_STRICT: 'true',
    OPS_DB: spyD1(() => { mainOpsCalls += 1 }),
    EXECUTION_DB: spyD1(() => { mainExecCalls += 1 }),
  })
  assert.deepEqual(buildPgRoutingStatus(mainEnv, 'HYPERDRIVE'), { strict: true, hyperdrive_bound: false, kv_fallback: false })

  await runWithDbRouting(mainEnv, 'fetch', async () => {
    await assert.rejects(
      databaseForDataDomain(mainEnv, 'ops').prepare('INSERT INTO ops_test VALUES (1)').run(),
      (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_hyperdrive_binding_missing',
    )
    const flow = await freezeFlowRouting(mainEnv, ['execution'])
    await assert.rejects(
      routedExecute({
        domain: 'execution',
        db: mainEnv.EXECUTION_DB!,
        routing: flow,
        sql: { d1Sql: 'INSERT INTO exec_test VALUES (1)', pgSql: 'INSERT INTO exec_test VALUES (1)' },
        params: [],
      }),
      (err: unknown) => err instanceof PgTransportUnavailableError && err.code === 'pg_transport_not_configured',
    )
  })
  assert.equal(mainOpsCalls, 0, 'main Worker must never silently write/read D1 when routed to PG without Hyperdrive')
  assert.equal(mainExecCalls, 0, 'routedExecute must never fall back to D1 when routed to PG without Hyperdrive')

  // Monitoring Worker: DB_ROUTING_STRICT='true', HYPERDRIVE_MONITORING intentionally unbound
  resetDbRoutingScopeMissingCounts()
  let monOpsCalls = 0
  const monEnv = {
    ...makeBaseEnv(kv, {
      DB_ROUTING_STRICT: 'true',
      OPS_DB: spyD1(() => { monOpsCalls += 1 }),
    }),
    ACCESS_TEAM_DOMAIN: TEST_TEAM,
    ACCESS_AUD: TEST_AUD,
    MONITORING_READ_TOKEN: TEST_TOKEN,
  } as unknown as MonitoringEnv
  assert.deepEqual(buildPgRoutingStatus(monEnv, 'HYPERDRIVE_MONITORING'), { strict: true, hyperdrive_bound: false, kv_fallback: false })

  await runWithDbRouting(
    withAllowlistedMonitoringKv(monEnv) as unknown as Partial<Bindings>,
    'monitoring:fetch',
    async () => {
      await assert.rejects(
        monitoringDomainDb(monEnv, 'ops').prepare('SELECT 1').first(),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_hyperdrive_binding_missing',
      )
    },
    { hyperdriveBinding: monEnv.HYPERDRIVE_MONITORING, readOnly: true },
  )
  assert.equal(monOpsCalls, 0, 'monitoring Worker must never fall back to D1 when routed to PG without HYPERDRIVE_MONITORING')
  resetDbRoutingScopeMissingCounts()
})

test('CR r4 SA #2: DB_ROUTING_STRICT=true with d1_only routing leaves D1 behavior unchanged without Hyperdrive (main + monitoring Workers)', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  await kv.put(DB_ROUTING_STRICT_KV_KEY, 'true')
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, '{"mode":"d1_only"}')
  }

  // Main Worker: DB_ROUTING_STRICT='true', no HYPERDRIVE, all domains d1_only -> exact original D1 binding untouched
  const mainEnv = makeBaseEnv(kv, { DB_ROUTING_STRICT: 'true' })
  await runWithDbRouting(mainEnv, 'fetch', async () => {
    for (const domain of DATA_DOMAINS) {
      assert.equal(currentDbRoutingScope()?.getEngine(domain), 'd1')
    }
    assert.strictEqual(databaseForDataDomain(mainEnv, 'ops'), mainEnv.OPS_DB)
    assert.strictEqual(databaseForDataDomain(mainEnv, 'paper'), mainEnv.PAPER_DB)
    const runRes = await databaseForDataDomain(mainEnv, 'ops').prepare('SELECT 1').run()
    assert.equal(runRes.success, true)
  })

  // Monitoring Worker: DB_ROUTING_STRICT='true', no HYPERDRIVE_MONITORING, all domains d1_only -> HTTP 200 reading D1 normally
  resetDbRoutingScopeMissingCounts()
  let monOpsReads = 0
  const keys = await accessKeys()
  const nowMs = Date.parse('2026-12-28T06:00:00Z')
  const monOpsDb = {
    prepare(sql: string) {
      monOpsReads += 1
      return {
        bind() { return this },
        async first() {
          if (sql === OUTBOX_ACTIVE_COUNTS_SQL) {
            return {
              pending: 0, poison: 0, quarantined_unknown_table: 0,
              pending_payload: 0, pending_table_dirty: 0, pending_key_dirty: 0,
              total_payload: 0, total_table_dirty: 0, total_key_dirty: 0,
            }
          }
          if (sql === OUTBOX_OLDEST_PENDING_SQL) return null
          return null
        },
        async all() { return { results: [], success: true, meta: { rows_read: 1 } } },
      }
    },
  } as unknown as D1Database
  const monEnv = {
    ...makeBaseEnv(kv, { DB_ROUTING_STRICT: 'true', OPS_DB: monOpsDb }),
    ACCESS_TEAM_DOMAIN: TEST_TEAM,
    ACCESS_AUD: TEST_AUD,
    MONITORING_READ_TOKEN: TEST_TOKEN,
  } as unknown as MonitoringEnv
  const handler = createMonitoringHandler({ now: () => nowMs, fetch: keys.fetcher, cache: null })
  const response = await handler(
    new Request('https://monitoring.test/v1/pg-mirror/learning', { headers: await accessHeaders(keys, nowMs) }),
    monEnv,
  )
  assert.equal(response.status, 200)
  const body = await response.json() as Record<string, unknown>
  assert.deepEqual(body.pg_routing, { strict: true, hyperdrive_bound: false, kv_fallback: false })
  assert.ok(monOpsReads >= 1, 'd1_only monitoring request reads D1 normally when DB_ROUTING_STRICT=true')
  resetDbRoutingScopeMissingCounts()
})

test('CR r1: waitUntil work after the response still runs, and every client it opens is closed', async () => {
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:ops', '{"mode":"pg_only"}')
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const registry = createStaticPgSqlRegistry([{ domain: 'ops', d1Sql: 'q', pgSql: 'SELECT 1 AS ok', direction: 'read' }])
  const log: string[] = []
  let background: Promise<unknown> = Promise.resolve()
  await runWithDbRouting(env, 'fetch', async () => {
    await databaseForDataDomain(env, 'ops').prepare('q').first()
    background = (async () => {
      await new Promise((resolve) => setTimeout(resolve, 10))
      await databaseForDataDomain(env, 'ops').prepare('q').first()
      return databaseForDataDomain(env, 'ops').prepare('q').first()
    })()
  }, { clientFactory: countingClient(log), registry })
  assert.equal(log.filter((line) => line === 'end').length, 1)
  assert.deepEqual(await background, { ok: 1 })
  assert.equal(log.filter((line) => line === 'connect').length, log.filter((line) => line === 'end').length)
})

test('CR r1: a finished write is not reported as failed because its id is TEXT; advisory-lock SQL never runs unlocked', async () => {
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:ops', '{"mode":"pg_only"}')
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const log: string[] = []
  const registry = createStaticPgSqlRegistry([
    { domain: 'ops', d1Sql: 'ins ? ?', pgSql: 'INSERT INTO t(id, flag) VALUES ($1, $2) RETURNING id', direction: 'write' },
    { domain: 'ops', d1Sql: 'locked', pgSql: 'INSERT INTO t(id) VALUES (1)', direction: 'write', locks: ['pg_advisory_xact_lock(1)'] },
  ])
  const seen: unknown[][] = []
  const factory = (): PgClientLike => ({
    async connect() {},
    async query(cfg) {
      if (typeof cfg !== 'string') { log.push(cfg.text); seen.push(cfg.values ?? []) }
      return { rows: [{ id: 'uuid-1' }], rowCount: 1, fields: [{ name: 'id', dataTypeID: PG_OID.TEXT }] }
    },
    async end() {},
  })
  await runWithDbRouting(env, 'fetch', async () => {
    const db = databaseForDataDomain(env, 'ops')
    const result = await db.prepare('ins ? ?').bind('uuid-1', true).run()
    assert.equal(result.meta.changes, 1)
    assert.throws(() => result.meta.last_row_id, /pg_last_row_id_invalid/)
    assert.deepEqual(seen, [['uuid-1', 1]])
    assert.throws(() => db.prepare('ins ? ?').bind('x', new Date(0)), /pg_bind_unsupported_param/)
    assert.throws(() => db.prepare('ins ? ?').bind('x', { a: 1 }), /pg_bind_unsupported_param/)
    await assert.rejects(db.prepare('locked').run(), /pg_lock_required/)
    assert.equal(log.length, 1)
  }, { clientFactory: factory, registry })
})

test('CR r1: a batch whose returned value D1 cannot hold is rolled back, never committed', async () => {
  const env = makeBaseEnv(kvFailing({ 'db:routing:v1:ops': '{"mode":"pg_only"}' }, () => false), { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const log: string[] = []
  const registry = createStaticPgSqlRegistry([
    { domain: 'ops', d1Sql: 'w1', pgSql: 'INSERT INTO t(a) VALUES (1)', direction: 'write' },
    { domain: 'ops', d1Sql: 'r1', pgSql: 'SELECT big FROM t', direction: 'read' },
  ])
  const factory = (): PgClientLike => ({
    async connect() {},
    async query(cfg) {
      const text = typeof cfg === 'string' ? cfg : cfg.text
      log.push(text)
      return text === 'SELECT big FROM t'
        ? { rows: [{ big: '9007199254740993' }], rowCount: 1, fields: [{ name: 'big', dataTypeID: PG_OID.INT8 }] }
        : { rows: [], rowCount: 1, fields: [] }
    },
    async end() {},
  })
  await runWithDbRouting(env, 'fetch', async () => {
    const db = databaseForDataDomain(env, 'ops')
    await assert.rejects(db.batch([db.prepare('w1'), db.prepare('r1')]), /pg_bigint_unsafe_integer/)
  }, { clientFactory: factory, registry })
  assert.equal(log.at(-1), 'ROLLBACK')
  assert.ok(!log.includes('COMMIT'))
})

test('CR r1: freezeFlowRouting reuses the invocation decision and its PG connection; shadow handles follow the route', async () => {
  const values: Record<string, string> = { 'db:routing:v1:execution': '{"mode":"pg_only"}' }
  const env = makeBaseEnv(kvFailing(values, () => false), { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const log: string[] = []
  await runWithDbRouting(env, 'fetch', async () => {
    values['db:routing:v1:execution'] = '{"mode":"d1_only"}'
    const flow = await freezeFlowRouting(env, ['execution'])
    assert.equal(flow.getEngine('execution'), 'pg')
    const pg = flow.getPgExecutor('execution')
    assert.equal((await pg.query('SELECT 1 AS ok', [])).rowCount, 1)
    await pg.transaction!(async (tx) => { await tx.execute('W1', []); await tx.execute('W2', []) })
    await assert.rejects(pg.transaction!(async (tx) => { await tx.execute('BAD', []) }), (err: any) => err.code === '55P03')
    assert.deepEqual(log, ['connect', 'SELECT 1 AS ok', 'BEGIN', 'W1', 'W2', 'COMMIT', 'BEGIN', 'BAD', 'ROLLBACK'])
    assert.ok(shadowDatabaseForDataDomain(env, 'execution') instanceof PgD1Adapter)
    assert.strictEqual(shadowDatabaseForDataDomain(env, 'ops'), env.OPS_DB)
  }, {
    clientFactory: countingClient(log, (text) => text === 'BAD' ? Object.assign(new Error('secret'), { code: '55P03' }) : null),
  })
})

test('CR r1: a client timeout fails the call once, drops that client, and is not retried', async () => {
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:ops', '{"mode":"pg_only"}')
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const registry = createStaticPgSqlRegistry([
    { domain: 'ops', d1Sql: 'slow', pgSql: 'SLOW', direction: 'write' },
    { domain: 'ops', d1Sql: 'q', pgSql: 'SELECT 1 AS ok', direction: 'read' },
  ])
  const log: string[] = []
  await runWithDbRouting(env, 'fetch', async () => {
    const db = databaseForDataDomain(env, 'ops')
    await assert.rejects(db.prepare('slow').run(), /pg_adapter_error:timeout:ops/)
    assert.deepEqual(await db.prepare('q').first(), { ok: 1 })
  }, { clientFactory: countingClient(log, (text) => text === 'SLOW' ? new Error('Query read timeout') : null), registry })
  assert.deepEqual(log, ['connect', 'SLOW', 'end', 'connect', 'SELECT 1 AS ok', 'end'])
})

const LIVE_PG_DSN = process.env.PG988_TEST_DSN || ''

if (LIVE_PG_DSN) {
  let setupClient: { query: (sql: string) => Promise<unknown>; end: () => Promise<void> } | null = null

  before(async () => {
    const pgMod = await import('pg')
    const Client = pgMod.Client
    const c = new Client({ connectionString: LIVE_PG_DSN })
    await c.connect()
    setupClient = c
    await c.query(`
      DROP TABLE IF EXISTS w1_fidelity_items;
      CREATE TABLE w1_fidelity_items (
        id BIGSERIAL PRIMARY KEY,
        label TEXT,
        big_val BIGINT,
        num_val NUMERIC(18, 4),
        dbl_val DOUBLE PRECISION,
        flag BOOLEAN,
        json_col JSON,
        jsonb_col JSONB,
        dt_col DATE,
        ts_col TIMESTAMP,
        tstz_col TIMESTAMPTZ
      );
      DROP TABLE IF EXISTS w1_batch_items;
      CREATE TABLE w1_batch_items (
        id BIGSERIAL PRIMARY KEY,
        k TEXT NOT NULL UNIQUE,
        v INT NOT NULL
      );
      DROP TABLE IF EXISTS pg_mirror_outbox_v1;
      CREATE TABLE pg_mirror_outbox_v1 (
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
      await setupClient.query('DROP TABLE IF EXISTS w1_fidelity_items; DROP TABLE IF EXISTS w1_batch_items; DROP TABLE IF EXISTS pg_mirror_outbox_v1;')
      await setupClient.end()
    }
  })

  test('LIVE PG16: all 11 SPEC §2 type & return fidelity rules via PgD1Adapter', async () => {
    resetDbRoutingScopeMissingCounts()
    const kv = createMemoryKV()
    await kv.put('db:routing:v1:core', JSON.stringify({ mode: 'pg_only' }))
    const env = makeBaseEnv(kv, {
      HYPERDRIVE: { connectionString: LIVE_PG_DSN },
    })

    const D1_INSERT_RET = 'INSERT INTO w1_fidelity_items (label, big_val, num_val, dbl_val, flag, json_col, jsonb_col, dt_col, ts_col, tstz_col) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
    const D1_INSERT_NO_RET = 'INSERT INTO w1_fidelity_items (label) VALUES (?)'
    const D1_SELECT_ALL = 'SELECT id, label, big_val, num_val, dbl_val, flag, json_col, jsonb_col, dt_col, ts_col, tstz_col FROM w1_fidelity_items ORDER BY id'
    const D1_COUNT = 'SELECT COUNT(*) AS cnt FROM w1_fidelity_items'
    const D1_UNSAFE_BIGINT = 'SELECT 9007199254740992 AS too_big'
    const D1_NEG_UNSAFE_BIGINT = 'SELECT -9007199254740992 AS too_small'
    const D1_UPDATE = 'UPDATE w1_fidelity_items SET label = ? WHERE id = ?'
    const D1_MISSING_TABLE = 'SELECT * FROM w1_does_not_exist WHERE x = ?'
    const D1_MISSING_COL = 'SELECT nonexistent_col FROM w1_fidelity_items WHERE id = ?'

    const registry = createStaticPgSqlRegistry([
      {
        domain: 'core',
        d1Sql: D1_INSERT_RET,
        pgSql: 'INSERT INTO w1_fidelity_items (label, big_val, num_val, dbl_val, flag, json_col, jsonb_col, dt_col, ts_col, tstz_col) VALUES ($1, $2, $3, $4, $5, $6::json, $7::jsonb, $8::date, $9::timestamp, $10::timestamptz) RETURNING id',
        direction: 'write',
      },
      {
        domain: 'core',
        d1Sql: D1_INSERT_NO_RET,
        pgSql: 'INSERT INTO w1_fidelity_items (label) VALUES ($1)',
        direction: 'write',
      },
      {
        domain: 'core',
        d1Sql: D1_SELECT_ALL,
        pgSql: D1_SELECT_ALL,
        direction: 'read',
      },
      {
        domain: 'core',
        d1Sql: D1_COUNT,
        pgSql: D1_COUNT,
        direction: 'read',
      },
      {
        domain: 'core',
        d1Sql: D1_UNSAFE_BIGINT,
        pgSql: 'SELECT 9007199254740992::bigint AS too_big',
        direction: 'read',
      },
      {
        domain: 'core',
        d1Sql: D1_NEG_UNSAFE_BIGINT,
        pgSql: 'SELECT (-9007199254740992)::bigint AS too_small',
        direction: 'read',
      },
      {
        domain: 'core',
        d1Sql: D1_UPDATE,
        pgSql: 'UPDATE w1_fidelity_items SET label = $1 WHERE id = $2',
        direction: 'write',
      },
      {
        domain: 'core',
        d1Sql: D1_MISSING_TABLE,
        pgSql: 'SELECT * FROM w1_does_not_exist WHERE x = $1',
        direction: 'read',
      },
      {
        domain: 'core',
        d1Sql: D1_MISSING_COL,
        pgSql: 'SELECT nonexistent_col FROM w1_fidelity_items WHERE id = $1',
        direction: 'read',
      },
    ])

    await runWithDbRouting(
      env,
      'fetch',
      async () => {
        const db = databaseForDataDomain(env, 'core')
        assert.ok(db instanceof PgD1Adapter)

        // Row 1: non-empty string, safe max bigint, numeric, double, bool=true, json, jsonb, date/ts/tstz
        const ins1 = await db
          .prepare(D1_INSERT_RET)
          .bind(
            '', // empty string (distinct from NULL!)
            Number.MAX_SAFE_INTEGER,
            '12345.6789',
            3.14159,
            true,
            '{"a":1,"b":"x"}',
            '{"k":true}',
            '2026-12-27',
            '2026-12-27 09:00:00',
            '2026-12-27 09:00:00+00',
          )
          .run()
        assert.equal(ins1.success, true)
        assert.equal(ins1.meta.changes, 1)
        assert.equal(typeof ins1.meta.last_row_id, 'number')
        assert.equal(ins1.meta.last_row_id, 1)

        // Row 2: NULL label, bool=false
        const ins2 = await db
          .prepare(D1_INSERT_RET)
          .bind(null, -42, '0.25', -1.5, false, '[1,2]', '{"z":null}', '2026-12-28', '2026-12-28 13:30:00', '2026-12-28 13:30:00+00')
          .run()
        assert.equal(ins2.meta.last_row_id, 2)

        // Row 3: INSERT WITHOUT RETURNING id -> meta.changes === 1, accessing meta.last_row_id THROWS (never 0!)
        const ins3 = await db.prepare(D1_INSERT_NO_RET).bind('no_ret').run()
        assert.equal(ins3.meta.changes, 1)
        assert.throws(
          () => ins3.meta.last_row_id,
          (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_last_row_id_unavailable',
        )

        // UPDATE -> meta.changes === 1, accessing last_row_id THROWS
        const upd = await db.prepare(D1_UPDATE).bind('updated_row3', 3).run()
        assert.equal(upd.meta.changes, 1)
        assert.throws(() => upd.meta.last_row_id, /pg_last_row_id_unavailable/)

        // SELECT ALL -> verify every type
        const allRes = await db.prepare(D1_SELECT_ALL).all<Record<string, unknown>>()
        assert.equal(allRes.results.length, 3)
        const r1 = allRes.results[0]
        const r2 = allRes.results[1]

        // NULL vs "" strictly distinguishable
        assert.strictEqual(r1.label, '')
        assert.strictEqual(r2.label, null)

        // bigint -> JS number
        assert.strictEqual(typeof r1.big_val, 'number')
        assert.strictEqual(r1.big_val, Number.MAX_SAFE_INTEGER)
        assert.strictEqual(r2.big_val, -42)

        // numeric & double precision -> JS number
        assert.strictEqual(typeof r1.num_val, 'number')
        assert.strictEqual(r1.num_val, 12345.6789)
        assert.strictEqual(typeof r1.dbl_val, 'number')
        assert.strictEqual(r1.dbl_val, 3.14159)

        // boolean -> 1 / 0
        assert.strictEqual(r1.flag, 1)
        assert.strictEqual(r2.flag, 0)

        // json / jsonb -> raw string (caller calls JSON.parse)
        assert.strictEqual(typeof r1.json_col, 'string')
        assert.deepEqual(JSON.parse(r1.json_col as string), { a: 1, b: 'x' })
        assert.strictEqual(typeof r1.jsonb_col, 'string')
        assert.deepEqual(JSON.parse(r1.jsonb_col as string), { k: true })

        // date / timestamp / timestamptz -> raw text string, NEVER Date object
        assert.strictEqual(typeof r1.dt_col, 'string')
        assert.equal(r1.dt_col instanceof Date, false)
        assert.strictEqual(r1.dt_col, '2026-12-27')
        assert.strictEqual(typeof r1.ts_col, 'string')
        assert.equal(r1.ts_col instanceof Date, false)
        assert.strictEqual(r1.ts_col, '2026-12-27 09:00:00')
        assert.strictEqual(typeof r1.tstz_col, 'string')
        assert.equal(r1.tstz_col instanceof Date, false)

        // COUNT(*) -> JS number
        const cnt = await db.prepare(D1_COUNT).first<number>('cnt')
        assert.strictEqual(cnt, 3)

        // raw() & raw({ columnNames: true })
        const rawRows = await (db.prepare(D1_COUNT) as D1PreparedStatement & { raw: (opts?: { columnNames?: boolean }) => Promise<unknown[][]> }).raw({ columnNames: true })
        assert.deepEqual(rawRows, [['cnt'], [3]])

        // bigint > 2^53 - 1 and < -(2^53 - 1) THROW
        await assert.rejects(
          () => db.prepare(D1_UNSAFE_BIGINT).first(),
          (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_bigint_unsafe_integer',
        )
        await assert.rejects(
          () => db.prepare(D1_NEG_UNSAFE_BIGINT).first(),
          (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_bigint_unsafe_integer',
        )

        // Live PG 42P01 & 42703 -> redacted + matched by isMissingTableError / isMissingColumnError
        await assert.rejects(
          () => db.prepare(D1_MISSING_TABLE).bind('SENSITIVE_PARAM_XYZ').all(),
          (err: unknown) =>
            err instanceof PgD1AdapterError
            && err.code === 'pg_42P01'
            && isMissingTableError(err)
            && !err.message.includes('w1_does_not_exist')
            && !err.message.includes('SENSITIVE_PARAM_XYZ')
            && !err.message.includes('55535'),
        )
        await assert.rejects(
          () => db.prepare(D1_MISSING_COL).bind(1).all(),
          (err: unknown) =>
            err instanceof PgD1AdapterError
            && err.code === 'pg_42703'
            && isMissingColumnError(err)
            && !err.message.includes('nonexistent_col'),
        )

        // Single connection reused across all queries in this invocation!
        assert.equal(currentDbRoutingScope()?.connectionsOpened(), 1)
      },
      { registry },
    )
  })

  test('LIVE PG16: batch() runs in single BEGIN...COMMIT and rolls back ALL statements on mid-batch failure', async () => {
    const kv = createMemoryKV()
    await kv.put('db:routing:v1:ops', JSON.stringify({ mode: 'pg_only' }))
    const env = makeBaseEnv(kv, {
      HYPERDRIVE: { connectionString: LIVE_PG_DSN },
    })

    const D1_INS = 'INSERT INTO w1_batch_items (k, v) VALUES (?, ?)'
    const D1_CNT = 'SELECT COUNT(*) AS c FROM w1_batch_items'
    const registry = createStaticPgSqlRegistry([
      { domain: 'ops', d1Sql: D1_INS, pgSql: 'INSERT INTO w1_batch_items (k, v) VALUES ($1, $2) RETURNING id', direction: 'write' },
      { domain: 'ops', d1Sql: D1_CNT, pgSql: 'SELECT COUNT(*) AS c FROM w1_batch_items', direction: 'read' },
    ])

    await runWithDbRouting(
      env,
      'queue',
      async () => {
        const db = databaseForDataDomain(env, 'ops')
        // 2nd statement violates UNIQUE(k) -> entire batch MUST roll back!
        await assert.rejects(
          () => db.batch([
            db.prepare(D1_INS).bind('dup_key', 10),
            db.prepare(D1_INS).bind('dup_key', 20),
          ]),
          (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_23505',
        )
        const afterRollback = await db.prepare(D1_CNT).first<number>('c')
        assert.equal(afterRollback, 0, 'failed batch must roll back statement #1')

        // Succeeding batch commits atomically
        const okRes = await db.batch([
          db.prepare(D1_INS).bind('k1', 1),
          db.prepare(D1_INS).bind('k2', 2),
        ])
        assert.equal(okRes.length, 2)
        assert.equal(okRes[0].meta.changes, 1)
        assert.equal(okRes[1].meta.changes, 1)
        assert.equal(await db.prepare(D1_CNT).first<number>('c'), 2)
      },
      { registry },
    )
  })

  test('LIVE PG16: Monitoring Worker routes through databaseForDataDomain + HYPERDRIVE_MONITORING read-only', async () => {
    resetDbRoutingScopeMissingCounts()
    const kv = createMemoryKV()
    await kv.put('db:routing:v1:ops', JSON.stringify({ mode: 'pg_only' }))
    await kv.put('db:routing:v1:learning', JSON.stringify({ mode: 'd1_only' }))
    const keys = await accessKeys()
    const nowMs = Date.parse('2026-12-27T10:00:00Z')

    // Match the exact SQL constants executed by monitoring/pgMirror.ts:readOutboxState
    const registry = createStaticPgSqlRegistry([
      { domain: 'ops', d1Sql: OUTBOX_ACTIVE_COUNTS_SQL, pgSql: OUTBOX_ACTIVE_COUNTS_SQL, direction: 'read' },
      { domain: 'ops', d1Sql: OUTBOX_OLDEST_PENDING_SQL, pgSql: OUTBOX_OLDEST_PENDING_SQL, direction: 'read' },
    ])

    await setupClient!.query(`INSERT INTO pg_mirror_outbox_v1 (flush_id, state, kind, created_at) VALUES ('f1', 'pending', 'payload', '2026-12-27 09:50:00')`)

    const handler = createMonitoringHandler({
      now: () => nowMs,
      fetch: keys.fetcher,
      cache: null,
      pgSqlRegistry: registry,
    })

    const env = {
      KV: kv,
      OPS_DB: makeFakeD1('unused_ops_d1'),
      MARKET_DB: makeFakeD1('unused_market_d1'),
      LEARNING_DB: makeFakeD1('unused_learning_d1'),
      PAPER_DB: makeFakeD1('unused_paper_d1'),
      EXECUTION_DB: makeFakeD1('unused_exec_d1'),
      HYPERDRIVE_MONITORING: { connectionString: LIVE_PG_DSN },
      ACCESS_TEAM_DOMAIN: TEST_TEAM,
      ACCESS_AUD: TEST_AUD,
      MONITORING_READ_TOKEN: TEST_TOKEN,
    } as unknown as MonitoringEnv

    const resp = await handler(
      new Request('https://monitoring.test/v1/pg-mirror/learning', {
        headers: await accessHeaders(keys, nowMs),
      }),
      env,
    )
    assert.equal(resp.status, 200)
    const body = (await resp.json()) as { outbox: { pending: number; table_present: boolean; by_kind: { payload: number } } }
    assert.equal(body.outbox.table_present, true)
    assert.equal(body.outbox.pending, 1)
    assert.equal(body.outbox.by_kind.payload, 1)
    assert.deepEqual(getDbRoutingScopeMissingCounts(), {})
  })
}

test('CR r1 Live PG16: an idle connection killed by the server does not crash the process; the next statement reconnects', { skip: !LIVE_PG_DSN }, async () => {
  const pgMod = await import('pg') as any
  const admin = new (pgMod.Client ?? pgMod.default.Client)({ connectionString: LIVE_PG_DSN })
  await admin.connect()
  try {
    const kv = createMemoryKV()
    await kv.put('db:routing:v1:ops', '{"mode":"pg_only"}')
    const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: LIVE_PG_DSN } } as Partial<Bindings>)
    const registry = createStaticPgSqlRegistry([{ domain: 'ops', d1Sql: 'pid', pgSql: 'SELECT pg_backend_pid() AS pid', direction: 'read' }])
    await runWithDbRouting(env, 'fetch', async () => {
      const db = databaseForDataDomain(env, 'ops')
      const first = await db.prepare('pid').first<number>('pid')
      await admin.query('SELECT pg_terminate_backend($1)', [first])
      await new Promise((resolve) => setTimeout(resolve, 200))
      const second = await db.prepare('pid').first<number>('pid')
      assert.notEqual(second, first)
    }, { registry })
  } finally {
    await admin.end()
  }
})

test('S1 Live PG16: repeated PgD1Adapter queries remain unnamed (0 pg_prepared_statements after 10 runs)', { skip: !LIVE_PG_DSN }, async () => {
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:ops', '{"mode":"pg_only"}')
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: LIVE_PG_DSN } } as Partial<Bindings>)
  const registry = createStaticPgSqlRegistry([
    { domain: 'ops', d1Sql: 'echo ?', pgSql: 'SELECT $1::integer AS n', direction: 'read' },
    { domain: 'ops', d1Sql: 'prep_count', pgSql: 'SELECT COUNT(*)::integer AS cnt FROM pg_prepared_statements', direction: 'read' },
  ])
  await runWithDbRouting(env, 'fetch', async () => {
    const db = databaseForDataDomain(env, 'ops')
    for (let i = 0; i < 10; i += 1) {
      assert.equal(await db.prepare('echo ?').bind(i).first<number>('n'), i)
    }
    assert.equal(await db.prepare('prep_count').first<number>('cnt'), 0)
  }, { registry })
})

test('CR r1 glue: every generated statement resolves through the adapter default registry, in its own domain only', async () => {
  registerPgSqlRegistry(null)
  const payload = JSON.parse(readFileSync(new URL('../../../ml-controller/services/generated/pg_sql_registry.json', import.meta.url), 'utf8')) as {
    static: Array<{ domain: 'execution' | 'research'; d1_sql: string; pg_sql: string; expected_params: number; lock?: string }>
  }
  assert.ok(payload.static.length > 0)
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) await kv.put(`db:routing:v1:${domain}`, '{"mode":"pg_only"}')
  const env = makeBaseEnv(kv, { HYPERDRIVE: { connectionString: FAKE_DSN } } as Partial<Bindings>)
  const log: string[] = []
  await runWithDbRouting(env, 'fetch', async () => {
    for (const entry of payload.static) {
      const values = Array.from({ length: entry.expected_params }, () => null)
      const run = databaseForDataDomain(env, entry.domain).prepare(entry.d1_sql).bind(...values).all()
      if (/advisory/.test(entry.lock ?? '')) {
        await assert.rejects(run, /pg_lock_required/)
        continue
      }
      await run
      assert.equal(log.at(-1), entry.pg_sql)
      await assert.rejects(databaseForDataDomain(env, 'ops').prepare(entry.d1_sql).bind(...values).all(), /^PgSqlMissingError: pg_sql_missing:[0-9a-f]{8}$/)
    }
  }, { clientFactory: countingClient(log) })
  // Unified whitespace-normalized sha8 between pgD1Adapter and pgSqlRegistry
  assert.equal(sqlSha8('  SELECT\n  1   FROM  t '), sqlSha8('SELECT 1 FROM t'))
})

test('Card #1030 #7 (PR #980 Suggestion #1): Hyperdrive binding present + blank connectionString + strict OFF MUST throw (0 D1 writes)', async () => {
  resetDbRoutingScopeMissingCounts()
  let d1Touches = 0
  const spyD1 = {
    prepare() {
      d1Touches += 1
      return {
        bind() { return this },
        async run() { d1Touches += 1; return { results: [], success: true, meta: { changes: 1 } } },
        async first() { d1Touches += 1; return null },
        async all() { d1Touches += 1; return { results: [], success: true, meta: { rows_read: 0 } } },
      }
    },
    async batch() { d1Touches += 1; return [] },
  } as unknown as D1Database

  // Case 1: KV says pg_only, HYPERDRIVE binding exists with blank whitespace connectionString, DB_ROUTING_STRICT is OFF
  const kvPg = createMemoryKV()
  await kvPg.put('db:routing:v1:ops', JSON.stringify({ mode: 'pg_only' }))
  const envPg = makeBaseEnv(kvPg, {
    HYPERDRIVE: { connectionString: '   \t\n  ' },
    OPS_DB: spyD1,
  })
  assert.equal((envPg as Record<string, unknown>).DB_ROUTING_STRICT, undefined)
  await runWithDbRouting(envPg, 'fetch', async () => {
    await assert.rejects(
      databaseForDataDomain(envPg, 'ops').prepare('INSERT INTO ops_blank_dsn VALUES (1)').run(),
      (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_hyperdrive_binding_missing',
    )
  })
  assert.equal(d1Touches, 0, 'blank Hyperdrive connectionString with strict OFF must never silently write D1')

  // Case 2: KV is unreadable, HYPERDRIVE binding exists with blank whitespace connectionString, DB_ROUTING_STRICT is OFF
  resetDbRoutingScopeMissingCounts()
  const kvBroken = kvFailing({}, () => true)
  const envBroken = makeBaseEnv(kvBroken, {
    HYPERDRIVE: { connectionString: '   ' },
    OPS_DB: spyD1,
  })
  await runWithDbRouting(envBroken, 'fetch', async () => {
    await assert.rejects(
      databaseForDataDomain(envBroken, 'ops').prepare('INSERT INTO ops_blank_dsn VALUES (2)').run(),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_unreadable',
    )
  })
  assert.equal(d1Touches, 0, 'blank Hyperdrive binding + unreadable KV + strict OFF must throw, never silently write D1')
  resetDbRoutingScopeMissingCounts()
})
