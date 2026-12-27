import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import { isMissingColumnError, isMissingTableError } from './d1ErrorClassification'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  createStaticPgSqlRegistry,
  currentDbRoutingScope,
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
  setDbRoutingStrictForTesting,
  sqlSha8,
  type PgClientLike,
  type PgCustomTypes,
  type PgQueryConfigLike,
  type PgRawQueryResult,
} from './pgD1Adapter'
import { DomainRoutingConfigError } from './pgNativeRouting'
import { createMemoryKV } from './sqliteTestHarness.testSupport'
import { accessHeaders, accessKeys, TEST_AUD, TEST_TEAM, TEST_TOKEN } from '../monitoring/monitoringAuth.testSupport'
import { createMonitoringHandler } from '../monitoring/index'
import type { MonitoringEnv } from '../monitoring/env'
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

  // Next invocation sees the new KV routing ('pg_only')
  await runWithDbRouting(env, 'scheduled', async () => {
    const db = databaseForDataDomain(env, 'core')
    assert.ok(db instanceof PgD1Adapter)
  })
})

test('missing scope handling: strict OFF records telemetry and falls back to D1; strict ON throws fail-closed', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  const env = makeBaseEnv(kv)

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
  const env = makeBaseEnv(kv)

  await runWithDbRouting(env, 'queue', async () => {
    assert.strictEqual(databaseForDataDomain(env, 'core'), env.CORE_DB)
    assert.throws(
      () => databaseForDataDomain(env, 'market'),
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_config_missing' && err.domain === 'market',
    )
  })

  // Corrupt JSON fails closed even when strict is OFF
  resetDbRoutingScopeMissingCounts()
  const kv2 = createMemoryKV()
  await kv2.put('db:routing:v1:ops', '{not-valid-json')
  const env2 = makeBaseEnv(kv2)
  await runWithDbRouting(env2, 'fetch', async () => {
    assert.throws(
      () => databaseForDataDomain(env2, 'ops'),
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
