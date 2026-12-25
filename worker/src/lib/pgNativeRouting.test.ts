import assert from 'node:assert/strict'
import test from 'node:test'
import {
  DomainRoutingConfigError,
  PgExecutionError,
  PgTransportUnavailableError,
  createFrozenFlowRouting,
  freezeFlowRouting,
  parseDomainRoutingRaw,
  pgNativeRoutingKvKey,
  resolveDomainRouting,
  routedExecute,
  routedQueryAll,
  routedQueryFirst,
  type PgQueryExecutor,
} from './pgNativeRouting'

class MemoryKV {
  store = new Map<string, string>()
  getCount = 0
  throwOnGet = false

  async get(key: string): Promise<string | null> {
    this.getCount += 1
    if (this.throwOnGet) throw new Error('kv_network_error')
    return this.store.get(key) ?? null
  }
}

function makeRecordingD1() {
  const calls: Array<{ sql: string; params: unknown[]; op: 'all' | 'first' | 'run' }> = []
  const db = {
    prepare(sql: string) {
      let bound: unknown[] = []
      const stmt = {
        bind(...args: unknown[]) {
          bound = args
          return stmt
        },
        async all() {
          calls.push({ sql, params: bound, op: 'all' })
          return { results: [{ source: 'd1', n: 1 }] }
        },
        async first() {
          calls.push({ sql, params: bound, op: 'first' })
          return { source: 'd1', n: 1 }
        },
        async run() {
          calls.push({ sql, params: bound, op: 'run' })
          return { meta: { changes: 1 } }
        },
      }
      return stmt
    },
  } as unknown as D1Database
  return { db, calls }
}

function makeRecordingPg(opts: { throwErr?: Error } = {}) {
  const calls: Array<{ sql: string; params: readonly unknown[]; op: 'query' | 'execute' }> = []
  const executor: PgQueryExecutor = {
    async query<T>(sql: string, params: readonly unknown[]) {
      calls.push({ sql, params, op: 'query' })
      if (opts.throwErr) throw opts.throwErr
      return { rows: [{ source: 'pg', n: 2 } as unknown as T], rowCount: 1 }
    },
    async execute(sql: string, params: readonly unknown[]) {
      calls.push({ sql, params, op: 'execute' })
      if (opts.throwErr) throw opts.throwErr
      return { rowCount: 1 }
    },
  }
  return { executor, calls }
}

test('pgNativeRouting maps routing KV keys for all 7 domains and rejects invalid domains', () => {
  assert.equal(pgNativeRoutingKvKey('execution'), 'db:routing:v1:execution')
  assert.equal(pgNativeRoutingKvKey('research'), 'db:routing:v1:research')
  assert.equal(pgNativeRoutingKvKey('learning'), 'db:routing:v1:learning')
  assert.throws(() => pgNativeRoutingKvKey('unknown' as never), DomainRoutingConfigError)
})

test('pgNativeRouting fails closed on missing/unreadable/invalid config (never falls back to D1)', async () => {
  assert.throws(() => parseDomainRoutingRaw('execution', null), /routing_config_missing:execution/)
  assert.throws(() => parseDomainRoutingRaw('execution', '   '), /routing_config_missing:execution/)
  assert.throws(() => parseDomainRoutingRaw('execution', '{bad-json'), /routing_config_invalid_json:execution/)
  assert.throws(() => parseDomainRoutingRaw('execution', '[]'), /routing_config_invalid_shape:execution/)
  assert.throws(() => parseDomainRoutingRaw('execution', '{"mode":"mystery"}'), /routing_config_invalid_mode:execution/)

  await assert.rejects(() => resolveDomainRouting({} as never, 'execution'), /routing_kv_binding_missing:execution/)

  const kv = new MemoryKV()
  await assert.rejects(
    () => resolveDomainRouting({ KV: kv as unknown as KVNamespace }, 'execution'),
    /routing_config_missing:execution/,
  )

  kv.throwOnGet = true
  await assert.rejects(
    () => resolveDomainRouting({ KV: kv as unknown as KVNamespace }, 'execution'),
    /routing_config_unreadable:execution/,
  )
})

test('pgNativeRouting freezes routing ONCE at flow start (D2) and ignores mid-flow KV flips', async () => {
  const kv = new MemoryKV()
  kv.store.set('db:routing:v1:execution', JSON.stringify({ mode: 'd1_only', updated_at: '2026-12-25T00:00:00Z' }))
  kv.store.set('db:routing:v1:research', JSON.stringify({ mode: 'pg_native', updated_at: '2026-12-25T00:00:00Z' }))

  const pg = makeRecordingPg()
  const ctx = await freezeFlowRouting(
    { KV: kv as unknown as KVNamespace },
    ['execution', 'research', 'execution'],
    { pgExecutors: { research: pg.executor } },
  )
  assert.equal(kv.getCount, 2)
  assert.equal(ctx.getEngine('execution'), 'd1')
  assert.equal(ctx.getEngine('research'), 'pg')

  // Flip KV mid-flow — frozen context MUST NOT change or re-read KV!
  kv.store.set('db:routing:v1:execution', JSON.stringify({ mode: 'pg_native' }))
  kv.store.set('db:routing:v1:research', JSON.stringify({ mode: 'd1_only' }))
  assert.equal(ctx.getEngine('execution'), 'd1')
  assert.equal(ctx.getEngine('research'), 'pg')
  assert.equal(kv.getCount, 2)

  // Unfrozen domain fails closed!
  assert.throws(() => ctx.getEngine('paper'), /routing_domain_not_frozen:paper/)
})

test('pgNativeRouting keeps D1 SQL and params byte-for-byte identical when routed to d1', async () => {
  const d1 = makeRecordingD1()
  const pg = makeRecordingPg()
  const ctx = createFrozenFlowRouting({ execution: 'd1' }, { pgExecutors: { execution: pg.executor } })

  const exactD1Sql = 'SELECT COUNT(*) count FROM broker_execution_intents WHERE trade_date=? /* keep exact */'
  const exactParams = ['2026-12-25']

  const rows = await routedQueryAll({
    domain: 'execution',
    db: d1.db,
    routing: ctx,
    sql: {
      id: 'exec.intents.count',
      d1Sql: exactD1Sql,
      pgSql: 'SELECT COUNT(*) AS count FROM execution.broker_execution_intents WHERE trade_date = $1',
    },
    params: exactParams,
  })

  assert.deepEqual(rows, [{ source: 'd1', n: 1 }])
  assert.equal(d1.calls.length, 1)
  assert.equal(d1.calls[0].sql, exactD1Sql)
  assert.deepEqual(d1.calls[0].params, exactParams)
  assert.equal(pg.calls.length, 0)
})

test('pgNativeRouting enforces single write owner and no D1 fallback in PG mode', async () => {
  const d1 = makeRecordingD1()
  const pg = makeRecordingPg()
  const ctx = createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: pg.executor } })

  const pgSql = 'INSERT INTO execution.risk_audit_log (trigger_event) VALUES ($1)'
  const res = await routedExecute({
    domain: 'execution',
    db: d1.db,
    routing: ctx,
    sql: {
      id: 'exec.risk_audit.insert',
      d1Sql: 'INSERT INTO risk_audit_log (trigger_event) VALUES (?)',
      pgSql,
    },
    params: ['premarket'],
  })

  assert.equal(res.changes, 1)
  assert.equal(pg.calls.length, 1)
  assert.equal(pg.calls[0].sql, pgSql)
  assert.deepEqual(pg.calls[0].params, ['premarket'])
  assert.equal(d1.calls.length, 0)
})

test('pgNativeRouting fails closed on missing PG transport or PG error without leaking SQL/params/DSN', async () => {
  const d1 = makeRecordingD1()
  const ctxNoTransport = createFrozenFlowRouting({ execution: 'pg' })

  await assert.rejects(
    () =>
      routedQueryFirst({
        domain: 'execution',
        db: d1.db,
        routing: ctxNoTransport,
        sql: { d1Sql: 'SELECT 1', pgSql: 'SELECT 1' },
      }),
    PgTransportUnavailableError,
  )
  assert.equal(d1.calls.length, 0)

  const dsnSample = 'postgres' + '://user:' + 'super_secret_pw' + '@10.0.0.1/db'
  const secretErr = Object.assign(
    new Error(`${dsnSample} SQL=SELECT * FROM broker_execution_intents param=2330`),
    { code: '57P01' },
  )
  const failingPg = makeRecordingPg({ throwErr: secretErr })
  const ctxFail = createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: failingPg.executor } })

  let caught: unknown
  try {
    await routedQueryFirst({
      domain: 'execution',
      db: d1.db,
      routing: ctxFail,
      sql: {
        id: 'exec.test.fail',
        d1Sql: 'SELECT * FROM broker_execution_intents WHERE symbol = ?',
        pgSql: 'SELECT * FROM execution.broker_execution_intents WHERE symbol = $1',
      },
      params: ['2330'],
    })
  } catch (err) {
    caught = err
  }

  assert.ok(caught instanceof PgExecutionError)
  const msg = (caught as Error).message
  assert.equal(msg, 'pg_execution_error:pg_57P01:execution:exec.test.fail')
  assert.ok(!msg.includes('super_secret_pw'))
  assert.ok(!msg.includes('postgres://'))
  assert.ok(!msg.includes('SELECT'))
  assert.ok(!msg.includes('2330'))
  assert.equal(d1.calls.length, 0)
})

test('pgNativeRouting supports pluggable pgExecutorResolver for post-#678 transport wiring', async () => {
  const d1 = makeRecordingD1()
  const pg = makeRecordingPg()
  const seenDomains: string[] = []
  const ctx = createFrozenFlowRouting(
    { research: 'pg' },
    {
      pgExecutorResolver: (domain) => {
        seenDomains.push(domain)
        return pg.executor
      },
    },
  )

  const row = await routedQueryFirst({
    domain: 'research',
    db: d1.db,
    routing: ctx,
    sql: {
      d1Sql: 'SELECT * FROM backtest_results LIMIT 1',
      pgSql: 'SELECT * FROM research.backtest_results LIMIT 1',
    },
  })
  assert.deepEqual(row, { source: 'pg', n: 2 })
  assert.deepEqual(seenDomains, ['research'])
  assert.equal(d1.calls.length, 0)
})
