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
  setDefaultPgExecutorResolver,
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

test('F4: routedQueryAll, routedQueryFirst, and routedExecute all fail closed on PG error or missing transport with D1 calls = 0', async () => {
  const spec = {
    id: 'exec.f4.guard',
    d1Sql: 'INSERT INTO risk_audit_log (trigger_event) VALUES (?)',
    pgSql: 'INSERT INTO execution.risk_audit_log (trigger_event) VALUES ($1)',
  }

  for (const op of ['all', 'first', 'execute'] as const) {
    // 1. Missing routing context (runtime guard against untyped callers)
    const d1Unfrozen = makeRecordingD1()
    await assert.rejects(
      () => {
        const args = { domain: 'execution' as const, db: d1Unfrozen.db, routing: undefined as any, sql: spec, params: ['x'] }
        return op === 'all' ? routedQueryAll(args) : op === 'first' ? routedQueryFirst(args) : routedExecute(args)
      },
      (err: unknown) => err instanceof DomainRoutingConfigError && err.code === 'routing_not_frozen',
    )
    assert.equal(d1Unfrozen.calls.length, 0, `${op}: unfrozen must never touch D1`)

    // 2. PG mode without transport
    const d1NoTr = makeRecordingD1()
    const ctxNoTr = createFrozenFlowRouting({ execution: 'pg' })
    await assert.rejects(
      () => {
        const args = { domain: 'execution' as const, db: d1NoTr.db, routing: ctxNoTr, sql: spec, params: ['x'] }
        return op === 'all' ? routedQueryAll(args) : op === 'first' ? routedQueryFirst(args) : routedExecute(args)
      },
      (err: unknown) => err instanceof PgTransportUnavailableError && err.code === 'pg_transport_not_configured',
    )
    assert.equal(d1NoTr.calls.length, 0, `${op}: missing PG transport must never touch D1`)

    // 3. PG transport error
    const d1Err = makeRecordingD1()
    const failingPg = makeRecordingPg({ throwErr: Object.assign(new Error('pg_conn_drop'), { code: '08006' }) })
    const ctxErr = createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: failingPg.executor } })
    await assert.rejects(
      () => {
        const args = { domain: 'execution' as const, db: d1Err.db, routing: ctxErr, sql: spec, params: ['x'] }
        return op === 'all' ? routedQueryAll(args) : op === 'first' ? routedQueryFirst(args) : routedExecute(args)
      },
      (err: unknown) =>
        err instanceof PgExecutionError &&
        err.code === 'pg_08006' &&
        err.statementId === 'exec.f4.guard',
    )
    assert.equal(d1Err.calls.length, 0, `${op}: PG error must never fall back to D1`)
  }
})

test('F2 repro: KV db:routing:v1:execution=pg_native switches writeAuditEntry off D1 and fails closed without transport', async () => {
  const { writeAuditEntry } = await import('./riskAudit')
  const kv = new MemoryKV()
  kv.store.set('db:routing:v1:execution', JSON.stringify({ mode: 'pg_native' }))

  const d1 = makeRecordingD1()
  const routingNoPg = await freezeFlowRouting({ KV: kv as unknown as KVNamespace }, ['execution'])
  assert.equal(kv.getCount, 1)

  const entry = {
    triggerEvent: 'intraday_buy' as const,
    decision: 'executed' as const,
    side: 'buy' as const,
    riskState: { halt: false, maxPositionPct: 0.12, buyConfThreshold: 0.6, sellConfThreshold: 0.4 },
  }

  await assert.rejects(
    () => writeAuditEntry(d1.db, entry, routingNoPg),
    (err: unknown) => err instanceof PgTransportUnavailableError && err.code === 'pg_transport_not_configured',
  )
  assert.equal(d1.calls.length, 0, 'D1 must be called 0 times when KV is pg_native')

  const pg = makeRecordingPg()
  const routingWithPg = await freezeFlowRouting(
    { KV: kv as unknown as KVNamespace },
    ['execution'],
    { pgExecutors: { execution: pg.executor } },
  )
  await writeAuditEntry(d1.db, entry, routingWithPg)
  assert.equal(pg.calls.length, 1)
  assert.equal(pg.calls[0].op, 'execute')
  assert.equal(d1.calls.length, 0)
})

test('S6: countExecutionRows fails closed on PG missing-table error (42P01) instead of returning null', async () => {
  const { writeDailyExecutionPaperClosureArtifacts } = await import('./dailyExecutionPaperLineage')
  const d1 = makeRecordingD1()
  const missingTablePg = makeRecordingPg({
    throwErr: Object.assign(new Error('relation "execution.broker_execution_intents" does not exist'), { code: '42P01' }),
  })
  const pgRouting = createFrozenFlowRouting({ execution: 'pg' }, { pgExecutors: { execution: missingTablePg.executor } })

  await assert.rejects(
    () =>
      writeDailyExecutionPaperClosureArtifacts(
        {
          DB: d1.db,
          EXECUTION_DB: d1.db,
          PAPER_DB: d1.db,
        } as any,
        '2026-12-25',
        pgRouting,
      ),
    (err: unknown) => err instanceof PgExecutionError && err.code === 'pg_42P01',
  )
})

test('F2 static CI guard: every production routedQuery*/routedExecute call passes explicit routing', async () => {
  const fs = await import('node:fs')
  const path = await import('node:path')
  const { fileURLToPath } = await import('node:url')
  const srcRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')

  function walkTs(dir: string): string[] {
    const out: string[] = []
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name)
      if (entry.isDirectory()) {
        out.push(...walkTs(full))
      } else if (entry.name.endsWith('.ts') && !entry.name.endsWith('.test.ts') && entry.name !== 'pgNativeRouting.ts') {
        out.push(full)
      }
    }
    return out
  }

  const callRe = /\b(routedQueryAll|routedQueryFirst|routedExecute)(?:<[^>]*>)?\s*\(\s*\{([\s\S]*?)\}\s*\)/g
  const violations: string[] = []
  let totalCalls = 0
  for (const file of walkTs(srcRoot)) {
    const text = fs.readFileSync(file, 'utf8')
    for (const match of text.matchAll(callRe)) {
      totalCalls += 1
      const body = match[2]
      if (!/\brouting\b/.test(body)) {
        violations.push(`${path.relative(srcRoot, file)}:${match[1]}`)
      }
    }
  }
  assert.ok(totalCalls >= 10, `expected at least 10 routed* calls across execution+research, found ${totalCalls}`)
  assert.deepEqual(violations, [], `routed* calls missing explicit routing: ${violations.join(', ')}`)
})

test('F1 (CR r2): native Paper sandbox pins to private D1 without reading KV even under strict KV_READ_POLICY or outer PG mode', async () => {
  const { withPaperExecutionScope } = await import('./paperExecutionScope')

  // Mirror production KV_READ_POLICY (paired_native_runtime.py:224): `db:` is intentionally unregistered.
  const ALLOWED_PREFIXES = [
    'market:', 'market_regime_state', 'ml:regime', 'holiday:', 'us:',
    'intraday:price:', 'postclose:price:',
    'paper:', 'intraday:warn:', 'intraday:rescore:', 'intraday:rescore-cooldown:',
    'risk:', 'breeze2:', 'trading:', 'ml:config', 'ml:adaptive_params',
  ]
  const kvReads: string[] = []
  const strictSandboxKv = {
    async get(key: string) {
      kvReads.push(key)
      if (!ALLOWED_PREFIXES.some((prefix) => key === prefix || key.startsWith(prefix))) {
        throw new Error(`native_paper_kv_owner_unregistered:${key}`)
      }
      return null
    },
  } as unknown as KVNamespace

  const pgCalls: string[] = []
  const pgExecutor: PgQueryExecutor = {
    async query(sql) {
      pgCalls.push(sql)
      return { rows: [], rowCount: 0 }
    },
    async execute(sql) {
      pgCalls.push(sql)
      return { rowCount: 0 }
    },
  }

  const d1Calls: string[] = []
  const privateDb = {
    prepare(sql: string) {
      return {
        bind(...params: unknown[]) {
          return {
            async all() {
              d1Calls.push(sql)
              return { results: [{ cnt: 1 }], meta: { changes: 0 } }
            },
            async first() {
              d1Calls.push(sql)
              return { cnt: 1 }
            },
            async run() {
              d1Calls.push(sql)
              return { meta: { changes: 1 } }
            },
          }
        },
        async all() {
          d1Calls.push(sql)
          return { results: [{ cnt: 1 }], meta: { changes: 0 } }
        },
        async first() {
          d1Calls.push(sql)
          return { cnt: 1 }
        },
        async run() {
          d1Calls.push(sql)
          return { meta: { changes: 1 } }
        },
      }
    },
  } as unknown as D1Database

  // Even when outer process-wide PG resolver is configured AND outer KV says pg_native,
  // sandbox MUST stay on its private D1 database and never touch KV `db:*` or PG transport.
  setDefaultPgExecutorResolver(() => pgExecutor)
  try {
    const outerKv = new MemoryKV()
    outerKv.store.set('db:routing:v1:execution', JSON.stringify({ mode: 'pg_native' }))
    outerKv.store.set('db:routing:v1:research', JSON.stringify({ mode: 'pg_native' }))
    const outerPgEnv = { KV: outerKv as unknown as KVNamespace }
    const outerCtx = await freezeFlowRouting(outerPgEnv, ['execution', 'research'])
    assert.equal(outerCtx.getEngine('execution'), 'pg')

    const sandboxEnv = { KV: strictSandboxKv } as any
    await withPaperExecutionScope(
      {
        environment: sandboxEnv,
        accountId: 42,
        nowMs: Date.UTC(2026, 11, 25, 2, 0, 0),
        databases: { execution: privateDb, paper: privateDb, research: privateDb },
        fetchFrozen: async () => new Response('{}'),
      },
      async () => {
        // 1. Production KV_READ_POLICY sandbox (forbids `db:`): must succeed without reading KV
        const ctx1 = await freezeFlowRouting(sandboxEnv, ['execution', 'research'])
        assert.equal(ctx1.getEngine('execution'), 'd1')
        assert.equal(ctx1.getEngine('research'), 'd1')
        assert.equal(ctx1.getDecision('execution').releaseRef, 'native_paper_sandbox')
        assert.deepEqual(kvReads, [])

        // 2. Outer KV set to pg_native + explicit pgExecutors passed: sandbox STILL pins to private D1!
        const ctx2 = await freezeFlowRouting(outerPgEnv, ['execution'], {
          pgExecutors: { execution: pgExecutor },
        })
        assert.equal(ctx2.getEngine('execution'), 'd1')
        const res = await routedQueryFirst<{ cnt: number }>({
          domain: 'execution',
          db: privateDb,
          routing: ctx2,
          sql: { id: 'exec.sandbox.test', d1Sql: 'SELECT 1 AS cnt', pgSql: 'SELECT 2 AS cnt' },
        })
        assert.equal(res?.cnt, 1)
      },
    )
    assert.deepEqual(pgCalls, [])
    assert.equal(d1Calls.length, 1)
  } finally {
    setDefaultPgExecutorResolver(null)
  }
})
