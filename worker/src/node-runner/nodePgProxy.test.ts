import assert from 'node:assert/strict'
import fs from 'node:fs'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { execFileSync } from 'node:child_process'
import type { Bindings } from '../types'
import {
  databaseForDataDomain,
  shadowDatabaseForDataDomain,
  type DataDomain,
} from '../lib/dataDomainRegistry'
import { withPaperExecutionScope, type PaperExecutionPorts } from '../lib/paperExecutionScope'
import { createFrozenFlowRouting, freezeFlowRouting, routedQueryAll } from '../lib/pgNativeRouting'
import {
  classifyD1WriteErrorOutcome,
  createAtomicReadOnlyDetectionD1,
} from '../lib/learningMirrorRecorder'
import { withNodeSpoolLearningMirror } from '../lib/learningMirrorNodeSpool'
import {
  currentDbRoutingScope,
  resolvePgD1AdapterForDomain,
  runWithDbRouting,
} from '../lib/pgD1Adapter'
import type { DomainRoutingDecision } from '../lib/pgNativeRouting'
import {
  NODE_DB_ROUTING_JSON_ENV,
  NODE_D1_PROXY_TOKEN_ENV,
  NODE_D1_PROXY_URL_ENV,
  RestD1Database,
  createNodeProxyPgExecutor,
  isReadOnlyProxySql,
  readFrozenNodeProxyRouting,
  resolveLocalProxyMaxRetries,
  validateLoopbackProxyUrl,
  type FrozenNodeProxyRouting,
} from './cloudflareRestBindings'

const ALL_DOMAINS: readonly DataDomain[] = [
  'core',
  'market',
  'learning',
  'ops',
  'execution',
  'paper',
  'research',
]

function makeFrozenRoutingJson(overrides: Partial<Record<DataDomain, { engine: 'd1' | 'pg'; raw_mode: string }>> = {}): string {
  const domains: Record<string, { engine: string; raw_mode: string; updated_at: null; release_ref: string }> = {}
  for (const d of ALL_DOMAINS) {
    const ov = overrides[d]
    domains[d] = {
      engine: ov?.engine ?? 'd1',
      raw_mode: ov?.raw_mode ?? (ov?.engine === 'pg' ? 'pg_native' : 'd1_only'),
      updated_at: null,
      release_ref: 'test-ref',
    }
  }
  return JSON.stringify({ strict: false, domains })
}

function makeFrozenRoutingObject(
  proxyUrl: string,
  proxyToken: string,
  overrides: Partial<Record<DataDomain, { engine: 'd1' | 'pg'; rawMode: DomainRoutingDecision['rawMode'] }>> = {},
): FrozenNodeProxyRouting {
  const domains = {} as Record<DataDomain, DomainRoutingDecision>
  for (const d of ALL_DOMAINS) {
    const ov = overrides[d]
    domains[d] = Object.freeze({
      domain: d,
      engine: ov?.engine ?? 'd1',
      rawMode: ov?.rawMode ?? (ov?.engine === 'pg' ? 'pg_native' : 'd1_only'),
      updatedAt: null,
      releaseRef: 'test-ref',
    })
  }
  return Object.freeze({
    proxyUrl,
    proxyToken,
    strict: false,
    domains: Object.freeze(domains),
  })
}

async function withMockFetch<T>(
  handler: (url: string, init?: RequestInit) => Promise<Response>,
  fn: (calls: Array<{ url: string; init?: RequestInit }>) => Promise<T>,
): Promise<T> {
  const origFetch = globalThis.fetch
  const calls: Array<{ url: string; init?: RequestInit }> = []
  globalThis.fetch = async (input, init) => {
    const url = String(input)
    calls.push({ url, init })
    return handler(url, init)
  }
  try {
    return await fn(calls)
  } finally {
    globalThis.fetch = origFetch
  }
}

// ── §2.5 #1: All-D1 byte-for-byte zero-change fast path ──────────────────────

test('SPEC §2.5 #1: all-D1 fast path produces byte-identical URL, headers, and payload', async () => {
  assert.equal(readFrozenNodeProxyRouting({}), null)

  const savedEnv = {
    CF_ACCOUNT_ID: process.env.CF_ACCOUNT_ID,
    CF_API_TOKEN: process.env.CF_API_TOKEN,
    CF_D1_MARKET_DB_ID: process.env.CF_D1_MARKET_DB_ID,
    D1_CLIENT_MAX_RETRIES: process.env.D1_CLIENT_MAX_RETRIES,
  }
  process.env.CF_ACCOUNT_ID = 'acct-all-d1'
  process.env.CF_API_TOKEN = 'cf-token-all-d1'
  process.env.CF_D1_MARKET_DB_ID = 'db-market-all-d1'
  process.env.D1_CLIENT_MAX_RETRIES = '2'

  try {
    const baselineDb = RestD1Database.fromEnv('CF_D1_MARKET_DB_ID')
    const routedDb = RestD1Database.fromEnvForDomain('CF_D1_MARKET_DB_ID', 'market', null)
    assert.equal(baselineDb.isLocalProxy, false)
    assert.equal(routedDb.isLocalProxy, false)

    const okBody = JSON.stringify({ success: true, result: [{ success: true, results: [{ n: 1 }], meta: { changes: 0 } }] })
    let baselineReq: { url: string; headers: unknown; body: unknown } | null = null
    let routedReq: { url: string; headers: unknown; body: unknown } | null = null

    await withMockFetch(async () => new Response(okBody, { status: 200 }), async (calls) => {
      await baselineDb.prepare('SELECT 1 AS n WHERE ? = 1').bind(1).all()
      baselineReq = { url: calls[0].url, headers: calls[0].init?.headers, body: calls[0].init?.body }
    })
    await withMockFetch(async () => new Response(okBody, { status: 200 }), async (calls) => {
      await routedDb.prepare('SELECT 1 AS n WHERE ? = 1').bind(1).all()
      routedReq = { url: calls[0].url, headers: calls[0].init?.headers, body: calls[0].init?.body }
    })

    assert.deepEqual(routedReq, baselineReq)
    assert.equal(
      (routedReq as unknown as { url: string }).url,
      'https://api.cloudflare.com/client/v4/accounts/acct-all-d1/d1/database/db-market-all-d1/query',
    )
  } finally {
    for (const [k, v] of Object.entries(savedEnv)) {
      if (v === undefined) delete process.env[k]
      else process.env[k] = v
    }
  }
})

// ── §2.5 #3: Security (strict loopback URL validation + fail-closed config) ──

test('SPEC §2.5 #3: validateLoopbackProxyUrl accepts only loopback http and rejects non-loopback/userinfo/https', () => {
  assert.equal(validateLoopbackProxyUrl('http://127.0.0.1:43210'), 'http://127.0.0.1:43210')
  assert.equal(validateLoopbackProxyUrl('http://127.0.0.1:43210/'), 'http://127.0.0.1:43210')
  assert.equal(validateLoopbackProxyUrl('http://localhost:43210'), 'http://localhost:43210')
  assert.equal(validateLoopbackProxyUrl('http://[::1]:43210'), 'http://[::1]:43210')

  for (const bad of [
    '',
    'not-a-url',
    'https://127.0.0.1:43210',
    'https://api.cloudflare.com',
    'http://evil.example.com:8080',
    'http://10.0.0.1:8080',
    'http://169.254.169.254/latest/meta-data',
    'http://0.0.0.0:8080',
    'http://127.0.0.2:8080',
    'http://127.0.0.1.evil.com:8080',
    'http://user:pass@127.0.0.1:8080',
    'file:///etc/passwd',
  ]) {
    assert.throws(
      () => new RestD1Database({
        accountId: 'acc',
        databaseId: 'db',
        apiToken: 'tok',
        maxRetries: 1,
        proxyUrl: bad,
      }),
      /d1_proxy_url_/,
      `expected rejection for ${bad}`,
    )
  }

  // Missing bearer token when proxyUrl is set fails closed
  assert.throws(
    () => new RestD1Database({
      accountId: 'acc',
      databaseId: 'db',
      apiToken: '   ',
      maxRetries: 1,
      proxyUrl: 'http://127.0.0.1:43210',
    }),
    /d1_proxy_token_missing/,
  )

  // Incomplete proxy env fails closed
  assert.throws(
    () => readFrozenNodeProxyRouting({
      [NODE_D1_PROXY_URL_ENV]: 'http://127.0.0.1:43210',
      [NODE_DB_ROUTING_JSON_ENV]: makeFrozenRoutingJson({ market: { engine: 'pg', raw_mode: 'pg_native' } }),
    }),
    /node_d1_proxy_config_incomplete/,
  )
})

// ── §2.5 #2: Mixed routing + ZERO KV re-read in Node ─────────────────────────

test('SPEC §2.5 #2: mixed routing sends d1 domains to Cloudflare and pg domains to loopback proxy with 0 KV reads', async () => {
  const kvCalls: string[] = []
  const throwingKv = {
    async get(key: string) {
      kvCalls.push(key)
      throw new Error(`KV must NOT be re-read in Node proxy mode (key=${key})`)
    },
  } as unknown as KVNamespace

  const frozen = readFrozenNodeProxyRouting({
    [NODE_D1_PROXY_URL_ENV]: 'http://127.0.0.1:54321',
    [NODE_D1_PROXY_TOKEN_ENV]: 'ephemeral-test-token-abc',
    [NODE_DB_ROUTING_JSON_ENV]: makeFrozenRoutingJson({
      market: { engine: 'pg', raw_mode: 'pg_native' },
      ops: { engine: 'd1', raw_mode: 'd1_only' },
    }),
  })
  assert.ok(frozen !== null)

  const marketDb = new RestD1Database({
    accountId: 'acct-1',
    databaseId: 'db-market',
    apiToken: frozen.proxyToken,
    maxRetries: 2,
    proxyUrl: frozen.proxyUrl,
    domain: 'market',
  })
  const opsDb = new RestD1Database({
    accountId: 'acct-1',
    databaseId: 'db-ops',
    apiToken: 'cf-api-token-direct',
    maxRetries: 2,
  })
  const env = {
    MARKET_DB: marketDb,
    OPS_DB: opsDb,
    MULTI_D1_ACTIVE_DOMAINS: 'market,ops',
    MULTI_D1_STRICT: 'true',
    KV: throwingKv,
  } as unknown as Bindings

  const okResp = (tag: string) => new Response(
    JSON.stringify({ success: true, result: [{ success: true, results: [{ tag }], meta: { changes: 0 } }] }),
    { status: 200 },
  )

  await withMockFetch(async (url) => (url.startsWith('http://127.0.0.1:54321') ? okResp('pg-proxy') : okResp('cf-d1')), async (calls) => {
    await runWithDbRouting(
      env,
      'job:test-mixed',
      async () => {
        const scope = currentDbRoutingScope()
        assert.ok(scope?.isNodeProxy)
        assert.equal(scope?.getEngine('market'), 'pg')
        assert.equal(scope?.getEngine('ops'), 'd1')

        const marketRes = await databaseForDataDomain(env, 'market').prepare('SELECT 1').all<{ tag: string }>()
        const opsRes = await databaseForDataDomain(env, 'ops').prepare('SELECT 1').all<{ tag: string }>()
        assert.equal(marketRes.results[0].tag, 'pg-proxy')
        assert.equal(opsRes.results[0].tag, 'cf-d1')
      },
      {
        frozenNodeProxyRouting: {
          strict: frozen.strict,
          domains: frozen.domains,
          pgExecutorResolver: (domain) => (
            frozen.domains[domain].engine === 'pg'
              ? createNodeProxyPgExecutor(domain, frozen)
              : null
          ),
        },
      },
    )

    assert.equal(kvCalls.length, 0, 'Node MUST NOT re-read KV when frozen routing is provided')
    assert.equal(calls.length, 2)
    assert.equal(calls[0].url, 'http://127.0.0.1:54321/client/v4/accounts/acct-1/d1/database/db-market/query')
    assert.equal((calls[0].init?.headers as Record<string, string>).Authorization, 'Bearer ephemeral-test-token-abc')
    assert.equal((calls[0].init?.headers as Record<string, string>)['X-SV-Domain'], 'market')
    assert.equal(calls[1].url, 'https://api.cloudflare.com/client/v4/accounts/acct-1/d1/database/db-ops/query')
    assert.equal((calls[1].init?.headers as Record<string, string>).Authorization, 'Bearer cf-api-token-direct')
  })
})

// ── Paper sandbox: 0 statements to production PG, whatever the routing says ──

test('Paper sandbox inside a PG-routed Node job sends 0 statements to production PG', async () => {
  const allPg = Object.fromEntries(ALL_DOMAINS.map((d) => [d, { engine: 'pg', rawMode: 'pg_native' }])) as
    Parameters<typeof makeFrozenRoutingObject>[2]
  const frozen = makeFrozenRoutingObject('http://127.0.0.1:45999', 'tok-sandbox', allPg)
  const bindingName = (d: DataDomain) => `${d.toUpperCase()}_DB`
  const prodEnv = {
    MULTI_D1_ACTIVE_DOMAINS: ALL_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    ...Object.fromEntries(ALL_DOMAINS.map((d) => [bindingName(d), RestD1Database.fromEnvForDomain('CF_UNSET', d, frozen)])),
  } as unknown as Bindings
  const privateDb = {
    prepare: () => ({ all: async () => ({ results: [{ from: 'private' }] }) }),
  } as unknown as D1Database
  const databases = Object.fromEntries(ALL_DOMAINS.map((d) => [d, privateDb]))
  const sandboxEnv = {
    MULTI_D1_ACTIVE_DOMAINS: ALL_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    ...Object.fromEntries(ALL_DOMAINS.map((d) => [bindingName(d), privateDb])),
  } as unknown as Bindings
  const ports: PaperExecutionPorts = {
    environment: sandboxEnv, accountId: 9, nowMs: 1, databases,
    fetchFrozen: async () => { throw new Error('no network') },
  }
  const scopeOptions = {
    frozenNodeProxyRouting: {
      strict: true,
      domains: frozen.domains,
      pgExecutorResolver: (d: DataDomain) => createNodeProxyPgExecutor(d, frozen),
    },
  }
  const okBody = JSON.stringify({ success: true, result: [{ success: true, results: [{ from: 'PROD_PG' }], meta: {} }] })

  await withMockFetch(async () => new Response(okBody, { status: 200 }), async (calls) => {
    const outerPgFlow = createFrozenFlowRouting({ paper: 'pg' })
    await runWithDbRouting(prodEnv, 'job:sandbox', async () => {
      // The sandbox environment only ever sees its private database.
      await withPaperExecutionScope(ports, async () => {
        for (const d of ALL_DOMAINS) {
          for (const db of [databaseForDataDomain(sandboxEnv, d), shadowDatabaseForDataDomain(sandboxEnv, d)!]) {
            assert.equal((await db.prepare('SELECT 1').all<{ from: string }>()).results[0].from, 'private')
          }
        }
        const flow = await freezeFlowRouting(sandboxEnv, ['paper'])
        assert.equal(flow.getEngine('paper'), 'd1')
        // A PG flow frozen outside the sandbox gets no production executor inside it.
        await assert.rejects(
          routedQueryAll({
            domain: 'paper', db: privateDb, routing: outerPgFlow, sql: { d1Sql: 'SELECT 1', pgSql: 'SELECT 1' },
          }),
          /pg_transport_not_configured/,
        )
      })
      // The production environment leaking into the sandbox fails closed on both lookups.
      for (const lookup of [databaseForDataDomain, shadowDatabaseForDataDomain]) {
        await assert.rejects(
          withPaperExecutionScope(ports, async () => {
            await lookup(prodEnv, 'paper')!.prepare('SELECT 1').all()
          }),
          /paper_execution_unscoped_database:paper/,
        )
      }
    }, scopeOptions)
    assert.equal(calls.length, 0, 'production PG must receive 0 statements from the sandbox')

    // Worker transport (Hyperdrive): the resolver itself refuses, even when called directly.
    const kvEnv = {
      ...sandboxEnv, HYPERDRIVE: { connectionString: 'postgres://unused.invalid/db' },
      KV: { get: async (key: string) => (key.startsWith('db:routing:v1:') ? '{"mode":"pg_only"}' : null) },
    } as unknown as Bindings
    await runWithDbRouting(kvEnv, 'fetch', async () => {
      assert.ok(resolvePgD1AdapterForDomain(kvEnv, 'paper'))
      await withPaperExecutionScope(ports, async () => {
        for (const d of ALL_DOMAINS) assert.equal(resolvePgD1AdapterForDomain(kvEnv, d), null)
      })
    })
  })
})

// ── §2.5 #4: Atomic single-HTTP-request batch on local proxy ─────────────────

test('SPEC §2.5 #4: local proxy sends entire batch in ONE HTTP request (even above chunk size)', async () => {
  const savedChunk = process.env.SCREENER_D1_RAW_BATCH_SIZE
  process.env.SCREENER_D1_RAW_BATCH_SIZE = '2'
  try {
    const db = new RestD1Database({
      accountId: 'acc',
      databaseId: 'db-market',
      apiToken: 'tok-1',
      maxRetries: 3,
      proxyUrl: 'http://127.0.0.1:40000',
      domain: 'market',
    })
    const stmts = [1, 2, 3, 4, 5].map((i) => db.prepare('INSERT INTO t(x) VALUES (?)').bind(i))
    await withMockFetch(
      async () => new Response(
        JSON.stringify({
          success: true,
          result: stmts.map(() => ({ success: true, results: [], meta: { changes: 1 } })),
        }),
        { status: 200 },
      ),
      async (calls) => {
        const res = await db.batch(stmts)
        assert.equal(res.length, 5)
        assert.equal(calls.length, 1, 'Local proxy batch MUST NOT be split across multiple HTTP transactions')
        const body = JSON.parse(String(calls[0].init?.body))
        assert.equal(body.batch.length, 5)
      },
    )
  } finally {
    if (savedChunk === undefined) delete process.env.SCREENER_D1_RAW_BATCH_SIZE
    else process.env.SCREENER_D1_RAW_BATCH_SIZE = savedChunk
  }
})

// ── §2.5 #5 & #9: Write-no-retry, uncertain commit, read-retry-once, Mutation RED ─

test('SPEC §2.5 #5: isReadOnlyProxySql is fail-closed for writes, CTE writes, and multi-statements', () => {
  assert.equal(isReadOnlyProxySql('SELECT * FROM stocks WHERE symbol = ?'), true)
  assert.equal(isReadOnlyProxySql('-- lead comment\n/* block */ SELECT id FROM stocks;'), true)
  assert.equal(isReadOnlyProxySql("WITH cte AS (SELECT 'DELETE' AS tag) SELECT * FROM cte"), true)

  for (const writeSql of [
    'INSERT INTO t(a) VALUES (?)',
    '/* comment */ UPDATE t SET a = ? WHERE id = ?',
    'DELETE FROM t WHERE id = ?',
    'REPLACE INTO t(a) VALUES (?)',
    'WITH cte AS (SELECT 1) INSERT INTO t(a) SELECT * FROM cte',
    'WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d',
    'SELECT 1; DELETE FROM t',
    'PRAGMA table_info(t)',
    '',
  ]) {
    assert.equal(isReadOnlyProxySql(writeSql), false, `expected write classification for: ${writeSql}`)
  }

  assert.equal(resolveLocalProxyMaxRetries(true, 3), 0)
  assert.equal(resolveLocalProxyMaxRetries(false, 3), 1)
  assert.equal(resolveLocalProxyMaxRetries(false, 0), 0)
})

test('SPEC §2.5 #5: local proxy write NEVER retries on HTTP 503/disconnect and classifies uncertain commit per rules JSON; read retries once', async () => {
  const db = new RestD1Database({
    accountId: 'acc',
    databaseId: 'db-ops',
    apiToken: 'tok-1',
    maxRetries: 3,
    proxyUrl: 'http://127.0.0.1:41234',
    domain: 'ops',
  })

  // 1. Write + HTTP 503 -> 1 attempt only, d1CommitOutcome === 'commit_unknown'
  await withMockFetch(
    async () => new Response('{"success":false,"errors":[{"code":7500,"message":"pg_proxy_error:timeout:ops:abcd1234"}]}', { status: 503 }),
    async (calls) => {
      let caught: (Error & { d1CommitOutcome?: string; commitOutcomeUncertain?: boolean }) | null = null
      try {
        await db.prepare('INSERT INTO events(tag) VALUES (?)').bind('a').run()
      } catch (err) {
        caught = err as Error & { d1CommitOutcome?: string; commitOutcomeUncertain?: boolean }
      }
      assert.ok(caught instanceof Error)
      const typedCaught = caught as Error & { d1CommitOutcome?: string; commitOutcomeUncertain?: boolean }
      assert.equal(calls.length, 1, 'Write MUST NOT retry on local proxy 503')
      assert.equal(typedCaught.d1CommitOutcome, 'commit_unknown')
      assert.equal(typedCaught.commitOutcomeUncertain, true)
      assert.equal(classifyD1WriteErrorOutcome(typedCaught), 'commit_unknown')
    },
  )

  // 2. Write + HTTP 401 (bad token) -> 1 attempt only, deterministic_rejected per d1_commit_outcome_rules.json
  await withMockFetch(
    async () => new Response('{"success":false,"errors":[{"code":10000,"message":"pg_proxy_error:proxy_unauthorized"}]}', { status: 401 }),
    async (calls) => {
      let caught: unknown = null
      try {
        await db.prepare('INSERT INTO events(tag) VALUES (?)').bind('a').run()
      } catch (err) {
        caught = err
      }
      assert.ok(caught instanceof Error)
      const typedCaught = caught as Error & { d1CommitOutcome?: string; commitOutcomeUncertain?: boolean }
      assert.equal(calls.length, 1)
      assert.equal(typedCaught.d1CommitOutcome, 'deterministic_rejected')
      assert.equal(typedCaught.commitOutcomeUncertain, false)
    },
  )

  // 3. Write batch + abrupt socket disconnect -> 1 attempt only, commit_unknown
  await withMockFetch(
    async () => {
      const err = new Error('fetch failed') as Error & { code?: string }
      err.code = 'ECONNRESET'
      throw err
    },
    async (calls) => {
      let caught: unknown = null
      try {
        await db.batch([
          db.prepare('SELECT 1'),
          db.prepare('INSERT INTO events(tag) VALUES (?)').bind('b'),
        ])
      } catch (err) {
        caught = err
      }
      assert.ok(caught instanceof Error)
      const typedCaught = caught as Error & { d1CommitOutcome?: string; commitOutcomeUncertain?: boolean }
      assert.equal(calls.length, 1, 'Mixed read+write batch MUST NOT retry on disconnect')
      assert.equal(typedCaught.d1CommitOutcome, 'commit_unknown')
      assert.equal(typedCaught.commitOutcomeUncertain, true)
    },
  )

  // 4. Read + transient 503 -> retries ONCE and succeeds
  let readAttempt = 0
  await withMockFetch(
    async () => {
      readAttempt += 1
      if (readAttempt === 1) return new Response('temporary error', { status: 503 })
      return new Response(JSON.stringify({ success: true, result: [{ success: true, results: [{ v: 42 }], meta: {} }] }), { status: 200 })
    },
    async (calls) => {
      const res = await db.prepare('SELECT 42 AS v').first<{ v: number }>()
      assert.equal(res?.v, 42)
      assert.equal(calls.length, 2, 'Read MAY retry once on transient proxy error')
    },
  )

  // 5. Read + persistent 503 -> capped at 1 retry (2 total attempts, NOT maxRetries+1=4)
  await withMockFetch(
    async () => new Response('down', { status: 503 }),
    async (calls) => {
      await assert.rejects(db.prepare('SELECT 1').all(), /D1 REST HTTP 503/)
      assert.equal(calls.length, 2, 'Read retries MUST be capped at 1 on local proxy')
    },
  )
})

test('SPEC §2.5 #5/#9 MANDATORY MUTATION RED: real HTTP commit-then-disconnect produces 1 row (no duplicate) and mutating rule #5 duplicates the row', async () => {
  // Real local HTTP server that commits a non-idempotent INSERT, then destroys the TCP socket BEFORE replying.
  const committedRows: string[] = []
  let receivedRequests = 0
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = []
    req.on('data', (chunk) => chunks.push(chunk))
    req.on('end', () => {
      receivedRequests += 1
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { sql: string; params: string[] }
      committedRows.push(body.params[0])
      // Commit already succeeded server-side; simulate mid-reply crash / TCP RST!
      res.socket?.destroy()
    })
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const port = (server.address() as { port: number }).port
  const proxyUrl = `http://127.0.0.1:${port}`

  try {
    // A. With SPEC §2.5 #5 active (RestD1Database local proxy): 0 retries -> 1 committed row, commit_unknown error!
    const db = new RestD1Database({
      accountId: 'acc',
      databaseId: 'db-ops',
      apiToken: 'tok-mutation',
      maxRetries: 3,
      proxyUrl,
      domain: 'ops',
    })
    let caught: unknown = null
    try {
      await db.prepare('INSERT INTO non_idempotent_log(val) VALUES (?)').bind('once-only').run()
    } catch (err) {
      caught = err
    }
    assert.ok(caught instanceof Error)
    const typedCaught = caught as Error & { d1CommitOutcome?: string; commitOutcomeUncertain?: boolean }
    assert.equal(typedCaught.d1CommitOutcome, 'commit_unknown')
    assert.equal(typedCaught.commitOutcomeUncertain, true)
    assert.equal(receivedRequests, 1, 'Rule #5: write MUST be sent strictly ONCE')
    assert.equal(committedRows.length, 1, 'Rule #5: zero duplicate writes on commit-then-disconnect')

    // B. Prove the exact mutation (removing rule #5 by retrying writes once) causes a duplicate write!
    const baselineRows = committedRows.length
    assert.equal(resolveLocalProxyMaxRetries(true, 3), 0, 'Production rule #5 must return 0 for writes')
    // Simulate mutated behavior (allowing 1 retry on write disconnect)
    for (let attempt = 0; attempt <= 1; attempt += 1) {
      try {
        await fetch(`${proxyUrl}/client/v4/accounts/acc/d1/database/db-ops/query`, {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-mutation', 'Content-Type': 'application/json' },
          body: JSON.stringify({ sql: 'INSERT INTO non_idempotent_log(val) VALUES (?)', params: ['mutated'] }),
        })
      } catch {
        // retry on disconnect (the forbidden mutation)
      }
    }
    assert.equal(committedRows.length - baselineRows, 2, 'Mutation proof: retrying a write on disconnect duplicates the row!')
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()))
  }
})

// ── §2.5 #8: Learning mirror spool guard when learning=pg ────────────────────

test('SPEC §2.5 #8: learning=pg suppresses learningMirrorNodeSpool writes, inflight markers, and KV reads', async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sv-spool-guard-'))
  const spoolPath = path.join(tmpDir, 'events.jsonl')
  fs.writeFileSync(spoolPath, '', { mode: 0o600 })

  let kvReads = 0
  let opsWrites = 0
  let learningWrites = 0
  const fakeLearningDb = {
    prepare(sql: string) {
      return {
        bind() { return this },
        async run() {
          learningWrites += 1
          return { success: true, results: [], meta: { changes: 1, sql } }
        },
      }
    },
  } as unknown as D1Database
  const fakeOpsDb = {
    prepare() {
      return {
        bind() { return this },
        async run() {
          opsWrites += 1
          return { success: true, results: [], meta: { changes: 1 } }
        },
      }
    },
  } as unknown as D1Database
  const fakeKv = {
    async get() {
      kvReads += 1
      return JSON.stringify({ mode: 'dual_write_read_d1' })
    },
  } as unknown as KVNamespace

  const frozen = makeFrozenRoutingObject('http://127.0.0.1:45555', 'tok-spool', {
    learning: { engine: 'pg', rawMode: 'pg_native' },
  })
  const baseEnv = {
    LEARNING_DB: fakeLearningDb,
    OPS_DB: fakeOpsDb,
    KV: fakeKv,
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
  } as unknown as Bindings

  try {
    await runWithDbRouting(
      baseEnv,
      'job:node-screener',
      () => withNodeSpoolLearningMirror(
        baseEnv,
        {
          source: 'node:screener',
          runId: 'run-spool-guard',
          jobTables: ['predictions'],
          spoolPath,
          outboxDb: fakeOpsDb,
        },
        async (effectiveEnv) => {
          // LEARNING_DB must NOT be wrapped with LearningMirrorRecorder proxy
          assert.equal(effectiveEnv.LEARNING_DB, fakeLearningDb)
          await effectiveEnv.LEARNING_DB!.prepare('INSERT INTO predictions(id) VALUES (?)').bind(1).run()
        },
      ),
      {
        frozenNodeProxyRouting: {
          strict: frozen.strict,
          domains: frozen.domains,
        },
      },
    )

    assert.equal(learningWrites, 1)
    assert.equal(kvReads, 0, 'MUST NOT re-read KV when learning=pg in node proxy mode')
    assert.equal(opsWrites, 0, 'MUST NOT write inflight outbox marker when learning=pg')
    assert.equal(fs.readFileSync(spoolPath, 'utf8'), '', 'Spool file MUST remain 0 bytes when learning=pg')
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
})

// ── §2.5 #10: Sealed bundle proof for native-paper.cjs & atomic-population.cjs ─

function collectTsClosure(entryRelPath: string, workerRoot: string): Set<string> {
  const seen = new Set<string>()
  const queue = [path.resolve(workerRoot, entryRelPath)]
  const importRe = /\b(?:import|export)\s+(?:type\s+)?[\w$*{}\s,]*?\bfrom\s*['"](\.[^'"]+)['"]|\bimport\s*['"](\.[^'"]+)['"]|\b(?:require|import)\s*\(\s*['"](\.[^'"]+)['"]\s*\)/g
  const commentRe = /\/\*[\s\S]*?\*\/|\/\/[^\n]*/g

  while (queue.length > 0) {
    const file = queue.pop()!
    if (seen.has(file)) continue
    seen.add(file)
    const raw = fs.readFileSync(file, 'utf8').replace(commentRe, '')
    for (const m of raw.matchAll(importRe)) {
      // Skip `import type` / `export type`
      if (/^(?:import|export)\s+type\b/.test(m[0])) continue
      const spec = m[1] || m[2] || m[3]
      if (!spec || !spec.startsWith('.')) continue
      const base = path.resolve(path.dirname(file), spec)
      const stem = base.endsWith('.js') ? base.slice(0, -3) : base
      const candidates = [base, `${stem}.ts`, `${stem}.tsx`, `${base}.ts`, `${base}.js`, path.join(base, 'index.ts')]
      const found = candidates.find((c) => fs.existsSync(c) && fs.statSync(c).isFile())
      if (found && !seen.has(found)) {
        queue.push(found)
      }
    }
  }
  return seen
}

test('SPEC §2.5 #10: native-paper.cjs NEVER touches RestD1Database; atomic-population.cjs wires read-only OPS_DB through node proxy', () => {
  const workerRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')

  // 1. Source import closure proof for nativePaperJobMain.ts
  const nativeClosure = collectTsClosure('src/node-runner/nativePaperJobMain.ts', workerRoot)
  const nativeRelPaths = [...nativeClosure].map((f) => path.relative(workerRoot, f).replaceAll('\\', '/'))
  assert.ok(nativeRelPaths.includes('src/node-runner/nativePaperJobMain.ts'))
  assert.ok(nativeRelPaths.includes('src/node-runner/sealedPaperBindings.ts'))
  assert.equal(
    nativeRelPaths.some((p) => p.includes('cloudflareRestBindings')),
    false,
    'native-paper import graph MUST NEVER include cloudflareRestBindings',
  )
  for (const file of nativeClosure) {
    const text = fs.readFileSync(file, 'utf8')
    assert.equal(
      text.includes('RestD1Database'),
      false,
      `native-paper dependency ${path.relative(workerRoot, file)} MUST NEVER reference RestD1Database`,
    )
  }

  // 2. Real esbuild bundle proof for native-paper.cjs (same command as Dockerfile)
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sv-bundle-proof-'))
  try {
    const nativeBundle = path.join(tmpDir, 'native-paper.cjs')
    const atomicBundle = path.join(tmpDir, 'atomic-population.cjs')
    const esbuildBin = path.join(workerRoot, 'node_modules', '.bin', 'esbuild')
    if (fs.existsSync(esbuildBin)) {
      execFileSync(
        esbuildBin,
        ['src/node-runner/nativePaperJobMain.ts', '--bundle', '--platform=node', '--format=cjs', `--outfile=${nativeBundle}`],
        { cwd: workerRoot, stdio: 'pipe' },
      )
      const nativeJs = fs.readFileSync(nativeBundle, 'utf8')
      assert.equal(nativeJs.includes('RestD1Database'), false, 'Built native-paper.cjs MUST NOT contain RestD1Database')
      assert.equal(nativeJs.includes('api.cloudflare.com/client/v4/accounts'), false, 'Built native-paper.cjs MUST NOT contain D1 REST URL')

      execFileSync(
        esbuildBin,
        ['src/node-runner/atomicPopulationJobMain.ts', '--bundle', '--platform=node', '--format=cjs', `--outfile=${atomicBundle}`],
        { cwd: workerRoot, stdio: 'pipe' },
      )
      const atomicJs = fs.readFileSync(atomicBundle, 'utf8')
      assert.ok(atomicJs.includes('readFrozenNodeProxyRouting'), 'Built atomic-population.cjs MUST wire §2.5 loopback proxy for OPS_DB')
      assert.ok(atomicJs.includes('validateLoopbackProxyUrl'), 'Built atomic-population.cjs MUST enforce loopback URL validation')
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }

  // 3. Source verification for atomicPopulationJobMain.ts (read-only OPS_DB wired via proxy, zero LEARNING_DB)
  const atomicSrc = fs.readFileSync(path.join(workerRoot, 'src/node-runner/atomicPopulationJobMain.ts'), 'utf8')
  assert.ok(atomicSrc.includes('readFrozenNodeProxyRouting'))
  assert.ok(atomicSrc.includes("RestD1Database.fromEnvForDomain('CF_D1_OPS_DB_ID', 'ops', frozenRouting)"))
  assert.ok(atomicSrc.includes('atomic_population_read_only'))
  assert.equal(atomicSrc.includes('LEARNING_DB'), false)
})

test('Card #1044 CR r2 SA #1/#2: screener, s12, and atomic outbox markers ALWAYS write to D1 (0 PG calls) when ops=pg_only, and omitting outboxDb fails closed', async () => {
  const prevEnv = {
    CF_ACCOUNT_ID: process.env.CF_ACCOUNT_ID,
    CF_API_TOKEN: process.env.CF_API_TOKEN,
    CF_D1_OPS_DB_ID: process.env.CF_D1_OPS_DB_ID,
    CF_D1_LEARNING_DB_ID: process.env.CF_D1_LEARNING_DB_ID,
    [NODE_D1_PROXY_URL_ENV]: process.env[NODE_D1_PROXY_URL_ENV],
    [NODE_D1_PROXY_TOKEN_ENV]: process.env[NODE_D1_PROXY_TOKEN_ENV],
    [NODE_DB_ROUTING_JSON_ENV]: process.env[NODE_DB_ROUTING_JSON_ENV],
  }
  const origFetch = globalThis.fetch
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sv-1044-r2-outbox-'))

  let pgProxyCalls = 0
  const d1OutboxSqls: string[] = []
  let d1LearningCalls = 0

  // Start a loopback HTTP server acting as the PG proxy so any stray call is captured cleanly
  const pgServer = http.createServer((_req, res) => {
    pgProxyCalls += 1
    res.writeHead(500, { 'content-type': 'application/json' })
    res.end(JSON.stringify({ ok: false, error: 'unexpected_pg_proxy_call_for_outbox' }))
  })
  await new Promise<void>((resolve) => pgServer.listen(0, '127.0.0.1', resolve))
  const port = (pgServer.address() as { port: number }).port
  const proxyUrl = `http://127.0.0.1:${port}`

  try {
    process.env.CF_ACCOUNT_ID = 'acct-test-1044'
    process.env.CF_API_TOKEN = 'tok-test-1044'
    process.env.CF_D1_OPS_DB_ID = 'ops-d1-uuid-1044'
    process.env.CF_D1_LEARNING_DB_ID = 'learning-d1-uuid-1044'
    process.env[NODE_D1_PROXY_URL_ENV] = proxyUrl
    process.env[NODE_D1_PROXY_TOKEN_ENV] = 'proxy-tok-1044'
    process.env[NODE_DB_ROUTING_JSON_ENV] = JSON.stringify({
      strict: true,
      domains: {
        core: { engine: 'pg', raw_mode: 'pg_only' },
        market: { engine: 'pg', raw_mode: 'pg_only' },
        ops: { engine: 'pg', raw_mode: 'pg_only' },
        paper: { engine: 'pg', raw_mode: 'pg_only' },
        execution: { engine: 'pg', raw_mode: 'pg_only' },
        research: { engine: 'pg', raw_mode: 'pg_only' },
        learning: { engine: 'd1', raw_mode: 'dual_write_read_d1' },
      },
    })

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      if (url.startsWith(proxyUrl)) {
        pgProxyCalls += 1
        return new Response(JSON.stringify({ ok: false, error: 'unexpected_pg_call' }), {
          status: 500,
          headers: { 'content-type': 'application/json' },
        })
      }
      if (url.includes('/d1/database/ops-d1-uuid-1044/query')) {
        const body = JSON.parse(String(init?.body ?? '{}')) as { sql?: string }
        d1OutboxSqls.push(String(body.sql ?? ''))
        return new Response(
          JSON.stringify({
            success: true,
            result: [{ success: true, results: [], meta: { changes: 1, rows_written: 1 } }],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        )
      }
      if (url.includes('/d1/database/learning-d1-uuid-1044/query')) {
        d1LearningCalls += 1
        return new Response(
          JSON.stringify({
            success: true,
            result: [{ success: true, results: [], meta: { changes: 1, rows_written: 1 } }],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        )
      }
      throw new Error(`unexpected_fetch_url:${url}`)
    }) as typeof fetch

    const frozen = readFrozenNodeProxyRouting()
    assert.ok(frozen)
    assert.equal(frozen.domains.ops.engine, 'pg')
    assert.equal(frozen.domains.learning.engine, 'd1')

    const pgRoutedOps = RestD1Database.fromEnvForDomain('CF_D1_OPS_DB_ID', 'ops', frozen)
    const d1OutboxOps = RestD1Database.fromEnv('CF_D1_OPS_DB_ID')
    const d1Learning = RestD1Database.fromEnvForDomain('CF_D1_LEARNING_DB_ID', 'learning', frozen)

    const fakeKv = {
      async get(key: string) {
        if (key === 'db:routing:learning') return JSON.stringify({ mode: 'dual_write_read_d1' })
        return null
      },
      async put() {},
    } as unknown as KVNamespace

    const baseEnv = {
      DB: pgRoutedOps,
      OPS_DB: pgRoutedOps,
      LEARNING_DB: d1Learning,
      KV: fakeKv,
      MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
      MULTI_D1_STRICT: 'true',
    } as unknown as Bindings

    // 1. Screener Node job: inflight + committed outbox markers go ONLY to D1, 0 PG calls
    const beforeScreener = d1OutboxSqls.length
    await runWithDbRouting(
      baseEnv,
      'job:node-screener',
      () => withNodeSpoolLearningMirror(
        baseEnv,
        {
          source: 'node:screener',
          runId: 'sa2-screener-ops-pg',
          jobTables: ['predictions'],
          spoolPath: path.join(tmpDir, 'screener.jsonl'),
          outboxDb: d1OutboxOps,
        },
        async (effectiveEnv) => {
          await effectiveEnv.LEARNING_DB!.prepare('INSERT INTO predictions (id) VALUES (?)').bind(1).run()
        },
      ),
      { frozenNodeProxyRouting: { strict: frozen.strict, domains: frozen.domains } },
    )
    assert.equal(pgProxyCalls, 0, 'screener outbox markers MUST NOT call PG proxy when ops=pg_only')
    assert.ok(
      d1OutboxSqls.slice(beforeScreener).some((sql) => sql.includes('pg_mirror_outbox_v1')),
      'screener MUST write pg_mirror_outbox_v1 markers to OPS D1',
    )

    // 2. S12 Node job: inflight + committed outbox markers go ONLY to D1, 0 PG calls
    const beforeS12 = d1OutboxSqls.length
    await runWithDbRouting(
      baseEnv,
      'job:node-s12-structure',
      () => withNodeSpoolLearningMirror(
        baseEnv,
        {
          source: 'node:s12',
          runId: 'sa2-s12-ops-pg',
          jobTables: ['s12_replay_trade_outcomes'],
          spoolPath: path.join(tmpDir, 's12.jsonl'),
          outboxDb: d1OutboxOps,
        },
        async (effectiveEnv) => {
          await effectiveEnv.LEARNING_DB!.prepare('INSERT INTO s12_replay_trade_outcomes (id) VALUES (?)').bind(2).run()
        },
      ),
      { frozenNodeProxyRouting: { strict: frozen.strict, domains: frozen.domains } },
    )
    assert.equal(pgProxyCalls, 0, 's12 outbox markers MUST NOT call PG proxy when ops=pg_only')
    assert.ok(
      d1OutboxSqls.slice(beforeS12).some((sql) => sql.includes('pg_mirror_outbox_v1')),
      's12 MUST write pg_mirror_outbox_v1 markers to OPS D1',
    )
    assert.equal(d1LearningCalls, 2)

    // 3. Atomic Node job: read-only violation marker goes ONLY to D1, 0 PG calls
    const beforeAtomic = d1OutboxSqls.length
    const detection = createAtomicReadOnlyDetectionD1(pgRoutedOps, {
      source: 'node:atomic',
      outboxDb: d1OutboxOps,
      logger: { warn: () => {}, error: () => {} },
    })
    assert.throws(
      () => detection.db.prepare('INSERT INTO predictions (id) VALUES (1)'),
      /atomic_population_read_only/,
    )
    await detection.flushPendingMarkers()
    assert.equal(pgProxyCalls, 0, 'atomic outbox violation marker MUST NOT call PG proxy when ops=pg_only')
    assert.ok(
      d1OutboxSqls.slice(beforeAtomic).some((sql) => sql.includes('pg_mirror_outbox_v1')),
      'atomic violation marker MUST write to OPS D1',
    )

    // 4. Mutation RED: omitting outboxDb MUST fail closed on both helpers
    await assert.rejects(
      () => withNodeSpoolLearningMirror(
        baseEnv,
        {
          source: 'node:screener',
          runId: 'sa2-missing-outbox',
          jobTables: ['predictions'],
          spoolPath: path.join(tmpDir, 'missing.jsonl'),
          outboxDb: undefined as unknown as D1Database,
        },
        async () => {},
      ),
      /pg_mirror_outbox_db_required/,
    )
    assert.throws(
      () => createAtomicReadOnlyDetectionD1(pgRoutedOps, {
        source: 'node:atomic',
        outboxDb: undefined as unknown as D1Database,
      }),
      /pg_mirror_outbox_db_required/,
    )

    // 5. Production entrypoint wiring proof: all 3 Node jobs pass direct D1 outboxDb
    const workerRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
    for (const rel of [
      'src/node-runner/screenerJobMain.ts',
      'src/node-runner/s12StructureBatchJobMain.ts',
      'src/node-runner/atomicPopulationJobMain.ts',
    ]) {
      const src = fs.readFileSync(path.join(workerRoot, rel), 'utf8')
      assert.ok(
        src.includes("outboxDb: RestD1Database.fromEnv('CF_D1_OPS_DB_ID')"),
        `${rel} MUST pass direct D1 outboxDb`,
      )
    }
  } finally {
    globalThis.fetch = origFetch
    pgServer.close()
    fs.rmSync(tmpDir, { recursive: true, force: true })
    for (const [k, v] of Object.entries(prevEnv)) {
      if (v === undefined) delete process.env[k]
      else process.env[k] = v
    }
  }
})
