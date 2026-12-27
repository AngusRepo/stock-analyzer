/**
 * PR #983 CR r1: failure modes of `withDomainTransaction` that the W3 / card #957 suites did not cover.
 * Production D1 SQL is read from the production source; PG text follows the card #957 PG constants.
 */
import assert from 'node:assert/strict'
import fs from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import { freezeFlowRouting } from './pgNativeRouting'
import {
  createStaticPgSqlRegistry,
  registerPgSqlRegistry,
  runWithDbRouting,
  type PgClientLike,
} from './pgD1Adapter'
import {
  advisoryLock,
  PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL,
  paperAccountHeadLock,
  withDomainTransaction,
} from './pgDomainTransaction'
import { executePaperSellBatch, PAPER_POSITION_CHANGED_ERROR } from './paperSellTransaction'
import { runPremarketEvidenceStage } from './premarketEvidenceStage'
import {
  flushPendingRiskAuditBackfill,
  RISK_AUDIT_BACKFILL_INDEX_KEY,
  RISK_AUDIT_BACKFILL_ITEM_PREFIX,
} from './riskAudit'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

const SERVER_URL = process.env.PG16_TEST_URL || ''
const REQUIRE_LIVE_PG = process.env.CI === 'true' || process.env.REQUIRE_LIVE_PG_TESTS === '1'
const SKIP_LIVE_PG = !SERVER_URL && !REQUIRE_LIVE_PG
// Own database: the other W3 suites create `paper` / `execution` tables with different columns in the shared one.
const TEST_DB = `sv_test_w3_safety_${process.pid}`
const LIVE_PG_URL = SERVER_URL ? Object.assign(new URL(SERVER_URL), { pathname: `/${TEST_DB}` }).toString() : ''
const HEAD_LOCK = [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL]
const source = (name: string) => fs.readFileSync(new URL(`./${name}`, import.meta.url), 'utf8')
const productionSql = (file: string, pattern: RegExp): string => {
  const hit = pattern.exec(source(file))
  assert.ok(hit, `production SQL not found in ${file}: ${pattern}`)
  return hit[1]
}

const D1_DELETE = productionSql('paperExitTasks.ts', /prepare\('(DELETE FROM paper_positions WHERE account_id=\? AND symbol=\?)'\)/)
const D1_EOD_ORDER = productionSql('paperExitTasks.ts', /prepare\(`(\s*INSERT INTO paper_orders[^`]*'eod_exit'[^`]*)`\)/)
const D1_SETTLEMENT = productionSql('paperSellTransaction.ts', /prepare\(`(INSERT INTO paper_settlements[^`]*)`\)/)
const D1_SETTLEMENT_READ = productionSql('paperSellTransaction.ts', /prepare\(`(SELECT order_id FROM paper_settlements[^`]*)`\)/)
const D1_SHARES = productionSql('paperEntryTasks.ts', /prepare\('(SELECT shares FROM paper_positions WHERE account_id=\? AND symbol=\?)'\)/)

const paperRegistry = () => createStaticPgSqlRegistry([
  { domain: 'paper', direction: 'write', d1Sql: D1_DELETE, locks: HEAD_LOCK,
    pgSql: 'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2' },
  { domain: 'paper', direction: 'write', d1Sql: D1_EOD_ORDER, locks: HEAD_LOCK, returnsId: true,
    pgSql: `INSERT INTO paper.paper_orders
      (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
      VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'eod_exit', $9, $10, $11) RETURNING id` },
  { domain: 'paper', direction: 'write', d1Sql: D1_SETTLEMENT, locks: HEAD_LOCK,
    pgSql: `INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
      VALUES ($1, (SELECT id FROM paper.paper_orders
        WHERE id = currval(pg_get_serial_sequence('paper.paper_orders', 'id'))
          AND account_id = $2 AND symbol = $3 AND side = 'sell' AND total_cost = $4), $5, 'sell', $6, $7, $8)` },
  { domain: 'paper', direction: 'read', d1Sql: D1_SETTLEMENT_READ,
    pgSql: "SELECT order_id FROM paper.paper_settlements WHERE account_id = $1 AND symbol = $2 AND side = 'sell' ORDER BY id DESC LIMIT 1" },
  { domain: 'paper', direction: 'read', d1Sql: D1_SHARES,
    pgSql: 'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2' },
])

const D1_BAD = 'SELECT boom FROM w983_probe'
const D1_PROBE = 'INSERT INTO w983_probe (id) VALUES (?)'
const probeRegistry = () => createStaticPgSqlRegistry([
  { domain: 'paper', direction: 'write', d1Sql: D1_PROBE, pgSql: 'INSERT INTO w983.probe (id) VALUES ($1)' },
  { domain: 'paper', direction: 'read', d1Sql: D1_BAD, pgSql: 'SELECT boom FROM w983.probe' },
])

async function openPg(url = LIVE_PG_URL): Promise<PgClientLike> {
  const mod = await import('pg')
  const Client = (mod as any).Client ?? (mod as any).default?.Client
  const client = new Client({ connectionString: url })
  await client.connect()
  return client
}

async function onServer(sql: string): Promise<void> {
  if (!SERVER_URL) return
  const client = await openPg(SERVER_URL)
  try {
    await client.query(sql)
  } finally {
    await client.end()
  }
}

before(async () => {
  if (REQUIRE_LIVE_PG && !SERVER_URL) {
    throw new Error('PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)')
  }
  await onServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await onServer(`CREATE DATABASE ${TEST_DB}`)
})
after(async () => await onServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`))

async function pgEnv(mode = 'pg_only'): Promise<Bindings> {
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode }))
  const d1 = { prepare() { throw new Error('d1_must_not_be_used') } } as unknown as D1Database
  return {
    DB: d1, CORE_DB: d1, MARKET_DB: d1, LEARNING_DB: d1, OPS_DB: d1, EXECUTION_DB: d1, PAPER_DB: d1, RESEARCH_DB: d1,
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','), MULTI_D1_STRICT: 'true',
    KV: kv, HYPERDRIVE: { connectionString: LIVE_PG_URL }, ENVIRONMENT: 'test',
  } as unknown as Bindings
}

async function within<T>(ms: number, label: string, work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`hung:${label}`)), ms)
    })])
  } finally {
    clearTimeout(timer)
  }
}

const probeCount = async (admin: PgClientLike) =>
  Number((await admin.query('SELECT COUNT(*)::int AS n FROM w983.probe')).rows.map((r: any) => r.n)[0])

async function resetProbe(admin: PgClientLike): Promise<void> {
  await admin.query('CREATE SCHEMA IF NOT EXISTS w983; DROP TABLE IF EXISTS w983.probe; CREATE TABLE w983.probe (id BIGINT PRIMARY KEY)')
}

test('PG: a buffered risk-audit record is written back without the flow waiting for its own lock', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPg()
  try {
    await admin.query(`DROP SCHEMA IF EXISTS execution CASCADE; CREATE SCHEMA execution;
      CREATE TABLE execution.risk_audit_log (id BIGSERIAL PRIMARY KEY, timestamp TEXT, trigger_event TEXT, account_id BIGINT,
        symbol TEXT, side TEXT, decision TEXT, halt BIGINT, triggered_count BIGINT, severity TEXT, max_position_pct DOUBLE PRECISION,
        buy_conf_threshold DOUBLE PRECISION, sell_conf_threshold DOUBLE PRECISION, risk_state_json TEXT, order_validation_json TEXT, config_version TEXT)`)
    const env = await pgEnv()
    await env.KV.put(RISK_AUDIT_BACKFILL_INDEX_KEY, JSON.stringify(['b1']))
    await env.KV.put(`${RISK_AUDIT_BACKFILL_ITEM_PREFIX}b1`, JSON.stringify({
      backfillId: 'b1', recordedAt: '2026-12-28 05:20:00', triggerEvent: 'eod_exit', accountId: 1, symbol: null, side: null,
      decision: 'executed', halt: 0, triggeredCount: 0, severity: 'ok', maxPositionPct: 0.1, buyConfThreshold: 0.6,
      sellConfThreshold: 0.6, riskStateJson: '{}', orderValidationJson: null, originalConfigVersion: null,
    }))
    const out = await within(4_000, 'risk_audit_backfill', runWithDbRouting(env, 'w983_audit', async () =>
      await flushPendingRiskAuditBackfill(env, databaseForDataDomain(env, 'execution'), await freezeFlowRouting(env, ['execution']))))
    assert.deepEqual(out, { flushed: 1, remaining: 0 })
    assert.equal((await admin.query('SELECT 1 FROM execution.risk_audit_log')).rows.length, 1)
  } finally {
    await admin.end()
  }
})

test('PG: a routed* executor used inside withDomainTransaction joins that transaction', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPg()
  try {
    await resetProbe(admin)
    const env = await pgEnv()
    await assert.rejects(within(4_000, 'nested_executor', runWithDbRouting(env, 'w983_nested', async () => {
      const pg = (await freezeFlowRouting(env, ['paper'])).getPgExecutor('paper')
      return await withDomainTransaction(env, 'paper', [advisoryLock('paper', 'w983-nested')], async () => {
        await pg.transaction!(async (tx) => await tx.execute('INSERT INTO w983.probe (id) VALUES ($1)', [1]))
        throw new Error('caller_failed')
      })
    }, { registry: probeRegistry() })), /caller_failed/)
    assert.equal(await probeCount(admin), 0, 'the nested write must roll back with the outer transaction')
  } finally {
    await admin.end()
  }
})

test('PG: a swallowed statement error never looks like a successful commit', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPg()
  try {
    await resetProbe(admin)
    const env = await pgEnv()
    const run = runWithDbRouting(env, 'w983_swallow', async () =>
      await withDomainTransaction(env, 'paper', [advisoryLock('paper', 'w983-swallow')], async () => {
        const db = databaseForDataDomain(env, 'paper')
        await db.prepare(D1_PROBE).bind(1).run()
        await db.prepare(D1_BAD).first().catch(() => null)
        return 'saved'
      }), { registry: probeRegistry() })
    await assert.rejects(run, /pg_tx_aborted/)
    assert.equal(await probeCount(admin), 0)
  } finally {
    await admin.end()
  }
})

test('PG: work left un-awaited by the callback does not run on the finished transaction client', { skip: SKIP_LIVE_PG }, async () => {
  const env = await pgEnv()
  const admin = await openPg()
  try {
    await resetProbe(admin)
    await runWithDbRouting(env, 'w983_late', async () => {
      const db = databaseForDataDomain(env, 'paper')
      let late!: Promise<unknown>
      await withDomainTransaction(env, 'paper', [advisoryLock('paper', 'w983-first')], async () => {
        late = new Promise((resolve) => setTimeout(resolve, 60)).then(() =>
          withDomainTransaction(env, 'paper', [advisoryLock('paper', 'w983-late')], async () => {
            await db.prepare(D1_PROBE).bind(7).run()
            throw new Error('late_failed')
          }))
      })
      await assert.rejects(late, /late_failed/)
    }, { registry: probeRegistry() })
    assert.equal(await probeCount(admin), 0, 'late work must get its own transaction and roll back')
  } finally {
    await admin.end()
  }
})

test('PG: a lost COMMIT answer is reported as pg_commit_unknown, never retried, and the connection is dropped', async () => {
  const env = await pgEnv()
  let commits = 0
  let connects = 0
  const clientFactory = () => ({
    async connect() { connects += 1 },
    async end() {},
    async query(config: string | { text: string }) {
      const text = typeof config === 'string' ? config : config.text
      if (text === 'COMMIT') {
        commits += 1
        if (commits === 1) throw new Error('Query read timeout')
      }
      return { rows: [{ plan_id: 'p' }], rowCount: 1, fields: [], command: text.split(' ')[0] }
    },
  }) as unknown as PgClientLike
  await runWithDbRouting(env, 'w983_commit', async () => {
    const sell = () => withDomainTransaction(env, 'paper', [paperAccountHeadLock(1)], async () => 'sold',
      { onLockTimeout: 'retry', retryDelayMs: 0 })
    await assert.rejects(sell(), (err: any) => err.code === 'pg_commit_unknown' && !/read timeout/i.test(err.message))
    assert.equal(commits, 1, 'an unknown commit must not be retried')
    assert.equal(await sell(), 'sold')
    assert.equal(connects, 2, 'the session after a lost COMMIT answer must not be reused')
  }, { clientFactory, registry: probeRegistry() })
})

test('PG: an exhausted premarket stage keeps its terminal status although the caller gets an error', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPg()
  try {
    const src = source('premarketEvidenceStage.ts')
    const claim = /prepare\(`(\s*INSERT INTO pipeline_stage_runs[^`]*)`\)/.exec(src)![1]
    const terminal = /prepare\(`(UPDATE pipeline_stage_runs SET status='error', last_error='attempts[^`]*)`\)/.exec(src)![1]
    const state = /prepare\(`(SELECT status, attempt_count, lease_expires_at[^`]*)`\)/.exec(src)![1]
    await admin.query(`DROP SCHEMA IF EXISTS w983_ops CASCADE; CREATE SCHEMA w983_ops;
      CREATE TABLE w983_ops.stage (business_date TEXT, stage TEXT, status TEXT, attempt_count BIGINT, lease_expires_at TEXT, last_error TEXT);
      INSERT INTO w983_ops.stage VALUES ('2026-12-28', 'premarket_v2:x', 'running', 3, '2026-12-28 00:00:00', NULL)`)
    const registry = createStaticPgSqlRegistry([
      { domain: 'ops', direction: 'write', d1Sql: claim,
        pgSql: 'UPDATE w983_ops.stage SET status = status WHERE $1::text = $3::text AND $2::text = $4::text RETURNING attempt_count' },
      { domain: 'ops', direction: 'write', d1Sql: terminal,
        pgSql: "UPDATE w983_ops.stage SET status = 'error', last_error = 'attempts_exhausted_after_lease_expiry' WHERE business_date = $1 AND stage = $2" },
      { domain: 'ops', direction: 'read', d1Sql: state,
        pgSql: 'SELECT status, attempt_count, lease_expires_at FROM w983_ops.stage WHERE business_date = $1 AND stage = $2' },
    ])
    const env = await pgEnv()
    await assert.rejects(runWithDbRouting(env, 'w983_stage', async () =>
      await runPremarketEvidenceStage(env, '2026-12-28', 'x', async () => null, async () => 'never'), { registry }),
    /premarket_wait:x:error:attempt=3/)
    assert.equal(((await admin.query('SELECT status FROM w983_ops.stage')).rows[0] as any).status, 'error')
  } finally {
    await admin.end()
  }
})

test('PG: two flows that both read the same holding sell it once', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPg()
  const realNow = Date.now
  registerPgSqlRegistry(paperRegistry())
  try {
    await admin.query(`DROP SCHEMA IF EXISTS paper CASCADE; CREATE SCHEMA paper;
      CREATE TABLE paper.l4_portfolio_head_v1 (account_id BIGINT PRIMARY KEY, plan_id TEXT);
      CREATE TABLE paper.paper_positions (account_id BIGINT, symbol TEXT, shares BIGINT NOT NULL, PRIMARY KEY (account_id, symbol));
      CREATE TABLE paper.paper_orders (id BIGSERIAL PRIMARY KEY, account_id BIGINT, symbol TEXT, name TEXT, side TEXT, shares BIGINT,
        price DOUBLE PRECISION, commission DOUBLE PRECISION, tax DOUBLE PRECISION, total_cost DOUBLE PRECISION, source TEXT, signal TEXT,
        confidence DOUBLE PRECISION, note TEXT);
      CREATE TABLE paper.paper_settlements (id BIGSERIAL PRIMARY KEY, account_id BIGINT, order_id BIGINT, symbol TEXT, side TEXT,
        amount DOUBLE PRECISION, trade_date TEXT, settlement_date TEXT);
      INSERT INTO paper.l4_portfolio_head_v1 VALUES (1, 'p');
      INSERT INTO paper.paper_positions VALUES (1, 'AAA', 1000)`)
    const env = await pgEnv()
    Date.now = () => Date.parse('2026-12-28T13:20:00+08:00') // Monday, continuous session
    // Both flows are the production sell; each decided on 1000 shares before it got the account lock.
    const sell = (flow: string) => runWithDbRouting(env, flow, async () => {
      const db = databaseForDataDomain(env, 'paper')
      return await executePaperSellBatch(env, [
        db.prepare(D1_DELETE).bind(1, 'AAA'),
        db.prepare(D1_EOD_ORDER).bind(1, 'AAA', 'a', 1000, 10, 1, 1, 9998, 'EXIT', null, '{}'),
      ], 'AAA', 9998, undefined, { expectedShares: 1000 })
    })
    const settled = await Promise.allSettled([sell('w983_a'), sell('w983_b')])
    assert.equal((await admin.query('SELECT 1 FROM paper.paper_orders')).rows.length, 1, 'sold twice')
    assert.equal((await admin.query('SELECT 1 FROM paper.paper_settlements')).rows.length, 1, 'cash credited twice')
    const failed = settled.filter((r): r is PromiseRejectedResult => r.status === 'rejected')
    assert.equal(failed.length, 1)
    assert.match(String(failed[0].reason), new RegExp(PAPER_POSITION_CHANGED_ERROR))
  } finally {
    Date.now = realNow
    registerPgSqlRegistry(null)
    await admin.end()
  }
})

test('every paper sell passes the shares it was computed from and wires retry quote refresh', () => {
  const calls = source('paperExitTasks.ts').split('await executePaperSellBatch(').slice(1)
  assert.equal(calls.length, 5)
  for (const call of calls) {
    const window = call.slice(0, 2_600)
    assert.match(window, /expectedShares:\s*pos\.shares/)
    assert.match(window, /refreshSellOnRetry:/)
  }
})

test('PG: a production sell retries a lock timeout twice by default; the production buy never does', async () => {
  const env = await pgEnv()
  let lockAttempts = 0
  const clientFactory = () => ({
    async connect() {},
    async end() {},
    async query(config: string | { text: string }) {
      const text = typeof config === 'string' ? config : config.text
      if (text === PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL) {
        lockAttempts += 1
        throw Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' })
      }
      return { rows: [], rowCount: 0, fields: [], command: text.split(' ')[0] }
    },
  }) as unknown as PgClientLike
  await runWithDbRouting(env, 'w983_default_retry', async () => {
    const db = databaseForDataDomain(env, 'paper')
    await assert.rejects(executePaperSellBatch(env, [db.prepare(D1_DELETE).bind(1, 'AAA'), db.prepare(D1_DELETE).bind(1, 'AAA')],
      'AAA', 1, undefined, { sleep: async () => {} }), /55P03/)
  }, { clientFactory, registry: paperRegistry() })
  assert.equal(lockAttempts, 3)
  const buys = source('paperEntryTasks.ts')
  assert.doesNotMatch(buys, /onLockTimeout: 'retry'/)
  assert.match(buys, /submitUntilMs : undefined\)\s*\}, \{ onLockTimeout: 'fail_fast' \}\)/)
})
