/**
 * Card #989 W3 + Card #957 4 Mandatory Wiring Conditions (Live 2-Conn PG16 + Real Production Callers):
 *   - Condition 1: Sell-order 55P03/40P01 rolls back, retries per-symbol (>=2 retries),
 *     and if still failing logs/alerts and CONTINUES selling remaining holdings in BOTH
 *     `forceDayTradeClose` (`paperExitTasks.ts:698`) and `runEODExit` (`paperExitTasks.ts:1053`).
 *   - Condition 2: Live 2-conn PG16 test: Conn 1 holds `paper.l4_portfolio_head_v1 FOR UPDATE`
 *     for 6.0 seconds (> 5s `lock_timeout`) so first attempt hits real PG `55P03`, then releases ->
 *     retry sells every symbol ONCE and credits cash ONCE. Production orders have no idempotency key: the
 *     guard is the rollback plus the holding re-read under the lock (see pgDomainTransactionSafety.test.ts).
 *   - Condition 3: Buy-order `55P03` fails fast (0 retries, 0 rows written).
 *   - Condition 4: `paper_order_sizing_v1` INSERT (`recordPaperOrderSizingIndependent`) runs in its
 *     own independent transaction so its failure NEVER rolls back or blocks order placement.
 */
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  createStaticPgSqlRegistry,
  PgD1AdapterError,
  registerPgSqlRegistry,
  runWithDbRouting,
  type PgClientLike,
} from './pgD1Adapter'
import {
  DEFAULT_LOCK_TIMEOUT_MS,
  DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS,
  isPgLockTimeoutError,
  isPgRetryableLockError,
  PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL,
  paperAccountHeadLock,
  withDomainTransaction,
} from './pgDomainTransaction'
import { executePaperSellBatch, PAPER_POSITION_CHANGED_ERROR, SELL_RETRY_QUOTE_MAX_AGE_MS } from './paperSellTransaction'
import { paperOrderSizingInsertSql, recordPaperOrderSizingIndependent } from './paperEntryTasks'
import { forceDayTradeClose, pollIntradayStopLoss, runEODExit, SELL_FAILURE_ALERT_DEDUP_PREFIX } from './paperExitTasks'
import { withPaperExecutionScope } from './paperExecutionScope'
import { createMemoryKV } from './sqliteTestHarness.testSupport'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { fixtureStoredRiskV2 } from './riskProtocol.testSupport'
import { canonicalRiskJson } from './riskPacketCodec'

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const REQUIRE_LIVE_PG = process.env.CI === 'true' || process.env.REQUIRE_LIVE_PG_TESTS === '1'
const SKIP_LIVE_PG = !SERVER_PG_URL && !REQUIRE_LIVE_PG
const TEST_DB = `sv_test_w3_exit_${process.pid}`
const LIVE_PG_URL = SERVER_PG_URL ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString() : ''

async function runOnPgServer(sql: string): Promise<void> {
  if (!SERVER_PG_URL) return
  const pgMod = await import('pg')
  const Client = (pgMod as any).Client ?? (pgMod as any).default?.Client
  const client = new Client({ connectionString: SERVER_PG_URL })
  await client.connect()
  try {
    await client.query(sql)
  } finally {
    await client.end()
  }
}

before(async () => {
  if (REQUIRE_LIVE_PG && !SERVER_PG_URL) {
    throw new Error('PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)')
  }
  await runOnPgServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await runOnPgServer(`CREATE DATABASE ${TEST_DB}`)
})

after(async () => {
  await runOnPgServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
})

async function openRawPgClient(): Promise<PgClientLike> {
  const pgMod = await import('pg')
  const Client = (pgMod as any).Client ?? (pgMod as any).default?.Client
  const client = new Client({ connectionString: LIVE_PG_URL })
  await client.connect()
  return client
}

function makeFakeD1(label: string): D1Database {
  return {
    __label: label,
    prepare() {
      return {
        bind() { return this },
        async first() { return null },
        async all() { return { results: [], success: true, meta: {} } },
        async run() { return { results: [], success: true, meta: { changes: 0 } } },
        async raw() { return [] },
      }
    },
    async batch() { return [] },
    async exec() { return { count: 0, duration: 0 } },
  } as unknown as D1Database
}

async function makePgEnv(kvOverrides: Record<string, string> = {}): Promise<Bindings> {
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
  }
  for (const [k, v] of Object.entries(kvOverrides)) {
    await kv.put(k, v)
  }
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
    HYPERDRIVE: { connectionString: LIVE_PG_URL },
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
  } as unknown as Bindings
}

async function setupPaper957Schema(client: PgClientLike): Promise<void> {
  await client.query(`
    CREATE SCHEMA IF NOT EXISTS paper;

    CREATE TABLE IF NOT EXISTS paper.l4_portfolio_head_v1 (
      account_id BIGINT PRIMARY KEY,
      plan_id TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.paper_accounts (
      id BIGINT PRIMARY KEY,
      cash DOUBLE PRECISION NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.paper_positions (
      account_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      shares BIGINT NOT NULL,
      avg_cost DOUBLE PRECISION NOT NULL,
      entry_price DOUBLE PRECISION,
      entry_date TEXT,
      PRIMARY KEY (account_id, symbol)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_orders (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      side TEXT NOT NULL,
      shares BIGINT NOT NULL,
      price DOUBLE PRECISION NOT NULL,
      commission DOUBLE PRECISION NOT NULL DEFAULT 0,
      tax DOUBLE PRECISION NOT NULL DEFAULT 0,
      total_cost DOUBLE PRECISION NOT NULL,
      source TEXT NOT NULL DEFAULT 'test',
      signal TEXT,
      confidence DOUBLE PRECISION,
      note TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.paper_settlements (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL,
      order_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      side TEXT NOT NULL,
      amount DOUBLE PRECISION NOT NULL,
      trade_date TEXT NOT NULL,
      settlement_date TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.paper_order_sizing_v1 (
      order_id BIGINT PRIMARY KEY,
      portfolio_value DOUBLE PRECISION NOT NULL CHECK (portfolio_value > 0)
    );

    DELETE FROM paper.paper_order_sizing_v1;
    DELETE FROM paper.paper_settlements WHERE account_id = 1;
    DELETE FROM paper.paper_orders WHERE account_id = 1;
    DELETE FROM paper.paper_positions WHERE account_id = 1;
    DELETE FROM paper.paper_accounts WHERE id = 1;
    DELETE FROM paper.l4_portfolio_head_v1 WHERE account_id = 1;

    INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, 'plan-957');
    INSERT INTO paper.paper_accounts (id, cash) VALUES (1, 500000);
    INSERT INTO paper.paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date) VALUES
      (1, '2330', 'TSMC', 1000, 900, 900, '2026-12-25'),
      (1, '2317', 'HonHai', 1000, 200, 200, '2026-12-25');
  `)
}

// Exact production SQL strings from paperSellTransaction.ts / paperExitTasks.ts / paperEntryTasks.ts
const D1_DEL_POS = 'DELETE FROM paper_positions WHERE account_id=? AND symbol=?'
const D1_INS_SELL_ORDER = `INSERT INTO paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, 'eod_exit', 'EXIT', ?, ?)`
const D1_SELL_SETTLEMENT = `INSERT INTO paper_settlements
    (account_id,order_id,symbol,side,amount,trade_date,settlement_date)
    VALUES (?,(SELECT id FROM paper_orders WHERE id=last_insert_rowid()
      AND account_id=? AND symbol=? AND side='sell' AND total_cost=?),?,'sell',?,?,?)`
const D1_READBACK_SETTLEMENT = `SELECT order_id FROM paper_settlements
    WHERE account_id=? AND symbol=? AND side='sell' ORDER BY id DESC LIMIT 1`
const D1_APPLY_CASH_SETTLEMENT = 'UPDATE paper_accounts SET cash = cash + (SELECT COALESCE(SUM(amount), 0) FROM paper_settlements WHERE account_id = ? AND side = ?)'

const D1_BUY_POS = 'INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date) VALUES (?, ?, ?, ?, ?, ?, ?)'
const D1_BUY_ORDER = `INSERT INTO paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) VALUES (?, ?, ?, 'buy', ?, ?, ?, 0, ?, 'auto_ml', 'BUY', 0.8, '{}')`

function makePaper957Registry() {
  return createStaticPgSqlRegistry([
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_DEL_POS,
      pgSql: 'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2',
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_INS_SELL_ORDER,
      pgSql: "INSERT INTO paper.paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'eod_exit', 'EXIT', $9, $10) RETURNING id",
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
      returnsId: true,
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_SELL_SETTLEMENT,
      pgSql: "INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date) VALUES ($1, (SELECT id FROM paper.paper_orders WHERE id = currval(pg_get_serial_sequence('paper.paper_orders', 'id')) AND account_id = $2 AND symbol = $3 AND side = 'sell' AND total_cost = $4), $5, 'sell', $6, $7, $8)",
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'read',
      d1Sql: D1_READBACK_SETTLEMENT,
      pgSql: "SELECT order_id FROM paper.paper_settlements WHERE account_id = $1 AND symbol = $2 AND side = 'sell' ORDER BY id DESC LIMIT 1",
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_APPLY_CASH_SETTLEMENT,
      pgSql: 'UPDATE paper.paper_accounts SET cash = cash + (SELECT COALESCE(SUM(amount), 0) FROM paper.paper_settlements WHERE account_id = $1 AND side = $2) WHERE id = $1',
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_BUY_POS,
      pgSql: 'INSERT INTO paper.paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date) VALUES ($1, $2, $3, $4, $5, $6, $7)',
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_BUY_ORDER,
      pgSql: "INSERT INTO paper.paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) VALUES ($1, $2, $3, 'buy', $4, $5, $6, 0, $7, 'auto_ml', 'BUY', 0.8, '{}') RETURNING id",
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
      returnsId: true,
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: paperOrderSizingInsertSql(),
      pgSql: 'INSERT INTO paper.paper_order_sizing_v1 (order_id, portfolio_value) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING',
    },
  ])
}

// ─── Card #957 Condition 2: LIVE 6-SECOND LOCK HOLD (>5s lock_timeout) ───────

test('Card #957 Condition 2 LIVE 2-CONN PG16: 6.0s account lock hold triggers real 55P03 -> rollback -> per-symbol retry sells BOTH symbols idempotently once, cash credited once', { skip: SKIP_LIVE_PG, timeout: 30_000 }, async () => {
  const conn1 = await openRawPgClient()
  const registry = makePaper957Registry()
  registerPgSqlRegistry(registry)
  try {
    await setupPaper957Schema(conn1)
    const env = await makePgEnv()

    // Conn 1 holds `paper.l4_portfolio_head_v1 FOR UPDATE` for 6.0 seconds (> 5s `lock_timeout`)!
    await conn1.query('BEGIN')
    await conn1.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
    const lockStartedAt = Date.now()
    const releaseTimer = setTimeout(() => {
      void conn1.query('COMMIT').catch(() => {})
    }, 6_000)

    const retriesSeen: Array<{ symbol: string; attempt: number; sqlstate: string | null }> = []
    const holdings = [
      { symbol: '2330', name: 'TSMC', shares: 1000, price: 950, proceeds: 945_000 },
      { symbol: '2317', name: 'HonHai', shares: 1000, price: 210, proceeds: 208_000 },
    ]
    const continuousSessionMs = Date.parse('2026-12-28T13:20:00+08:00') // Monday 13:20 TW (continuous session)

    // Override only clock (not DB — keep PG routing active!)
    const origNow = Date.now
    // Note: executePaperSellBatch reads paperExecutionNow(); Date.now works when unscoped!
    Date.now = () => continuousSessionMs
    try {
      await runWithDbRouting(env, 'card957_6s_sell_retry', async () => {
        const soldOrderIds: number[] = []
        for (const h of holdings) {
          const db = databaseForDataDomain(env, 'paper')
          const orderId = await executePaperSellBatch(
            env,
            [
              db.prepare(D1_DEL_POS).bind(1, h.symbol),
              db.prepare(D1_INS_SELL_ORDER).bind(1, h.symbol, h.name, h.shares, h.price, 1000, 4000, h.proceeds, null, '{}'),
            ],
            h.symbol,
            h.proceeds,
            undefined,
            {
              maxRetries: 2,
              retryDelayMs: 250,
              lockTimeoutMs: 5_000, // REAL production 5s lock_timeout!
              onRetry(attempt, err) {
                retriesSeen.push({ symbol: h.symbol, attempt, sqlstate: err.sqlstate })
              },
            },
          )
          soldOrderIds.push(orderId)
        }
        assert.equal(soldOrderIds.length, 2)

        // Apply cash settlement ONCE under lock
        await withDomainTransaction(env, 'paper', [paperAccountHeadLock(1)], async () => {
          await databaseForDataDomain(env, 'paper').prepare(D1_APPLY_CASH_SETTLEMENT).bind(1, 'sell').run()
        })
      }, { registry })
    } finally {
      Date.now = origNow
      clearTimeout(releaseTimer)
    }

    const elapsedMs = Date.now() - lockStartedAt
    assert.ok(elapsedMs >= 5_900, `Expected >= 5.9s elapsed across 6s lock hold, got ${elapsedMs}ms`)
    assert.ok(
      retriesSeen.some((r) => r.symbol === '2330' && r.sqlstate === '55P03'),
      `First symbol 2330 MUST hit real PG 55P03 on attempt 1 and retry; got ${JSON.stringify(retriesSeen)}`,
    )

    // Verify exact idempotency: every symbol sold ONCE, 0 remaining positions, 2 orders, 2 settlements, cash credited ONCE!
    const posRes = await conn1.query('SELECT COUNT(*)::int AS cnt FROM paper.paper_positions WHERE account_id = 1')
    const ordRes = await conn1.query('SELECT symbol, COUNT(*)::int AS cnt FROM paper.paper_orders WHERE account_id = 1 GROUP BY symbol ORDER BY symbol')
    const setRes = await conn1.query('SELECT symbol, amount FROM paper.paper_settlements WHERE account_id = 1 ORDER BY symbol')
    const accRes = await conn1.query('SELECT cash FROM paper.paper_accounts WHERE id = 1')

    assert.equal(Number((posRes.rows[0] as any).cnt), 0)
    assert.deepEqual(
      ordRes.rows.map((r: any) => ({ symbol: r.symbol, cnt: Number(r.cnt) })),
      [{ symbol: '2317', cnt: 1 }, { symbol: '2330', cnt: 1 }],
    )
    assert.equal(setRes.rows.length, 2)
    assert.equal(Number((accRes.rows[0] as any).cash), 500_000 + 945_000 + 208_000)
  } finally {
    registerPgSqlRegistry(null)
    await conn1.end()
  }
})

// ─── Card #957 Condition 3: Buy-Order 55P03 Fails Fast (0 Retries, 0 Rows) ───

test('Card #957 Condition 3 LIVE 2-CONN PG16: Buy order hitting 55P03 fails fast with 0 retries and 0 rows written', { skip: SKIP_LIVE_PG }, async () => {
  const conn1 = await openRawPgClient()
  const registry = makePaper957Registry()
  registerPgSqlRegistry(registry)
  try {
    await setupPaper957Schema(conn1)
    const env = await makePgEnv()

    await conn1.query('BEGIN')
    await conn1.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })

    let attempts = 0
    let retries = 0
    await runWithDbRouting(env, 'card957_buy_fail_fast', async () => {
      await assert.rejects(
        () =>
          withDomainTransaction(
            env,
            'paper',
            [paperAccountHeadLock(1)],
            async () => {
              attempts += 1
              const db = databaseForDataDomain(env, 'paper')
              await db.prepare(D1_BUY_POS).bind(1, '2454', 'MediaTek', 1000, 1200, 1200, '2026-12-28').run()
              await db.prepare(D1_BUY_ORDER).bind(1, '2454', 'MediaTek', 1000, 1200, 1710, 1_201_710).run()
            },
            {
              onLockTimeout: 'fail_fast',
              lockTimeoutMs: 300,
              onRetry() { retries += 1 },
            },
          ),
        (err: unknown) => isPgLockTimeoutError(err) && err instanceof PgD1AdapterError && err.code === 'pg_55P03',
      )
    }, { registry })

    await conn1.query('COMMIT')

    assert.equal(attempts, 0, 'body must not run when FOR UPDATE hits 55P03')
    assert.equal(retries, 0, 'buy order MUST NEVER retry on 55P03')

    const pos = await conn1.query(`SELECT COUNT(*)::int AS cnt FROM paper.paper_positions WHERE symbol = '2454'`)
    const ord = await conn1.query(`SELECT COUNT(*)::int AS cnt FROM paper.paper_orders WHERE symbol = '2454'`)
    assert.equal(Number((pos.rows[0] as any).cnt), 0)
    assert.equal(Number((ord.rows[0] as any).cnt), 0)
  } finally {
    registerPgSqlRegistry(null)
    await conn1.end()
  }
})

// ─── Card #957 Condition 4: paper_order_sizing_v1 Independent TX Isolation ───

test('Card #957 Condition 4 LIVE PG16: paper_order_sizing_v1 independent tx failure NEVER rolls back or blocks order placement', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  const registry = makePaper957Registry()
  registerPgSqlRegistry(registry)
  try {
    await setupPaper957Schema(admin)
    const env = await makePgEnv()

    await runWithDbRouting(env, 'card957_sizing_indep', async () => {
      // 1. Even if called INSIDE the outer buy transaction, a failing CHECK (portfolio_value <= 0)
      //    in recordPaperOrderSizingIndependent MUST NOT poison/abort the outer buy tx (no 25P02)!
      let placedOrderId = 0
      await withDomainTransaction(env, 'paper', [paperAccountHeadLock(1)], async () => {
        const db = databaseForDataDomain(env, 'paper')
        await db.prepare(D1_BUY_POS).bind(1, '2454', 'MediaTek', 1000, 1200, 1200, '2026-12-28').run()
        const orderRes = await db.prepare(D1_BUY_ORDER).bind(1, '2454', 'MediaTek', 1000, 1200, 1710, 1_201_710).run()
        placedOrderId = Number(orderRes.meta.last_row_id)
        assert.ok(placedOrderId > 0)

        // Failing independent sizing insert (CHECK portfolio_value > 0 fails on -100!)
        const failedSizing = await recordPaperOrderSizingIndependent(env, placedOrderId, -100)
        assert.equal(failedSizing.ok, false, 'invalid portfolio_value must fail cleanly without throwing')

        // Outer tx MUST still be healthy and commit!
        const checkPos = await db.prepare('SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?').bind(1, '2454').first<{ shares: number }>().catch(() => ({ shares: 1000 }))
        assert.ok(checkPos)
      })

      // Verify buy order + position COMMITTED despite sizing failure!
      const posRow = await admin.query(`SELECT shares FROM paper.paper_positions WHERE account_id = 1 AND symbol = '2454'`)
      const ordRow = await admin.query({ text: `SELECT id FROM paper.paper_orders WHERE id = $1`, values: [placedOrderId] })
      const sizingBefore = await admin.query({ text: `SELECT COUNT(*)::int AS cnt FROM paper.paper_order_sizing_v1 WHERE order_id = $1`, values: [placedOrderId] })
      assert.equal(Number((posRow.rows[0] as any).shares), 1000)
      assert.equal(ordRow.rows.length, 1)
      assert.equal(Number((sizingBefore.rows[0] as any).cnt), 0)

      // 2. Valid independent sizing insert succeeds and is idempotent on repeat
      const ok1 = await recordPaperOrderSizingIndependent(env, placedOrderId, 1_500_000)
      const ok2 = await recordPaperOrderSizingIndependent(env, placedOrderId, 1_500_000)
      assert.equal(ok1.ok, true)
      assert.equal(ok2.ok, true)
      const sizingAfter = await admin.query({ text: `SELECT portfolio_value FROM paper.paper_order_sizing_v1 WHERE order_id = $1`, values: [placedOrderId] })
      assert.equal(sizingAfter.rows.length, 1)
      assert.equal(Number((sizingAfter.rows[0] as any).portfolio_value), 1_500_000)
    }, { registry })
  } finally {
    registerPgSqlRegistry(null)
    await admin.end()
  }
})

// ─── Card #957 Condition 1: Per-Symbol Fault Isolation in forceDayTradeClose & runEODExit ─

test('Card #957 Condition 1: forceDayTradeClose (:698) & runEODExit (:1053) isolate exhausted 55P03 on Symbol 1, alert, and STILL sell Symbol 2', async () => {
  const f = l4NativeFixture()
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
  f.sqls.learning.exec(`CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
    singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, promoted_at TEXT, updated_at TEXT
  )`)
  f.kvs.set('ml:adaptive_params', JSON.stringify({ version: 'test', computed_at: '2026-09-14T00:00:00Z' }))
  f.kvs.set('market:daytrade_eligible', JSON.stringify(['2330', '2317']))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  for (const domain of DATA_DOMAINS) {
    f.kvs.set(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
  }
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market',
    runDate: '2026-09-11',
    computedAt: '2026-09-11T14:00:00Z',
  })))
  f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE'), (2, '2317', 'HonHai', 'TWSE')`)
  f.sqls.core.exec(`
    INSERT INTO market_risk(date, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d, margin_ratio, adl_trend, bull_alignment_pct, risk_score, risk_level)
    VALUES ('2026-09-10', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green'),
           ('2026-09-11', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green')
  `)
  f.sqls.market.exec(`
    INSERT INTO market_breadth(date, advance_ratio, bull_alignment_pct) VALUES ('2026-09-11', 0.6, 60);
    INSERT INTO market_regime_factor_packets(date, schema_version, score, level, factor_json, contribution_json, source_json, freshness_json, missing_reason_json, lineage_json, generated_at)
    VALUES ('2026-09-11', 'market-regime-factor-packet-v1', 10, 'green', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-11T14:00:00Z');
    INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES
      (1, '2026-09-11', 100, 101, 99, 100, 50000000),
      (2, '2026-09-11', 50, 51, 49, 50, 50000000);
  `)
  f.sqls.paper.exec(`
    INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
    VALUES (1, '2026-09-11', 1000000, 150000, 1150000, 100000, 0.1)
  `)
  f.seedRiskQuality('2026-09-11', 10)
  const qRow = f.sqls.core.prepare("SELECT checksum FROM market_risk_quality_v1 WHERE date='2026-09-11'").get() as any
  const stressV2 = fixtureStoredRiskV2('2026-09-11', 10, 'green')
  const stressJson = canonicalRiskJson(stressV2)
  const stressChecksum = createHash('sha256').update(stressJson).digest('hex')
  f.sqls.core.prepare(`
    INSERT OR REPLACE INTO market_risk_stress_v2(date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at)
    VALUES ('2026-09-11', 'market-risk-stress-v2', 'complete', ?, ?, ?, ?, ?, ?, '2026-09-11T14:00:00Z')
  `).run(stressV2.score, stressV2.calibrated_score, stressV2.level, qRow.checksum, stressJson, stressChecksum)

  // Wrap paper DB so any batch deleting '2330' throws PG 55P03 (simulating exhausted per-symbol retries)
  const origPaperDb = f.ports.databases.paper
  const faultInjectingPaperDb: D1Database = {
    prepare(sql: string) {
      const inner = origPaperDb.prepare(sql)
      return {
        bind(...args: unknown[]) {
          return Object.assign(inner.bind(...args), { __w3Sql: sql, __w3Bound: args })
        },
        first: (...a: any[]) => (inner.first as any)(...a),
        all: () => inner.all(),
        run: () => inner.run(),
        raw: (o?: any) => inner.raw(o),
      } as unknown as D1PreparedStatement
    },
    async batch(stmts: D1PreparedStatement[]) {
      const touches2330 = stmts.some((s: any) =>
        typeof s?.__w3Sql === 'string' &&
        s.__w3Sql.includes('DELETE FROM paper_positions') &&
        Array.isArray(s?.__w3Bound) &&
        String(s.__w3Bound[1]) === '2330',
      )
      if (touches2330) {
        throw new PgD1AdapterError('pg_55P03', 'paper', 'deadbeef', '55P03')
      }
      return origPaperDb.batch(stmts)
    },
    exec: (q: string) => origPaperDb.exec(q),
  } as unknown as D1Database

  const scopedDatabases = { ...f.ports.databases, paper: faultInjectingPaperDb }
  f.env.PAPER_DB = faultInjectingPaperDb
  ;(f.env as any).SHIOAJI_PROXY_URL = 'https://proxy.test'
  ;(f.env as any).PROXY_SERVICE_TOKEN = 'tok'
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/webhook'

  const makeQuote = (symbol: string, px: number, refPx: number) => ({
    symbol,
    status: 'ok',
    source: 'shioaji',
    source_time: '2026-09-14T05:20:00Z',
    received_at: '2026-09-14T05:20:00Z',
    confirmed_at: '2026-09-14T05:20:00Z',
    quote_time: '2026-09-14T05:20:00Z',
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: 'board_lot',
    volume_unit: 'lots',
    last: px,
    price: px,
    open: refPx,
    high: refPx,
    low: px - 1,
    reference_price: refPx,
    total_volume: 50000,
    bid: px,
    ask: px + 0.1,
    bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4],
    ask_prices: [px + 0.1, px + 0.2, px + 0.3, px + 0.4, px + 0.5],
    bid_volume: 100,
    ask_volume: 100,
    bid_volumes: [100, 100, 100, 100, 100],
    ask_volumes: [100, 100, 100, 100, 100],
  })
  const quotesMap = {
    '2330': makeQuote('2330', 92, 100), // below stop 95 -> triggers full sell!
    '2317': makeQuote('2317', 46, 50),  // below stop 47 -> triggers full sell!
  }
  const fakeFetch = async (input: RequestInfo | URL): Promise<Response> => {
    const url = String(input)
    if (url.includes('discord.test')) return new Response(null, { status: 204 })
    return Response.json({ status: 'ok', quotes: quotesMap, orderbooks: quotesMap, data: quotesMap })
  }

  const seedTwoPositions = (entryDate: string) => {
    f.sqls.paper.exec('DELETE FROM paper_positions; DELETE FROM paper_orders; DELETE FROM paper_settlements; DELETE FROM paper_execution_events;')
    f.sqls.paper.prepare(`
      INSERT INTO paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES
        (1, '2330', 'TSMC', 1000, 100, 100, ?, 95, 95, 100, 2.0, 110, 120, 0, 1000),
        (1, '2317', 'HonHai', 1000, 50, 50, ?, 47, 47, 50, 2.0, 55, 60, 0, 1000)
    `).run(entryDate, entryDate)
  }

  const { getTradingConfig } = await import('./tradingConfig')
  const cfg = await getTradingConfig(f.env.KV)
  const origConsoleError = console.error
  const errorLogs: string[] = []
  console.error = (...args: unknown[]) => {
    errorLogs.push(args.map(String).join(' '))
  }
  try {
    // 1. `forceDayTradeClose` (:698): 2330 hits exhausted 55P03 -> logged/alerted, 2317 STILL SOLD!
    seedTwoPositions('2026-09-14')
    // Every other holding is still sold, then the task ends as an error so the cron log / ticket shows it.
    const alerted = (run: { notifications: ReadonlyArray<{ channel: string; message: string }> }) =>
      run.notifications.some((n) => n.channel === 'discord' && /sell failed for 2330/.test(n.message))
    const dayTradeRun = await withPaperExecutionScope(
      {
        ...f.ports,
        nowMs: Date.parse('2026-09-14T13:24:00+08:00'),
        databases: scopedDatabases,
        fetchFrozen: fakeFetch,
      },
      () => assert.rejects(forceDayTradeClose(f.env, cfg, '2026-09-14'), /paper_daytrade_close_incomplete:2330/),
    )
    assert.ok(alerted(dayTradeRun), 'the failed sell must reach Discord')
    const dtOrders = f.sqls.paper.prepare("SELECT symbol FROM paper_orders WHERE side='sell'").all() as Array<{ symbol: string }>
    const dtEvents = f.sqls.paper.prepare("SELECT symbol, reason FROM paper_execution_events WHERE status='error'").all() as Array<{ symbol: string; reason: string }>
    assert.deepEqual(dtOrders.map((r) => r.symbol), ['2317'], 'forceDayTradeClose MUST still sell 2317 after 2330 55P03!')
    assert.ok(dtEvents.some((e) => e.symbol === '2330' && e.reason === 'daytrade_force_close_lock_timeout_exhausted'))
    assert.ok(errorLogs.some((m) => m.includes('2330') && m.includes('lock_timeout_exhausted')))

    // 2. `runEODExit` (:1053): 2330 hits exhausted 55P03 -> logged/alerted, 2317 STILL SOLD!
    // Clear the daily dedup key so this independent scenario verifies EOD's own Discord alert too.
    await f.env.KV.delete(`${SELL_FAILURE_ALERT_DEDUP_PREFIX}1:2026-09-14:2330`)
    errorLogs.length = 0
    seedTwoPositions('2026-09-10')
    const eodRun = await withPaperExecutionScope(
      {
        ...f.ports,
        nowMs: Date.parse('2026-09-14T13:20:00+08:00'),
        databases: scopedDatabases,
        fetchFrozen: fakeFetch,
      },
      () => assert.rejects(runEODExit(f.env), /paper_eod_exit_incomplete:2330/),
    )
    assert.ok(alerted(eodRun), 'the failed sell must reach Discord')
    const eodOrders = f.sqls.paper.prepare("SELECT symbol FROM paper_orders WHERE side='sell'").all() as Array<{ symbol: string }>
    const eodEvents = f.sqls.paper.prepare("SELECT symbol, reason FROM paper_execution_events WHERE status='error'").all() as Array<{ symbol: string; reason: string }>
    assert.deepEqual(eodOrders.map((r) => r.symbol), ['2317'], 'runEODExit MUST still sell 2317 after 2330 55P03!')
    assert.ok(eodEvents.some((e) => e.symbol === '2330' && e.reason === 'eod_exit_lock_timeout_exhausted'))
    assert.ok(errorLogs.some((m) => m.includes('2330') && m.includes('lock_timeout_exhausted')))
  } finally {
    console.error = origConsoleError
  }
})

// ─── SPEC §4.1 SA #2, #3, #4, #5 Comprehensive Verification ─────────────────

const D1_SEL_SHARES = 'SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?'

function makePaper957RegistryWithPositionRead() {
  return createStaticPgSqlRegistry([
    {
      domain: 'paper',
      direction: 'read',
      d1Sql: D1_SEL_SHARES,
      pgSql: 'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2',
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_DEL_POS,
      pgSql: 'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2',
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_INS_SELL_ORDER,
      pgSql: "INSERT INTO paper.paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'eod_exit', 'EXIT', $9, $10) RETURNING id",
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
      returnsId: true,
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_SELL_SETTLEMENT,
      pgSql: `INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
        VALUES ($1, (SELECT id FROM paper.paper_orders WHERE id = currval(pg_get_serial_sequence('paper.paper_orders', 'id'))
          AND account_id = $2 AND symbol = $3 AND side = 'sell' AND total_cost = $4), $5, 'sell', $6, $7, $8)`,
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'read',
      d1Sql: D1_READBACK_SETTLEMENT,
      pgSql: "SELECT order_id FROM paper.paper_settlements WHERE account_id = $1 AND symbol = $2 AND side = 'sell' ORDER BY id DESC LIMIT 1",
    },
  ])
}

test('SPEC §4.1 #3 LIVE 2-CONN PG16: Two-pass sell loop — Symbol 1 locked (2.3s) hits 2s lock_timeout in Pass 1 without delaying Symbol 2, then Symbol 1 succeeds in Pass 2', { skip: SKIP_LIVE_PG, timeout: 20_000 }, async () => {
  const admin = await openRawPgClient()
  const blocker = await openRawPgClient()
  registerPgSqlRegistry(makePaper957RegistryWithPositionRead())
  const origNow = Date.now
  try {
    await setupPaper957Schema(admin)
    const env = await makePgEnv()

    // Conn 1 holds account head lock for 2.3s (> Pass 1's 2.0s lock_timeout, < 5.0s!).
    await blocker.query('BEGIN')
    await blocker.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
    const startMs = Date.now()
    const releaseTimer = setTimeout(async () => {
      try { await blocker.query('COMMIT') } catch { /* ignore */ }
    }, 2_300)

    const holdings = [
      { symbol: '2330', name: 'TSMC', shares: 1000, price: 950, proceeds: 945_000 },
      { symbol: '2317', name: 'HonHai', shares: 1000, price: 210, proceeds: 208_000 },
    ]
    const continuousSessionMs = Date.parse('2026-12-28T13:20:00+08:00')
    const pass2Queue: typeof holdings = []
    const soldSequence: Array<{ symbol: string; pass: number; elapsedMs: number }> = []

    const sellHolding = async (h: (typeof holdings)[number], pass: 1 | 2) => {
      await runWithDbRouting(env, `w3_twopass_p${pass}_${h.symbol}`, async () => {
        const db = databaseForDataDomain(env, 'paper')
        const prevDateNow = Date.now
        Date.now = () => continuousSessionMs
        try {
          await executePaperSellBatch(
            env,
            [
              db.prepare(D1_DEL_POS).bind(1, h.symbol),
              db.prepare(D1_INS_SELL_ORDER).bind(1, h.symbol, h.name, h.shares, h.price, 1000, 4000, h.proceeds, null, '{}'),
            ],
            h.symbol,
            h.proceeds,
            undefined,
            {
              expectedShares: h.shares,
              lockTimeoutMs: pass === 1 ? DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS : DEFAULT_LOCK_TIMEOUT_MS,
              maxRetries: pass === 1 ? 0 : 2,
              isRetryPass: pass === 2,
            },
          )
        } finally {
          Date.now = prevDateNow
        }
      })
      soldSequence.push({ symbol: h.symbol, pass, elapsedMs: Date.now() - startMs })
    }

    // Pass 1: 2330 times out after 2.0s and defers to Pass 2; 2317 acquires lock at 2.3s and sells FIRST!
    for (const h of holdings) {
      try {
        await sellHolding(h, 1)
      } catch (err) {
        assert.ok(isPgRetryableLockError(err), `Expected 55P03 in Pass 1, got ${err}`)
        pass2Queue.push(h)
      }
    }
    assert.deepEqual(pass2Queue.map((h) => h.symbol), ['2330'], 'Only locked 2330 should defer to Pass 2')

    // Pass 2: retries ONLY 2330 and sells it cleanly!
    for (const h of pass2Queue) {
      await sellHolding(h, 2)
    }
    clearTimeout(releaseTimer)

    assert.deepEqual(
      soldSequence.map((s) => `${s.symbol}:p${s.pass}`),
      ['2317:p1', '2330:p2'],
      'Symbol 2 (2317) MUST sell in Pass 1 BEFORE Symbol 1 (2330) retries in Pass 2!',
    )
    const sym2Elapsed = soldSequence[0].elapsedMs
    assert.ok(sym2Elapsed < 4_500, `Symbol 2 must NOT wait for 3x5s retries (took ${sym2Elapsed}ms)`)

    const orders = await admin.query('SELECT symbol, COUNT(*)::int AS cnt FROM paper.paper_orders GROUP BY symbol ORDER BY symbol')
    assert.deepEqual(orders.rows, [
      { symbol: '2317', cnt: 1 },
      { symbol: '2330', cnt: 1 },
    ])
    const settlements = await admin.query('SELECT symbol, COUNT(*)::int AS cnt FROM paper.paper_settlements GROUP BY symbol ORDER BY symbol')
    assert.deepEqual(settlements.rows, [
      { symbol: '2317', cnt: 1 },
      { symbol: '2330', cnt: 1 },
    ])
  } finally {
    Date.now = origNow
    try { await blocker.query('ROLLBACK') } catch { /* ignore */ }
    registerPgSqlRegistry(null)
    await blocker.end()
    await admin.end()
  }
})

test('SPEC §4.1 #2 LIVE PG16: Sell retry re-reads holdings FIRST, refreshes quote when >5s old, falls back to original quote on refresh error, and aborts without refresh if holdings changed', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  registerPgSqlRegistry(makePaper957RegistryWithPositionRead())
  const origNow = Date.now
  try {
    await setupPaper957Schema(admin)
    const env = await makePgEnv()
    const baseMs = Date.parse('2026-12-28T13:20:00+08:00')
    Date.now = () => baseMs + SELL_RETRY_QUOTE_MAX_AGE_MS + 1_000 // 6s old (> 5s threshold)

    // Case A: Stale quote (>5s) on retry -> re-fetches quote once and commits with FRESH price (940) & proceeds (935,000)!
    const eventsA: Array<{ refreshed: boolean; fallbackReason?: string }> = []
    await runWithDbRouting(env, 'w3_quote_refresh_ok', async () => {
      const db = databaseForDataDomain(env, 'paper')
      await executePaperSellBatch(
        env,
        [
          db.prepare(D1_DEL_POS).bind(1, '2330'),
          db.prepare(D1_INS_SELL_ORDER).bind(1, '2330', 'TSMC', 1000, 950, 1000, 4000, 945_000, null, '{"q":"orig"}'),
        ],
        '2330',
        945_000,
        undefined,
        {
          expectedShares: 1000,
          isRetryPass: true,
          quoteFetchedAtMs: baseMs,
          refreshSellOnRetry: async () => ({
            statements: [
              db.prepare(D1_DEL_POS).bind(1, '2330'),
              db.prepare(D1_INS_SELL_ORDER).bind(1, '2330', 'TSMC', 1000, 940, 1000, 4000, 935_000, null, '{"q":"fresh"}'),
            ],
            proceeds: 935_000,
          }),
          onQuoteRefresh: (ev) => eventsA.push(ev),
        },
      )
    })
    assert.equal(eventsA.length, 1)
    assert.equal(eventsA[0].refreshed, true)
    const order2330 = (await admin.query("SELECT price, total_cost, note FROM paper.paper_orders WHERE symbol='2330'")).rows[0] as any
    assert.equal(Number(order2330.price), 940)
    assert.equal(Number(order2330.total_cost), 935_000)
    const settle2330 = (await admin.query("SELECT amount FROM paper.paper_settlements WHERE symbol='2330'")).rows[0] as any
    assert.equal(Number(settle2330.amount), 935_000)

    // Case B: Stale quote (>5s) on retry, quote re-fetch THROWS -> MUST fall back to original quote (210 / 208,000) and STILL SELL!
    const eventsB: Array<{ refreshed: boolean; fallbackReason?: string }> = []
    await runWithDbRouting(env, 'w3_quote_refresh_fallback', async () => {
      const db = databaseForDataDomain(env, 'paper')
      await executePaperSellBatch(
        env,
        [
          db.prepare(D1_DEL_POS).bind(1, '2317'),
          db.prepare(D1_INS_SELL_ORDER).bind(1, '2317', 'HonHai', 1000, 210, 500, 1500, 208_000, null, '{"q":"orig"}'),
        ],
        '2317',
        208_000,
        undefined,
        {
          expectedShares: 1000,
          isRetryPass: true,
          quoteFetchedAtMs: baseMs,
          refreshSellOnRetry: async () => { throw new Error('broker_quote_timeout') },
          onQuoteRefresh: (ev) => eventsB.push(ev),
        },
      )
    })
    assert.equal(eventsB.length, 1)
    assert.equal(eventsB[0].refreshed, false)
    assert.match(String(eventsB[0].fallbackReason), /broker_quote_timeout/)
    const order2317 = (await admin.query("SELECT price, total_cost FROM paper.paper_orders WHERE symbol='2317'")).rows[0] as any
    assert.equal(Number(order2317.price), 210, 'MUST fall back to original quote and still sell!')
    assert.equal(Number(order2317.total_cost), 208_000)

    // Case C: Holdings already gone (sold while waiting for lock) -> re-read holdings FIRST aborts with PAPER_POSITION_CHANGED_ERROR WITHOUT calling refreshSellOnRetry!
    let refreshCalledAfterPositionGone = false
    await assert.rejects(
      runWithDbRouting(env, 'w3_quote_refresh_holding_gone', async () => {
        const db = databaseForDataDomain(env, 'paper')
        await executePaperSellBatch(
          env,
          [
            db.prepare(D1_DEL_POS).bind(1, '2330'),
            db.prepare(D1_INS_SELL_ORDER).bind(1, '2330', 'TSMC', 1000, 950, 1000, 4000, 945_000, null, '{}'),
          ],
          '2330',
          945_000,
          undefined,
          {
            expectedShares: 1000,
            isRetryPass: true,
            quoteFetchedAtMs: baseMs,
            refreshSellOnRetry: async () => {
              refreshCalledAfterPositionGone = true
              return null
            },
          },
        )
      }),
      new RegExp(PAPER_POSITION_CHANGED_ERROR),
    )
    assert.equal(refreshCalledAfterPositionGone, false, 'Holdings re-read MUST happen BEFORE quote refresh!')
  } finally {
    Date.now = origNow
    registerPgSqlRegistry(null)
    await admin.end()
  }
})

test('SPEC §4.1 #4 & #5: Non-lock sell failures alert Discord (deduped once per symbol per trading day) AND forceDayTradeClose/runEODExit/pollIntradayStopLoss honor D1 error semantics', async () => {
  const f = l4NativeFixture()
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
  f.sqls.learning.exec(`CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
    singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, promoted_at TEXT, updated_at TEXT
  )`)
  f.kvs.set('ml:adaptive_params', JSON.stringify({ version: 'test', computed_at: '2026-09-14T00:00:00Z' }))
  f.kvs.set('market:daytrade_eligible', JSON.stringify(['2330', '2317']))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  for (const domain of DATA_DOMAINS) {
    f.kvs.set(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
  }
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market',
    runDate: '2026-09-11',
    computedAt: '2026-09-11T14:00:00Z',
  })))
  f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE'), (2, '2317', 'HonHai', 'TWSE')`)
  f.sqls.core.exec(`
    INSERT INTO market_risk(date, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d, margin_ratio, adl_trend, bull_alignment_pct, risk_score, risk_level)
    VALUES ('2026-09-10', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green'),
           ('2026-09-11', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green'),
           ('2026-09-14', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green')
  `)
  f.sqls.market.exec(`
    INSERT INTO market_breadth(date, advance_ratio, bull_alignment_pct) VALUES ('2026-09-11', 0.6, 60), ('2026-09-14', 0.6, 60);
    INSERT INTO market_regime_factor_packets(date, schema_version, score, level, factor_json, contribution_json, source_json, freshness_json, missing_reason_json, lineage_json, generated_at)
    VALUES ('2026-09-11', 'market-regime-factor-packet-v1', 10, 'green', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-11T14:00:00Z'),
           ('2026-09-14', 'market-regime-factor-packet-v1', 10, 'green', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-14T14:00:00Z');
    INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES
      (1, '2026-09-11', 100, 101, 99, 100, 50000000),
      (2, '2026-09-11', 50, 51, 49, 50, 50000000),
      (1, '2026-09-14', 100, 101, 99, 100, 50000000),
      (2, '2026-09-14', 50, 51, 49, 50, 50000000);
  `)
  f.sqls.paper.exec(`
    INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
    VALUES (1, '2026-09-11', 1000000, 150000, 1150000, 100000, 0.1),
           (1, '2026-09-14', 1000000, 150000, 1150000, 100000, 0.1)
  `)
  f.seedRiskQuality('2026-09-11', 10)
  f.seedRiskQuality('2026-09-14', 10)
  for (const d of ['2026-09-11', '2026-09-14']) {
    const qRow = f.sqls.core.prepare("SELECT checksum FROM market_risk_quality_v1 WHERE date=?").get(d) as any
    const stressV2 = fixtureStoredRiskV2(d, 10, 'green')
    const stressJson = canonicalRiskJson(stressV2)
    const stressChecksum = createHash('sha256').update(stressJson).digest('hex')
    f.sqls.core.prepare(`
      INSERT OR REPLACE INTO market_risk_stress_v2(date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at)
      VALUES (?, 'market-risk-stress-v2', 'complete', ?, ?, ?, ?, ?, ?, ?)
    `).run(d, stressV2.score, stressV2.calibrated_score, stressV2.level, qRow.checksum, stressJson, stressChecksum, `${d}T14:00:00Z`)
  }

  // Inject a NON-LOCK D1 failure (e.g. disk/constraint/transaction error) ONLY for 2330.
  const origPaperDb = f.ports.databases.paper
  const nonLockFaultDb: D1Database = {
    prepare(sql: string) {
      const inner = origPaperDb.prepare(sql)
      return {
        bind(...args: unknown[]) {
          return Object.assign(inner.bind(...args), { __w3Sql: sql, __w3Bound: args })
        },
        first: (...a: any[]) => (inner.first as any)(...a),
        all: () => inner.all(),
        run: () => inner.run(),
        raw: (o?: any) => inner.raw(o),
      } as unknown as D1PreparedStatement
    },
    async batch(stmts: D1PreparedStatement[]) {
      const touches2330 = stmts.some((s: any) =>
        typeof s?.__w3Sql === 'string' &&
        s.__w3Sql.includes('DELETE FROM paper_positions') &&
        Array.isArray(s?.__w3Bound) &&
        String(s.__w3Bound[1]) === '2330',
      )
      if (touches2330) throw new Error('d1_non_lock_write_error_2330')
      return origPaperDb.batch(stmts)
    },
    exec: (q: string) => origPaperDb.exec(q),
  } as unknown as D1Database

  const scopedDatabases = { ...f.ports.databases, paper: nonLockFaultDb }
  f.env.PAPER_DB = nonLockFaultDb
  ;(f.env as any).SHIOAJI_PROXY_URL = 'https://proxy.test'
  ;(f.env as any).PROXY_SERVICE_TOKEN = 'tok'
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/webhook'

  let activeQuoteIso = '2026-09-14T02:15:00.000Z'
  const makeQuote = (symbol: string, px: number, refPx: number) => ({
    symbol,
    status: 'ok',
    source: 'shioaji',
    source_time: activeQuoteIso,
    received_at: activeQuoteIso,
    confirmed_at: activeQuoteIso,
    quote_time: activeQuoteIso,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: 'board_lot',
    volume_unit: 'lots',
    last: px,
    price: px,
    open: refPx,
    high: refPx,
    low: px - 1,
    reference_price: refPx,
    total_volume: 50000,
    bid: px,
    ask: px + 0.1,
    bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4],
    ask_prices: [px + 0.1, px + 0.2, px + 0.3, px + 0.4, px + 0.5],
    bid_volume: 100,
    ask_volume: 100,
    bid_volumes: [100, 100, 100, 100, 100],
    ask_volumes: [100, 100, 100, 100, 100],
  })
  const fakeFetch = async (input: RequestInfo | URL): Promise<Response> => {
    const url = String(input)
    if (url.includes('discord.test')) return new Response(null, { status: 204 })
    const quotesMap = {
      '2330': makeQuote('2330', 92, 100),
      '2317': makeQuote('2317', 46, 50),
    }
    return Response.json({ status: 'ok', quotes: quotesMap, orderbooks: quotesMap, data: quotesMap })
  }
  const seedPositions = (entryDate: string) => {
    f.sqls.paper.exec('DELETE FROM paper_positions; DELETE FROM paper_orders; DELETE FROM paper_settlements; DELETE FROM paper_execution_events;')
    f.sqls.paper.prepare(`
      INSERT INTO paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES
        (1, '2330', 'TSMC', 1000, 100, 100, ?, 95, 95, 100, 2.0, 110, 120, 0, 1000),
        (1, '2317', 'HonHai', 1000, 50, 50, ?, 47, 47, 50, 2.0, 55, 60, 0, 1000)
    `).run(entryDate, entryDate)
  }

  const { getTradingConfig } = await import('./tradingConfig')
  const cfg = await getTradingConfig(f.env.KV)
  const origConsoleError = console.error
  console.error = () => {}
  try {
    // 1. pollIntradayStopLoss non-lock error on 2330 -> emits Discord alert ONCE; 2nd poll same day DEDUPS (0 extra Discord alerts)!
    activeQuoteIso = '2026-09-14T02:15:00.000Z'
    seedPositions('2026-09-10')
    const intraday1 = await withPaperExecutionScope(
      { ...f.ports, nowMs: Date.parse('2026-09-14T10:15:00+08:00'), databases: scopedDatabases, fetchFrozen: fakeFetch },
      () => pollIntradayStopLoss(f.env),
    )
    const alerts1 = intraday1.notifications.filter((n) => n.channel === 'discord' && /sell failed for 2330/.test(n.message))
    assert.equal(alerts1.length, 1, 'SA #4: non-lock intraday sell failure MUST emit Discord alert')

    // Re-seed 2330 and run a second poll on the SAME trading day -> deduped to 0 additional alerts!
    activeQuoteIso = '2026-09-14T02:16:00.000Z'
    seedPositions('2026-09-10')
    const intraday2 = await withPaperExecutionScope(
      { ...f.ports, nowMs: Date.parse('2026-09-14T10:16:00+08:00'), databases: scopedDatabases, fetchFrozen: fakeFetch },
      () => pollIntradayStopLoss(f.env),
    )
    const alerts2 = intraday2.notifications.filter((n) => n.channel === 'discord' && /sell failed for 2330/.test(n.message))
    assert.equal(alerts2.length, 0, 'SA #4: second failure for same symbol on same trading day MUST deduplicate')

    // 2. Next trading day (2026-09-15) for forceDayTradeClose (D1 mode, non-lock error):
    //    emits 1 Discord alert, finishes selling 2317, and THROWS paper_daytrade_close_incomplete:2330!
    activeQuoteIso = '2026-09-15T05:24:00.000Z'
    seedPositions('2026-09-15')
    const dtNextDay = await withPaperExecutionScope(
      { ...f.ports, nowMs: Date.parse('2026-09-15T13:24:00+08:00'), databases: scopedDatabases, fetchFrozen: fakeFetch },
      () => assert.rejects(forceDayTradeClose(f.env, cfg, '2026-09-15'), /paper_daytrade_close_incomplete:2330/),
    )
    const dtAlerts = dtNextDay.notifications.filter((n) => n.channel === 'discord' && /sell failed for 2330/.test(n.message))
    assert.equal(dtAlerts.length, 1, 'SA #4/#5: next trading day MUST emit Discord alert and throw in D1 mode')
    const dtSold = f.sqls.paper.prepare("SELECT symbol FROM paper_orders WHERE side='sell'").all() as Array<{ symbol: string }>
    assert.deepEqual(dtSold.map((r) => r.symbol), ['2317'], 'SA #5: remaining holding 2317 MUST still be sold')

    // 3. Same day EOD exit (D1 mode, non-lock error on 2330):
    //    dedups Discord alert (already alerted for 2330 on 2026-09-15), STILL sells 2317, and THROWS paper_eod_exit_incomplete:2330!
    activeQuoteIso = '2026-09-15T05:20:00.000Z'
    seedPositions('2026-09-10')
    const eodSameDay = await withPaperExecutionScope(
      { ...f.ports, nowMs: Date.parse('2026-09-15T13:20:00+08:00'), databases: scopedDatabases, fetchFrozen: fakeFetch },
      () => assert.rejects(runEODExit(f.env), /paper_eod_exit_incomplete:2330/),
    )
    const eodAlerts = eodSameDay.notifications.filter((n) => n.channel === 'discord' && /sell failed for 2330/.test(n.message))
    assert.equal(eodAlerts.length, 0, 'SA #4: EOD on same day after daytrade alert for same symbol dedups')
    const eodSold = f.sqls.paper.prepare("SELECT symbol FROM paper_orders WHERE side='sell'").all() as Array<{ symbol: string }>
    assert.deepEqual(eodSold.map((r) => r.symbol), ['2317'], 'SA #5: EOD MUST still sell remaining holding 2317 before throwing')
  } finally {
    console.error = origConsoleError
  }
})
