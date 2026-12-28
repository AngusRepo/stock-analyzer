/**
 * Card #1009 (W3 Pack A): End-to-End Real Production Sell Flows on Live PG16
 *
 * Runs the REAL production exit functions directly against live PostgreSQL 16
 * via `runWithDbRouting` + `PgD1Adapter` + `withDomainTransaction` (NO SQLite sandbox):
 *   1. Intraday stop-loss (`pollIntradayStopLoss` + `paperSwingRuntime` -8% hard stop)
 *   2. P9 intraday drawdown de-risk (`pollIntradayStopLoss` with P9 triggered)
 *   3. 13:24 day-trade close (`forceDayTradeClose`)
 *   4. EOD exit (`runEODExit`)
 *   5. Real 2-connection race between `pollIntradayStopLoss` and `runEODExit` (A->B & B->A)
 *   6. All 3 failure modes (`55P03`, mid-tx SQL failure, `pg_commit_unknown`) on real
 *      production sell flows (`pollIntradayStopLoss` including `paperSwingRuntime`,
 *      `forceDayTradeClose`, `runEODExit`) proving sells either complete or emit Discord alert
 *      (NEVER silently report success!).
 */
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { registerPgSqlRegistry, runWithDbRouting } from './pgD1Adapter'
import { PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL } from './pgDomainTransaction'
import { forceDayTradeClose, pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { writeSwingState } from './paperSwingLifecycle'
import { SWING_POLICY_VERSION, swingExitRules } from './paperSwingPolicy'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { fixtureStoredRiskV2 } from './riskProtocol.testSupport'
import { canonicalRiskJson } from './riskPacketCodec'
import {
  createInstrumentedPgClientFactory,
  createPackAPgSchemas,
  createW3PackAPgRegistry,
  dropIsolatedPgTestDb,
  makeLivePgUrl,
  makePgEnv,
  openPgClient,
  type PgTestClient,
  setupIsolatedPgTestDb,
  SKIP_LIVE_PG,
  truncatePackAPaperTables,
} from './w3PackATestHarness.testSupport'

const TEST_DB = `sv_test_w3_sells_${process.pid}`
const LIVE_PG_URL = makeLivePgUrl(TEST_DB)
const SWING_CFG = {
  ...DEFAULT_TRADING_CONFIG,
  exit: {
    ...DEFAULT_TRADING_CONFIG.exit,
    swingHardStopPct: -0.08,
    swingMaxHoldSessions: 20,
  },
}

before(async () => {
  await setupIsolatedPgTestDb(TEST_DB)
  if (!SKIP_LIVE_PG) {
    const admin = await openPgClient(LIVE_PG_URL)
    try {
      await createPackAPgSchemas(admin)
    } finally {
      await admin.end()
    }
  }
})

after(async () => {
  registerPgSqlRegistry(null)
  await dropIsolatedPgTestDb(TEST_DB)
})

function makeQuote(symbol: string, px: number, refPx: number, quoteIso: string) {
  return {
    symbol,
    status: 'ok',
    source: 'shioaji',
    source_time: quoteIso,
    received_at: quoteIso,
    confirmed_at: quoteIso,
    quote_time: quoteIso,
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
  }
}

async function seedFullMarketAndRiskOnPg(admin: PgTestClient): Promise<void> {
  await truncatePackAPaperTables(admin)
  await admin.query(`
    TRUNCATE TABLE
      core.stocks,
      core.daily_recommendations,
      core.market_risk,
      core.market_risk_quality_v1,
      core.market_risk_stress_v2,
      core.canonical_trading_restrictions,
      market.stock_prices,
      market.technical_indicators,
      market.market_breadth,
      market.market_regime_factor_packets,
      execution.risk_audit_log,
      learning.active8_ensemble_pointer_v1
    RESTART IDENTITY CASCADE
  `)
  await admin.query("INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, $1)", ['a'.repeat(64)])
  await admin.query("INSERT INTO paper.paper_accounts (id, cash, initial_cash) VALUES (1, 500000, 1000000)")
  await admin.query(`
    INSERT INTO core.stocks (id, symbol, name, market, listing_market, sector) VALUES
      (1, '2330', 'TSMC', 'TWSE', 'TWSE', 'Semiconductor'),
      (2, '2317', 'HonHai', 'TWSE', 'TWSE', 'Electronics')
  `)
  await admin.query(`
    INSERT INTO core.market_risk (date, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d, margin_ratio, adl_trend, bull_alignment_pct, risk_score, risk_level)
    VALUES ('2026-09-10', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green'),
           ('2026-09-11', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green'),
           ('2026-09-14', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, 10, 'green')
  `)
  await admin.query(`
    INSERT INTO market.market_breadth (date, advance_ratio, bull_alignment_pct)
    VALUES ('2026-09-11', 0.6, 60), ('2026-09-14', 0.6, 60)
  `)
  await admin.query(`
    INSERT INTO market.market_regime_factor_packets (date, schema_version, score, level, factor_json, contribution_json, source_json, freshness_json, missing_reason_json, lineage_json, generated_at)
    VALUES ('2026-09-11', 'market-regime-factor-packet-v1', 10, 'green', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-11T14:00:00Z'),
           ('2026-09-14', 'market-regime-factor-packet-v1', 10, 'green', '[]', '{}', '{}', '{}', '{}', '{}', '2026-09-14T14:00:00Z')
  `)
  await admin.query(`
    INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, volume) VALUES
      (1, '2026-09-11', 100, 101, 99, 100, 50000000),
      (2, '2026-09-11', 50, 51, 49, 50, 50000000),
      (1, '2026-09-14', 100, 101, 99, 100, 50000000),
      (2, '2026-09-14', 50, 51, 49, 50, 50000000)
  `)
  await admin.query(`
    INSERT INTO paper.paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
    VALUES (1, '2026-09-11', 500000, 600000, 1100000, 100000, 10.0)
  `)
  for (const d of ['2026-09-11', '2026-09-14']) {
    const qPayload = JSON.stringify({
      schema_version: 'market-risk-quality-v1',
      date: d,
      status: 'complete',
      score: 10,
      complete: true,
      missing_factors: [],
    })
    const qChecksum = createHash('sha256').update(qPayload).digest('hex')
    await admin.query(
      "INSERT INTO core.market_risk_quality_v1 (date, schema_version, status, score, json, checksum, updated_at) VALUES ($1, 'market-risk-quality-v1', 'complete', 10, $2, $3, $4)",
      [d, qPayload, qChecksum, `${d}T14:00:00Z`],
    )
    const stressV2 = fixtureStoredRiskV2(d, 10, 'green')
    const stressJson = canonicalRiskJson(stressV2)
    const stressChecksum = createHash('sha256').update(stressJson).digest('hex')
    await admin.query(
      "INSERT INTO core.market_risk_stress_v2 (date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at) VALUES ($1, 'market-risk-stress-v2', 'complete', $2, $3, $4, $5, $6, $7, $8)",
      [d, stressV2.score, stressV2.calibrated_score, stressV2.level, qChecksum, stressJson, stressChecksum, `${d}T14:00:00Z`],
    )
  }
}

async function makeExitPgEnv(): Promise<Bindings> {
  return await makePgEnv(
    LIVE_PG_URL,
    {
      'trading:config': JSON.stringify(SWING_CFG),
      'ml:adaptive_params': JSON.stringify({ version: 'test', computed_at: '2026-09-14T00:00:00Z' }),
      'market:daytrade_eligible': JSON.stringify(['2330', '2317']),
      'trading:risk_config': JSON.stringify(RISK_CONFIG_FIXTURE),
      'market_regime_state': JSON.stringify(buildMarketRegimeState({
        label: 'bull_market',
        runDate: '2026-09-11',
        computedAt: '2026-09-11T14:00:00Z',
      })),
    },
    {
      SHIOAJI_PROXY_URL: 'https://proxy.test',
      PROXY_SERVICE_TOKEN: 'tok',
      DISCORD_WEBHOOK_URL: 'https://discord.test/webhook',
    },
  )
}

function installMockFetch(quotesBySymbol: Record<string, ReturnType<typeof makeQuote>>, discordAlerts: string[]) {
  const orig = globalThis.fetch
  globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = String(input)
    if (url.includes('discord.test')) {
      const body = typeof init?.body === 'string' ? init.body : ''
      discordAlerts.push(body)
      return new Response(null, { status: 204 })
    }
    return Response.json({ status: 'ok', quotes: quotesBySymbol, orderbooks: quotesBySymbol, data: quotesBySymbol })
  }
  return () => { globalThis.fetch = orig }
}

// ─── 1. Intraday Stop-Loss (`pollIntradayStopLoss` + `paperSwingRuntime` -8% hard stop) ──

test('E2E LIVE PG16 #1: Intraday stop-loss (pollIntradayStopLoss + paperSwingRuntime -8% hard stop) produces EXACTLY 1 sell order & 1 settlement', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const discordAlerts: string[] = []
  const quoteIso = '2026-09-14T02:15:00.000Z'
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 91, 100, quoteIso) }, discordAlerts)
  try {
    await seedFullMarketAndRiskOnPg(admin)
    const swingLc = writeSwingState(
      { version: 'canonical_trade_lifecycle_v1' },
      { policy: SWING_POLICY_VERSION, entryDate: '2026-09-10', entryPrice: 100, entryOrLow: 97 },
      swingExitRules(SWING_CFG),
    )
    await admin.query(`
      INSERT INTO paper.paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
      ) VALUES (1, '2330', 'TSMC', 1000, 100, 100, '2026-09-10', 92, 92, 100, 2.0, 110, 120, 0, 1000, $1)
    `, [swingLc])

    Date.now = () => Date.parse('2026-09-14T10:15:00+08:00')
    const env = await makeExitPgEnv()
    const out = await runWithDbRouting(env, 'e2e_pg16_intraday_stop', () => pollIntradayStopLoss(env))
    assert.equal(out.status, 'ok')

    const orders = (await admin.query("SELECT symbol, side, shares, note FROM paper.paper_orders WHERE account_id=1")).rows as any[]
    const settlements = (await admin.query("SELECT symbol, side, amount FROM paper.paper_settlements WHERE account_id=1")).rows as any[]
    const positions = (await admin.query("SELECT * FROM paper.paper_positions WHERE account_id=1")).rows as any[]
    assert.equal(orders.length, 1, 'Intraday stop-loss MUST produce EXACTLY 1 sell order')
    assert.equal(orders[0].symbol, '2330')
    assert.equal(orders[0].side, 'sell')
    assert.match(String(orders[0].note), /swing_hard_stop_8/)
    assert.equal(settlements.length, 1, 'Intraday stop-loss MUST produce EXACTLY 1 settlement credit')
    assert.equal(positions.length, 0, 'Position MUST be fully closed')
  } finally {
    Date.now = origNow
    restoreFetch()
    await admin.end()
  }
})

// ─── 2. P9 Intraday Drawdown De-Risk (`pollIntradayStopLoss` with P9 triggered) ──

test('E2E LIVE PG16 #2: P9 intraday drawdown de-risk (pollIntradayStopLoss) produces EXACTLY 1 sell order & 1 settlement', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const discordAlerts: string[] = []
  const quoteIso = '2026-09-14T02:20:00.000Z'
  // Position at 100 (entry=100, stop=90 so NO individual stop-loss fires; ONLY P9 drawdown triggers de-risk!)
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 100, 100, quoteIso) }, discordAlerts)
  try {
    await seedFullMarketAndRiskOnPg(admin)
    // Prior intraday peak NAV = 2,000,000; current NAV = 500,000 cash + 5,000*100 = 1,000,000 -> 50% drawdown >> P9 threshold!
    await admin.query(`
      INSERT INTO paper.paper_intraday_nav_risk_v1(account_id, trade_date, peak_nav, last_nav, halted, updated_at)
      VALUES (1, '2026-09-14', 2000000, 2000000, 0, '2026-09-14T01:05:00.000Z')
    `)
    await admin.query(`
      INSERT INTO paper.paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES (1, '2330', 'TSMC', 5000, 100, 100, '2026-09-10', 80, 80, 100, 2.0, 120, 130, 0, 5000)
    `)

    Date.now = () => Date.parse('2026-09-14T10:20:00+08:00')
    const env = await makeExitPgEnv()
    const out = await runWithDbRouting(env, 'e2e_pg16_p9_derisk', () => pollIntradayStopLoss(env))
    assert.equal(out.status, 'ok')

    const orders = (await admin.query("SELECT symbol, side, shares, note FROM paper.paper_orders WHERE account_id=1")).rows as any[]
    const settlements = (await admin.query("SELECT symbol, side, amount FROM paper.paper_settlements WHERE account_id=1")).rows as any[]
    assert.equal(orders.length, 1, 'P9 intraday de-risk MUST produce EXACTLY 1 sell order')
    assert.match(String(orders[0].note), /p9_intraday_drawdown/, 'Sell order MUST be attributed to p9_intraday_drawdown')
    assert.equal(settlements.length, 1, 'P9 intraday de-risk MUST produce EXACTLY 1 settlement credit')
  } finally {
    Date.now = origNow
    restoreFetch()
    await admin.end()
  }
})

// ─── 3. 13:24 Day-Trade Close (`forceDayTradeClose`) ────────────────────────

test('E2E LIVE PG16 #3: 13:24 day-trade close (forceDayTradeClose) produces EXACTLY 1 sell order & 1 settlement', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const discordAlerts: string[] = []
  const quoteIso = '2026-09-14T05:24:00.000Z'
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 92, 100, quoteIso) }, discordAlerts)
  try {
    await seedFullMarketAndRiskOnPg(admin)
    await admin.query(`
      INSERT INTO paper.paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES (1, '2330', 'TSMC', 1000, 100, 100, '2026-09-14', 95, 95, 100, 2.0, 110, 120, 0, 1000)
    `)

    Date.now = () => Date.parse('2026-09-14T13:24:00+08:00')
    const env = await makeExitPgEnv()
    await runWithDbRouting(env, 'e2e_pg16_daytrade_close', () => forceDayTradeClose(env, SWING_CFG, '2026-09-14'))

    const orders = (await admin.query("SELECT symbol, side, shares, source FROM paper.paper_orders WHERE account_id=1")).rows as any[]
    const settlements = (await admin.query("SELECT symbol, side, amount FROM paper.paper_settlements WHERE account_id=1")).rows as any[]
    const positions = (await admin.query("SELECT * FROM paper.paper_positions WHERE account_id=1")).rows as any[]
    assert.equal(orders.length, 1, '13:24 day-trade close MUST produce EXACTLY 1 sell order')
    assert.equal(orders[0].symbol, '2330')
    assert.equal(orders[0].side, 'sell')
    assert.equal(settlements.length, 1, '13:24 day-trade close MUST produce EXACTLY 1 settlement credit')
    assert.equal(positions.length, 0)
  } finally {
    Date.now = origNow
    restoreFetch()
    await admin.end()
  }
})

// ─── 4. EOD Exit (`runEODExit`) ─────────────────────────────────────────────

test('E2E LIVE PG16 #4: EOD exit (runEODExit) produces EXACTLY 1 sell order & 1 settlement', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const discordAlerts: string[] = []
  const quoteIso = '2026-09-14T05:20:00.000Z'
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 92, 100, quoteIso) }, discordAlerts)
  try {
    await seedFullMarketAndRiskOnPg(admin)
    await admin.query(`
      INSERT INTO paper.paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES (1, '2330', 'TSMC', 1000, 100, 100, '2026-09-10', 95, 95, 100, 2.0, 110, 120, 0, 1000)
    `)

    Date.now = () => Date.parse('2026-09-14T13:20:00+08:00')
    const env = await makeExitPgEnv()
    await runWithDbRouting(env, 'e2e_pg16_eod_exit', () => runEODExit(env))

    const orders = (await admin.query("SELECT symbol, side, shares, source FROM paper.paper_orders WHERE account_id=1")).rows as any[]
    const settlements = (await admin.query("SELECT symbol, side, amount FROM paper.paper_settlements WHERE account_id=1")).rows as any[]
    const positions = (await admin.query("SELECT * FROM paper.paper_positions WHERE account_id=1")).rows as any[]
    assert.equal(orders.length, 1, 'EOD exit MUST produce EXACTLY 1 sell order')
    assert.equal(orders[0].symbol, '2330')
    assert.equal(orders[0].side, 'sell')
    assert.equal(settlements.length, 1, 'EOD exit MUST produce EXACTLY 1 settlement credit')
    assert.equal(positions.length, 0)
  } finally {
    Date.now = origNow
    restoreFetch()
    await admin.end()
  }
})

// ─── 5. Concurrent Real Exit Flows Race (pollIntradayStopLoss vs runEODExit) ─

test('E2E LIVE PG16 #5: Concurrent real pollIntradayStopLoss vs runEODExit (A->B & B->A) sells EXACTLY ONCE & credits ONCE', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const origErr = console.error
  console.error = () => {}
  const discordAlerts: string[] = []
  const quoteIso = '2026-09-14T05:20:00.000Z'
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 91, 100, quoteIso) }, discordAlerts)
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      await seedFullMarketAndRiskOnPg(admin)
      await admin.query(`
        INSERT INTO paper.paper_positions(
          account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
          initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
        ) VALUES (1, '2330', 'TSMC', 1000, 100, 100, '2026-09-10', 95, 95, 100, 2.0, 110, 120, 0, 1000)
      `)
      Date.now = () => Date.parse('2026-09-14T13:20:00+08:00')
      const env = await makeExitPgEnv()

      const runIntraday = () => runWithDbRouting(env, `e2e_race_intraday_${order}`, () => pollIntradayStopLoss(env))
      const runEod = () => runWithDbRouting(env, `e2e_race_eod_${order}`, () => runEODExit(env))
      await Promise.allSettled(order === 'A->B' ? [runIntraday(), runEod()] : [runEod(), runIntraday()])

      const orders = (await admin.query("SELECT * FROM paper.paper_orders WHERE account_id=1 AND side='sell'")).rows as any[]
      const settlements = (await admin.query("SELECT * FROM paper.paper_settlements WHERE account_id=1 AND side='sell'")).rows as any[]
      assert.equal(orders.length, 1, `Concurrent intraday vs EOD (${order}) MUST produce EXACTLY 1 sell order`)
      assert.equal(settlements.length, 1, `Concurrent intraday vs EOD (${order}) MUST produce EXACTLY 1 settlement credit`)
    }
  } finally {
    console.error = origErr
    Date.now = origNow
    restoreFetch()
    await admin.end()
  }
})

// ─── 6. E2E Sell Failure Modes (55P03, Mid-Tx SQL Failure, COMMIT Unknown) ──

test('E2E LIVE PG16 #6: Sell failure modes (55P03, mid-tx SQL failure, pg_commit_unknown) on pollIntradayStopLoss (paperSwingRuntime -8% stop), forceDayTradeClose & runEODExit NEVER silently succeed and ALWAYS emit Discord alert', { skip: SKIP_LIVE_PG, timeout: 45_000 }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  const blocker = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const origErr = console.error
  console.error = () => {}
  const discordAlerts: string[] = []
  const quoteIso = '2026-09-14T05:24:00.000Z'
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 91, 100, quoteIso) }, discordAlerts)

  const swingLc = writeSwingState(
    { version: 'canonical_trade_lifecycle_v1' },
    { policy: SWING_POLICY_VERSION, entryDate: '2026-09-10', entryPrice: 100, entryOrLow: 97 },
    swingExitRules(SWING_CFG),
  )

  const seedSwing2330 = async () => {
    await seedFullMarketAndRiskOnPg(admin)
    await admin.query(`
      INSERT INTO paper.paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
      ) VALUES (1, '2330', 'TSMC', 1000, 100, 100, '2026-09-10', 92, 92, 100, 2.0, 110, 120, 0, 1000, $1)
    `, [swingLc])
  }

  try {
    // (a) pollIntradayStopLoss -> paperSwingRuntime -8% hard stop under ALL 3 failure modes -> MUST emit Discord alert & record error event!
    for (const mode of ['55P03', 'mid_tx_sql', 'commit_unknown'] as const) {
      await seedSwing2330()
      discordAlerts.length = 0
      Date.now = () => Date.parse('2026-09-14T10:15:00+08:00')
      const env = await makeExitPgEnv()

      let cf: ReturnType<typeof createInstrumentedPgClientFactory>
      if (mode === '55P03') {
        await blocker.query('BEGIN')
        await blocker.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
        cf = createInstrumentedPgClientFactory(LIVE_PG_URL, { overrideLockTimeoutMs: 120 })
      } else if (mode === 'mid_tx_sql') {
        cf = createInstrumentedPgClientFactory(LIVE_PG_URL, {
          failQueryWhen: (sql) => /UPDATE\s+paper\.paper_positions\s+SET\s+trade_lifecycle_json/i.test(sql)
            ? new Error('synthetic_swing_hard_stop_sql_fail')
            : null,
        })
      } else {
        cf = createInstrumentedPgClientFactory(LIVE_PG_URL, { failCommitUnknown: true })
      }

      try {
        await runWithDbRouting(env, `e2e_fail_intraday_${mode}`, () => pollIntradayStopLoss(env), { clientFactory: cf })
      } finally {
        if (mode === '55P03') await blocker.query('ROLLBACK').catch(() => {})
      }

      assert.equal(discordAlerts.length, 1, `pollIntradayStopLoss (${mode}): MUST emit Discord alert on failed -8% stop-loss!`)
      const errEvents = (await admin.query("SELECT reason FROM paper.paper_execution_events WHERE symbol='2330' AND status='error'")).rows as any[]
      assert.ok(errEvents.length >= 1, `pollIntradayStopLoss (${mode}): MUST persist error event in paper_execution_events!`)
    }

    // (b) forceDayTradeClose & runEODExit under ALL 3 failure modes -> MUST reject with incomplete error AND emit Discord alert!
    for (const mode of ['55P03', 'mid_tx_sql', 'commit_unknown'] as const) {
      for (const flow of ['daytrade', 'eod'] as const) {
        await seedFullMarketAndRiskOnPg(admin)
        await admin.query(`
          INSERT INTO paper.paper_positions(
            account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
            initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
          ) VALUES (1, '2330', 'TSMC', 1000, 100, 100, $1, 95, 95, 100, 2.0, 110, 120, 0, 1000)
        `, [flow === 'daytrade' ? '2026-09-14' : '2026-09-10'])

        discordAlerts.length = 0
        Date.now = () => Date.parse(flow === 'daytrade' ? '2026-09-14T13:24:00+08:00' : '2026-09-14T13:20:00+08:00')
        const env = await makeExitPgEnv()

        let cf: ReturnType<typeof createInstrumentedPgClientFactory>
        if (mode === '55P03') {
          await blocker.query('BEGIN')
          await blocker.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
          cf = createInstrumentedPgClientFactory(LIVE_PG_URL, { overrideLockTimeoutMs: 120 })
        } else if (mode === 'mid_tx_sql') {
          cf = createInstrumentedPgClientFactory(LIVE_PG_URL, {
            failQueryWhen: (sql) => /INSERT\s+INTO\s+paper\.paper_settlements/i.test(sql)
              ? new Error(`synthetic_${flow}_settlement_fail`)
              : null,
          })
        } else {
          cf = createInstrumentedPgClientFactory(LIVE_PG_URL, { failCommitUnknown: true })
        }

        try {
          await assert.rejects(
            runWithDbRouting(
              env,
              `e2e_fail_${flow}_${mode}`,
              () => flow === 'daytrade' ? forceDayTradeClose(env, SWING_CFG, '2026-09-14') : runEODExit(env),
              { clientFactory: cf },
            ),
            flow === 'daytrade' ? /paper_daytrade_close_incomplete:2330/ : /paper_eod_exit_incomplete:2330/,
            `${flow} (${mode}): MUST reject loudly and NEVER silently succeed!`,
          )
        } finally {
          if (mode === '55P03') await blocker.query('ROLLBACK').catch(() => {})
        }

        assert.equal(discordAlerts.length, 1, `${flow} (${mode}): MUST emit Discord alert!`)
        const orders = (await admin.query("SELECT * FROM paper.paper_orders WHERE account_id=1 AND side='sell'")).rows as any[]
        assert.equal(orders.length, 0, `${flow} (${mode}): failed sell MUST roll back 0 committed orders!`)
      }
    }
  } finally {
    console.error = origErr
    Date.now = origNow
    restoreFetch()
    await blocker.end()
    await admin.end()
  }
})

// ─── 7–8. CR r1: a stuck state write must not stall EOD or cancel a risk sell ──

const seedHeldSwing = async (admin: PgTestClient, symbol: string, shares: number): Promise<void> => {
  const lifecycle = writeSwingState(
    { version: 'canonical_trade_lifecycle_v1' },
    { policy: SWING_POLICY_VERSION, entryDate: '2026-09-11', entryPrice: 100, entryOrLow: 80 },
    swingExitRules(SWING_CFG),
  )
  await admin.query(`
    INSERT INTO paper.paper_positions(
      account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
    ) VALUES (1, $1, $1, $2, 100, 100, '2026-09-11', 80, 80, 100, 2.0, 150, 160, 0, $2, $3)
  `, [symbol, shares, lifecycle])
}

test('E2E LIVE PG16 #7: EOD pass 1 waits at most 2s once per holding on the -8% state write', { skip: SKIP_LIVE_PG, timeout: 60_000 }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  const blocker = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const origErr = console.error
  console.error = () => {}
  const quoteIso = '2026-09-14T05:20:00.000Z'
  const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 91, 100, quoteIso), '2317': makeQuote('2317', 91, 100, quoteIso) }, [])
  const requested: string[] = []
  try {
    await seedFullMarketAndRiskOnPg(admin)
    await seedHeldSwing(admin, '2330', 1000)
    await seedHeldSwing(admin, '2317', 1000)
    Date.now = () => Date.parse('2026-09-14T13:20:00+08:00')
    const env = await makeExitPgEnv()
    await blocker.query('BEGIN')
    await blocker.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
    const factory = createInstrumentedPgClientFactory(LIVE_PG_URL, {
      overrideLockTimeoutMs: 60,
      onLockTimeoutRequested: (sql) => { requested.push(sql.replace(/^.*'(.*)'$/, '$1')) },
    })
    await assert.rejects(
      runWithDbRouting(env, 'e2e_pg16_eod_pass1_wait', () => runEODExit(env), { clientFactory: factory }),
      /paper_eod_exit_incomplete/,
    )
    assert.deepEqual(requested.slice(0, 3), ['2s', '2s', '5s'], 'each holding is tried once for 2s before any retry')
  } finally {
    await blocker.query('ROLLBACK').catch(() => {})
    await blocker.end()
    console.error = origErr
    Date.now = origNow
    restoreFetch()
    await admin.end()
  }
})

for (const mode of ['price_history_read', 'evidence_state_write'] as const) {
  test(`E2E LIVE PG16 #8: P9 de-risk still sells when the swing daily evidence fails (${mode})`, { skip: SKIP_LIVE_PG }, async () => {
    const admin = await openPgClient(LIVE_PG_URL)
    registerPgSqlRegistry(createW3PackAPgRegistry())
    const origNow = Date.now
    const origErr = console.error
    console.error = () => {}
    const restoreFetch = installMockFetch({ '2330': makeQuote('2330', 100, 100, '2026-09-14T02:20:00.000Z') }, [])
    let injected = 0
    try {
      await seedFullMarketAndRiskOnPg(admin)
      await admin.query("INSERT INTO core.stocks (id, symbol, name, market, listing_market, sector) VALUES (50, '0050', 'ETF', 'TWSE', 'TWSE', 'ETF') ON CONFLICT DO NOTHING")
      await admin.query("INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, volume) VALUES (50, '2026-09-11', 100, 100, 100, 100, 1), (1, '2026-09-11', 100, 100, 100, 100, 1) ON CONFLICT DO NOTHING")
      await admin.query("INSERT INTO paper.paper_intraday_nav_risk_v1(account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-09-14', 2000000, 2000000, 0, '2026-09-14T01:05:00.000Z')")
      await seedHeldSwing(admin, '2330', 5000)
      Date.now = () => Date.parse('2026-09-14T10:20:00+08:00')
      const env = await makeExitPgEnv()
      const target = mode === 'price_history_read'
        ? /jsonb_array_elements_text[\s\S]*market\.stock_prices/i
        : /UPDATE\s+paper\.paper_positions\s+SET\s+trade_lifecycle_json/i
      const factory = createInstrumentedPgClientFactory(LIVE_PG_URL, {
        failQueryWhen: (sql, _index, values) => {
          // The swing evidence is the only read asking for 260 rows per symbol.
          if (!target.test(sql) || (mode === 'price_history_read' && !values.map(Number).includes(260))) return null
          injected += 1
          return Object.assign(new Error('canceling statement due to statement timeout'), { code: '57014' })
        },
      })
      await runWithDbRouting(env, `e2e_pg16_p9_evidence_${mode}`, () => pollIntradayStopLoss(env), { clientFactory: factory })
      const orders = (await admin.query("SELECT note FROM paper.paper_orders WHERE account_id=1 AND side='sell'")).rows as any[]
      assert.ok(injected > 0, 'the failure must really be injected')
      assert.equal(orders.length, 1, 'missing daily evidence must never cancel a portfolio-risk sell')
      assert.match(String(orders[0].note), /p9_intraday_drawdown/)
    } finally {
      console.error = origErr
      Date.now = origNow
      restoreFetch()
      await admin.end()
    }
  })
}
