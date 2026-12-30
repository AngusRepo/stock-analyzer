import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import test from 'node:test'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { evaluatePortfolioExitRisk, pollIntradayStopLoss } from './paperExitTasks'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import {
  DEFAULT_DERISK_OPENING_GRACE_MINUTES,
  DEFAULT_TRADING_CONFIG,
  resolveDeRiskOpeningGraceMinutes,
  validateTradingConfig,
} from './tradingConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'
import { createFrozenFlowRouting } from './pgNativeRouting'
import type { CircuitBreakerState } from './riskTypes'
import type { L4PortfolioPlan } from './l4PortfolioPlan'

const EXECUTION_ROUTING = createFrozenFlowRouting({ execution: 'd1' })
const TRADE_DATE = '2026-09-14'
const PREV_DATE = '2026-09-11'

const RED_RISK: CircuitBreakerState = {
  halt: false,
  maxPositionPct: 0.25,
  buyConfThreshold: 0.6,
  sellConfThreshold: 0.65,
  targetExposurePct: 0.5,
  deRiskExistingPositions: true,
  marketRiskLevel: 'red',
}

function makeQuote(
  nowMs: number,
  symbol: string,
  price: number,
  opts?: { bidLots?: number; partialTopLots?: number; emptyBids?: boolean; refPrice?: number; lotType?: 'board_lot' | 'odd_lot' },
) {
  const time = new Date(nowMs).toISOString()
  const tick = price < 50 ? 0.05 : price < 100 ? 0.1 : 0.5
  const lotType = opts?.lotType ?? 'board_lot'
  const bidVol = opts?.bidLots ?? (lotType === 'odd_lot' ? 5000 : 500)
  const bidPrices = opts?.emptyBids
    ? []
    : opts?.partialTopLots != null
      ? [
          +(price - tick).toFixed(2),
          // Remaining 4 levels sit below the 1-tick protective limit (price - 2*tick) so L5 depth passes while only top level fills!
          +(price - tick * 5).toFixed(2),
          +(price - tick * 6).toFixed(2),
          +(price - tick * 7).toFixed(2),
          +(price - tick * 8).toFixed(2),
        ]
      : [1, 2, 3, 4, 5].map((i) => +(price - i * tick).toFixed(2))
  const bidVolumes = opts?.emptyBids
    ? []
    : opts?.partialTopLots != null
      ? [opts.partialTopLots, 50, 50, 50, 50]
      : [bidVol, bidVol, bidVol, bidVol, bidVol]
  const askPrices = [0, 1, 2, 3, 4].map((i) => +(price + i * tick).toFixed(2))
  const askVolumes = [bidVol, bidVol, bidVol, bidVol, bidVol]
  return {
    symbol,
    status: 'ok',
    source_time: time,
    received_at: time,
    confirmed_at: time,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: lotType,
    volume_unit: lotType === 'odd_lot' ? 'shares' : 'lots',
    last: price,
    price,
    open: price,
    high: +(price + tick).toFixed(2),
    low: +(price - tick).toFixed(2),
    reference_price: opts?.refPrice ?? price,
    total_volume: 100_000,
    bid: bidPrices[0] ?? null,
    ask: askPrices[0],
    bid_prices: bidPrices,
    ask_prices: askPrices,
    bid_volumes: bidVolumes,
    ask_volumes: askVolumes,
  }
}

function makePlan(targets: Record<string, { weight: number; current_weight: number; expected_return_gross: number | null }>): L4PortfolioPlan {
  const hex = 'b'.repeat(64)
  const l3Id = { artifact_id: 'a1', cohort_id: 'c1', payload_checksum: 'p1', base_artifact_set_checksum: 'b1' }
  const unsigned = {
    schema_version: 'l4-portfolio-plan-v1' as const,
    owner: 'l4_distribution' as const,
    execution_scope: 'private_research' as const,
    l3_identity: l3Id,
    account_anchor: {
      order_watermark: 0,
      cash: 200_000,
      positions: Object.keys(targets).map((symbol) => ({ symbol, shares: 2000 })),
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    parent_plan_id: null,
    policy_identity: hex,
    model_checksum: hex,
    signal_date: PREV_DATE,
    account_id: 1,
    nav_at_decision: 800_000,
    weights: Object.fromEntries(Object.entries(targets).map(([s, t]) => [s, t.weight])),
    targets: Object.fromEntries(
      Object.entries(targets).map(([s, t]) => [s, { ...t, locked: false }]),
    ),
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.35,
      min_weight: 0.03,
      max_positions: 5,
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: Object.keys(targets).length,
      preselection: false,
    },
    opb: { enabled: false, status: 'fixed_policy' as const, arm_id: 'base' },
  }
  const canonicalPayload = JSON.stringify(unsigned)
  const planId = createHash('sha256').update(canonicalPayload).digest('hex')
  return { ...unsigned, plan_id: planId }
}

function seedFixtureBase(nowMs: number, opts?: { liveShadow?: boolean; graceMinutes?: number; plan?: L4PortfolioPlan }) {
  const f = l4NativeFixture()
  f.ports.nowMs = nowMs
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
    order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValue: 1_000_000 },
  }))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, computed_at: `${PREV_DATE}T15:00:00+08:00` }))
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: PREV_DATE, computedAt: `${PREV_DATE}T14:00:00Z` })))
  f.kvs.set('risk:quality:latest', JSON.stringify(fixtureQuality(PREV_DATE, 10)))
  f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${TRADE_DATE}T08:30:00+08:00`)
  f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
    date: TRADE_DATE, ok: true, checked_at: `${TRADE_DATE}T08:30:00+08:00`, sources: { twse: 'ok', tpex: 'ok' },
  }))
  ;(f.env as any).SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.sqls.core.exec(`
    INSERT OR IGNORE INTO stocks (id, symbol, name, market, listing_market) VALUES
      (1, '2317', 'HonHai', 'TWSE', 'TWSE'),
      (2, '2330', 'TSMC', 'TWSE', 'TWSE'),
      (3, '2454', 'MTK', 'TWSE', 'TWSE');
  `)
  f.sqls.market.exec(`
    INSERT OR IGNORE INTO stock_prices (stock_id, date, open, high, low, close, volume) VALUES
      (1, '${PREV_DATE}', 100, 101, 99, 100, 50000),
      (2, '${PREV_DATE}', 100, 101, 99, 100, 50000),
      (3, '${PREV_DATE}', 100, 101, 99, 100, 50000);
  `)
  f.sqls.paper.prepare('UPDATE paper_accounts SET cash=200000, initial_cash=800000 WHERE id=1').run()
  f.sqls.paper.prepare(
    'INSERT INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) VALUES (1, ?, 200000, 600000, 800000, 0, 0)',
  ).run(PREV_DATE)
  for (const sym of ['2317', '2330', '2454']) {
    f.sqls.paper.prepare(`
      INSERT INTO paper_positions (
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
        tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES (1, ?, ?, 2000, 100, 100, '2026-09-04', 85, 85, 105, 2, 130, 150, 0, 2000)
    `).run(sym, sym)
  }

  if (opts?.graceMinutes !== undefined) {
    f.cfg.exit.deRiskOpeningGraceMinutes = opts.graceMinutes
  }
  if (opts?.plan) {
    f.ports.allocateL4Private = async () => ({})
    f.sqls.learning.exec(`
      CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
        singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT
      );
      INSERT OR REPLACE INTO active8_ensemble_pointer_v1 VALUES (1, 'a1', 'c1', 'p1', 'b1');
    `)
    useV2PrivatePolicy(f.cfg, {
      schema_version: 'l4-distribution-v1',
      model_checksum: opts.plan.model_checksum,
      feature_schema: 'full-l3-30-all-available-signals-v3',
      l3_identity: opts.plan.l3_identity,
      release: { scope: 'paper', decision: 'PASS', model_checksum: opts.plan.model_checksum, validation_receipt_checksum: opts.plan.model_checksum },
    })
    f.sqls.paper.prepare(
      'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)',
    ).run(opts.plan.plan_id, PREV_DATE, opts.plan.policy_identity, 'c'.repeat(64), JSON.stringify(opts.plan))
    f.sqls.paper.prepare('INSERT OR REPLACE INTO l4_portfolio_head_v1(account_id,plan_id) VALUES(1,?)').run(opts.plan.plan_id)
  }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))

  const shadowPackets: any[] = []
  if (opts?.liveShadow) {
    ;(f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_GUARD_ENABLED = '0'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper-parity-v1'
    ;(f.env as any).LIVE_EXECUTION_HMAC_SECRET = 'test-hmac-secret'
    ;(f.env as any).ML_CONTROLLER_URL = 'https://gateway.test'
    ;(f.env as any).ML_CONTROLLER_SECRET = 'test-controller-secret'
  }
  return { f, shadowPackets }
}

test('Card #1013 A.4 unit: buildPortfolioDeRiskPlan deducts pendingAllocatorSells for lamp de-risk only, combines same-symbol excess, and ignores them on P9 (target=0)', () => {
  const holdings = [
    { symbol: '2317', shares: 2000, price: 100, weakness: 5, expectedReturnGross: 0.05 },
    { symbol: '2330', shares: 2000, price: 100, weakness: 10, expectedReturnGross: 0.01 },
    { symbol: '2454', shares: 2000, price: 100, weakness: 2, expectedReturnGross: -0.02 },
  ]
  // 1) Different symbols: L4 plans to sell 2317 (200k), risk needs 200k (75% -> 50% of 800k) -> risk sells 0!
  const diffCovered = buildPortfolioDeRiskPlan({
    totalPortfolio: 800_000,
    targetExposure: 0.5,
    minTradeValue: 30_000,
    orderingMode: 'plan_ehat',
    pendingAllocatorSells: { '2317': 2000 },
    holdings,
  })
  assert.equal(diffCovered.deductedAllocatorSellValue, 200_000)
  assert.equal(diffCovered.required, false)
  assert.deepEqual(diffCovered.reductions, {})

  // 2) Same symbol partial + risk needs more: L4 plans to sell 2454 1000 shares (100k), risk needs 150k total ->
  // risk emits combined 1500 shares on 2454 so resolvePositionExit executes all 1500 in one order (no double-sell, no drop).
  const sameCombined = buildPortfolioDeRiskPlan({
    totalPortfolio: 800_000,
    targetExposure: 450_000 / 800_000,
    minTradeValue: 30_000,
    orderingMode: 'plan_ehat',
    pendingAllocatorSells: { '2454': 1000 },
    holdings,
  })
  assert.equal(sameCombined.deductedAllocatorSellValue, 100_000)
  assert.deepEqual(sameCombined.reductions, { '2454': 1500 })

  // 3) P9 (targetExposure = 0): NEVER deducts pendingAllocatorSells — liquidates ALL holdings immediately.
  const p9 = buildPortfolioDeRiskPlan({
    totalPortfolio: 800_000,
    targetExposure: 0,
    minTradeValue: 30_000,
    orderingMode: 'plan_ehat',
    pendingAllocatorSells: { '2317': 2000 },
    holdings,
  })
  assert.equal(p9.deductedAllocatorSellValue, 0)
  assert.deepEqual(p9.reductions, { '2317': 2000, '2330': 2000, '2454': 2000 })
})

test('Card #1013 A.4 integration (paper + live shadow): same-symbol, different-symbol, allocator failure, partial fill, and P9 simultaneous', async () => {
  const nowMs = Date.parse(`${TRADE_DATE}T10:30:00+08:00`)

  for (const liveShadow of [false, true]) {
    // ── Case 1: Both target DIFFERENT symbols (L4 sells 2317 full 2000; risk lowest-Ê is 2454) ──
    {
      const plan = makePlan({
        '2317': { weight: 0, current_weight: 0.25, expected_return_gross: 0.05 },
        '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
        '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 },
      })
      const { f, shadowPackets } = seedFixtureBase(nowMs, { liveShadow, plan })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2317', '2330', '2454']
          const lotType = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(nowMs, s, 100, { lotType })])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(nowMs, m[2], 100, { lotType }) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: different-symbol must sell ONLY allocator target 2317, never also 2454`)
        assert.equal(sells[0].symbol, '2317')
        assert.equal(sells[0].shares, 2000)
        if (liveShadow) {
          assert.equal(shadowPackets.length, 1)
          assert.equal(shadowPackets[0]?.packet?.intent?.symbol, '2317')
        }
      } finally {
        f.close()
      }
    }

    // ── Case 2: Both target SAME symbol (2454): L4 sells 1000, risk needs 1500 -> single 1500 sell order ──
    {
      const plan = makePlan({
        '2317': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.05 },
        '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
        '2454': { weight: 0.125, current_weight: 0.25, expected_return_gross: -0.03 }, // target 100k = 1000 shares -> sell 1000
      })
      const { f, shadowPackets } = seedFixtureBase(nowMs, { liveShadow, plan })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2317', '2330', '2454']
          const lotType = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(nowMs, s, 100, { lotType })])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(nowMs, m[2], 100, { lotType }) })
          return new Response('not_found', { status: 404 })
        }

        // targetExposure = 450k / 800k = 0.5625 -> excess = 150k (1500 shares), L4 sells 1000 of 2454, risk combines to 1500 once!
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, { ...RED_RISK, targetExposurePct: 450_000 / 800_000 }))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: same-symbol must emit exactly ONE combined sell order`)
        assert.equal(sells[0].symbol, '2454')
        assert.equal(sells[0].shares, 1500)
        if (liveShadow) {
          assert.equal(shadowPackets.length, 1)
          assert.equal(shadowPackets[0]?.packet?.intent?.symbol, '2454')
          assert.equal(shadowPackets[0]?.packet?.intent?.requestedShares, 1500)
        }
      } finally {
        f.close()
      }
    }

    // ── Case 3: Allocator sell FAILS in Round 1 -> Round 2 risk engine covers shortfall on lowest-Ê 2454 ──
    {
      const plan = makePlan({
        '2317': { weight: 0, current_weight: 0.25, expected_return_gross: 0.05 },
        '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
        '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 },
      })
      const { f, shadowPackets } = seedFixtureBase(nowMs, { liveShadow, plan })
      try {
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2317', '2330', '2454']
          const quoteFor = (sym: string) => makeQuote(nowMs, sym, 100, sym === '2317' ? { emptyBids: true } : undefined)
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, quoteFor(s)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: quoteFor(m[2]) })
          return new Response('not_found', { status: 404 })
        }

        // Round 1: risk defers to L4's 2317 sell; 2317 fails (empty bid book -> pending)
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sellsR1 = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sellsR1.length, 0, `liveShadow=${liveShadow}: Round 1 2317 failed to fill and risk deferred`)

        // Round 2: risk sees 2317 failed today -> does NOT credit 2317 -> sells lowest-Ê 2454 to cover shortfall!
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sellsR2 = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.equal(sellsR2.length, 1, `liveShadow=${liveShadow}: Round 2 risk must cover shortfall after allocator sell failed`)
        assert.equal(sellsR2[0].symbol, '2454')
        assert.equal(sellsR2[0].shares, 2000)
      } finally {
        f.close()
      }
    }

    // ── Case 4: Allocator sell PARTIALLY FILLS in Round 1 (1000/2000) -> Round 2 risk covers remaining 1000 shortfall ──
    {
      const plan = makePlan({
        '2317': { weight: 0, current_weight: 0.25, expected_return_gross: 0.05 },
        '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
        '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 },
      })
      const { f, shadowPackets } = seedFixtureBase(nowMs, { liveShadow, plan })
      try {
        let round = 1
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2317', '2330', '2454']
          // Round 1: 2317 only has 1 lot (1000 shares) fillable at protective limit -> partial fill (1000/2000); Round 2: 2317 bid empty!
          const quoteFor = (sym: string) => {
            if (sym === '2317') return makeQuote(nowMs, sym, 100, round === 1 ? { partialTopLots: 1 } : { emptyBids: true })
            return makeQuote(nowMs, sym, 100)
          }
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, quoteFor(s)])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: quoteFor(m[2]) })
          return new Response('not_found', { status: 404 })
        }

        // Round 1: 2317 partially fills 1000 shares (leaving 1000 shares = 100k excess)
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sellsR1 = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.equal(sellsR1.length, 1)
        assert.equal(sellsR1[0].symbol, '2317')
        assert.equal(sellsR1[0].shares, 1000)

        // Round 2: risk sees 2317 partial fill -> does NOT credit remaining 2317 -> covers remaining ~1000 shares via lowest-Ê 2454!
        round = 2
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sellsR2 = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.equal(sellsR2.length, 2, `liveShadow=${liveShadow}: Round 2 risk must cover remaining shortfall after partial fill`)
        assert.equal(sellsR2[1].symbol, '2454')
        assert.ok(sellsR2[1].shares >= 1000 && sellsR2[1].shares <= 1010, `expected ~1000 shares shortfall, got ${sellsR2[1].shares}`)
      } finally {
        f.close()
      }
    }

    // ── Case 5: P9 triggered simultaneously -> bypasses A.4 deduction and liquidates ALL 3 holdings immediately ──
    {
      const plan = makePlan({
        '2317': { weight: 0, current_weight: 0.25, expected_return_gross: 0.05 },
        '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
        '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 },
      })
      const { f, shadowPackets } = seedFixtureBase(nowMs, { liveShadow, plan })
      try {
        // Latch P9 halt for today in paper_intraday_nav_risk_v1 so P9 is active simultaneously with L4 plan
        f.sqls.paper.prepare(
          'INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, ?, 850000, 800000, 1, ?)',
        ).run(TRADE_DATE, new Date(nowMs - 60_000).toISOString())
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? ['2317', '2330', '2454']
          const lotType = body.lot_type === 'odd_lot' || url.includes('lot_type=odd_lot') ? 'odd_lot' : 'board_lot'
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(nowMs, s, 100, { lotType })])) })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m) return Response.json({ data: makeQuote(nowMs, m[2], 100, { lotType }) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY symbol").all() as any[]
        assert.deepEqual(
          sells.map((r) => [r.symbol, r.shares]),
          [['2317', 2000], ['2330', 2000], ['2454', 2000]],
          `liveShadow=${liveShadow}: P9 must liquidate all 3 holdings immediately regardless of L4 plan`,
        )
        if (liveShadow) assert.equal(shadowPackets.length, 3)
      } finally {
        f.close()
      }
    }
  }
})

test('Card #1013 A.4 regression: a failed allocator sell that fills on retry is not covered twice, and a bad holding never aborts the poll', async () => {
  const nowMs = Date.parse(`${TRADE_DATE}T10:30:00+08:00`)
  const allocatorSells2317 = () => makePlan({
    '2317': { weight: 0, current_weight: 0.25, expected_return_gross: 0.05 },
    '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
    '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 },
  })
  const serve = (f: ReturnType<typeof l4NativeFixture>, quoteFor: (symbol: string) => unknown) => {
    f.ports.fetchFrozen = async (input, init) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      const req: string[] = body.symbols ?? ['2317', '2330', '2454']
      if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
        return Response.json({ data: Object.fromEntries(req.map((s) => [s, quoteFor(s)])) })
      }
      const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
      return m ? Response.json({ data: quoteFor(m[2]) }) : new Response('not_found', { status: 404 })
    }
  }
  const sellsOf = (f: ReturnType<typeof l4NativeFixture>) => (f.sqls.paper.prepare(
    "SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]).map((r) => [r.symbol, r.shares])

  // Round 1: 2317 has no bids. Round 2: 2317 fills in full -> the excess is gone, 2454 must stay.
  // Round 2 with one lot only -> risk covers just the missing 1000 shares on lowest-Ê 2454, in the same round.
  for (const [retry, expected] of [
    [undefined, [['2317', 2000]]],
    [{ partialTopLots: 1 }, [['2317', 1000], ['2454', 1000]]],
  ] as const) {
    const { f } = seedFixtureBase(nowMs, { plan: allocatorSells2317() })
    try {
      let round = 1
      serve(f, (s) => makeQuote(nowMs, s, 100, s !== '2317' ? undefined : round === 1 ? { emptyBids: true } : retry))
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
      assert.deepEqual(sellsOf(f), [])
      round = 2
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
      assert.deepEqual(sellsOf(f), expected)
    } finally {
      f.close()
    }
  }

  // 2317 has an invalid share count: its own exit is isolated, 2330 still hard-stops on the red lamp (board#802).
  const { f } = seedFixtureBase(nowMs, { plan: allocatorSells2317() })
  try {
    f.sqls.paper.prepare("UPDATE paper_positions SET shares=2000.5 WHERE symbol='2317'").run()
    serve(f, (s) => (s === '2330' ? makeQuote(nowMs, s, 84, { refPrice: 88 }) : makeQuote(nowMs, s, 100)))
    await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
    assert.ok(sellsOf(f).some(([symbol, shares]) => symbol === '2330' && shares === 2000))
  } finally {
    f.close()
  }
})

test('Card #1013 A.4 regression: retries run before other holdings, size on filled shares, and keep the credited allocator sells', async () => {
  const nowMs = Date.parse(`${TRADE_DATE}T10:30:00+08:00`)
  const target = (weight: number, ehat: number) => ({ weight, current_weight: 0.25, expected_return_gross: ehat })
  for (const c of [
    // The retry (2454) is last in the book: it must still be tried before risk sells the lowest-Ê 2317.
    { name: 'retry is last in the book', retry: '2454',
      plan: makePlan({ '2317': target(0.25, -0.03), '2330': target(0.25, 0.01), '2454': target(0, 0.05) }),
      expected: [['2454', 2000]] },
    // The allocator only trims 2317 by half: risk still owes the other 1000 shares.
    { name: 'allocator partial target', retry: '2317',
      plan: makePlan({ '2317': target(0.125, 0.05), '2330': target(0.25, 0.01), '2454': target(0.25, -0.03) }),
      expected: [['2317', 1000], ['2454', 1000]] },
    // 2317 is a retry, 2330 is a normal credited allocator sell: together they cover the excess, 2454 stays.
    { name: 'retry plus credited sell', retry: '2317',
      plan: makePlan({ '2317': target(0.125, 0.05), '2330': target(0.125, 0.01), '2454': target(0.25, -0.03) }),
      expected: [['2317', 1000], ['2330', 1000]] },
  ]) {
    const { f } = seedFixtureBase(nowMs, { plan: c.plan })
    try {
      f.ports.fetchFrozen = async (input, init) => {
        const url = String(input)
        const req: string[] = (init?.body ? JSON.parse(String(init.body)) : {}).symbols ?? ['2317', '2330', '2454']
        if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
          return Response.json({ data: Object.fromEntries(req.map((s) => [s, makeQuote(nowMs, s, 100)])) })
        }
        const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
        return m ? Response.json({ data: makeQuote(nowMs, m[2], 100) }) : new Response('not_found', { status: 404 })
      }
      f.sqls.paper.prepare(`INSERT INTO paper_execution_events
        (account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source)
        VALUES (1, ?, ?, 'sell', 'paper_order', 'pending', 'no_bid', '{}', 'fixture')`).run(TRADE_DATE, c.retry)
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
      const sells = (f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[])
        .map((r) => [r.symbol, r.shares])
      assert.deepEqual(sells, c.expected, c.name)
    } finally {
      f.close()
    }
  }
})

test('Card #1013 12/28 SA opening grace window (paper + live shadow): config validation, defer until quoted, expire fallback to PR #991, never blocks P9 or hard stop', async () => {
  // Config contract: omitted from DEFAULT_TRADING_CONFIG (preserves Paper grant identity); defaults to 0; rejects out-of-range
  assert.equal('deRiskOpeningGraceMinutes' in DEFAULT_TRADING_CONFIG.exit, false)
  assert.equal(resolveDeRiskOpeningGraceMinutes(DEFAULT_TRADING_CONFIG.exit).minutes, DEFAULT_DERISK_OPENING_GRACE_MINUTES)
  assert.equal(resolveDeRiskOpeningGraceMinutes({ deRiskOpeningGraceMinutes: 5 }).minutes, 5)
  assert.equal(resolveDeRiskOpeningGraceMinutes({ deRiskOpeningGraceMinutes: -1 }).fallback, true)
  assert.equal(resolveDeRiskOpeningGraceMinutes({ deRiskOpeningGraceMinutes: 61 }).fallback, true)
  assert.equal(resolveDeRiskOpeningGraceMinutes({ deRiskOpeningGraceMinutes: 2.5 }).fallback, true)
  const badCfg = structuredClone(DEFAULT_TRADING_CONFIG)
  badCfg.exit.swingHardStopPct = -0.1
  badCfg.exit.swingMaxHoldSessions = 10
  badCfg.exit.deRiskOpeningGraceMinutes = 99
  assert.ok(validateTradingConfig(badCfg).some((e) => e.includes('deRiskOpeningGraceMinutes')))

  const plan = makePlan({
    '2317': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.05 }, // highest Ê
    '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.01 },
    '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 }, // lowest Ê
  })

  for (const liveShadow of [false, true]) {
    // ── Case A: 09:02 (inside 5m grace) with 2/3 missing (including lowest-Ê 2454) -> defers; 09:03 all quoted -> sells lowest-Ê 2454! ──
    {
      const t0902 = Date.parse(`${TRADE_DATE}T09:02:00+08:00`)
      const { f, shadowPackets } = seedFixtureBase(t0902, { liveShadow, graceMinutes: 5, plan })
      try {
        let availableSymbols = ['2317'] // 2330 & 2454 missing at 09:02
        let currentNow = t0902
        f.ports.nowMs = currentNow
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? availableSymbols
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({
              data: Object.fromEntries(req.filter((s) => availableSymbols.includes(s)).map((s) => [s, makeQuote(currentNow, s, 100)])),
            })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m && availableSymbols.includes(m[2])) return Response.json({ data: makeQuote(currentNow, m[2], 100) })
          return new Response('not_found', { status: 404 })
        }

        // 09:02: inside grace window, 2 missing -> defers lamp de-risk (0 sells)
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        assert.equal((f.sqls.paper.prepare("SELECT symbol FROM paper_orders WHERE side='sell'").all() as any[]).length, 0)
        const auditRow = f.sqls.execution.prepare("SELECT decision FROM risk_audit_log ORDER BY id DESC LIMIT 1").get() as any
        assert.equal(auditRow?.decision, 'deferred')

        // 09:03: all 3 holdings now have live quotes -> sells lowest-Ê 2454 (NOT 2317)!
        currentNow = Date.parse(`${TRADE_DATE}T09:03:00+08:00`)
        f.ports.nowMs = currentNow
        availableSymbols = ['2317', '2330', '2454']
        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: once quoted during grace window, must sell lowest-Ê 2454`)
        assert.equal(sells[0].symbol, '2454')
        assert.equal(sells[0].shares, 2000)
        if (liveShadow) {
          assert.equal(shadowPackets.length, 1)
          assert.equal(shadowPackets[0]?.packet?.intent?.symbol, '2454')
        }
      } finally {
        f.close()
      }
    }

    // ── Case B: 09:06 (past 5m grace) with 2/3 STILL missing -> proceeds per PR #991 and sells quoted 2317 ──
    {
      const t0906 = Date.parse(`${TRADE_DATE}T09:06:00+08:00`)
      const { f } = seedFixtureBase(t0906, { liveShadow, graceMinutes: 5, plan })
      try {
        const availableSymbols = ['2317']
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? availableSymbols
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({
              data: Object.fromEntries(req.filter((s) => availableSymbols.includes(s)).map((s) => [s, makeQuote(t0906, s, 100)])),
            })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m && availableSymbols.includes(m[2])) return Response.json({ data: makeQuote(t0906, m[2], 100) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: past grace window must fall back to PR #991 and sell quoted 2317`)
        assert.equal(sells[0].symbol, '2317')
        assert.equal(sells[0].shares, 2000)
      } finally {
        f.close()
      }
    }

    // ── Case C: P9 triggered during 09:02 grace window -> NEVER waits, liquidates quoted 2317 immediately! ──
    {
      const t0902 = Date.parse(`${TRADE_DATE}T09:02:00+08:00`)
      const { f } = seedFixtureBase(t0902, { liveShadow, graceMinutes: 5, plan })
      try {
        f.sqls.paper.prepare(
          'INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, ?, 850000, 800000, 1, ?)',
        ).run(TRADE_DATE, new Date(t0902 - 30_000).toISOString())
        const availableSymbols = ['2317']
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? availableSymbols
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({
              data: Object.fromEntries(req.filter((s) => availableSymbols.includes(s)).map((s) => [s, makeQuote(t0902, s, 100)])),
            })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m && availableSymbols.includes(m[2])) return Response.json({ data: makeQuote(t0902, m[2], 100) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: P9 must NOT wait during opening grace window`)
        assert.equal(sells[0].symbol, '2317')
        assert.equal(sells[0].shares, 2000)
      } finally {
        f.close()
      }
    }

    // ── Case D: Individual hard stop during 09:02 grace window -> NEVER waits! ──
    {
      const t0902 = Date.parse(`${TRADE_DATE}T09:02:00+08:00`)
      const { f } = seedFixtureBase(t0902, { liveShadow, graceMinutes: 5, plan })
      try {
        // 2317 drops to 84 (below initial_stop=85, refPrice=88 so not limit-down and within 5% shadow band)
        const availableSymbols = ['2317']
        f.ports.fetchFrozen = async (input, init) => {
          const url = String(input)
          if (url.includes('/finlab/execution/shadow-relay')) {
            return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
          }
          const body = init?.body ? JSON.parse(String(init.body)) : {}
          const req: string[] = body.symbols ?? availableSymbols
          if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
            return Response.json({
              data: Object.fromEntries(req.filter((s) => availableSymbols.includes(s)).map((s) => [s, makeQuote(t0902, s, 84, { refPrice: 88 })])),
            })
          }
          const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
          if (m && availableSymbols.includes(m[2])) return Response.json({ data: makeQuote(t0902, m[2], 84, { refPrice: 88 }) })
          return new Response('not_found', { status: 404 })
        }

        await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, RED_RISK))
        const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
        assert.equal(sells.length, 1, `liveShadow=${liveShadow}: individual hard stop must NOT wait during opening grace window`)
        assert.equal(sells[0].symbol, '2317')
        assert.equal(sells[0].shares, 2000)
      } finally {
        f.close()
      }
    }

    // ── Case E: Default (graceMinutes omitted = 0) at 09:02 -> does NOT wait, proceeds per PR #991 ──
    {
      const t0902 = Date.parse(`${TRADE_DATE}T09:02:00+08:00`)
      const { f } = seedFixtureBase(t0902, { liveShadow, plan })
      try {
        const availableSymbols = ['2317']
        const quoteMap = new Map([['2317', { symbol: '2317', open: 100, high: 100, low: 100, last: 100, volume: 1000, quoteTime: new Date(t0902).toISOString(), connectionAlive: true } as any]])
        const positions = f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE account_id=1').all() as any[]
        const evalRes = (await withPaperExecutionScope(f.ports, () => evaluatePortfolioExitRisk(f.env, {
          executionRouting: EXECUTION_ROUTING,
          mode: 'intraday',
          sessionDate: TRADE_DATE,
          positions,
          quoteMap,
          cfg: f.cfg,
          baseRisk: RED_RISK,
          prevTradingDay: PREV_DATE,
          applicableL4Plan: plan,
        }))).result
        assert.equal(evalRes.deRiskOpeningGraceDeferred, false)
        assert.equal(evalRes.deRiskPlan?.required, true)
        assert.equal(evalRes.deRiskPlan?.reductions['2317'], 2000)
      } finally {
        f.close()
      }
    }
  }
})
