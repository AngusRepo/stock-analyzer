import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import test from 'node:test'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { evaluatePortfolioExitRisk, pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { allocatorEffectiveEhat, buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { fiveSlotHoldingWeaknessScore } from './fiveSlotCapitalAllocator'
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
  targetExposurePct: 0.4,
  deRiskExistingPositions: true,
  marketRiskLevel: 'red',
}

function makePlan(targets: Record<string, { weight: number; current_weight: number; expected_return_gross: number | null }>): L4PortfolioPlan {
  const hex = 'a'.repeat(64)
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_anchor: {
      order_watermark: 0,
      cash: 100_000,
      positions: Object.keys(targets).map((symbol) => ({ symbol, shares: 2000 })),
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    parent_plan_id: null,
    plan_id: hex,
    policy_identity: hex,
    model_checksum: hex,
    signal_date: PREV_DATE,
    account_id: 1,
    nav_at_decision: 1_000_000,
    weights: Object.fromEntries(Object.entries(targets).map(([s, t]) => [s, t.weight])),
    targets: Object.fromEntries(
      Object.entries(targets).map(([s, t]) => [s, { ...t, locked: false }]),
    ),
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.3,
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
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
}

function makeQuote(nowMs: number, symbol: string, price: number) {
  const time = new Date(nowMs).toISOString()
  const tick = price < 50 ? 0.05 : price < 100 ? 0.1 : 0.5
  return {
    symbol,
    status: 'ok',
    source_time: time,
    received_at: time,
    confirmed_at: time,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: 'board_lot',
    volume_unit: 'lots',
    last: price,
    price,
    open: price,
    high: +(price + tick).toFixed(2),
    low: +(price - tick).toFixed(2),
    reference_price: price,
    total_volume: 100_000,
    bid: +(price - tick).toFixed(2),
    ask: price,
    bid_prices: [1, 2, 3, 4, 5].map((i) => +(price - i * tick).toFixed(2)),
    ask_prices: [0, 1, 2, 3, 4].map((i) => +(price + i * tick).toFixed(2)),
    bid_volumes: [500, 500, 500, 500, 500],
    ask_volumes: [500, 500, 500, 500, 500],
  }
}

test('Card #1013 A.3: buildPortfolioDeRiskPlan in plan_ehat mode sells lowest Ê first, treats missing Ê as 0.0 (matching l4_distribution_runtime.py:371 & l4_sealed_execution.py:150,163), and tie-breaks by ASCII symbol', () => {
  assert.equal(allocatorEffectiveEhat(null), 0)
  assert.equal(allocatorEffectiveEhat(undefined), 0)
  assert.equal(allocatorEffectiveEhat(Number.NaN), 0)
  assert.equal(allocatorEffectiveEhat(-0.02), -0.02)

  // Total positions = 4 * 200k = 800k, totalPortfolio = 1M, target = 40% (400k) -> must sell 400k (2 holdings).
  // Deliberately give HIGHEST weakness to HIGH_EHAT and LOWEST weakness to NEG_EHAT to prove Ê overrides weakness!
  // Missing Ê ('2317': null) maps to 0.0 -> order is NEG_EHAT(-0.02) < MISSING('2317'=0.0) < TIE_A('2400'=0.01) < TIE_B('2454'=0.01) < HIGH_EHAT(0.05).
  const plan = buildPortfolioDeRiskPlan({
    totalPortfolio: 1_000_000,
    targetExposure: 0.4,
    minTradeValue: 30_000,
    orderingMode: 'plan_ehat',
    holdings: [
      { symbol: '3008', shares: 2000, price: 100, weakness: 95, expectedReturnGross: 0.05 }, // highest Ê, worst weakness
      { symbol: '2317', shares: 2000, price: 100, weakness: 1, expectedReturnGross: null },  // missing Ê -> 0.0
      { symbol: '2330', shares: 2000, price: 100, weakness: 0, expectedReturnGross: -0.02 }, // lowest Ê
      { symbol: '2454', shares: 2000, price: 100, weakness: 50, expectedReturnGross: 0.01 },
    ],
  })
  assert.equal(plan.orderingMode, 'plan_ehat')
  assert.deepEqual(plan.fullExitSymbols, ['2330', '2317'])
  assert.deepEqual(plan.reductions, { '2330': 2000, '2317': 2000 })

  // Tie-break on equal Ê (and equal missing Ê = 0.0): ASCII symbol ascending
  const tiePlan = buildPortfolioDeRiskPlan({
    totalPortfolio: 1_000_000,
    targetExposure: 0.4,
    minTradeValue: 30_000,
    orderingMode: 'plan_ehat',
    holdings: [
      { symbol: '2454', shares: 2000, price: 100, weakness: 90, expectedReturnGross: 0.01 },
      { symbol: '2308', shares: 2000, price: 100, weakness: 10, expectedReturnGross: 0.01 },
      { symbol: '2330', shares: 2000, price: 100, weakness: 50, expectedReturnGross: 0.01 },
    ],
  })
  assert.deepEqual(tiePlan.reductions, { '2308': 2000 })
})

test('Card #1013 A.5: fixed +20 tp1 constant removed and daysHeld plumbed into fallback weakness ordering (documents order delta)', () => {
  // 1) tp1Hit false vs true no longer adds +20
  const scoreFalse = fiveSlotHoldingWeaknessScore({
    symbol: '2330', shares: 1000, avgCost: 100, lastPrice: 100, daysHeld: 5, tp1Hit: false,
  })
  const scoreTrue = fiveSlotHoldingWeaknessScore({
    symbol: '2330', shares: 1000, avgCost: 100, lastPrice: 100, daysHeld: 5, tp1Hit: true,
  })
  assert.equal(scoreFalse, 5)
  assert.equal(scoreTrue, 5)

  // 2) Fallback ordering delta due to plumbing daysHeld:
  // Before A.5 (daysHeld omitted -> staleScore=0): slight loser (-1%, loss=3) beat flat 10-day-old holding (loss=0).
  // After A.5 (daysHeld plumbed): 10-day-old flat holding (stale=10 -> weakness=10) is weaker than 1-day-old -1% holding (loss=3 + stale=1 = 4)!
  const oldFlat = fiveSlotHoldingWeaknessScore({
    symbol: '2454', shares: 2000, avgCost: 100, lastPrice: 100, daysHeld: 10, tp1Hit: false,
  })
  const freshSmallLoss = fiveSlotHoldingWeaknessScore({
    symbol: '2330', shares: 2000, avgCost: 100, lastPrice: 99, daysHeld: 1, tp1Hit: false,
  })
  assert.equal(oldFlat, 10)
  assert.equal(freshSmallLoss, 4)
  assert.ok(oldFlat > freshSmallLoss, 'plumbing daysHeld makes older flat holding weaker than fresh -1% holding in fallback mode')
})

test('Card #1013 A.3 + A.5 integration (paper + live shadow): evaluatePortfolioExitRisk & pollIntradayStopLoss sell lowest L4 plan Ê first; fallback to weakness with daysHeld when no plan exists', async () => {
  for (const liveShadow of [false, true]) {
    const f = l4NativeFixture()
    try {
      const nowMs = Date.parse(`${TRADE_DATE}T10:30:00+08:00`)
      f.ports.nowMs = nowMs
      f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
      f.kvs.set('trading:risk_config', JSON.stringify({
        ...RISK_CONFIG_FIXTURE,
        system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
        order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValue: 1_000_000 },
      }))
      f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, computed_at: `${PREV_DATE}T15:00:00+08:00` }))
      f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: PREV_DATE, computedAt: `${PREV_DATE}T14:00:00Z` })))
      f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${TRADE_DATE}T08:30:00+08:00`)
      f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
        date: TRADE_DATE, ok: true, checked_at: `${TRADE_DATE}T08:30:00+08:00`, sources: { twse: 'ok', tpex: 'ok' },
      }))

      // Seed 3 holdings:
      // 2330: avg=100, px=96 (-4% loss, held 1d), Ê = +0.05 (HIGHEST Ê, worst loss!)
      // 2454: avg=100, px=100 (0% flat, held 10d), Ê = -0.03 (LOWEST Ê!)
      // 2317: avg=100, px=100 (0% flat, held 2d), Ê = null (missing -> 0.0)
      const px: Record<string, number> = { '2330': 96, '2454': 100, '2317': 100 }
      f.sqls.core.exec(`
        INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES
          (1,'2330','TSMC','TWSE','TWSE'),
          (2,'2454','MTK','TWSE','TWSE'),
          (3,'2317','HonHai','TWSE','TWSE')
      `)
      f.sqls.market.exec(`
        INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES
          (1,'${PREV_DATE}',96,97,95,96,50000),
          (2,'${PREV_DATE}',100,101,99,100,50000),
          (3,'${PREV_DATE}',100,101,99,100,50000)
      `)
      f.sqls.paper.exec(`
        UPDATE paper_accounts SET cash = 200000 WHERE id = 1;
        INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price,tp1_hit,original_shares)
        VALUES
          (1,'2330','TSMC',2000,100,100,'2026-09-13',1,1,100,999,9999,0,2000),
          (1,'2454','MTK',2000,100,100,'2026-09-04',1,1,100,999,9999,0,2000),
          (1,'2317','HonHai',2000,100,100,'2026-09-12',1,1,100,999,9999,0,2000);
      `)
      const positions = f.sqls.paper.prepare('SELECT * FROM paper_positions WHERE account_id=1').all() as any[]
      const quoteMap = new Map(Object.entries(px).map(([s, p]) => [s, {
        last: p, open: p, high: p, low: p, referencePrice: p, bid: p - 0.1, ask: p, source: 'shioaji' as const,
      }]))

      // 1) With L4 plan -> plan_ehat mode sells 2454 (Ê=-0.03) first, NOT 2330 (Ê=+0.05 even though -4% loss!)
      const plan = makePlan({
        '2330': { weight: 0.25, current_weight: 0.25, expected_return_gross: 0.05 },
        '2454': { weight: 0.25, current_weight: 0.25, expected_return_gross: -0.03 },
        '2317': { weight: 0.25, current_weight: 0.25, expected_return_gross: null },
      })
      const evalWithPlan = (await withPaperExecutionScope(f.ports, () => evaluatePortfolioExitRisk(f.env, {
        executionRouting: EXECUTION_ROUTING,
        mode: 'intraday',
        sessionDate: TRADE_DATE,
        positions,
        quoteMap,
        cfg: f.cfg,
        baseRisk: { ...RED_RISK, targetExposurePct: 0.5 }, // current ~592k / 792k = 74.7% -> target 396k -> sell ~196k (~2000 sh of 2454)
        prevTradingDay: PREV_DATE,
        applicableL4Plan: plan,
      }))).result
      assert.equal(evalWithPlan.deRiskOrderingMode, 'plan_ehat')
      assert.deepEqual(Object.keys(evalWithPlan.deRiskPlan!.reductions), ['2454'])

      // 2) Without L4 plan -> weakness_fallback mode sells 2330 (loss=12 + daysHeld=1 -> 13) ahead of 2454 (loss=0 + daysHeld=10 -> 10) ahead of 2317 (loss=0 + daysHeld=2 -> 2)
      const warnings: string[] = []
      const origWarn = console.warn
      console.warn = (...args: any[]) => { warnings.push(args.map(String).join(' ')) }
      let evalNoPlan: Awaited<ReturnType<typeof evaluatePortfolioExitRisk>>
      try {
        evalNoPlan = (await withPaperExecutionScope(f.ports, () => evaluatePortfolioExitRisk(f.env, {
          executionRouting: EXECUTION_ROUTING,
          mode: 'eod',
          sessionDate: TRADE_DATE,
          positions,
          quoteMap,
          cfg: f.cfg,
          baseRisk: { ...RED_RISK, targetExposurePct: 0.25 }, // sell 2 holdings -> 2330 (13) and 2454 (10 via daysHeld!)
          prevTradingDay: PREV_DATE,
          applicableL4Plan: null,
        }))).result
      } finally {
        console.warn = origWarn
      }
      assert.equal(evalNoPlan.deRiskOrderingMode, 'weakness_fallback')
      assert.ok(warnings.some((w) => w.includes('fell back to weakness score')), 'must log fallback used')
      const fallbackAudit = f.sqls.execution.prepare('SELECT risk_state_json FROM risk_audit_log ORDER BY id DESC LIMIT 1').get() as any
      assert.ok(String(fallbackAudit?.risk_state_json).includes('derisk_ordering:weakness_fallback'), 'fallback must be persisted in risk_audit_log')
      // Because daysHeld was plumbed: 2454 (daysHeld=10 -> weakness=10) beats 2317 (daysHeld=2 -> weakness=2)!
      // Without daysHeld, 2317 and 2454 would have tied at 0 and sold 2317 first by symbol code!
      assert.equal('2330' in evalNoPlan.deRiskPlan!.reductions, true)
      assert.equal('2454' in evalNoPlan.deRiskPlan!.reductions, true)
      assert.equal('2317' in evalNoPlan.deRiskPlan!.reductions, false)

      // 3) Full pollIntradayStopLoss with stored active L4 plan (both paper & live shadow!)
      const shadowPackets: any[] = []
      if (liveShadow) {
        ;(f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
        ;(f.env as any).LIVE_EXECUTION_SHADOW_GUARD_ENABLED = '0'
        ;(f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper-parity-v1'
        ;(f.env as any).LIVE_EXECUTION_HMAC_SECRET = 'test-hmac-secret'
        ;(f.env as any).ML_CONTROLLER_URL = 'https://gateway.test'
        ;(f.env as any).ML_CONTROLLER_SECRET = 'test-controller-secret'
      }
      // Seed active L4 plan in D1 + matching policy/l3 identity so loadApplicableL4PlanForExit loads it
      const l3Id = { artifact_id: 'a1', cohort_id: 'c1', payload_checksum: 'p1', base_artifact_set_checksum: 'b1' }
      const { plan_id: _ignoredId, ...unsignedPlan } = {
        ...plan,
        l3_identity: l3Id,
        execution_scope: 'private_research' as const,
      }
      const canonicalPayload = JSON.stringify(unsignedPlan)
      const computedPlanId = createHash('sha256').update(canonicalPayload).digest('hex')
      const storedPlan: L4PortfolioPlan = { ...unsignedPlan, plan_id: computedPlanId }
      f.ports.allocateL4Private = async () => ({})
      f.sqls.learning.exec(`
        CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
          singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT
        );
        INSERT OR REPLACE INTO active8_ensemble_pointer_v1 VALUES (1, 'a1', 'c1', 'p1', 'b1');
      `)
      useV2PrivatePolicy(f.cfg, {
        schema_version: 'l4-distribution-v1',
        model_checksum: storedPlan.model_checksum,
        feature_schema: 'full-l3-30-all-available-signals-v3',
        l3_identity: l3Id,
        release: { scope: 'paper', decision: 'PASS', model_checksum: storedPlan.model_checksum, validation_receipt_checksum: storedPlan.model_checksum },
      })
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
      f.sqls.paper.prepare(
        'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)',
      ).run(storedPlan.plan_id, PREV_DATE, storedPlan.policy_identity, 'c'.repeat(64), JSON.stringify(storedPlan))
      f.sqls.paper.prepare('INSERT OR REPLACE INTO l4_portfolio_head_v1(account_id,plan_id) VALUES(1,?)').run(storedPlan.plan_id)

      f.ports.fetchFrozen = async (input, init) => {
        const url = String(input)
        if (url.includes('/finlab/execution/shadow-relay')) {
          shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
          return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
        }
        const parsedBody = init?.body ? JSON.parse(String(init.body)) : {}
        const req: string[] = parsedBody.symbols ?? Object.keys(px)
        if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
          return Response.json({ data: Object.fromEntries(req.filter((s) => px[s] != null).map((s) => [s, makeQuote(nowMs, s, px[s])])) })
        }
        const m = /\/(orderbook|snapshot)\/(\w+)/.exec(url)
        if (m && px[m[2]] != null) return Response.json({ data: makeQuote(nowMs, m[2], px[m[2]]) })
        return new Response('not_found', { status: 404 })
      }

      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, { ...RED_RISK, targetExposurePct: 0.5 }))
      const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as any[]
      assert.equal(sells.length, 1, `liveShadow=${liveShadow}: should sell only lowest-Ê 2454`)
      assert.equal(sells[0].symbol, '2454')
      if (liveShadow) {
        assert.equal(shadowPackets.length, 1)
        assert.equal(shadowPackets[0]?.packet?.intent?.symbol, '2454')
      }
    } finally {
      f.close()
    }
  }
})
