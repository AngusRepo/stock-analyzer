import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import test from 'node:test'
import { l4TargetExecutionDecision, l4TargetExitShares, validateL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { checkL4RotationGate, rotationCreditCoverage, rotationCreditsSatisfied } from './l4RotationGate'
import { evaluateL4ExitDecision } from './paperExitTasks'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { riskNameCap } from './riskPositionSizing'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'

const FIXTURE_1204 = JSON.parse(
  readFileSync(resolve(__dirname, '../../../ml-controller/tests/fixtures/plan_3a3945d6_20261204_7names.json'), 'utf8'),
)

function makeReview(plan: L4PortfolioPlan, weights?: Record<string, number>) {
  const w = weights ?? { ...plan.weights }
  return {
    schema: 'paper-daily-review-v1' as const,
    tradeDate: '2026-12-07',
    planId: plan.plan_id,
    contextHash: 'e'.repeat(64),
    finalizedAtMs: Date.parse('2026-12-07T08:30:00+08:00'),
    weights: w,
    reasons: Object.fromEntries(Object.keys(w).map(k => [k, [] as string[]])),
    revision: 0,
    previousHash: null,
    checksum: 'd'.repeat(64),
  }
}

function build1204WorkerPlan(overrides?: { legacy?: boolean; reviewWeights?: Record<string, number> }): L4PortfolioPlan {
  const targets: L4PortfolioPlan['targets'] = {}
  const weights: Record<string, number> = {}
  for (let i = 0; i < FIXTURE_1204.symbols.length; i++) {
    const s = FIXTURE_1204.symbols[i]
    const w = FIXTURE_1204.target_weights[s]
    weights[s] = w
    targets[s] = {
      weight: w,
      current_weight: FIXTURE_1204.current_weights[i],
      locked: false,
      expected_return_gross: FIXTURE_1204.expected_gross[i],
    }
  }
  const rule5880: any = overrides?.legacy
    ? {
        mode: 'selected_ready_or_filled',
        reason: 'positive_incumbent_conditional_rotation',
        expiry: 'retain_until_next_seal',
        credits: [{ symbol: '8932', credit_start: 0, credit_end: 111537.38 }],
      }
    : {
        mode: 'selected_ready_or_filled',
        reason: 'positive_incumbent_conditional_rotation',
        expiry: 'retain_until_next_seal',
        release: 'proportional_v1',
        forced_weight: 0.12349118874398422 - 0.11842105263157895,
        forced_constraints: ['name_cap'],
        credits: [{ symbol: '8932', credit_start: 0, credit_end: 111537.38 }],
      }
  const plan: L4PortfolioPlan = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: FIXTURE_1204.signal_date,
    plan_id: 'a'.repeat(64),
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: FIXTURE_1204.nav_at_decision,
    account_anchor: structuredClone(FIXTURE_1204.account_anchor),
    weights,
    targets,
    constraints: structuredClone(FIXTURE_1204.constraints),
    proof: {
      within_tolerance: true,
      preselection: false,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: FIXTURE_1204.symbols.length,
    },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '2543': { mode: 'unconditional', reason: 'ehat_nonpositive' },
        '5880': rule5880,
      },
    },
  }
  plan.execution_review = makeReview(plan, overrides?.reviewWeights)
  return plan
}

test('T-A2: 12/07 fixture Worker proportional release (coverage 0, 0.502, 1), legacy control, and readiness_unavailable fallback', async () => {
  const plan = build1204WorkerPlan()
  validateL4PortfolioPlan(plan)
  const nav = FIXTURE_1204.nav_at_decision

  // coverage=0 (09:00, no replacement ready/filled): 5880 sells 1148 (leaving 3309), 2543 exits full 2346.
  const sell5880At0 = l4TargetExitShares({
    plan, symbol: '5880', shares: 4457, originalShares: 4457, price: 26.15, nav, minTradeValue: 30_000,
    rotationSatisfied: false, rotationCoverage: 0,
  })
  assert.equal(sell5880At0, 1148)
  assert.equal(4457 - sell5880At0, 3309)

  const sell2543 = l4TargetExitShares({
    plan, symbol: '2543', shares: 2346, originalShares: 2346, price: 25.5, nav, minTradeValue: 30_000,
    rotationSatisfied: false, rotationCoverage: 0,
  })
  assert.equal(sell2543, 2346)

  // 8932 fills 56,000 -> coverage = 56000 / 111537.38 ~= 0.5020738 -> sells 1180 more, leaving 2129.
  const cov56k = rotationCreditCoverage(
    plan.sealed_execution!.exit_rules['5880'].credits!,
    { '8932': { grossCredit: 56_000, preparedGross: 0 } },
    1000,
  )
  assert.ok(Math.abs(cov56k - 0.5020738) < 1e-4)
  const sell5880At56k = l4TargetExitShares({
    plan, symbol: '5880', shares: 3309, originalShares: 4457, price: 26.15, nav, minTradeValue: 30_000,
    rotationSatisfied: false, rotationCoverage: cov56k,
  })
  assert.equal(sell5880At56k, 1180)
  assert.equal(3309 - sell5880At56k, 2129)

  // coverage=1 -> full exit of remaining 2129 shares.
  const sell5880AtFull = l4TargetExitShares({
    plan, symbol: '5880', shares: 2129, originalShares: 4457, price: 26.15, nav, minTradeValue: 30_000,
    rotationSatisfied: true, rotationCoverage: 1,
  })
  assert.equal(sell5880AtFull, 2129)

  // Control: legacy plan without release stays strictly all-or-nothing.
  const legacyPlan = build1204WorkerPlan({ legacy: true })
  assert.equal(
    l4TargetExitShares({
      plan: legacyPlan, symbol: '5880', shares: 4457, originalShares: 4457, price: 26.15, nav, minTradeValue: 30_000,
      rotationSatisfied: false, rotationCoverage: cov56k,
    }),
    0,
  )
  assert.equal(
    l4TargetExitShares({
      plan: legacyPlan, symbol: '5880', shares: 4457, originalShares: 4457, price: 26.15, nav, minTradeValue: 30_000,
      rotationSatisfied: true, rotationCoverage: 1,
    }),
    4457,
  )

  // Gate readiness_unavailable fallback via evaluateL4ExitDecision: when checkGate throws, forced 1148 still sells.
  const f = l4NativeFixture()
  const events: any[] = []
  try {
    const riskOk = { halt: false, maxPositionPct: 0.25, buyConfThreshold: 0.5, sellConfThreshold: 0.5, targetExposurePct: 0.95, deRiskExistingPositions: false }
    const outageDec = await evaluateL4ExitDecision(f.env, {
      tradeDate: '2026-12-07', symbol: '5880', shares: 4457, originalShares: 4457, currentPrice: 26.15,
      l4CurrentNav: nav, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: [{ symbol: '5880', shares: 4457, entry_date: '2026-11-25' }],
      prices: new Map([['5880', 26.15]]), cfg: f.cfg, risk: riskOk,
      checkGate: async () => { throw new Error('D1 timeout') },
      recordEvent: async (_env, evt) => { events.push(evt) },
    })
    assert.ok(outageDec, 'forced shares must still release on gate readiness_unavailable')
    assert.equal(outageDec.action, 'partial_sell')
    assert.equal(outageDec.sellShares, 1148)
    assert.equal(events.length, 1)
    assert.equal(events[0].reason, 'l4_rotation_waiting_selected_leg')
    assert.equal(events[0].detail.gate.reason, 'readiness_unavailable')
    assert.equal(events[0].detail.coverage, 0)
    assert.equal(events[0].detail.forced_shares, 1148)
    assert.equal(events[0].detail.released_shares, 1148)
    assert.equal(events[0].detail.weights_unchanged, false)

    // Partial coverage (0.502) through evaluateL4ExitDecision: from 4457 shares releases 2328 (design A6).
    const partialDec = await evaluateL4ExitDecision(f.env, {
      tradeDate: '2026-12-07', symbol: '5880', shares: 4457, originalShares: 4457, currentPrice: 26.15,
      l4CurrentNav: nav, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: [{ symbol: '5880', shares: 4457, entry_date: '2026-11-25' }],
      prices: new Map([['5880', 26.15]]), cfg: f.cfg, risk: riskOk,
      checkGate: async () => ({ satisfied: false, coverage: cov56k, reason: 'selected_leg_partial_coverage' }),
      recordEvent: async (_env, evt) => { events.push(evt) },
    })
    assert.ok(partialDec)
    assert.equal(partialDec.sellShares, 2328)
    assert.equal(events[1].detail.released_shares, 2328)
    assert.equal(events[1].detail.forced_shares, 1148)

    // After forced 1148 already sold (shares=3309), coverage 0.502 releases 1180 more (leaving 2129, design A6).
    const secondLegDec = await evaluateL4ExitDecision(f.env, {
      tradeDate: '2026-12-07', symbol: '5880', shares: 3309, originalShares: 4457, currentPrice: 26.15,
      l4CurrentNav: nav, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: [{ symbol: '5880', shares: 3309, entry_date: '2026-11-25' }],
      prices: new Map([['5880', 26.15]]), cfg: f.cfg, risk: riskOk,
      checkGate: async () => ({ satisfied: false, coverage: cov56k, reason: 'selected_leg_partial_coverage' }),
      recordEvent: async (_env, evt) => { events.push(evt) },
    })
    assert.ok(secondLegDec)
    assert.equal(secondLegDec.sellShares, 1180)
    assert.equal(3309 - secondLegDec.sellShares!, 2129)
  } finally {
    f.close()
  }
})

test('T-A3: parametric sweep enforces I1 (order >= 30k or full exit), I2 (remain = 0 or >= 30k), and integer/lot splits', () => {
  const prices = [26.15, 161, 39.45, 1000]
  const posValues = [35_000, 60_000, 117_000, 300_000]
  const coverages = [0, 0.1, 0.5, 0.99, 1]
  const forcedValues = [0, 4_800, 40_000]
  const minTradeValue = 30_000
  const nav = 947_405.68

  for (const price of prices) {
    for (const posVal of posValues) {
      const shares = Math.max(1, Math.round(posVal / price))
      const curW = (shares * price) / nav
      for (const forcedVal of forcedValues) {
        if (forcedVal >= shares * price - 1) continue
        const forcedW = forcedVal > 0 ? forcedVal / nav : undefined
        const base = build1204WorkerPlan()
        const plan: L4PortfolioPlan = structuredClone(base)
        plan.nav_at_decision = nav
        plan.constraints.exposure_cap = 0.95
        plan.constraints.name_cap = 0.50
        plan.weights = { '5880': 0, '8932': curW }
        plan.targets = {
          '5880': { weight: 0, current_weight: curW, locked: false, expected_return_gross: 0.01 },
          '8932': { weight: curW, current_weight: 0, locked: false, expected_return_gross: 0.02 },
        }
        plan.proof.evaluated_candidate_count = 2
        plan.constraints.exposure_groups = {}
        plan.constraints.membership_groups = {}
        plan.constraints.excluded_pairs = []
        plan.account_anchor.positions = [{ symbol: '5880', shares }]
        plan.execution_review = makeReview(plan)
        plan.sealed_execution!.exit_rules = {
          '5880': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            ...(forcedW ? { forced_weight: forcedW, forced_constraints: ['name_cap'] } : {}),
            credits: [{ symbol: '8932', credit_start: 0, credit_end: Math.max(1, (curW - (forcedW ?? 0)) * nav * 0.99) }],
          },
        }
        for (const coverage of coverages) {
          const sell = l4TargetExitShares({
            plan, symbol: '5880', shares, originalShares: shares, price, nav, minTradeValue,
            rotationSatisfied: coverage >= 1, rotationCoverage: coverage,
          })
          assert.ok(Number.isSafeInteger(sell) && sell >= 0 && sell <= shares,
            `invalid sell=${sell} for price=${price} pos=${posVal} cov=${coverage} forced=${forcedVal}`)
          const remain = shares - sell
          // I1: sell is 0, full exit (remain===0), or >= minTradeValue.
          if (sell > 0 && remain > 0) {
            assert.ok(sell * price >= minTradeValue,
              `I1 violated: sell=${sell}*${price}=${sell * price} < 30k (pos=${posVal} cov=${coverage} forced=${forcedVal})`)
          }
          // I2: remain is 0 or >= minTradeValue.
          if (remain > 0) {
            assert.ok(remain * price >= minTradeValue,
              `I2 violated: remain=${remain}*${price}=${remain * price} < 30k (pos=${posVal} cov=${coverage} forced=${forcedVal})`)
          }
          // Lot split check (>1000 shares -> board lot + odd lot sums to sell and obeys I1).
          if (sell > 1000) {
            const board = Math.floor(sell / 1000) * 1000
            const odd = sell - board
            assert.equal(board + odd, sell)
            assert.ok((board + odd) * price >= minTradeValue)
          }
        }
      }
    }
  }
})

test('T-A4: exceptions sell immediately regardless of gate (full_sell, P9/market de-risk, riskReduced, halt)', async () => {
  const plan = build1204WorkerPlan()
  const nav = FIXTURE_1204.nav_at_decision

  // 1. evaluateL4ExitDecision skips L4 gate when positionDecision.action === 'full_sell'
  // (hard stop, swing_ehat_decay, max hold) OR when riskDecision is set (P9/market de-risk).
  const fGate = l4NativeFixture()
  try {
    let gateCalls = 0
    const spyGate: typeof checkL4RotationGate = async () => {
      gateCalls += 1
      return { satisfied: false, coverage: 0, reason: 'should_not_run' }
    }
    const riskOk = { halt: false, maxPositionPct: 0.25, buyConfThreshold: 0.5, sellConfThreshold: 0.5, targetExposurePct: 0.95, deRiskExistingPositions: false }
    const fullSellRes = await evaluateL4ExitDecision(fGate.env, {
      tradeDate: '2026-12-07', symbol: '5880', shares: 4457, originalShares: 4457, currentPrice: 26.15,
      l4CurrentNav: nav, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'full_sell', sellShares: 4457, reason: 'hard_stop' } as any,
      positions: [{ symbol: '5880', shares: 4457, entry_date: '2026-11-25' }],
      prices: new Map([['5880', 26.15]]), cfg: fGate.cfg, risk: riskOk, checkGate: spyGate,
    })
    assert.equal(fullSellRes, null)
    assert.equal(gateCalls, 0, 'full_sell must bypass L4 rotation gate')

    const riskDecRes = await evaluateL4ExitDecision(fGate.env, {
      tradeDate: '2026-12-07', symbol: '5880', shares: 4457, originalShares: 4457, currentPrice: 26.15,
      l4CurrentNav: nav, applicableL4Plan: plan,
      riskDecision: { action: 'partial_sell', sellShares: 2000, reason: 'p9_intraday_derisk' } as any,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: [{ symbol: '5880', shares: 4457, entry_date: '2026-11-25' }],
      prices: new Map([['5880', 26.15]]), cfg: fGate.cfg, risk: riskOk, checkGate: spyGate,
    })
    assert.equal(riskDecRes, null)
    assert.equal(gateCalls, 0, 'riskDecision must bypass L4 rotation gate')
  } finally {
    fGate.close()
  }

  // 2. execution_review lowering target weight (riskReduced) bypasses rotation gate even at coverage=0.
  const reviewedPlan = build1204WorkerPlan()
  reviewedPlan.targets['5880'].weight = 0.05
  reviewedPlan.weights['5880'] = 0.05
  reviewedPlan.targets['1795'].weight = 0
  reviewedPlan.weights['1795'] = 0
  ;(reviewedPlan.sealed_execution!.exit_rules['5880'] as any).forced_weight = 0.0050701
  reviewedPlan.execution_review = makeReview(reviewedPlan, { ...reviewedPlan.weights, '5880': 0 })
  const riskReducedSell = l4TargetExitShares({
    plan: reviewedPlan, symbol: '5880', shares: 4457, originalShares: 4457, price: 26.15, nav, minTradeValue: 30_000,
    rotationSatisfied: false, rotationCoverage: 0,
  })
  assert.equal(riskReducedSell, 4457)

  // 3. P9 / market-risk / halt de-risk produces immediate riskDecision independent of L4 gate.
  const deRisk = buildPortfolioDeRiskPlan({
    totalPortfolio: nav,
    targetExposure: 0.15,
    minTradeValue: 30_000,
    holdings: [
      { symbol: '5880', shares: 4457, price: 26.15, weakness: 0.8 },
      { symbol: '2412', shares: 559, price: 161, weakness: 0.2 },
    ],
  })
  assert.equal(deRisk.required, true)
  assert.ok((deRisk.reductions['5880'] ?? 0) > 0)

  // 4. risk.halt=true blocks replacement entry in checkL4RotationGate (returns coverage=0),
  //    while forced shares still release at coverage=0.
  const f = l4NativeFixture()
  f.ports.nowMs = Date.parse('2026-12-07T09:10:00+08:00')
  try {
    const gateRes = await withPaperExecutionScope(f.ports, () =>
      checkL4RotationGate(f.env, {
        plan, symbol: '5880', reduceShares: 4457,
        positions: [{ symbol: '5880', shares: 4457, entry_date: '2026-11-25' }],
        prices: new Map([['5880', 26.15]]),
        nav, cfg: f.cfg,
        risk: { halt: true, maxPositionPct: 0, buyConfThreshold: 1, sellConfThreshold: 1, targetExposurePct: 0, deRiskExistingPositions: true },
      }),
    )
    assert.equal(gateRes.result.satisfied, false)
    assert.equal(gateRes.result.coverage, 0)
    assert.equal(gateRes.result.reason, 'replacement_entry_not_allowed')
  } finally {
    f.close()
  }
})

test('T-A5: full stack overlay (4 lamps x P7 x P1/P5/P6 x OPB conservative arm) obeys I1/I2 and buy >= 30k floor', () => {
  const nav = 947_405.68
  const minPos = 30_000
  const lamps = [0.95, 0.68, 0.45, 0.20]
  const p7Scales = [1.0, 0.3]
  const layerScales = [1.0, 0.8, 0.7]
  const prices = [26.15, 161, 39.45, 1000]

  // Verify red lamp (0.20) x P7 (0.3) floors replacement single-name cap to 30,000 (design A7).
  const redP7Cap = riskNameCap({
    configuredSingleNameCap: 0.25,
    greenTargetExposure: 0.95,
    totalExposure: 0.20,
    halt: false,
    newBuyScale: 0.3,
    newBuyMinValue: { minPositionValue: minPos, nav },
  })
  assert.ok(redP7Cap * nav >= minPos - 1e-6)

  for (const lampE of lamps) {
    for (const p7 of p7Scales) {
      for (const layerScale of layerScales) {
        const effE = Math.min(lampE, lampE * layerScale)
        const nameCap = riskNameCap({
          configuredSingleNameCap: 0.25,
          greenTargetExposure: 0.95,
          totalExposure: effE,
          halt: false,
          newBuyScale: p7,
          newBuyMinValue: { minPositionValue: minPos, nav },
        })
        for (const price of prices) {
          const shares = Math.max(1, Math.round((0.15 * nav) / price))
          const curW = (shares * price) / nav
          const forcedW = curW > nameCap ? Math.min(curW - 1e-6, curW - nameCap) : undefined
          const plan = build1204WorkerPlan()
          plan.nav_at_decision = nav
          plan.constraints.exposure_cap = Math.max(effE, 0.05)
          plan.constraints.name_cap = Math.max(nameCap, 0.05)
          plan.constraints.exposure_groups = {}
          plan.constraints.membership_groups = {}
          plan.constraints.excluded_pairs = []
          const repW = Math.min(plan.constraints.exposure_cap, plan.constraints.name_cap)
          plan.weights = { '5880': 0, '8932': repW }
          plan.targets = {
            '5880': { weight: 0, current_weight: curW, locked: false, expected_return_gross: 0.01 },
            '8932': { weight: repW, current_weight: 0, locked: false, expected_return_gross: 0.02 },
          }
          plan.proof.evaluated_candidate_count = 2
          plan.account_anchor.positions = [{ symbol: '5880', shares }]
          plan.execution_review = makeReview(plan)
          plan.sealed_execution!.exit_rules = {
            '5880': {
              mode: 'selected_ready_or_filled',
              reason: 'positive_incumbent_conditional_rotation',
              expiry: 'retain_until_next_seal',
              release: 'proportional_v1',
              ...(forcedW && forcedW > 1e-6 ? { forced_weight: forcedW, forced_constraints: ['name_cap'] } : {}),
              credits: [{ symbol: '8932', credit_start: 0, credit_end: Math.max(1, repW * nav * 0.5) }],
            },
          }
          const sell = l4TargetExitShares({
            plan, symbol: '5880', shares, originalShares: shares, price, nav, minTradeValue: minPos,
            rotationSatisfied: false, rotationCoverage: 0,
          })
          const remain = shares - sell
          assert.ok(sell >= 0 && sell <= shares)
          if (sell > 0 && remain > 0) assert.ok(sell * price >= minPos)
          if (remain > 0) assert.ok(remain * price >= minPos)

          // Replacement buy check via l4TargetExecutionDecision: either >= minPos or skipped with reason.
          const buyDec = l4TargetExecutionDecision({
            plan, symbol: '8932', holdings: [], nav, cash: nav, dailyRemaining: nav,
            riskExposureCap: effE, nameCap, maxPositions: 5, hardVeto: false,
            feeRate: 0.001425, minCommission: 20, hardNameCap: 0.25, minPositionValue: minPos,
          })
          if (buyDec.action !== 'skip') {
            const buyable = buyDec.budgetCap >= minPos || (buyDec.minOrderHeadroom ?? 0) >= minPos
            assert.ok(buyable, `sub-30k buy budget without headroom at E=${effE} p7=${p7}`)
          } else {
            assert.ok(typeof buyDec.reason === 'string' && buyDec.reason.length > 0)
          }
        }
      }
    }
  }
})

test('T-A7: validateL4PortfolioPlan rejects invalid proportional/forced exit_rule fields and accepts valid/legacy plans', () => {
  // Valid new plan passes.
  assert.ok(validateL4PortfolioPlan(build1204WorkerPlan()))
  // Valid legacy plan without new fields passes.
  assert.ok(validateL4PortfolioPlan(build1204WorkerPlan({ legacy: true })))

  const badMutations: Array<(p: any) => void> = [
    p => { p.sealed_execution.exit_rules['5880'].forced_weight = -0.01 },
    p => { p.sealed_execution.exit_rules['5880'].forced_weight = 0 },
    p => { p.sealed_execution.exit_rules['5880'].forced_weight = p.targets['5880'].current_weight },
    p => { p.sealed_execution.exit_rules['5880'].forced_weight = Number.NaN },
    p => { p.sealed_execution.exit_rules['5880'].forced_constraints = ['min_weight'] },
    p => { p.sealed_execution.exit_rules['5880'].forced_constraints = [] },
    p => { p.sealed_execution.exit_rules['5880'].reason = 'constraint_excess' },
    p => { p.sealed_execution.exit_rules['2543'].release = 'proportional_v1' },
    p => { p.sealed_execution.exit_rules['5880'].release = 'proportional_v2' },
    p => { p.sealed_execution.exit_rules['2543'].forced_weight = 0.01 },
  ]
  for (const mutate of badMutations) {
    const bad = build1204WorkerPlan()
    mutate(bad)
    assert.throws(() => validateL4PortfolioPlan(bad), /l4_exit_rule_invalid/)
  }

  // Valid unconditional + constraint_excess + valid forced_constraints passes.
  const validExcess = build1204WorkerPlan()
  validExcess.sealed_execution!.exit_rules['2543'] = {
    mode: 'unconditional',
    reason: 'constraint_excess',
    forced_constraints: ['exposure_cap'],
  }
  assert.ok(validateL4PortfolioPlan(validExcess))
})

test('T-A8: rotationCreditCoverage handles partial fills, multi-credits, multi-slices, expired prepared, and clamps overshoot', () => {
  // Single credit partial coverage.
  assert.equal(
    rotationCreditCoverage(
      [{ symbol: '8932', credit_start: 0, credit_end: 100_000 }],
      { '8932': { grossCredit: 40_000, preparedGross: 10_000, validUntilMs: 2000 } },
      1500,
    ),
    0.5,
  )
  // Expired preparedGross is ignored.
  assert.equal(
    rotationCreditCoverage(
      [{ symbol: '8932', credit_start: 0, credit_end: 100_000 }],
      { '8932': { grossCredit: 40_000, preparedGross: 60_000, validUntilMs: 2000 } },
      2000,
    ),
    0.4,
  )
  // Multiple credits across 2 symbols: overshoot on A MUST clamp to A's span and NEVER cover B!
  const multi = [
    { symbol: 'A', credit_start: 0, credit_end: 50_000 },
    { symbol: 'B', credit_start: 0, credit_end: 50_000 },
  ]
  assert.equal(
    rotationCreditCoverage(multi, { A: { grossCredit: 200_000, preparedGross: 0 }, B: { grossCredit: 0, preparedGross: 0 } }, 1000),
    0.5,
  )
  assert.equal(rotationCreditsSatisfied(multi, { A: { grossCredit: 200_000, preparedGross: 0 }, B: { grossCredit: 0, preparedGross: 0 } }, 1000), false)

  // Multiple disjoint slices on the same replacement symbol.
  const slices = [
    { symbol: '8932', credit_start: 20_000, credit_end: 60_000 },
    { symbol: '8932', credit_start: 60_000, credit_end: 100_000 },
  ]
  // grossCredit = 50_000 covers 30k of slice 1 (out of 40k) and 0 of slice 2 (out of 40k) -> 30/80 = 0.375.
  assert.equal(
    rotationCreditCoverage(slices, { '8932': { grossCredit: 50_000, preparedGross: 0 } }, 1000),
    0.375,
  )
  // Empty credits -> 0.
  assert.equal(rotationCreditCoverage([], {}, 1000), 0)
})
