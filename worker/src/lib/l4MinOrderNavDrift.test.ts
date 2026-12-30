// board#741 (SPEC v1.2, Wei 12/21 AQ): plan minimum-order floor when live NAV drifts below plan nav_at_decision.
// Covers:
//   1. 12/18 1216 prod fixture (evidence/plans_nav.json + ticks_1216_20261218.csv), NAV above plan, non-min_weight snapshot
//   2. Full real-time risk-stacking matrix (E, P7, halt, OPB exposure_cap, hardNameCap, cash, daily limit, exposure group)
//      for BOTH entry sizing (l4TargetExecutionDecision) AND rotation gate replacement sizing (simulateL4RotationReplacementSizing)
//   3. l4HasTargetBuyGap + setupMorningPendingBuys minPositionValue wiring
//   4. Real runIntradayCheck E2E replay of 2026-12-18 10:16 TW tick (plan_min_floor=1, nav_at_decision, top-up -> 388 shares)
//   5. Real checkL4RotationGate E2E + exhaustive parity matrix between l4RotationGate & paperEntryTasks sizing (SPEC v1.2)
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  l4ExecutionTargetForSymbol,
  l4ExecutionTargetValue,
  l4HasTargetBuyGap,
  l4TargetExecutionDecision,
  minOrderTopUpBudget,
  type L4PortfolioPlan,
} from './l4PortfolioPlan'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { checkL4RotationGate, simulateL4RotationReplacementSizing } from './l4RotationGate'
import { entrySizingLot, runIntradayCheck } from './paperEntryTasks'
import { riskNameCap } from './riskPositionSizing'
import { sealDailyReview } from './paperDailyPlan'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { replacePendingBuyState, type PendingBuy } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { persistDailyReview } from './paperDailyPlan'
import { hmmLineage } from './hmmLifecycle'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'

// Prod 2026-12-17 plan executed on 2026-12-18 (evidence/plans_nav.json & ticks_1216_20261218.csv)
const PROD_PLAN_ID = '6cca909b0479bb1ff7d1ea8241bc4890559c8ebe38a86a202e2d7fe3dbeff6aa'
const PROD_PLAN_NAV = 951_416.33
const PROD_MIN_WEIGHT = 0.031531937232988215 // 0.031531937232988215 * 951416.33 === 30000
const PROD_LIVE_NAV_1016 = 951_165
const PROD_LIVE_NAV_ABOVE = 951_516
const PROD_RED_E = 0.2
const PROD_GREEN_E = 0.95
const PROD_HARD_NAME_CAP = 0.25
const PROD_RED_NAME_CAP = 0.052631578947368425 // 0.25 / 0.95 * 0.2
const PROD_CASH = 886_274
const PROD_INVESTED = 64_891
const PROD_DAILY_REMAINING = 800_000
const MIN_POS_VAL = 30_000
const PROD_1216_ASK = 77.4
const PROD_FEE_RATE = 0.001425
const PROD_MIN_COMM = 20

function make1218Plan(overrides?: {
  exposureCap?: number
  minWeight?: number
  weight1216?: number
  navAtDecision?: number
  locked1216?: boolean
  exposureGroups?: L4PortfolioPlan['constraints']['exposure_groups']
  sealedExecution?: L4PortfolioPlan['sealed_execution']
}): L4PortfolioPlan {
  const minWeight = overrides?.minWeight ?? PROD_MIN_WEIGHT
  const w1216 = overrides?.weight1216 ?? PROD_MIN_WEIGHT
  const navAtDecision = overrides?.navAtDecision ?? PROD_PLAN_NAV
  const exposureCap = overrides?.exposureCap ?? PROD_RED_E
  const w6199 = Math.min(0.05, Math.max(0, exposureCap - w1216))
  const weights: Record<string, number> = { '1216': w1216, '2412': 0, ...(w6199 >= minWeight ? { '6199': w6199 } : {}) }
  const targets: L4PortfolioPlan['targets'] = {
    '1216': { weight: w1216, current_weight: 0, locked: overrides?.locked1216 ?? false, expected_return_gross: 0.018 },
    '2412': { weight: 0, current_weight: 0.068, locked: false, expected_return_gross: 0.01 },
    ...(w6199 >= minWeight ? { '6199': { weight: w6199, current_weight: 0, locked: false, expected_return_gross: 0.025 } } : {}),
  }
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-17',
    plan_id: PROD_PLAN_ID,
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    nav_at_decision: navAtDecision,
    account_anchor: {
      order_watermark: 0,
      cash: PROD_CASH,
      positions: [{ symbol: '2412', shares: 1 }],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights,
    targets,
    constraints: {
      exposure_cap: exposureCap,
      name_cap: PROD_RED_NAME_CAP,
      min_weight: minWeight,
      max_positions: 5,
      ...(overrides?.exposureGroups ? { exposure_groups: overrides.exposureGroups } : {}),
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: Object.keys(targets).length,
      preselection: false,
    },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
    ...(overrides?.sealedExecution ? { sealed_execution: overrides.sealedExecution } : {}),
  }
}

function paperEntryExecutableShares(args: {
  plan: L4PortfolioPlan
  symbol: string
  holdings: Array<{ symbol: string; shares: number; avgCost: number; lastPrice: number }>
  nav: number
  cash: number
  dailyRemaining: number
  riskExposureCap: number
  configuredSingleNameCap: number
  greenTargetExposure: number
  halt: boolean
  newBuyNameScale: number
  minPositionValue: number
  askPrice: number
  feeRate?: number
  minCommission?: number
}) {
  const nameCap = riskNameCap({
    configuredSingleNameCap: args.configuredSingleNameCap,
    greenTargetExposure: args.greenTargetExposure,
    totalExposure: args.riskExposureCap,
    halt: args.halt,
    newBuyScale: args.newBuyNameScale,
    newBuyMinValue: { minPositionValue: args.minPositionValue, nav: args.nav },
  })
  const decision = l4TargetExecutionDecision({
    plan: args.plan,
    symbol: args.symbol,
    holdings: args.holdings,
    nav: args.nav,
    cash: args.cash,
    dailyRemaining: args.dailyRemaining,
    riskExposureCap: args.riskExposureCap,
    nameCap,
    maxPositions: 5,
    hardVeto: false,
    feeRate: args.feeRate ?? PROD_FEE_RATE,
    minCommission: args.minCommission ?? PROD_MIN_COMM,
    hardNameCap: args.configuredSingleNameCap,
    minPositionValue: args.minPositionValue,
  })
  if (decision.action !== 'buy' && decision.action !== 'add') {
    return { decision, nameCap, budget: 0, shares: 0, isOddLot: true as const }
  }
  let budget = decision.budgetCap
  if (budget < args.minPositionValue) {
    return { decision, nameCap, budget, shares: 0, isOddLot: true as const }
  }
  if (decision.action === 'buy' && decision.minOrderHeadroom !== undefined) {
    budget = minOrderTopUpBudget({
      budget,
      minPositionValue: args.minPositionValue,
      limitPrice: args.askPrice,
      askPrice: args.askPrice,
      headroom: decision.minOrderHeadroom,
    })
  }
  const lot = entrySizingLot(budget, args.askPrice, null)
  return { decision, nameCap, budget, shares: lot.shares, isOddLot: lot.isOddLot }
}

test('SPEC §5-1: 12/18 1216 prod fixture floors target to 30k when live NAV < plan NAV; NAV >= plan NAV and non-min_weight stay identical', () => {
  const plan = make1218Plan()
  const baseInput = {
    plan,
    symbol: '1216',
    holdings: [{ symbol: '2412', shares: 1, avgCost: PROD_INVESTED, lastPrice: PROD_INVESTED }],
    nav: PROD_LIVE_NAV_1016,
    cash: PROD_CASH,
    dailyRemaining: PROD_DAILY_REMAINING,
    riskExposureCap: PROD_RED_E,
    nameCap: PROD_RED_NAME_CAP,
    maxPositions: 5,
    hardVeto: false,
    feeRate: PROD_FEE_RATE,
    minCommission: PROD_MIN_COMM,
    hardNameCap: PROD_HARD_NAME_CAP,
    minPositionValue: MIN_POS_VAL,
  }

  // 1) 12/18 10:16 live NAV=951,165 (< 951,416.33): target & budget both 30,000, action=buy.
  const d1016 = l4TargetExecutionDecision(baseInput)
  assert.equal(d1016.action, 'buy')
  assert.equal(d1016.reason, 'l4_target_reconciliation')
  assert.equal(d1016.targetPositionValue, MIN_POS_VAL)
  assert.equal(d1016.budgetCap, MIN_POS_VAL)
  assert.equal(
    l4ExecutionTargetForSymbol({
      plan, symbol: '1216', nav: PROD_LIVE_NAV_1016,
      nameCap: PROD_RED_NAME_CAP, hardNameCap: PROD_HARD_NAME_CAP, minPositionValue: MIN_POS_VAL,
    }).planMinFloor,
    true,
  )

  // Replay all 17 prod live NAV values from evidence/ticks_1216_20261218.csv (950,965..951,365).
  for (const tickNav of [950_965, 951_015, 951_065, 951_115, 951_165, 951_216, 951_266, 951_317, 951_365]) {
    const dt = l4TargetExecutionDecision({ ...baseInput, nav: tickNav })
    assert.equal(dt.targetPositionValue, MIN_POS_VAL, `tickNav=${tickNav}`)
    assert.equal(dt.budgetCap, MIN_POS_VAL, `tickNav=${tickNav}`)
    assert.equal(dt.action, 'buy', `tickNav=${tickNav}`)
  }

  // 2) Live NAV=951,516 (> plan NAV): target stays raw live weight * NAV (~30,003.14), floor inactive.
  const dAbove = l4TargetExecutionDecision({ ...baseInput, nav: PROD_LIVE_NAV_ABOVE })
  assert.equal(dAbove.targetPositionValue, PROD_MIN_WEIGHT * PROD_LIVE_NAV_ABOVE)
  assert.equal(Math.round(dAbove.targetPositionValue), 30_003)
  assert.equal(dAbove.budgetCap, PROD_MIN_WEIGHT * PROD_LIVE_NAV_ABOVE)
  assert.equal(
    l4ExecutionTargetForSymbol({
      plan, symbol: '1216', nav: PROD_LIVE_NAV_ABOVE,
      nameCap: PROD_RED_NAME_CAP, hardNameCap: PROD_HARD_NAME_CAP, minPositionValue: MIN_POS_VAL,
    }).planMinFloor,
    false,
  )

  // 3) Non-min_weight target (w=0.05): field-for-field snapshot identical to pre-fix baseline.
  const dNonMin = l4TargetExecutionDecision({ ...baseInput, symbol: '6199' })
  assert.deepEqual(dNonMin, {
    symbol: '6199',
    action: 'buy',
    reason: 'l4_target_reconciliation',
    budgetCap: 47_558.25,
    targetPositionValue: 47_558.25,
    currentPositionValue: 0,
    minOrderHeadroom: 125_342,
    targetExposure: 0.2,
    targetSlotValue: 47_558.25,
    confidenceMultiplier: 1,
    slotFloorRatio: 0,
    slotFloorBudget: 0,
    slotFloorReasons: [],
    replaceSymbol: null,
  })
  assert.equal(
    l4ExecutionTargetForSymbol({
      plan, symbol: '6199', nav: PROD_LIVE_NAV_1016,
      nameCap: PROD_RED_NAME_CAP, hardNameCap: PROD_HARD_NAME_CAP, minPositionValue: MIN_POS_VAL,
    }).planMinFloor,
    false,
  )

  // 4) Omitted / non-positive minPositionValue preserves pre-fix behavior exactly.
  const rawExpected = PROD_MIN_WEIGHT * PROD_LIVE_NAV_1016
  for (const minPos of [undefined, 0, -1, Number.NaN]) {
    const dNoMin = l4TargetExecutionDecision({ ...baseInput, minPositionValue: minPos })
    assert.equal(dNoMin.targetPositionValue, rawExpected, `minPositionValue=${String(minPos)}`)
    assert.equal(dNoMin.budgetCap, rawExpected, `minPositionValue=${String(minPos)}`)
  }

  // 5) Authorization guards: weight < min_weight, weight * nav_at_decision < minPositionValue (1-ULP short), locked -> no floor.
  assert.equal(
    l4ExecutionTargetValue({
      plan: make1218Plan({ minWeight: 0.04, weight1216: 0.031531937232988215, navAtDecision: 1_000_000 }),
      target: { weight: 0.031531937232988215 },
      nav: PROD_LIVE_NAV_1016,
      nameCap: PROD_RED_NAME_CAP,
      hardNameCap: PROD_HARD_NAME_CAP,
      minPositionValue: MIN_POS_VAL,
    }),
    rawExpected,
    'weight below plan.constraints.min_weight must NOT floor',
  )
  const unbumpedNav = 946_458.33
  const unbumpedW = MIN_POS_VAL / unbumpedNav
  assert.ok(unbumpedW * unbumpedNav < MIN_POS_VAL)
  assert.equal(
    l4ExecutionTargetValue({
      plan: make1218Plan({ minWeight: unbumpedW, weight1216: unbumpedW, navAtDecision: unbumpedNav }),
      target: { weight: unbumpedW },
      nav: unbumpedNav,
      nameCap: PROD_RED_NAME_CAP,
      hardNameCap: PROD_HARD_NAME_CAP,
      minPositionValue: MIN_POS_VAL,
    }),
    unbumpedW * unbumpedNav,
    'un-bumped weight * nav_at_decision < minPositionValue must NOT floor',
  )
  assert.equal(
    l4ExecutionTargetForSymbol({
      plan: make1218Plan({ locked1216: true }),
      symbol: '1216',
      nav: PROD_LIVE_NAV_1016,
      nameCap: PROD_RED_NAME_CAP,
      hardNameCap: PROD_HARD_NAME_CAP,
      minPositionValue: MIN_POS_VAL,
    }).planMinFloor,
    false,
    'locked target must report planMinFloor=false',
  )
})

test('SPEC §5-2 + v1.2: risk-stacking matrix enforces all real-time caps in BOTH entry sizing and rotation gate', () => {
  const plan = make1218Plan()
  const runBoth = (opts: {
    plan?: L4PortfolioPlan
    invested?: number
    riskExposureCap?: number
    halt?: boolean
    newBuyNameScale?: number
    configuredSingleNameCap?: number
    cash?: number
    dailyRemaining?: number
    overrideRawNameCap?: number
    groupBudget?: number[]
  }) => {
    const p = opts.plan ?? plan
    const invested = opts.invested ?? PROD_INVESTED
    const riskE = opts.riskExposureCap ?? PROD_RED_E
    const halt = opts.halt ?? false
    const p7 = opts.newBuyNameScale ?? 1
    const hardCap = opts.configuredSingleNameCap ?? PROD_HARD_NAME_CAP
    const cash = opts.cash ?? PROD_CASH
    const dailyRemaining = opts.dailyRemaining ?? PROD_DAILY_REMAINING
    const holdings = invested > 0 ? [{ symbol: '2412', shares: 1, avgCost: invested, lastPrice: invested }] : []
    const nameCap = opts.overrideRawNameCap ?? riskNameCap({
      configuredSingleNameCap: hardCap,
      greenTargetExposure: PROD_GREEN_E,
      totalExposure: riskE,
      halt,
      newBuyScale: p7,
      newBuyMinValue: { minPositionValue: MIN_POS_VAL, nav: PROD_LIVE_NAV_1016 },
    })
    const entryDec = l4TargetExecutionDecision({
      plan: p,
      symbol: '1216',
      holdings,
      nav: PROD_LIVE_NAV_1016,
      cash,
      dailyRemaining,
      riskExposureCap: riskE,
      nameCap,
      maxPositions: 5,
      hardVeto: false,
      feeRate: PROD_FEE_RATE,
      minCommission: PROD_MIN_COMM,
      hardNameCap: hardCap,
      minPositionValue: MIN_POS_VAL,
    })
    const entryBlockedBelowMin = entryDec.action === 'skip' || entryDec.budgetCap < MIN_POS_VAL
    const gate = simulateL4RotationReplacementSizing({
      plan: p,
      targetWeight: p.targets['1216'].weight,
      nav: PROD_LIVE_NAV_1016,
      afterValue: invested,
      availableCash: cash,
      dailyBuyLimit: dailyRemaining,
      dailySpent: 0,
      groupBudget: opts.groupBudget ?? [],
      heldShares: 0,
      lastPrice: PROD_1216_ASK,
      askPrice: PROD_1216_ASK,
      configuredSingleNameCap: hardCap,
      greenTargetExposure: PROD_GREEN_E,
      targetExposurePct: riskE,
      halt,
      newBuyNameScale: p7,
      minPositionValue: MIN_POS_VAL,
      commissionRate: PROD_FEE_RATE,
      minCommission: PROD_MIN_COMM,
    })
    return { entryDec, entryBlockedBelowMin, gate }
  }

  // Cell 1a: E remaining < 30k (invested=170,000, E=0.2 -> E room = 20,233 < 30k) -> blocked below_min, gate 0 shares.
  {
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ invested: 170_000 })
    assert.equal(entryBlockedBelowMin, true)
    assert.ok(entryDec.budgetCap < MIN_POS_VAL, `expected E room < 30k, got ${entryDec.budgetCap}`)
    assert.equal(gate.executableShares, 0)
  }
  // Cell 1b: E exhausted (invested=200,000, E=0.2) -> skip / l4_target_met_or_cash_reserved, gate 0 shares.
  {
    const { entryDec, gate } = runBoth({ invested: 200_000 })
    assert.equal(entryDec.action, 'skip')
    assert.equal(entryDec.reason, 'l4_target_met_or_cash_reserved')
    assert.equal(entryDec.budgetCap, 0)
    assert.equal(gate.executableShares, 0)
  }

  // Cell 2a: P7 newBuyScale=0.5 with nameCap * nav >= 30k -> floor applies, BOTH entry & gate size 388 shares @ 77.4.
  {
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ newBuyNameScale: 0.5 })
    assert.equal(entryBlockedBelowMin, false)
    assert.equal(entryDec.targetPositionValue, MIN_POS_VAL)
    assert.equal(entryDec.budgetCap, MIN_POS_VAL)
    assert.equal(gate.targetValue, MIN_POS_VAL)
    assert.equal(gate.executableShares, 388)
  }
  // Cell 2b: P7 / tight nameCap where nameCap * nav < 30k -> floor MUST NOT apply (raw nameCap=0.025 -> 23,779).
  {
    const { entryDec, entryBlockedBelowMin } = runBoth({ overrideRawNameCap: 0.025 })
    assert.equal(entryBlockedBelowMin, true)
    assert.ok(entryDec.targetPositionValue < MIN_POS_VAL)
    assert.equal(entryDec.targetPositionValue, 0.025 * PROD_LIVE_NAV_1016)
  }
  // Cell 2c: P7 with E=0.03 (E * nav = 28,534.95 < 30k -> riskNameCap returns 0) -> no floor, 0 shares in BOTH.
  {
    const { entryDec, gate } = runBoth({ riskExposureCap: 0.03, invested: 0, newBuyNameScale: 0.5 })
    assert.equal(entryDec.action, 'skip')
    assert.equal(entryDec.budgetCap, 0)
    assert.equal(gate.targetValue, 0)
    assert.equal(gate.executableShares, 0)
  }

  // Cell 3: halt -> nameCap=0 -> skip / 0 budget / 0 shares in BOTH.
  {
    const { entryDec, gate } = runBoth({ halt: true })
    assert.equal(entryDec.action, 'skip')
    assert.equal(entryDec.budgetCap, 0)
    assert.equal(entryDec.targetPositionValue, 0)
    assert.equal(gate.targetValue, 0)
    assert.equal(gate.executableShares, 0)
  }

  // Cell 4: OPB constraints.exposure_cap tightened so remaining < 30k -> blocked / 0 shares in BOTH.
  {
    const tightOpb = make1218Plan({ exposureCap: 0.09 }) // 0.09 * 951,165 - 64,891 = 20,713.85 < 30k
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ plan: tightOpb })
    assert.equal(entryBlockedBelowMin, true)
    assert.ok(entryDec.budgetCap < MIN_POS_VAL)
    assert.equal(gate.executableShares, 0)

    const exhaustedOpb = make1218Plan({ exposureCap: 0.06 })
    const r2 = runBoth({ plan: exhaustedOpb })
    assert.equal(r2.entryDec.action, 'skip')
    assert.equal(r2.entryDec.reason, 'l4_target_met_or_cash_reserved')
    assert.equal(r2.gate.executableShares, 0)
  }

  // Cell 5: hardNameCap * nav < 30k (hardNameCap=0.03 -> 28,534.95 < 30k) -> floor MUST NOT apply in BOTH.
  {
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ configuredSingleNameCap: 0.03, overrideRawNameCap: PROD_RED_NAME_CAP })
    assert.equal(entryBlockedBelowMin, true)
    assert.equal(entryDec.targetPositionValue, PROD_MIN_WEIGHT * PROD_LIVE_NAV_1016)
    assert.ok(entryDec.budgetCap < MIN_POS_VAL)
    assert.equal(gate.executableShares, 0)
  }

  // Cell 6: cash < 30k -> blocked / 0 shares in BOTH.
  {
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ cash: 25_000 })
    assert.equal(entryBlockedBelowMin, true)
    assert.ok(entryDec.budgetCap < MIN_POS_VAL)
    assert.equal(gate.executableShares, 0)
  }

  // Cell 7: daily buy limit remaining < 30k -> blocked / 0 shares in BOTH.
  {
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ dailyRemaining: 25_000 })
    assert.equal(entryBlockedBelowMin, true)
    assert.ok(entryDec.budgetCap < MIN_POS_VAL)
    assert.equal(gate.executableShares, 0)
  }

  // Cell 8: exposure group remaining < 30k -> blocked / 0 shares in BOTH.
  {
    const grouped = make1218Plan({
      exposureGroups: {
        g1: { symbols: ['1216', '2412'], cap: 0.09, effective_cap: 0.09, locked_inherited_weight: 0 },
      },
    })
    const gRoom = 0.09 * PROD_LIVE_NAV_1016 - PROD_INVESTED
    const { entryDec, entryBlockedBelowMin, gate } = runBoth({ plan: grouped, groupBudget: [gRoom] })
    assert.equal(entryBlockedBelowMin, true)
    assert.ok(entryDec.budgetCap < MIN_POS_VAL)
    assert.equal(gate.executableShares, 0)
  }
})

test('SPEC §4-3: l4HasTargetBuyGap shares l4ExecutionTargetValue for add-on path and respects riskRoom', () => {
  const plan = make1218Plan()
  // At price=75 and live NAV=951,165: raw target=29,992.07 -> floor(29992.07/75)=399 shares (no gap vs 399 held).
  // With minPositionValue=30,000: floored target=30,000 -> floor(30000/75)=400 > 399 -> true!
  assert.equal(l4HasTargetBuyGap(plan, '1216', { nav: PROD_LIVE_NAV_1016, shares: 399, price: 75 }), false)
  assert.equal(
    l4HasTargetBuyGap(plan, '1216', { nav: PROD_LIVE_NAV_1016, shares: 399, price: 75, minPositionValue: MIN_POS_VAL }),
    true,
  )
  // Once 400 shares held, gap closes.
  assert.equal(
    l4HasTargetBuyGap(plan, '1216', { nav: PROD_LIVE_NAV_1016, shares: 400, price: 75, minPositionValue: MIN_POS_VAL }),
    false,
  )
  // Respects hardNameCap / nameCap riskRoom.
  assert.equal(
    l4HasTargetBuyGap(plan, '1216', {
      nav: PROD_LIVE_NAV_1016, shares: 399, price: 75, minPositionValue: MIN_POS_VAL, hardNameCap: 0.03,
    }),
    false,
  )
  // Locked target always false.
  assert.equal(
    l4HasTargetBuyGap(make1218Plan({ locked1216: true }), '1216', {
      nav: PROD_LIVE_NAV_1016, shares: 0, price: 75, minPositionValue: MIN_POS_VAL,
    }),
    false,
  )
})

test('SPEC §4-3 wiring: setupMorningPendingBuys passes trading:config minPositionValue into l4HasTargetBuyGap', async () => {
  const S = '2026-12-17'
  const T = '2026-12-18'
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = Date.parse(`${T}T08:40:00+08:00`)
    f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.sqls.ops.prepare(
      "INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success')",
    ).run(S, `fixture-${S}`)

    // Held 399 shares @ 75 (= 29,925) + cash 921,240 -> live NAV = 951,165 (< plan nav_at_decision 951,416.33).
    // Without minPositionValue floor: floor(29992.075 / 75) = 399 -> NOT > 399 -> dropped.
    // With minPositionValue=30,000 from trading:config: floor(30000 / 75) = 400 > 399 -> kept in pending buys.
    const heldShares = 399
    const px = 75
    const cash = PROD_LIVE_NAV_1016 - heldShares * px
    f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(cash, cash)
    f.sqls.paper.prepare(
      "INSERT INTO paper_positions(account_id,symbol,shares,avg_cost,entry_date,entry_price) VALUES(1,'1216',?,?,?,?)",
    ).run(heldShares, px, '2026-12-16', px)

    const l3Id = {
      artifact_id: 'l3-fixture-741',
      cohort_id: 'cohort-741',
      payload_checksum: 'd'.repeat(64),
      base_artifact_set_checksum: 'e'.repeat(64),
    }
    const regimeState = buildMarketRegimeState({
      label: 'bear_market',
      runDate: S,
      computedAt: `${S}T14:00:00Z`,
    })
    const riskQ = fixtureQuality(S, 72, 30000, 30000)
    f.sqls.core.prepare('INSERT OR REPLACE INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)')
      .run(S, riskQ.schema_version, riskQ.status, 72, 72, riskQ.json, riskQ.checksum, `${S}T14:00:00Z`)
    ;(regimeState.regime_evidence as any).hmm_provenance = fixtureProvenance(S, riskQ.checksum)
    f.kvs.set('market_regime_state', JSON.stringify(regimeState))
    const lineage = hmmLineage(regimeState) ?? undefined

    const plan = make1218Plan()
    plan.execution_scope = 'private_research'
    plan.l3_identity = l3Id
    plan.hmm_lineage = lineage
    plan.targets['1216'].current_weight = (heldShares * px) / PROD_PLAN_NAV
    plan.account_anchor.positions = [{ symbol: '1216', shares: heldShares }]
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(plan.plan_id, plan.signal_date, plan.policy_identity, 'f'.repeat(64), JSON.stringify(plan))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(plan.plan_id)

    f.cfg.position.minPositionValue = MIN_POS_VAL
    useV2PrivatePolicy(f.cfg, {
      schema_version: 'l4-distribution-v1',
      feature_schema: 'full-l3-30-all-available-signals-v3',
      model_checksum: plan.model_checksum,
      l3_identity: l3Id,
    })
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, greenTargetExposure: PROD_GREEN_E, redTargetExposure: PROD_RED_E },
      position: { ...RISK_CONFIG_FIXTURE.position, maxSingleNamePct: PROD_HARD_NAME_CAP },
    }))
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      recent_accuracy_30d: 0.6,
      computed_at: `${S}T14:40:00+08:00`,
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    f.sqls.core.exec(`
      INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'1216','Uni-President','TWSE','FOOD');
      INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${S}',30000,72,'red'),('2026-12-16',30000,72,'red');
    `)
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations(date,rank,score,stock_id,symbol,name,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,reason,watch_points,score_components,alpha_allocation)
      VALUES(?,1,85,1,'1216','Uni-President','BUY',0.85,1,1,1,'l4_plan','[]','{}',?)
    `).run(
      S,
      JSON.stringify({
        engine: 'sparse_tangent_inverse_risk',
        expected_return_owner: 'l4_distribution',
        selected: true,
        allocation_rank: 1,
        plan_id: plan.plan_id,
        hmm_lineage: lineage,
      }),
    )
    f.sqls.market.exec(`
      INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${S}',0.35,30);
      INSERT INTO screener_momentum_snapshots(date,candidate_count,pct_oversold,percentile_rank,zone,pool_definition)
        VALUES('${S}',600,0.1,0.5,'GREEN','screener-v2.final-candidates.v1');
      INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
        VALUES('${S}','market-regime-factor-packet-v1',72,'red','[]','{}','{}','{}','{}','{}','${S}T14:00:00Z');
      INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume)
        VALUES(1,'${S}',${px},${px},${px},${px},${px},20000000);
    `)
    f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)')
      .run(l3Id.artifact_id, l3Id.cohort_id, l3Id.payload_checksum, l3Id.base_artifact_set_checksum)

    f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['1216'], lot_type: 'odd_lot' })
      if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
      if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
      return new Response('ok', { status: 200 })
    }

    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    const snap = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, T))).result
    assert.equal(snap.meta?.status, 'ready', JSON.stringify(snap))
    assert.ok(snap.pendingBuys.some(p => p.symbol === '1216'), `expected 1216 kept in pendingBuys, got ${JSON.stringify(snap.pendingBuys)}`)
  } finally {
    f.close()
  }
})

test('SPEC §5-3 + T2: real runIntradayCheck replay of 12/18 10:16 tick clears below_min, records plan_min_floor=1 & nav_at_decision, and tops up to 388 odd-lot shares', async () => {
  async function replay1218Tick(liveNav: number) {
    const S = '2026-12-17'
    const T = '2026-12-18'
    const f = l4NativeFixture()
    const ask = PROD_1216_ASK
    const cash = liveNav - PROD_INVESTED
    try {
      f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
      f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
      f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
      f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'false'
      f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
      f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
      f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(cash, cash)
      f.sqls.paper.prepare(
        "INSERT INTO paper_positions(account_id,symbol,shares,avg_cost,entry_date,entry_price) VALUES(1,'2412',1,?,?,'64891')",
      ).run(PROD_INVESTED, '2026-12-10')
      f.sqls.paper.prepare(
        "INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,?,?,0,0)",
      ).run(S, PROD_PLAN_NAV - PROD_INVESTED, PROD_INVESTED, PROD_PLAN_NAV)

      const l3Id = {
        artifact_id: 'l3-fixture-741',
        cohort_id: 'cohort-741',
        payload_checksum: 'd'.repeat(64),
        base_artifact_set_checksum: 'e'.repeat(64),
      }
      const plan = make1218Plan()
      plan.execution_scope = 'private_research'
      plan.l3_identity = l3Id
      plan.execution_review = await sealDailyReview({
        plan,
        tradeDate: T,
        contextHash: 'f'.repeat(64),
        nowMs: Date.parse(`${T}T08:30:00+08:00`),
        restrictions: [],
      })

      f.cfg.position.minPositionValue = MIN_POS_VAL
      f.cfg.position.dailyBuyLimit = PROD_DAILY_REMAINING
      f.cfg.position.minCashToTrade = 100
      f.cfg.position.fillSlippageTicks = 0
      f.cfg.position.maxPositions = 5
      f.cfg.position.maxPctOfCash = 1
      f.cfg.fees.commission = PROD_FEE_RATE
      f.cfg.fees.minCommission = PROD_MIN_COMM
      useV2PrivatePolicy(f.cfg, {
        schema_version: 'l4-distribution-v1',
        feature_schema: 'full-l3-30-all-available-signals-v3',
        model_checksum: plan.model_checksum,
        l3_identity: l3Id,
      })
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
      f.kvs.set('trading:risk_config', JSON.stringify({
        ...RISK_CONFIG_FIXTURE,
        portfolio: {
          ...RISK_CONFIG_FIXTURE.portfolio,
          greenTargetExposure: PROD_GREEN_E,
          redTargetExposure: PROD_RED_E,
        },
        position: {
          ...RISK_CONFIG_FIXTURE.position,
          maxSingleNamePct: PROD_HARD_NAME_CAP,
          correlationThreshold: 0.99,
        },
        order: {
          ...RISK_CONFIG_FIXTURE.order,
          maxOrderValuePct: 1,
          maxSingleOrderValue: 10_000_000,
        },
      }))
      f.kvs.set('ml:adaptive_params', JSON.stringify({
        ...DEFAULT_ADAPTIVE_PARAMS,
        recent_accuracy_30d: 0.6,
        computed_at: `${S}T14:40:00+08:00`,
        provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
      }))
      const regimeState = buildMarketRegimeState({
        label: 'bear_market',
        runDate: S,
        computedAt: `${S}T14:00:00Z`,
      })
      const riskQ = fixtureQuality(S, 72, 30000, 30000)
      f.sqls.core.prepare('INSERT OR REPLACE INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)')
        .run(S, riskQ.schema_version, riskQ.status, 72, 72, riskQ.json, riskQ.checksum, `${S}T14:00:00Z`)
      ;(regimeState.regime_evidence as any).hmm_provenance = fixtureProvenance(S, riskQ.checksum)
      f.kvs.set('market_regime_state', JSON.stringify(regimeState))
      plan.hmm_lineage = hmmLineage(regimeState) ?? undefined
      f.sqls.core.exec(`
        INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'1216','Uni-President','TWSE','FOOD'),(2,'2412','Chunghwa','TWSE','TELECOM');
        INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${S}',30000,72,'red'),('2026-12-16',30000,72,'red');
      `)
      f.sqls.market.exec(`
        INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${S}',0.35,30);
        INSERT INTO screener_momentum_snapshots(date,candidate_count,pct_oversold,percentile_rank,zone,pool_definition)
          VALUES('${S}',600,0.1,0.5,'GREEN','screener-v2.final-candidates.v1');
        INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
          VALUES('${S}','market-regime-factor-packet-v1',72,'red','[]','{}','{}','{}','{}','{}','${S}T14:00:00Z');
        INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume)
          VALUES(1,'${S}',76.5,77.5,76.0,77.0,77.0,20000000),(2,'${S}',${PROD_INVESTED},${PROD_INVESTED},${PROD_INVESTED},${PROD_INVESTED},${PROD_INVESTED},1000000);
      `)
      f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
      f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)')
        .run(l3Id.artifact_id, l3Id.cohort_id, l3Id.payload_checksum, l3Id.base_artifact_set_checksum)

      const at = (clock: string) => Date.parse(`${T}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
      f.ports.nowMs = at('10:16:20')
      f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
        .run(plan.plan_id, plan.signal_date, plan.policy_identity, 'f'.repeat(64), JSON.stringify(plan))
      f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(plan.plan_id)
      await persistDailyReview(f.env.PAPER_DB, plan, plan.execution_review, plan.execution_review.finalizedAtMs)
      // Latch a valid second-breakout entry authorization active at 10:16:20 TW (triggered at 10:15, valid until 10:45).
      const openMs = at('09:00')
      const swingBars = Array.from({ length: 15 }, (_, n) => n < 14 ? 76.5 : ask).flatMap((close, n) =>
        Array.from({ length: 5 }, (_, i) => ({ startMs: openMs + (n * 5 + i) * 60_000, open: close, high: close, low: close, close, volume: 100 })),
      )
      const swingSignal: any = {
        tradeDate: T,
        nowMs: at('10:15'),
        label: 'start',
        bars: swingBars,
        benchmarkBars: swingBars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
        previousClose: 76.5,
        benchmarkPreviousClose: 100,
        previousSession: S,
        benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({
          date: new Date(Date.parse(`${S}T00:00:00Z`) - (59 - i) * 86_400_000).toISOString().slice(0, 10),
          close: i === 59 ? 100 : 98,
        })),
        quote: { price: ask, observedAtMs: at('10:15') },
        limitUp: 84.1,
        maxBuyPrice: 79.0,
        boughtToday: false,
        alreadyHeld: false,
        planReady: true,
        candidateAllowed: true,
      }
      const latched = authorizeSecondBreakout(swingSignal, assessSecondBreakout(swingSignal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
      assert.ok(latched.authorization, 'precondition: swing authorization active at 10:16')
      await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, T, '1216', latched))

      // Opening range bars 09:00..09:15 (OR high = 77.2, low = 76.5), then breakout at 10:16 (last/ask = 77.4).
      const orBars = Array.from({ length: 16 }, (_, i) => ({
        ts: `${T}T09:${String(i).padStart(2, '0')}:00+08:00`,
        open: 76.8,
        high: 77.2,
        low: 76.5,
        close: 77.0,
        volume: 500,
      }))
      f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        const nowIso = new Date(f.ports.nowMs).toISOString()
        const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
        const makeBook = (sym: string, px: number, isOdd: boolean) => ({
          symbol: sym,
          status: 'ok',
          source_time: nowIso,
          received_at: nowIso,
          confirmed_at: nowIso,
          quote_age_ms: 0,
          source_age_ms: 0,
          lot_type: isOdd ? 'odd_lot' : 'board_lot',
          volume_unit: isOdd ? 'shares' : 'lots',
          last: px,
          price: px,
          open: sym === '1216' ? 76.8 : px,
          high: sym === '1216' ? 77.5 : px,
          low: sym === '1216' ? 76.5 : px,
          reference_price: sym === '1216' ? 77.0 : px,
          total_volume: 100_000,
          bid: sym === '1216' ? 77.3 : px,
          ask: px,
          bid_prices: [px - 0.1, px - 0.2, px - 0.3, px - 0.4, px - 0.5],
          ask_prices: [px, px + 0.1, px + 0.2, px + 0.3, px + 0.4],
          bid_volume: isOdd ? 5000 : 100,
          ask_volume: isOdd ? 5000 : 100,
          bid_volumes: Array(5).fill(isOdd ? 5000 : 100),
          ask_volumes: Array(5).fill(isOdd ? 5000 : 100),
        })
        if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['1216'], lot_type: 'odd_lot' })
        if (url.includes('/bars') || url.includes('kbars')) {
          return Response.json({
            symbol: '1216',
            bars: [...orBars, { ts: `${T}T10:16:00+08:00`, open: 77.2, high: 77.4, low: 77.2, close: 77.4, volume: 600 }],
            stream_continuity: { subscribed_at: `${T}T08:55:00+08:00`, complete: true },
          })
        }
        if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
          return Response.json({
            data: {
              '1216': makeBook('1216', ask, odd),
              '2412': makeBook('2412', PROD_INVESTED, false),
            },
          })
        }
        if (url.includes('/orderbook/1216') || url.includes('/snapshot/1216')) {
          return Response.json({ data: makeBook('1216', ask, odd) })
        }
        if (url.includes('/orderbook/2412') || url.includes('/snapshot/2412')) {
          return Response.json({ data: makeBook('2412', PROD_INVESTED, false) })
        }
        if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
        if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
        if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
        return new Response(`unexpected_url:${url}`, { status: 503 })
      }

      const pending: PendingBuy = {
        symbol: '1216',
        name: 'Uni-President',
        signal: 'BUY',
        confidence: 0.85,
        ml_entry_price: ask,
        ml_stop_loss: 73.5,
        ml_target1: 82.0,
        ml_target2: 86.0,
        reason: 'l4_plan',
        watch_points: [`l4_plan:${plan.plan_id}`],
        debate_verdict: 'approve',
        risk_pct: 0.05,
        kelly_pct: null,
      }
      await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
        tradeDate: T,
        sourceRecoDate: S,
        status: 'ready',
        pendingBuys: [pending],
      }))

      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))

      const events = f.sqls.paper.prepare(
        "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE symbol='1216' ORDER BY id",
      ).all() as Array<{ symbol: string; status: string; reason: string; detail_json: string }>
      const orders = f.sqls.paper.prepare(
        "SELECT symbol, side, shares, price, total_cost FROM paper_orders WHERE symbol='1216' AND side='buy'",
      ).all() as Array<{ symbol: string; side: string; shares: number; price: number; total_cost: number }>
      return { events, orders }
    } finally {
      f.close()
    }
  }

  // 1) Live NAV=951,165 (< plan NAV 951,416.33): NO allocator_budget_below_min; plan_min_floor=1; top-up buys 388 shares.
  const tickLow = await replay1218Tick(PROD_LIVE_NAV_1016)
  const belowMinEvents = tickLow.events.filter(e => e.reason === 'allocator_budget_below_min')
  assert.equal(belowMinEvents.length, 0, JSON.stringify(tickLow.events))
  const allocEvent = tickLow.events.find(e => e.reason === 'l4_target_reconciliation')
  assert.ok(allocEvent, `expected l4_target_reconciliation event, got ${JSON.stringify(tickLow.events)}`)
  assert.match(allocEvent.detail_json, /target=30000/)
  assert.match(allocEvent.detail_json, /budget=30000/)
  assert.match(allocEvent.detail_json, /plan_min_floor=1/)
  assert.match(allocEvent.detail_json, /nav_at_decision=951416\.33/)
  assert.equal(tickLow.orders.length, 1, `expected 1 buy order created, events=${JSON.stringify(tickLow.events)}`)
  assert.equal(tickLow.orders[0].shares, 388)
  assert.equal(tickLow.orders[0].price, PROD_1216_ASK)
  assert.ok(tickLow.orders[0].shares * tickLow.orders[0].price >= MIN_POS_VAL)

  // 2) Live NAV=951,516 (> plan NAV 951,416.33): plan_min_floor=0, nav_at_decision=951416.33, target=30003.
  const tickHigh = await replay1218Tick(PROD_LIVE_NAV_ABOVE)
  const allocHigh = tickHigh.events.find(e => e.reason === 'l4_target_reconciliation')
  assert.ok(allocHigh, `expected l4_target_reconciliation event, got ${JSON.stringify(tickHigh.events)}`)
  assert.match(allocHigh.detail_json, /target=30003/)
  assert.match(allocHigh.detail_json, /plan_min_floor=0/)
  assert.match(allocHigh.detail_json, /nav_at_decision=951416\.33/)
  assert.equal(tickHigh.orders.length, 1)
  assert.equal(tickHigh.orders[0].shares, 388)
})

test('SPEC v1.2: real checkL4RotationGate E2E prepares 388 shares (30,031.2 gross) for 12/18 1216 under live NAV drift', async () => {
  const S = '2026-12-17'
  const T = '2026-12-18'
  const f = l4NativeFixture()
  try {
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(PROD_CASH, PROD_CASH)
    f.cfg.position.minPositionValue = MIN_POS_VAL
    f.cfg.position.dailyBuyLimit = PROD_DAILY_REMAINING
    f.cfg.position.maxPositions = 5
    f.cfg.fees.commission = PROD_FEE_RATE
    f.cfg.fees.minCommission = PROD_MIN_COMM
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, greenTargetExposure: PROD_GREEN_E, redTargetExposure: PROD_RED_E },
      position: { ...RISK_CONFIG_FIXTURE.position, maxSingleNamePct: PROD_HARD_NAME_CAP, correlationThreshold: 0.99 },
      order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValuePct: 1, maxSingleOrderValue: 10_000_000 },
    }))
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'1216','Uni-President','TWSE','FOOD'),(2,'2412','Chunghwa','TWSE','TELECOM')")
    f.sqls.market.exec(
      `INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume)
       VALUES(1,'${S}',76.5,77.5,76.0,77.0,77.0,20000000),(2,'${S}',64.8,65.0,64.5,64.89,64.89,10000000)`,
    )

    const plan = make1218Plan({
      sealedExecution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: {
          '2412': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            credits: [{ symbol: '1216', credit_start: 0, credit_end: MIN_POS_VAL }],
          },
        },
      },
    })
    plan.execution_review = await sealDailyReview({
      plan,
      tradeDate: T,
      contextHash: 'f'.repeat(64),
      nowMs: Date.parse(`${T}T08:30:00+08:00`),
      restrictions: [],
    })

    // Set clock at 09:20 TW (inside swing entry window) and latch a valid second breakout authorization for 1216.
    const at = (clock: string) => Date.parse(`${T}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
    f.ports.nowMs = at('09:20')
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(plan.plan_id, plan.signal_date, plan.policy_identity, 'f'.repeat(64), JSON.stringify(plan))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(plan.plan_id)
    await persistDailyReview(f.env.PAPER_DB, plan, plan.execution_review, plan.execution_review.finalizedAtMs)
    const openMs = at('09:00')
    const bars = [76.5, 76.5, 76.5, PROD_1216_ASK].flatMap((close, n) =>
      Array.from({ length: 5 }, (_, i) => ({ startMs: openMs + (n * 5 + i) * 60_000, open: close, high: close, low: close, close, volume: 100 })),
    )
    const signal: any = {
      tradeDate: T,
      nowMs: at('09:20'),
      label: 'start',
      bars,
      benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: 76.5,
      benchmarkPreviousClose: 100,
      previousSession: S,
      benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({
        date: new Date(Date.parse(`${S}T00:00:00Z`) - (59 - i) * 86_400_000).toISOString().slice(0, 10),
        close: i === 59 ? 100 : 98,
      })),
      quote: { price: PROD_1216_ASK, observedAtMs: at('09:20') },
      limitUp: 84.1,
      maxBuyPrice: 79.0,
      boughtToday: false,
      alreadyHeld: false,
      planReady: true,
      candidateAllowed: true,
    }
    const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
    assert.ok(saved.authorization, 'precondition: second breakout must authorize 1216')
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, T, '1216', saved))
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const nowIso = new Date(f.ports.nowMs).toISOString()
      const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
      const quote = {
        symbol: '1216',
        status: 'ok',
        source_time: nowIso,
        received_at: nowIso,
        confirmed_at: nowIso,
        quote_age_ms: 0,
        source_age_ms: 0,
        lot_type: odd ? 'odd_lot' : 'board_lot',
        volume_unit: odd ? 'shares' : 'lots',
        last: PROD_1216_ASK,
        price: PROD_1216_ASK,
        open: 77.0,
        high: PROD_1216_ASK,
        low: 76.9,
        reference_price: 77.0,
        total_volume: 50_000,
        bid: 77.3,
        ask: PROD_1216_ASK,
        bid_prices: [77.3, 77.2, 77.1, 77.0, 76.9],
        ask_prices: [PROD_1216_ASK, 77.5, 77.6, 77.7, 77.8],
        bid_volume: odd ? 5000 : 100,
        ask_volume: odd ? 5000 : 100,
        bid_volumes: Array(5).fill(odd ? 5000 : 100),
        ask_volumes: Array(5).fill(odd ? 5000 : 100),
      }
      if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '1216': quote } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
      if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
      return new Response(`unexpected_url:${url}`, { status: 503 })
    }

    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: T,
      sourceRecoDate: S,
      status: 'ready',
      pendingBuys: [{
        symbol: '1216',
        name: 'Uni-President',
        signal: 'BUY',
        confidence: 0.9,
        ml_entry_price: PROD_1216_ASK,
        ml_stop_loss: 73.5,
        ml_target1: 82.0,
        ml_target2: 86.0,
        reason: 'l4_plan',
        watch_points: [`l4_plan:${plan.plan_id}`],
        debate_verdict: 'approve',
        risk_pct: 0.05,
        kelly_pct: null,
      }],
    }))

    // Pre-sale nav slightly above 951,165 so post-sale nav = nav - exitCommission - exitTax < plan.nav_at_decision (951,416.33).
    const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan,
      symbol: '2412',
      reduceShares: 1000,
      positions: [{ symbol: '2412', shares: 1000, entry_date: '2026-12-10' }],
      prices: new Map([['2412', 64.89], ['1216', PROD_1216_ASK]]),
      nav: PROD_LIVE_NAV_1016,
      cfg: f.cfg,
      risk: {
        halt: false,
        maxPositionPct: PROD_HARD_NAME_CAP,
        buyConfThreshold: 0.5,
        sellConfThreshold: 0.5,
        targetExposurePct: PROD_RED_E,
        newBuyNameScale: 1,
      },
    }))).result

    assert.equal(gate.satisfied, true, JSON.stringify(gate))
    assert.equal(gate.coverage, 1)
    assert.equal(gate.evidence?.['1216']?.skip_stage, null)
    // Exact parity with paperEntryTasks.ts: 388 odd-lot shares @ 77.4 = 30,031.2 gross!
    assert.ok(
      Math.abs((gate.evidence?.['1216']?.preparedGross ?? 0) - 388 * PROD_1216_ASK) < 1e-6,
      `expected preparedGross=30031.2 (388 * 77.4), got ${gate.evidence?.['1216']?.preparedGross}`,
    )
  } finally {
    f.close()
  }
})

test('SPEC v1.2 parity matrix: l4RotationGate replacement sizing matches paperEntryTasks sizing across E x P7 x OPB x NAV x whole/odd-lot prices', () => {
  const navs = [950_965, PROD_LIVE_NAV_1016, PROD_PLAN_NAV, PROD_LIVE_NAV_ABOVE]
  const exposures = [0, 0.03, 0.1, 0.2, 0.45, 0.95]
  const p7Scales = [0.3, 0.5, 1]
  const opbCaps = [0.08, 0.2, 0.5]
  const prices = [20, 20.05, 29.5, 30.01, 30.05, 75, PROD_1216_ASK, 1500]

  let checked = 0
  let floorMatchedCount = 0
  for (const nav of navs) {
    for (const riskE of exposures) {
      for (const p7 of p7Scales) {
        for (const opbCap of opbCaps) {
          const plan = make1218Plan({ exposureCap: opbCap })
          for (const askPrice of prices) {
            const holdings = [{ symbol: '2412', shares: 1, avgCost: PROD_INVESTED, lastPrice: PROD_INVESTED }]
            const entry = paperEntryExecutableShares({
              plan,
              symbol: '1216',
              holdings,
              nav,
              cash: PROD_CASH,
              dailyRemaining: PROD_DAILY_REMAINING,
              riskExposureCap: riskE,
              configuredSingleNameCap: PROD_HARD_NAME_CAP,
              greenTargetExposure: PROD_GREEN_E,
              halt: riskE === 0,
              newBuyNameScale: p7,
              minPositionValue: MIN_POS_VAL,
              askPrice,
            })
            const gate = simulateL4RotationReplacementSizing({
              plan,
              targetWeight: plan.targets['1216'].weight,
              nav,
              afterValue: PROD_INVESTED,
              availableCash: PROD_CASH,
              dailyBuyLimit: PROD_DAILY_REMAINING,
              dailySpent: 0,
              groupBudget: [],
              heldShares: 0,
              lastPrice: askPrice,
              askPrice,
              configuredSingleNameCap: PROD_HARD_NAME_CAP,
              greenTargetExposure: PROD_GREEN_E,
              targetExposurePct: riskE,
              halt: riskE === 0,
              newBuyNameScale: p7,
              minPositionValue: MIN_POS_VAL,
              commissionRate: PROD_FEE_RATE,
              minCommission: PROD_MIN_COMM,
            })

            assert.equal(
              gate.executableShares,
              entry.shares,
              `share mismatch at nav=${nav} E=${riskE} p7=${p7} opb=${opbCap} px=${askPrice}: gate=${gate.executableShares} vs entry=${entry.shares}`,
            )
            if (entry.shares > 0) {
              assert.equal(
                gate.lotType === 'odd_lot',
                entry.isOddLot,
                `lotType mismatch at nav=${nav} E=${riskE} p7=${p7} opb=${opbCap} px=${askPrice}: gate=${gate.lotType} vs entry.isOddLot=${entry.isOddLot}`,
              )
              if (nav < PROD_PLAN_NAV) floorMatchedCount++
            }
            checked++
          }
        }
      }
    }
  }
  assert.ok(checked === navs.length * exposures.length * p7Scales.length * opbCaps.length * prices.length)
  assert.ok(floorMatchedCount > 0, 'expected non-zero floored parity matches under NAV < nav_at_decision')
})
