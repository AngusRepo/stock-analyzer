import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import test from 'node:test'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { readDomainSchema } from './domainSchemaReplay.testSupport'
import { hmmLineage } from './hmmLifecycle'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { l4TargetExecutionDecision, storeL4PortfolioPlan, validateL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { flushL4Replans } from './l4Replan'
import { checkL4RotationGate, pooledRotationAllocation } from './l4RotationGate'
import {
  correlationHoldingSymbolsForRotationGate,
  evaluateCorrelatedFullExitTrigger,
  isPeerBoundFullExitForBuy,
  isPeerScheduledFullExit,
} from './l4CorrelatedExitGuard'
import { buildMarketRegimeState } from './marketRegimeState'
import { persistDailyReview, sealDailyReview } from './paperDailyPlan'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import {
  formatL4HardVetoReason,
  isCorrelationWaitingForPairedExit,
  runIntradayCheck,
} from './paperEntryTasks'
import { withPaperExecutionScope } from './paperExecutionScope'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { projectPendingPlan } from './pendingBuyDisplayContext'
import { replacePendingBuyState } from './pendingBuyStore'
import { assessPositionCorrelation, type PositionPriceRow } from './positionRiskDistribution'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

function stableJson(value: any): string {
  if (Array.isArray(value)) return '[' + value.map(stableJson).join(',') + ']'
  if (value !== null && typeof value === 'object') {
    return '{' + Object.keys(value).sort().map((k) => JSON.stringify(k) + ':' + stableJson(value[k])).join(',') + '}'
  }
  return JSON.stringify(value)
}

function makeSignedPlan(unsigned: Record<string, any>): {
  plan: L4PortfolioPlan
  canonical_payload: string
  allocation_snapshot_id: string
} {
  const canonical_payload = stableJson(unsigned)
  const plan_id = createHash('sha256').update(canonical_payload).digest('hex')
  const plan = { ...unsigned, plan_id } as unknown as L4PortfolioPlan
  return { plan, canonical_payload, allocation_snapshot_id: 'f'.repeat(64) }
}

function makeCorrelatedSeries(
  symbols: string[],
  dates: string[],
  baseReturns: number[],
  multipliers: Record<string, number>,
): PositionPriceRow[] {
  const rows: PositionPriceRow[] = []
  for (const symbol of symbols) {
    let close = 100
    const mult = multipliers[symbol] ?? 1
    rows.push({ symbol, date: dates[0], close })
    for (let i = 1; i < dates.length; i += 1) {
      close *= 1 + baseReturns[i - 1] * mult
      rows.push({ symbol, date: dates[i], close })
    }
  }
  return rows
}

function build1223Dates(count = 65): string[] {
  const dates: string[] = []
  for (let ms = Date.parse('2026-12-22T00:00:00Z'); dates.length < count; ms -= 86_400_000) {
    const day = new Date(ms).getUTCDay()
    if (day !== 0 && day !== 6) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  return dates
}

const BASE_RETURNS = Array.from({ length: 64 }, (_, i) => (
  i % 5 === 0 ? 0.018 : i % 3 === 0 ? -0.012 : i % 2 === 0 ? 0.006 : -0.003
))

function make1223Plan(opts: {
  bind2412To: '3045' | '2880'
  target2412?: number
  target3045?: number
  nav?: number
  shares2412?: number
  cash?: number
  l3?: { artifact_id: string; cohort_id: string; payload_checksum: string; base_artifact_set_checksum: string }
  modelChecksum?: string
  policyIdentity?: string
}) {
  const nav = opts.nav ?? 952_130
  const target2412 = opts.target2412 ?? 0
  const target3045 = opts.target3045 ?? 0.1789
  const shares2412 = opts.shares2412 ?? 300
  const cash = opts.cash ?? 800_000
  const creditEnd = Math.max(1000, Math.round((0.0366 - target2412) * nav * 0.99))
  const exitRules: Record<string, any> = {}
  if (target2412 < 0.0366) {
    exitRules['2412'] = {
      mode: 'selected_ready_or_filled',
      reason: 'positive_incumbent_conditional_rotation',
      expiry: 'retain_until_next_seal',
      release: 'proportional_v1',
      credits: [{ symbol: opts.bind2412To, credit_start: 0, credit_end: creditEnd }],
    }
  }
  const unsigned = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-22',
    parent_plan_id: null,
    model_checksum: opts.modelChecksum ?? 'c'.repeat(64),
    policy_identity: opts.policyIdentity ?? 'd'.repeat(64),
    l3_identity: opts.l3 ?? {
      artifact_id: 'l3-fixture',
      cohort_id: 'cohort-fixture',
      payload_checksum: 'a'.repeat(64),
      base_artifact_set_checksum: 'b'.repeat(64),
    },
    nav_at_decision: nav,
    account_anchor: {
      order_watermark: 0,
      cash,
      positions: shares2412 > 0 ? [{ symbol: '2412', shares: shares2412 }] : [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights: { '2412': target2412, '2880': 0.10, '3045': target3045 },
    targets: {
      '2412': { weight: target2412, current_weight: 0.0366, locked: false, expected_return_gross: 0.004 },
      '2880': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.030 },
      '3045': { weight: target3045, current_weight: 0, locked: false, expected_return_gross: 0.022 },
    },
    constraints: {
      exposure_cap: 0.80,
      name_cap: 0.25,
      min_weight: 0.03,
      max_positions: 5,
      excluded_pairs: target2412 === 0 ? [['2412', '3045']] : [],
    },
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: exitRules,
    },
    proof: {
      within_tolerance: true,
      preselection: false,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: 3,
    },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  return makeSignedPlan(unsigned)
}

test('Part B + D3 + D1 helpers: waiting allows unconditional/selected_ready_or_filled at target=0, blocks retain_until_next_seal & target>0; D1 gate excludes only bound peers for correlation', async () => {
  const { plan: fixedPlan } = make1223Plan({ bind2412To: '3045', target2412: 0 })
  const reviewFixed = await sealDailyReview({
    plan: fixedPlan,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T08:40:00+08:00'),
    restrictions: [],
  })
  const activeFixed: L4PortfolioPlan = { ...fixedPlan, execution_review: reviewFixed }

  // 1. 2412 target=0 and selected_ready_or_filled (bound to 3045) -> defer (waiting exit).
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: activeFixed,
  }), true)

  // 2. D3: 2412 target=0 and selected_ready_or_filled bound to ANOTHER leg (2880) -> also defer (waiting exit)!
  const { plan: otherLegPlan } = make1223Plan({ bind2412To: '2880', target2412: 0 })
  const reviewOtherLeg = await sealDailyReview({
    plan: otherLegPlan,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T08:40:00+08:00'),
    restrictions: [],
  })
  const activeOtherLeg: L4PortfolioPlan = { ...otherLegPlan, execution_review: reviewOtherLeg }
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: activeOtherLeg,
  }), true, 'D3: selected_ready_or_filled bound to another leg is scheduled to exit today -> wait')
  // D1 bound-peer predicate MUST stay false when bound to 2880 (only excludes peers bound to SAME buy leg!).
  assert.equal(isPeerBoundFullExitForBuy(activeOtherLeg, '2412', '3045'), false)
  assert.equal(isPeerBoundFullExitForBuy(activeFixed, '2412', '3045'), true)

  // 3. D3: 2412 target=0 and unconditional -> defer (waiting exit)!
  const unconditionalPlan: L4PortfolioPlan = {
    ...activeFixed,
    sealed_execution: {
      ...activeFixed.sealed_execution!,
      exit_rules: {
        '2412': { mode: 'unconditional', reason: 'ehat_nonpositive' },
      },
    },
  }
  assert.equal(isPeerScheduledFullExit(unconditionalPlan, '2412'), true)
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: unconditionalPlan,
  }), true, 'D3: unconditional target=0 peer will exit today -> wait')
  // Unconditional peer is NOT excluded by D1 correlation-gate helper (it exits on its own).
  assert.equal(isPeerBoundFullExitForBuy(unconditionalPlan, '2412', '3045'), false)

  // 4. D3: 2412 target=0 and retain_until_next_seal -> permanent block (false)!
  const retainPlan: L4PortfolioPlan = {
    ...activeFixed,
    sealed_execution: {
      ...activeFixed.sealed_execution!,
      exit_rules: {
        '2412': {
          mode: 'retain_until_next_seal',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          credits: [],
        },
      },
    },
  }
  assert.equal(isPeerScheduledFullExit(retainPlan, '2412'), false)
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: retainPlan,
  }), false, 'D3: retain_until_next_seal will NOT exit today -> permanent block')

  // 5. SPEC §4.3 & §4.7: Counterparty target > 0 (even if exit_rule points at 3045) -> MUST NOT defer!
  const { plan: partialTrimPlan } = make1223Plan({ bind2412To: '3045', target2412: 0.03 })
  const reviewTrim = await sealDailyReview({
    plan: partialTrimPlan,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T08:40:00+08:00'),
    restrictions: [],
  })
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: { ...partialTrimPlan, execution_review: reviewTrim },
  }), false)

  // 6. Multi-peer: 2412 qualifies, 4904 missing / target > 0 -> MUST NOT defer!
  const multiDates = build1223Dates(40)
  const priceRows = makeCorrelatedSeries(['3045', '2412', '4904'], multiDates, BASE_RETURNS.slice(0, 39), {
    '3045': 1.0,
    '2412': 0.96,
    '4904': 0.92,
  })
  const corr = assessPositionCorrelation({
    candidateSymbol: '3045',
    holdingSymbols: ['2412', '4904'],
    priceRows,
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(corr.status, 'blocked')
  assert.deepEqual(corr.blocking_peers.map((p) => p.symbol).sort(), ['2412', '4904'])
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: corr.blocking_peers,
    plan: activeFixed,
  }), false, 'missing/non-zero second blocking peer must keep permanent block')

  // 7. Multi-peer when ALL peers have target=0 AND bound to 3045 -> defer (true) AND D1 gate excludes 4904!
  const multiPlan: L4PortfolioPlan = {
    ...activeFixed,
    weights: { ...activeFixed.weights, '4904': 0 },
    targets: { ...activeFixed.targets, '4904': { weight: 0, current_weight: 0.05, locked: false, expected_return_gross: 0.003 } },
    execution_review: {
      ...activeFixed.execution_review!,
      weights: { ...activeFixed.execution_review!.weights, '4904': 0 },
      reasons: { ...activeFixed.execution_review!.reasons, '4904': [] },
    },
    sealed_execution: {
      ...activeFixed.sealed_execution!,
      exit_rules: {
        ...activeFixed.sealed_execution!.exit_rules,
        '4904': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '3045', credit_start: 35_000, credit_end: 70_000 }],
        },
      },
    },
  }
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: corr.blocking_peers,
    plan: multiPlan,
  }), true)
  assert.deepEqual(
    correlationHoldingSymbolsForRotationGate({
      plan: multiPlan,
      replacementSymbol: '3045',
      afterHoldingSymbols: ['4904', '2880'],
    }),
    ['2880'],
    'D1 gate helper excludes bound target-0 peer 4904 while keeping non-exiting peer 2880',
  )

  // 8. Empty blockingPeers (e.g. fail-closed invalid overlap) -> false.
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [],
    plan: activeFixed,
  }), false)
})

test('Part C Worker: formatL4HardVetoReason, l4TargetExecutionDecision, completeCappedL4Entry preservation, and projectPendingPlan', async () => {
  assert.equal(
    formatL4HardVetoReason('position_correlation_cap', JSON.stringify({
      status: 'blocked',
      max_correlation_peer: '2412',
      max_positive_correlation: 0.7033,
      threshold: 0.7,
    })),
    'position_correlation_cap:2412:0.7033',
  )
  assert.equal(
    formatL4HardVetoReason('position_sector_cap', 'sector=半導體;holdings=2;cap=2'),
    'position_sector_cap:半導體:2/2',
  )
  assert.equal(formatL4HardVetoReason('position_correlation_cap', null), 'position_correlation_cap')
  assert.equal(formatL4HardVetoReason('position_sector_cap', null), 'position_sector_cap')

  const { plan } = make1223Plan({ bind2412To: '2880', target2412: 0, target3045: 0.1789 })
  const rev0 = await sealDailyReview({
    plan,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T08:40:00+08:00'),
    restrictions: [],
  })
  const rev1 = await sealDailyReview({
    plan,
    previous: rev0,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T09:51:12+08:00'),
    restrictions: [{ symbol: '3045', maxWeight: 0, reason: 'position_correlation_cap:2412:0.7033' }],
  })
  const planRev0: L4PortfolioPlan = { ...plan, execution_review: rev0 }
  const planRev1: L4PortfolioPlan = { ...plan, execution_review: rev1 }

  // 1. Daily review zeroed 3045 (original 0.1789 -> today 0): MUST return l4_target_zeroed_by_daily_review!
  const decZeroed = l4TargetExecutionDecision({
    plan: planRev1,
    symbol: '3045',
    holdings: [],
    nav: 952_130,
    cash: 500_000,
    dailyRemaining: 500_000,
    riskExposureCap: 0.8,
    nameCap: 0.25,
    maxPositions: 5,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
  })
  assert.equal(decZeroed.action, 'skip')
  assert.equal(decZeroed.reason, 'l4_target_zeroed_by_daily_review')

  // 2. Truly insufficient cash (3045 NOT zeroed in rev0) -> STILL returns l4_target_met_or_cash_reserved!
  const decNoCash = l4TargetExecutionDecision({
    plan: planRev0,
    symbol: '3045',
    holdings: [],
    nav: 952_130,
    cash: 0,
    dailyRemaining: 500_000,
    riskExposureCap: 0.8,
    nameCap: 0.25,
    maxPositions: 5,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
  })
  assert.equal(decNoCash.action, 'skip')
  assert.equal(decNoCash.reason, 'l4_target_met_or_cash_reserved')

  // 3. Truly filled to target (no execution_review, already holding >= targetValue) -> STILL returns l4_target_met_or_cash_reserved!
  const decFilled = l4TargetExecutionDecision({
    plan,
    symbol: '3045',
    holdings: [{ symbol: '3045', shares: 2000, avgCost: 112, lastPrice: 112 }],
    nav: 952_130,
    cash: 500_000,
    dailyRemaining: 500_000,
    riskExposureCap: 0.8,
    nameCap: 0.25,
    maxPositions: 5,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
  })
  assert.equal(decFilled.action, 'skip')
  assert.equal(decFilled.reason, 'l4_target_met_or_cash_reserved')

  // 4. Partial-fill continuation when dailyRemaining=0 -> STILL returns l4_target_met_or_cash_reserved (preserves completeCappedL4Entry!).
  const auth = {
    schema: 'l4-entry-authorization-v1' as const,
    id: `${plan.plan_id}:${rev0.checksum}:2026-12-23:3045`,
    planId: plan.plan_id,
    review: rev0.checksum,
    tradeDate: '2026-12-23',
    symbol: '3045',
    requestedShares: 1500,
    maxPrice: 113,
    grossBudget: 170_336,
    expiresAtMs: Date.parse('2026-12-23T13:20:00+08:00'),
  }
  const f = l4NativeFixture()
  f.ports.nowMs = Date.parse('2026-12-23T10:00:00+08:00')
  try {
    const decPartialCapped = (await withPaperExecutionScope(f.ports, async () => l4TargetExecutionDecision({
      plan: planRev0,
      symbol: '3045',
      holdings: [{ symbol: '3045', shares: 1000, avgCost: 112, lastPrice: 112 }],
      nav: 952_130,
      cash: 500_000,
      dailyRemaining: 0,
      riskExposureCap: 0.8,
      nameCap: 0.25,
      maxPositions: 5,
      hardVeto: false,
      feeRate: 0.001425,
      minCommission: 20,
      continuation: {
        authorization: auth,
        filledShares: 1000,
        remainingShares: 500,
        grossSpent: 112_000,
        continuationUntilMs: Date.parse('2026-12-23T13:20:00+08:00'),
      },
    }))).result
    assert.equal(decPartialCapped.action, 'skip')
    assert.equal(decPartialCapped.reason, 'l4_target_met_or_cash_reserved')
  } finally {
    f.close()
  }

  // 5. projectPendingPlan returns original weight + review reasons on rev0, rev1, and legacy execution_hard_risk_veto.
  const points = [`l4_plan:${plan.plan_id}`]
  const proj0 = projectPendingPlan(planRev0, '3045', points, '2026-12-23')!
  assert.equal(proj0.target_weight, 0.1789)
  assert.equal(proj0.original_target_weight, 0.1789)
  assert.deepEqual(proj0.review_reasons, [])
  assert.equal(proj0.review_revision, 0)

  const proj1 = projectPendingPlan(planRev1, '3045', points, '2026-12-23')!
  assert.equal(proj1.target_weight, 0)
  assert.equal(proj1.target_value, 0)
  assert.equal(proj1.original_target_weight, 0.1789)
  assert.deepEqual(proj1.review_reasons, ['position_correlation_cap:2412:0.7033'])
  assert.equal(proj1.review_revision, 1)

  const legacyRev1 = await sealDailyReview({
    plan,
    previous: rev0,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T09:51:12+08:00'),
    restrictions: [{ symbol: '3045', maxWeight: 0, reason: 'execution_hard_risk_veto' }],
  })
  const projLegacy = projectPendingPlan({ ...plan, execution_review: legacyRev1 }, '3045', points, '2026-12-23')!
  assert.equal(projLegacy.target_weight, 0)
  assert.equal(projLegacy.original_target_weight, 0.1789)
  assert.deepEqual(projLegacy.review_reasons, ['execution_hard_risk_veto'])
})

type IntradayScenarioMode =
  | 'retain_until_next_seal'
  | 'after_fix_paired_exit'
  | 'counterparty_nonzero_target'
  | 'd3_unconditional_exit'
  | 'd3_other_leg_bound'
  | 'd1_many_to_one'
  | 'd2_sell_larger_than_correlated_buy'
  | 'd2_202_shares_with_1216'
  | 'd2_many_to_1_equal_split'

async function run1223IntradayScenario(mode: IntradayScenarioMode) {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-23'
  const signalDate = '2026-12-22'
  f.ports.nowMs = Date.parse(`${tradeDate}T08:40:00+08:00`)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
  f.sqls.paper.exec(readDomainSchema('paper'))

  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  const modelChecksum = 'c'.repeat(64)
  const policyIdentity = 'd'.repeat(64)
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run(
    l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum,
  )
  const receipt = {
    schema_version: 'l4-paper-acceptance-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map((key) => [key, true])),
    model_checksum: modelChecksum,
    acceptance_mode: 'paper_experiment',
    efficacy_status: 'unproven',
    experiment_authorization: {
      approved: true,
      scope: 'paper',
      model_checksum: modelChecksum,
      source_reference: 'synthetic-test-only',
    },
  }
  useV2PrivatePolicy(f.cfg, {
    schema_version: 'l4-distribution-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    model_checksum: modelChecksum,
    l3_identity: l3,
    release: {
      scope: 'paper',
      decision: 'PASS',
      model_checksum: modelChecksum,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      validation_receipt: receipt,
      validation_receipt_checksum: 'f'.repeat(64),
    },
  })
  ;(f.cfg.l4Distribution as any).scope = 'paper'
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: `${signalDate}T14:40:00+08:00`,
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market',
    runDate: signalDate,
    computedAt: `${signalDate}T14:00:00Z`,
  })))
  f.sqls.core.exec(`INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${signalDate}',30000,10,'green'),('2026-12-21',30000,10,'green')`)
  f.sqls.market.exec(`INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${signalDate}',0.6,60)`)
  f.sqls.market.exec(`INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('${signalDate}','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','${signalDate}T14:00:00Z')`)
  f.seedRiskQuality(signalDate)

  f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'3045','台灣大','TWSE','通信網路'),(2,'2412','中華電','TWSE','通信網路'),(3,'2880','華南金','TWSE','金融保險'),(4,'0050','台灣50','TWSE','ETF'),(5,'4904','遠傳','TWSE','資訊服務'),(6,'1216','統一','TWSE','食品工業')")
  const dates = build1223Dates(62)
  const priceRows = makeCorrelatedSeries(['3045', '2412', '2880', '4904', '1216'], dates, BASE_RETURNS.slice(0, dates.length - 1), {
    '3045': 1.0,
    '2412': 0.95, // corr >= 0.70 with 3045
    '4904': 0.92, // corr >= 0.70 with 3045
    '2880': -0.8,
    '1216': -0.7,
  })
  const idBySym: Record<string, number> = { '3045': 1, '2412': 2, '2880': 3, '4904': 5, '1216': 6 }
  // Scale each symbol's entire series cleanly so its final signalDate close matches its nominal price
  // without introducing an artificial last-day return cliff that distorts 60-day Pearson correlation.
  const px2412Nominal = mode === 'd2_202_shares_with_1216' ? 450 : 120
  const targetLastClose: Record<string, number> = { '3045': 112, '2412': px2412Nominal, '4904': 90, '2880': 25, '1216': 80 }
  const rawLastClose: Record<string, number> = {}
  for (const row of priceRows) {
    if (row.date === signalDate) rawLastClose[row.symbol] = row.close
  }
  for (const row of priceRows) {
    const scale = targetLastClose[row.symbol] / (rawLastClose[row.symbol] || 100)
    const c = Math.round(row.close * scale * 10000) / 10000
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?)')
      .run(idBySym[row.symbol], row.date, c, c * 1.01, c * 0.99, c, c, 5_000_000)
    f.sqls.market.prepare("INSERT INTO canonical_market_daily(stock_id,date,close,adj_close,volume,source,lineage_json,as_of_date) VALUES(?,?,?,?,?,'finlab.price','{}',?)")
      .run(row.symbol, row.date, c, c, 5_000_000, row.date)
  }
  for (const d of dates) {
    const c0050 = d === signalDate ? 100 : 98
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(4,?,?)').run(d, c0050)
    f.sqls.market.prepare("INSERT INTO canonical_market_daily(stock_id,date,close,adj_close,volume,source,lineage_json,as_of_date) VALUES('0050',?,?,?,5000000,'finlab.price','{}',?)")
      .run(d, c0050, c0050, d)
  }

  const nav = 952_130
  const isD1 = mode === 'd1_many_to_one'
  const isD2 = mode === 'd2_sell_larger_than_correlated_buy'
  const isD2_202 = mode === 'd2_202_shares_with_1216'
  const isD2ManyTo1 = mode === 'd2_many_to_1_equal_split'
  const shares2412 = isD2 ? 950 : isD2_202 ? 202 : isD2ManyTo1 ? 500 : 300
  const shares4904 = isD1 ? 300 : isD2ManyTo1 ? 667 : 0
  const shares1216 = isD2_202 ? 400 : 0
  const posVal = shares2412 * px2412Nominal + shares4904 * 90 + shares1216 * 80
  const cash = nav - posVal

  f.sqls.paper.exec(`UPDATE paper_accounts SET cash=${cash},initial_cash=${nav} WHERE id=1`)
  f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price)
    VALUES(1,'2412','中華電',?,?,'2026-12-10',?)`).run(shares2412, px2412Nominal, px2412Nominal)
  if (shares4904 > 0) {
    f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price)
      VALUES(1,'4904','遠傳',?,90,'2026-12-10',90)`).run(shares4904)
  }
  if (shares1216 > 0) {
    f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price)
      VALUES(1,'1216','統一',?,80,'2026-12-10',80)`).run(shares1216)
  }
  f.sqls.paper.exec(`INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,'${signalDate}',${cash},${posVal},${nav},0,0)`)

  let envelope: { plan: L4PortfolioPlan; canonical_payload: string; allocation_snapshot_id: string }
  if (isD1) {
    const w2412 = (shares2412 * 120) / nav
    const w4904 = (shares4904 * 90) / nav
    const c2412 = Math.round(w2412 * nav * 0.99)
    const c4904 = Math.round(w4904 * nav * 0.99)
    envelope = makeSignedPlan({
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: signalDate,
      parent_plan_id: null,
      model_checksum: modelChecksum,
      policy_identity: policyIdentity,
      l3_identity: l3,
      nav_at_decision: nav,
      account_anchor: {
        order_watermark: 0,
        cash,
        positions: [{ symbol: '2412', shares: shares2412 }, { symbol: '4904', shares: shares4904 }],
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights: { '2412': 0, '4904': 0, '2880': 0.10, '3045': 0.1789 },
      targets: {
        '2412': { weight: 0, current_weight: w2412, locked: false, expected_return_gross: 0.004 },
        '4904': { weight: 0, current_weight: w4904, locked: false, expected_return_gross: 0.005 },
        '2880': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.030 },
        '3045': { weight: 0.1789, current_weight: 0, locked: false, expected_return_gross: 0.022 },
      },
      constraints: {
        exposure_cap: 0.80,
        name_cap: 0.25,
        min_weight: 0.03,
        max_positions: 5,
        excluded_pairs: [['2412', '3045'], ['4904', '3045']],
      },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: {
          '2412': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [{ symbol: '3045', credit_start: 0, credit_end: c2412 }],
          },
          '4904': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [{ symbol: '3045', credit_start: c2412, credit_end: c2412 + c4904 }],
          },
        },
      },
      proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 4 },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    })
  } else if (isD2) {
    // 2412 holds 950 shares (~114k, ~11.97% of NAV, target 0); 3045 target 5% (~47.6k); 2880 target 10% (unbuyable).
    const w2412 = (shares2412 * 120) / nav
    const need2412 = shares2412 * 120 * (1 - 0.004425) / (1 + 0.001425)
    const cap3045 = 0.05 * nav
    const spill2880 = need2412 - cap3045
    envelope = makeSignedPlan({
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: signalDate,
      parent_plan_id: null,
      model_checksum: modelChecksum,
      policy_identity: policyIdentity,
      l3_identity: l3,
      nav_at_decision: nav,
      account_anchor: {
        order_watermark: 0,
        cash,
        positions: [{ symbol: '2412', shares: shares2412 }],
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights: { '2412': 0, '2880': 0.10, '3045': 0.05 },
      targets: {
        '2412': { weight: 0, current_weight: w2412, locked: false, expected_return_gross: 0.004 },
        '2880': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.030 },
        '3045': { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.022 },
      },
      constraints: {
        exposure_cap: 0.80,
        name_cap: 0.25,
        min_weight: 0.03,
        max_positions: 5,
        excluded_pairs: [['2412', '3045']],
      },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: {
          '2412': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [
              { symbol: '3045', credit_start: 0, credit_end: cap3045 },
              { symbol: '2880', credit_start: 0, credit_end: spill2880 },
            ],
          },
        },
      },
      proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 3 },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    })
  } else if (isD2_202) {
    // SPEC Appendix D2: 2412 holds 202 shares @ 450 (~90.9k > 3045 5% ~47.6k), plus uncorrelated incumbent 1216 (400 @ 80 = 32k).
    // 2412 binds 3045:[0, cap3045] + 2880:[0, spill2412]; 1216 binds 2880:[spill2412, spill2412 + need1216] (disjoint, D5).
    const w2412 = (shares2412 * px2412Nominal) / nav
    const w1216 = (shares1216 * 80) / nav
    const need2412 = shares2412 * px2412Nominal * (1 - 0.004425) / (1 + 0.001425)
    const need1216 = shares1216 * 80 * (1 - 0.004425) / (1 + 0.001425)
    const cap3045 = 0.05 * nav
    const spill2412 = need2412 - cap3045
    envelope = makeSignedPlan({
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: signalDate,
      parent_plan_id: null,
      model_checksum: modelChecksum,
      policy_identity: policyIdentity,
      l3_identity: l3,
      nav_at_decision: nav,
      account_anchor: {
        order_watermark: 0,
        cash,
        positions: [{ symbol: '2412', shares: shares2412 }, { symbol: '1216', shares: shares1216 }],
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights: { '1216': 0, '2412': 0, '2880': 0.10, '3045': 0.05 },
      targets: {
        '1216': { weight: 0, current_weight: w1216, locked: false, expected_return_gross: 0.003 },
        '2412': { weight: 0, current_weight: w2412, locked: false, expected_return_gross: 0.004 },
        '2880': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.030 },
        '3045': { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.022 },
      },
      constraints: {
        exposure_cap: 0.80,
        name_cap: 0.25,
        min_weight: 0.03,
        max_positions: 5,
        excluded_pairs: [['2412', '3045']],
      },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: {
          '2412': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [
              { symbol: '3045', credit_start: 0, credit_end: cap3045 },
              { symbol: '2880', credit_start: 0, credit_end: spill2412 },
            ],
          },
          '1216': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [
              { symbol: '2880', credit_start: spill2412, credit_end: spill2412 + need1216 },
            ],
          },
        },
      },
      proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 4 },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    })
  } else if (isD2ManyTo1) {
    // SPEC Appendix D1 + D2: 2412 (500 @ 120 = 60k) + 4904 (667 @ 90 = 60.03k), both target 0 & correlated with 3045 (5% = 47.6k).
    // Equal-split on 3045 ([0, half] and [half, cap3045]) + disjoint spill into unbuyable 2880 (10% = 95.2k).
    const w2412 = (shares2412 * 120) / nav
    const w4904 = (shares4904 * 90) / nav
    const need2412 = shares2412 * 120 * (1 - 0.004425) / (1 + 0.001425)
    const need4904 = shares4904 * 90 * (1 - 0.004425) / (1 + 0.001425)
    const cap3045 = 0.05 * nav
    const half3045 = cap3045 / 2
    const spill2412 = need2412 - half3045
    const spill4904 = need4904 - half3045
    envelope = makeSignedPlan({
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: signalDate,
      parent_plan_id: null,
      model_checksum: modelChecksum,
      policy_identity: policyIdentity,
      l3_identity: l3,
      nav_at_decision: nav,
      account_anchor: {
        order_watermark: 0,
        cash,
        positions: [{ symbol: '2412', shares: shares2412 }, { symbol: '4904', shares: shares4904 }],
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights: { '2412': 0, '4904': 0, '2880': 0.10, '3045': 0.05 },
      targets: {
        '2412': { weight: 0, current_weight: w2412, locked: false, expected_return_gross: 0.004 },
        '4904': { weight: 0, current_weight: w4904, locked: false, expected_return_gross: 0.005 },
        '2880': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.030 },
        '3045': { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.022 },
      },
      constraints: {
        exposure_cap: 0.80,
        name_cap: 0.25,
        min_weight: 0.03,
        max_positions: 5,
        excluded_pairs: [['2412', '3045'], ['4904', '3045']],
      },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: {
          '2412': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [
              { symbol: '3045', credit_start: 0, credit_end: half3045 },
              { symbol: '2880', credit_start: 0, credit_end: spill2412 },
            ],
          },
          '4904': {
            mode: 'selected_ready_or_filled',
            reason: 'positive_incumbent_conditional_rotation',
            expiry: 'retain_until_next_seal',
            release: 'proportional_v1',
            credits: [
              { symbol: '3045', credit_start: half3045, credit_end: cap3045 },
              { symbol: '2880', credit_start: spill2412, credit_end: spill2412 + spill4904 },
            ],
          },
        },
      },
      proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 4 },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    })
  } else {
    envelope = make1223Plan({
      bind2412To: mode === 'd3_other_leg_bound' ? '2880' : '3045',
      target2412: mode === 'counterparty_nonzero_target' ? 0.03 : 0,
      target3045: 0.1789,
      nav,
      shares2412,
      cash,
      l3,
      modelChecksum,
      policyIdentity,
    })
    if (mode === 'retain_until_next_seal' || mode === 'd3_unconditional_exit') {
      const unsigned = JSON.parse(envelope.canonical_payload)
      unsigned.sealed_execution.exit_rules['2412'] = mode === 'retain_until_next_seal'
        ? {
          mode: 'retain_until_next_seal',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          credits: [],
        }
        : {
          mode: 'unconditional',
          reason: 'ehat_nonpositive',
        }
      envelope = makeSignedPlan(unsigned)
    }
  }

  const bidDepthBySym: Record<string, number> = { '2412': 10_000, '4904': 10_000, '1216': 10_000 }
  const makeQuote = (symbol: string, px: number, odd: boolean) => {
    const time = new Date(f.ports.nowMs).toISOString()
    const bidVol = Object.hasOwn(bidDepthBySym, symbol) ? bidDepthBySym[symbol] : (odd ? 10_000 : 100)
    return {
      symbol,
      status: 'ok',
      source_time: time,
      received_at: time,
      confirmed_at: time,
      quote_age_ms: 0,
      source_age_ms: 0,
      lot_type: odd ? 'odd_lot' : 'board_lot',
      volume_unit: odd ? 'shares' : 'lots',
      last: px,
      price: px,
      open: px - 0.5,
      high: px + 0.5,
      low: px - 0.5,
      reference_price: px - 0.5,
      total_volume: 100_000,
      bid: px - 0.5,
      ask: px,
      bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5],
      ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
      bid_volume: bidVol,
      ask_volume: odd ? 10_000 : 100,
      bid_volumes: bidVol > 0 ? [bidVol, 0, 0, 0, 0] : [0, 0, 0, 0, 0],
      ask_volumes: Array(5).fill(odd ? 10_000 : 100),
    }
  }
  const pxFor = (sym: string) => (sym === '3045' ? 113 : sym === '2412' ? px2412Nominal : sym === '4904' ? 90 : sym === '2880' ? 25.5 : sym === '1216' ? 80 : 100)
  const openMs = Date.parse(`${tradeDate}T09:00:00+08:00`)

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['3045'], lot_type: 'odd_lot' })
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
      return Response.json({
        data: {
          '3045': makeQuote('3045', 113, odd),
          '2412': makeQuote('2412', px2412Nominal, odd),
          '4904': makeQuote('4904', 90, odd),
          '2880': makeQuote('2880', 25.5, odd),
          '1216': makeQuote('1216', 80, odd),
          '0050': makeQuote('0050', 100, odd),
        },
      })
    }
    if (url.includes('/orderbook/')) {
      const sym = url.includes('2412') ? '2412' : url.includes('4904') ? '4904' : url.includes('2880') ? '2880' : url.includes('1216') ? '1216' : '3045'
      return Response.json({ data: makeQuote(sym, pxFor(sym), odd) })
    }
    if (url.includes('/snapshot/')) {
      const sym = url.includes('2412') ? '2412' : url.includes('4904') ? '4904' : url.includes('2880') ? '2880' : url.includes('1216') ? '1216' : '3045'
      return Response.json({ data: makeQuote(sym, pxFor(sym), odd) })
    }
    if (url.includes('/l5-market-data')) {
      return Response.json({
        status: 'ok',
        quotes: {
          '3045': { ...makeQuote('3045', 113, odd), provider: 'shioaji_proxy_orderbook' },
        },
      })
    }
    if (url.includes('/kbars/')) {
      const is0050 = url.includes('/0050')
      const basePx = is0050 ? 100 : 112
      return Response.json({
        status: 'ok',
        source: 'streaming_tick_accumulator',
        completed_only: true,
        subscribed_at: `${tradeDate}T08:55:00+08:00`,
        data: Array.from({ length: 25 }, (_, i) => {
          const px = is0050 ? 100 : (i >= 20 ? 113 : i >= 15 ? 111.8 : 112)
          return { ts: new Date(openMs + i * 60_000).toISOString(), open: px, high: px, low: px, close: px, volume: 100 }
        }),
      })
    }
    if (url.includes('twse.com.tw')) {
      const fields = ['證券代號', '證券名稱', '公布日期', '處置起迄時間', '日期', '暫停交易日期', '恢復交易日期', '恢復交易時間']
      const data = url.includes('notice') ? [['9999', '測試', '115/12/22', '', '115/12/22', '', '', '']] : []
      return Response.json({ stat: 'OK', fields, data })
    }
    if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
    if (url.includes('taifex')) return Response.json([])
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    if (URL.canParse(url) && new URL(url).hostname === 'query1.finance.yahoo.com') {
      return Response.json({ chart: { result: [{ meta: { regularMarketPrice: 113, regularMarketTime: Math.floor(f.ports.nowMs / 1000) } }] } })
    }
    throw new Error('unseeded_source:' + url)
  }

  f.ports.nowMs = Date.parse(`${tradeDate}T08:40:00+08:00`)
  await withPaperExecutionScope(f.ports, async () => {
    await storeL4PortfolioPlan(f.env, envelope)
    const rev0 = await sealDailyReview({
      plan: envelope.plan,
      tradeDate,
      contextHash: 'e'.repeat(64),
      nowMs: f.ports.nowMs,
      restrictions: [],
    })
    await persistDailyReview(f.env.PAPER_DB, envelope.plan, rev0, f.ports.nowMs)
    await replacePendingBuyState(f.env, {
      tradeDate,
      sourceRecoDate: signalDate,
      status: 'ready',
      pendingBuys: [{
        symbol: '3045',
        name: '台灣大',
        signal: 'BUY',
        confidence: 0.7,
        score: 60,
        reason: 'l4_plan',
        ml_entry_price: 112,
        ml_stop_loss: 103,
        ml_target1: 125,
        ml_target2: 130,
        risk_pct: 0.08,
        kelly_pct: 0.1,
        chip_score: 0.5,
        tech_score: 0.5,
        ml_score: 0.6,
        debate_verdict: 'SKIPPED',
        debate_status: 'skipped',
        watch_points: [`l4_plan:${envelope.plan.plan_id}`, 'l4_execution_reference:canonical_signal_close'],
        execution_status: 'pending',
      } as any],
    })
  })

  // Move clock to 09:25 TW (first valid 5m OR15 breakout window).
  f.ports.nowMs = Date.parse(`${tradeDate}T09:25:00+08:00`)

  return {
    f,
    plan: envelope.plan,
    tradeDate,
    signalDate,
    setBidDepth2412: (v: number) => { bidDepthBySym['2412'] = v },
    setBidDepth4904: (v: number) => { bidDepthBySym['4904'] = v },
  }
}

test('SPEC §4.1, §4.3, §4.4, §4.5 + D3: live intraday replay — retain_until_next_seal/target>0 permanently veto; paired/unconditional/other-leg-bound defer and fill cleanly', async () => {
  // 1. D3 permanent block (2412 retain_until_next_seal): 3045 is permanently blocked with true reason,
  //    daily review revision 1 zeroes 3045, and subsequent tick returns l4_target_zeroed_by_daily_review!
  {
    const { f, plan, signalDate } = await run1223IntradayScenario('retain_until_next_seal')
    try {
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const buyCount = Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get() as any).n)
      assert.equal(buyCount, 0)
      const outbox = f.sqls.paper.prepare('SELECT request_json FROM l4_replan_outbox_v1').all() as Array<{ request_json: string }>
      assert.equal(outbox.length, 1, 'retain_until_next_seal must enqueue permanent replan veto')
      const req = JSON.parse(outbox[0].request_json)
      assert.deepEqual(req.veto_symbols, ['3045'])
      assert.match(req.reason, /^position_correlation_cap:2412:/)

      // Flush replan -> daily review revision 1 zeroes 3045 with true correlation reason!
      await withPaperExecutionScope(f.ports, () => flushL4Replans(f.env, signalDate))
      const reviewed = (await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env, plan.plan_id, '2026-12-23'))).result!
      assert.equal(reviewed.execution_review?.revision, 1)
      assert.equal(reviewed.execution_review?.weights['3045'], 0)
      assert.match(reviewed.execution_review?.reasons['3045']?.[0] ?? '', /^position_correlation_cap:2412:/)

      // Next intraday check sees target zeroed -> records l4_target_zeroed_by_daily_review (NOT l4_target_met_or_cash_reserved).
      f.ports.nowMs += 60_000
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const events = f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE symbol='3045' ORDER BY id DESC").all() as Array<{ reason: string }>
      assert.ok(events.some((e) => e.reason === 'l4_target_zeroed_by_daily_review'), `expected l4_target_zeroed_by_daily_review in ${JSON.stringify(events)}`)
      assert.ok(!events.some((e) => e.reason === 'l4_target_met_or_cash_reserved'))
    } finally {
      f.close()
    }
  }

  // 2. AFTER FIX (2412 target=0 AND exit_rule bound to 3045):
  //    (a) 2412 cannot sell yet (0 bid depth, 300 shares still held) -> 3045 waits with position_correlation_waiting_exit, NO veto, NO buy!
  //    (b) 2412 partially sold (150 of 300 shares filled, 150 still held) -> 3045 STILL waits with position_correlation_waiting_exit, NO buy!
  //    (c) 2412 bid depth restored -> pollIntradayStopLoss + checkL4RotationGate sells remaining 150 shares of 2412 -> 3045 buys and fills!
  {
    const { f, setBidDepth2412 } = await run1223IntradayScenario('after_fix_paired_exit')
    try {
      // (a) 2412 still fully held (bid depth = 0 blocks 2412 exit): 3045 MUST NOT buy and MUST NOT permanently veto.
      setBidDepth2412(0)
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 300)
      assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n), 0, 'SPEC §4.4: 3045 must NOT buy before 2412 is sold')
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0, 'waiting exit must NOT enqueue replan veto')
      const waitEvents1 = f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE symbol='3045'").all() as Array<{ reason: string }>
      assert.ok(waitEvents1.some((e) => e.reason === 'position_correlation_waiting_exit'))
      assert.ok(!waitEvents1.some((e) => e.reason === 'position_correlation_cap'))

      // (b) 2412 only partially sold (150 of 300 shares left): 3045 STILL MUST NOT buy!
      setBidDepth2412(150)
      f.ports.nowMs += 60_000
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 150, '2412 should have partially sold 150 of 300 shares')
      assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n), 0, 'SPEC §4.5: 3045 must NOT buy while 2412 is partially held')
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0)

      // (c) 2412 full bid depth restored -> 2412 sells remaining 150 shares to 0 -> 3045 passes correlation and buys!
      setBidDepth2412(10_000)
      f.ports.nowMs += 60_000
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 0, '2412 must be completely sold')
      const sells2412 = f.sqls.paper.prepare("SELECT id, shares FROM paper_orders WHERE symbol='2412' AND side='sell' ORDER BY id").all() as Array<{ id: number; shares: number }>
      const buys3045 = f.sqls.paper.prepare("SELECT id, shares FROM paper_orders WHERE symbol='3045' AND side='buy' ORDER BY id").all() as Array<{ id: number; shares: number }>
      assert.ok(sells2412.length >= 1 && sells2412.reduce((s, r) => s + r.shares, 0) === 300)
      assert.ok(buys3045.length >= 1 && buys3045[0].shares > 0, '3045 must buy after 2412 is completely sold')
      assert.ok(sells2412[sells2412.length - 1].id < buys3045[0].id, '2412 final sell order must precede 3045 buy order')
    } finally {
      f.close()
    }
  }

  // 3. D3 (unconditional target=0 peer): waits while 2412 has 0 bid depth, then buys once 2412 exits!
  {
    const { f, setBidDepth2412 } = await run1223IntradayScenario('d3_unconditional_exit')
    try {
      setBidDepth2412(0)
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n), 0)
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0)
      const events = f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE symbol='3045'").all() as Array<{ reason: string }>
      assert.ok(events.some((e) => e.reason === 'position_correlation_waiting_exit'))

      setBidDepth2412(10_000)
      f.ports.nowMs += 60_000
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 0)
      assert.ok(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n) >= 1)
    } finally {
      f.close()
    }
  }

  // 4. D3 (selected_ready_or_filled bound to another buy leg 2880): waits with position_correlation_waiting_exit (NO permanent veto)!
  {
    const { f } = await run1223IntradayScenario('d3_other_leg_bound')
    try {
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n), 0)
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0, 'D3: selected_ready_or_filled bound to another leg must NOT permanently veto')
      const events = f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE symbol='3045'").all() as Array<{ reason: string }>
      assert.ok(events.some((e) => e.reason === 'position_correlation_waiting_exit'))
    } finally {
      f.close()
    }
  }

  // 5. COUNTERPARTY TARGET > 0: 2412 reducing to 3% (NOT 0), even if exit_rule bound to 3045 -> MUST permanently block!
  {
    const { f } = await run1223IntradayScenario('counterparty_nonzero_target')
    try {
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n), 0)
      const outbox = f.sqls.paper.prepare('SELECT request_json FROM l4_replan_outbox_v1').all() as Array<{ request_json: string }>
      assert.equal(outbox.length, 1, 'counterparty target > 0 must still enqueue permanent veto')
      const req = JSON.parse(outbox[0].request_json)
      assert.deepEqual(req.veto_symbols, ['3045'])
      assert.match(req.reason, /^position_correlation_cap:2412:/)
    } finally {
      f.close()
    }
  }
})

test('SPEC Appendix D1 (F1): many-to-1 correlated exits (2412 + 4904 -> 3045) break rotation-gate deadlock in real runIntradayCheck without ever holding correlated pairs simultaneously', async () => {
  // Case A: Both 2412 and 4904 have liquidity -> both sell cleanly, then 3045 buys!
  {
    const { f } = await run1223IntradayScenario('d1_many_to_one')
    try {
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 0, '2412 must exit')
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='4904'").get() as any)?.shares ?? 0), 0, '4904 must exit')
      const sells = f.sqls.paper.prepare("SELECT id, symbol, shares FROM paper_orders WHERE side='sell' ORDER BY id").all() as Array<{ id: number; symbol: string; shares: number }>
      const buys = f.sqls.paper.prepare("SELECT id, symbol, shares FROM paper_orders WHERE side='buy' ORDER BY id").all() as Array<{ id: number; symbol: string; shares: number }>
      assert.deepEqual(sells.map((s) => s.symbol).sort(), ['2412', '4904'])
      assert.ok(buys.length >= 1 && buys[0].symbol === '3045' && buys[0].shares > 0, '3045 must buy after both 2412 and 4904 sell')
      assert.ok(Math.max(...sells.map((s) => s.id)) < buys[0].id, 'both sells must precede 3045 buy')
    } finally {
      f.close()
    }
  }

  // Case B: Multi-tick staggered liquidity (4904 has 0 bid on tick 1 -> 2412 exits, 4904 stays held ->
  // 3045 MUST NOT buy yet; tick 2 restores 4904 bid -> 4904 exits -> 3045 buys!).
  {
    const { f, setBidDepth4904 } = await run1223IntradayScenario('d1_many_to_one')
    try {
      setBidDepth4904(0)
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 0, '2412 exits on tick 1')
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='4904'").get() as any)?.shares ?? 0), 300, '4904 still held on tick 1')
      assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='3045' AND side='buy'").get() as any).n), 0, '3045 must NOT buy while 4904 is still held')
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0)

      setBidDepth4904(10_000)
      f.ports.nowMs += 60_000
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='4904'").get() as any)?.shares ?? 0), 0, '4904 exits on tick 2')
      const buys = f.sqls.paper.prepare("SELECT shares FROM paper_orders WHERE symbol='3045' AND side='buy'").all() as Array<{ shares: number }>
      assert.ok(buys.length >= 1 && buys[0].shares > 0, '3045 buys on tick 2 once both correlated peers are at 0 shares')
    } finally {
      f.close()
    }
  }

  // Case C: D1 ONLY relaxes correlation in checkL4RotationGate; sector_cap is NOT relaxed!
  {
    const { f, plan } = await run1223IntradayScenario('d1_many_to_one')
    try {
      // Put 4904 in the SAME sector as 3045 ('通信網路') and set maxPerSector = 1.
      f.sqls.core.exec("UPDATE stocks SET sector='通信網路' WHERE symbol='4904'")
      f.kvs.set('trading:risk_config', JSON.stringify({
        ...RISK_CONFIG_FIXTURE,
        position: { ...RISK_CONFIG_FIXTURE.position, maxPerSector: 1 },
      }))
      const execPlan = (await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env, plan.plan_id, '2026-12-23'))).result!
      const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan: execPlan,
        symbol: '2412',
        reduceShares: 300,
        positions: [
          { symbol: '2412', shares: 300, avg_cost: 120, entry_date: '2026-12-10' },
          { symbol: '4904', shares: 300, avg_cost: 90, entry_date: '2026-12-10' },
        ],
        prices: new Map([['2412', 120], ['4904', 90], ['3045', 113]]),
        nav: 952_130,
        cfg: f.cfg,
        risk: { halt: false, targetExposurePct: 0.8, newBuyNameScale: 1 } as any,
      }))).result
      assert.equal(gate.satisfied, false)
      assert.equal(gate.evidence?.['3045']?.skip_stage, 'sector_cap', 'D1 must NOT relax sector_cap')
    } finally {
      f.close()
    }
  }
})

test('SPEC Appendix D2 (Wei AQ option a — 「一次賣完留現金」): unit trigger + live runIntradayCheck (202 shares + no D5 credit reuse + 1 sell order, 950 shares F2, and many-to-1 equal-split)', async () => {
  // 0. Pure unit tests for evaluateCorrelatedFullExitTrigger
  const basePlan = make1223Plan({ bind2412To: '3045', target2412: 0 }).plan
  const splitCredits = [
    { symbol: '3045', credit_start: 0, credit_end: 47_600 },
    { symbol: '2880', credit_start: 0, credit_end: 66_000 },
  ]
  const now = 1_000_000
  // Correlated leg 3045 ready (even 1-share rounding below credit_end: 47,573 >= 30,000) -> triggers full exit!
  const hit = evaluateCorrelatedFullExitTrigger({
    plan: basePlan,
    symbol: '2412',
    credits: splitCredits,
    evidence: {
      '3045': { grossCredit: 0, preparedGross: 47_573, validUntilMs: now + 60_000 },
      '2880': { grossCredit: 0, preparedGross: 0 },
    },
    nowMs: now,
    minPositionValue: 30_000,
  })
  assert.equal(hit.triggered, true)
  assert.equal(hit.confirmedOnly, false)
  assert.equal(hit.validUntilMs, now + 60_000)
  assert.deepEqual(hit.readySymbols, ['3045'])

  // Uncorrelated leg 2880 ready, correlated leg 3045 NOT ready -> does NOT trigger D2
  const uncorrOnly = evaluateCorrelatedFullExitTrigger({
    plan: basePlan,
    symbol: '2412',
    credits: splitCredits,
    evidence: {
      '3045': { grossCredit: 0, preparedGross: 0 },
      '2880': { grossCredit: 0, preparedGross: 66_000, validUntilMs: now + 60_000 },
    },
    nowMs: now,
    minPositionValue: 30_000,
  })
  assert.equal(uncorrOnly.triggered, false)

  // Tiny 1-share depth (< minPositionValue and < slice) -> does NOT trigger D2
  const tinyDepth = evaluateCorrelatedFullExitTrigger({
    plan: basePlan,
    symbol: '2412',
    credits: splitCredits,
    evidence: {
      '3045': { grossCredit: 0, preparedGross: 113, validUntilMs: now + 60_000 },
      '2880': { grossCredit: 0, preparedGross: 0 },
    },
    nowMs: now,
    minPositionValue: 30_000,
  })
  assert.equal(tinyDepth.triggered, false)

  // Expired validUntilMs -> does NOT trigger D2
  const expired = evaluateCorrelatedFullExitTrigger({
    plan: basePlan,
    symbol: '2412',
    credits: splitCredits,
    evidence: {
      '3045': { grossCredit: 0, preparedGross: 47_600, validUntilMs: now },
      '2880': { grossCredit: 0, preparedGross: 0 },
    },
    nowMs: now,
    minPositionValue: 30_000,
  })
  assert.equal(expired.triggered, false)

  // Non-zero target on 2412 -> does NOT trigger D2
  const nonZeroPlan = make1223Plan({ bind2412To: '3045', target2412: 0.03 }).plan
  const nonZero = evaluateCorrelatedFullExitTrigger({
    plan: nonZeroPlan,
    symbol: '2412',
    credits: splitCredits,
    evidence: {
      '3045': { grossCredit: 0, preparedGross: 47_600, validUntilMs: now + 60_000 },
      '2880': { grossCredit: 0, preparedGross: 0 },
    },
    nowMs: now,
    minPositionValue: 30_000,
  })
  assert.equal(nonZero.triggered, false)

  // 1. Live runIntradayCheck — 202 shares sold all at once, excess NOT reused as credit for 1216 (D5), no 2nd sell order!
  {
    const { f, plan } = await run1223IntradayScenario('d2_202_shares_with_1216')
    try {
      // Strict D5 contract validation on the sealed plan (0 credit overlap across 2412 and 1216).
      assert.doesNotThrow(() => validateL4PortfolioPlan(plan))
      const initialCash = Number((f.sqls.paper.prepare('SELECT cash FROM paper_accounts WHERE id=1').get() as any).cash)

      for (let tick = 0; tick < 6; tick += 1) {
        if (tick > 0) f.ports.nowMs += 60_000
        await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      }

      const sellOrders2412 = f.sqls.paper.prepare(
        "SELECT shares, price FROM paper_orders WHERE symbol='2412' AND side='sell' ORDER BY id",
      ).all() as Array<{ shares: number; price: number }>
      const rem2412 = Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0)
      const buyOrders3045 = f.sqls.paper.prepare(
        "SELECT shares, price FROM paper_orders WHERE symbol='3045' AND side='buy' ORDER BY id",
      ).all() as Array<{ shares: number; price: number }>
      const sellOrders1216 = f.sqls.paper.prepare(
        "SELECT shares FROM paper_orders WHERE symbol='1216' AND side='sell'",
      ).all() as Array<{ shares: number }>
      const rem1216 = Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='1216'").get() as any)?.shares ?? 0)
      const finalCash = Number((f.sqls.paper.prepare('SELECT cash FROM paper_accounts WHERE id=1').get() as any).cash)
      const unsettledSell = Number((f.sqls.paper.prepare("SELECT COALESCE(SUM(amount),0) s FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='sell'").get() as any).s)
      const unsettledBuy = Number((f.sqls.paper.prepare("SELECT COALESCE(SUM(amount),0) s FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='buy'").get() as any).s)
      const netCashAfterT2 = finalCash + unsettledSell - unsettledBuy

      // (a) All 202 shares sold in ONE single sell order; NO second sell order across all 6 ticks!
      assert.equal(sellOrders2412.length, 1, `2412 must place exactly 1 sell order all day, got ${sellOrders2412.length}`)
      assert.equal(sellOrders2412[0].shares, 202, `2412 must sell all 202 shares in one shot, got ${sellOrders2412[0].shares}`)
      assert.equal(rem2412, 0, '2412 must have 0 remaining shares')
      // (b) 3045 buys cleanly once 2412 is at 0 shares; excess proceeds stay cash (T+2 net cash > initial + 30k)!
      assert.ok(buyOrders3045.length >= 1 && buyOrders3045[0].shares > 0, '3045 must buy after 2412 exits all 202 shares')
      assert.ok(netCashAfterT2 > initialCash + 30_000, `excess proceeds must stay cash (initial=${initialCash}, netAfterT2=${netCashAfterT2})`)
      // (c) Excess amount from 2412 is NOT reused as credit for another leg (D5):
      //     uncorrelated 1216 (bound to unbuyable 2880 after 2412's reserved slice) sells 0 shares,
      //     and pooledRotationAllocation assigns 0 pooled credit to 1216 after 3045's fill.
      assert.equal(sellOrders1216.length, 0, '1216 must NOT receive credit from 2412 excess cash while 2880 is unbuyable')
      assert.equal(rem1216, 400, '1216 holding must remain untouched at 400 shares')
      const filled3045Gross = buyOrders3045.reduce((sum, o) => sum + o.shares * o.price, 0)
      const pooledAfter = pooledRotationAllocation(plan, plan.sealed_execution!.exit_rules, { '3045': filled3045Gross, '2880': 0 })
      assert.equal(pooledAfter['1216']?.pooledAmount ?? 0, 0, '1216 must get 0 pooled credit from 3045 fill / 2412 excess')
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0)
    } finally {
      f.close()
    }
  }

  // 2. Live runIntradayCheck — F2 950-share scenario: all 950 shares sold in 1 order, 3045 buys, no 2nd sell order!
  {
    const { f } = await run1223IntradayScenario('d2_sell_larger_than_correlated_buy')
    try {
      for (let tick = 0; tick < 6; tick += 1) {
        if (tick > 0) f.ports.nowMs += 60_000
        await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      }
      const sellOrders2412 = f.sqls.paper.prepare(
        "SELECT shares FROM paper_orders WHERE symbol='2412' AND side='sell' ORDER BY id",
      ).all() as Array<{ shares: number }>
      const rem2412 = Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0)
      const buys3045 = f.sqls.paper.prepare(
        "SELECT shares FROM paper_orders WHERE symbol='3045' AND side='buy'",
      ).all() as Array<{ shares: number }>
      assert.equal(sellOrders2412.length, 1, '2412 must place exactly 1 sell order all day')
      assert.equal(sellOrders2412[0].shares, 950, '2412 must sell all 950 shares in one shot')
      assert.equal(rem2412, 0)
      assert.ok(buys3045.length >= 1 && buys3045[0].shares > 0, '3045 must buy after 2412 sells all 950 shares')
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0)
    } finally {
      f.close()
    }
  }

  // 3. Live runIntradayCheck — F1 + F2 many-to-1 equal-split (2412 500sh + 4904 667sh > 3045 5%, spilling to unbuyable 2880):
  //    BOTH 2412 and 4904 exit 100% in 1 order each, then 3045 buys cleanly, excess stays cash!
  {
    const { f, plan } = await run1223IntradayScenario('d2_many_to_1_equal_split')
    try {
      assert.doesNotThrow(() => validateL4PortfolioPlan(plan))
      for (let tick = 0; tick < 6; tick += 1) {
        if (tick > 0) f.ports.nowMs += 60_000
        await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      }
      const sells2412 = f.sqls.paper.prepare("SELECT shares FROM paper_orders WHERE symbol='2412' AND side='sell'").all() as Array<{ shares: number }>
      const sells4904 = f.sqls.paper.prepare("SELECT shares FROM paper_orders WHERE symbol='4904' AND side='sell'").all() as Array<{ shares: number }>
      const buys3045 = f.sqls.paper.prepare("SELECT shares FROM paper_orders WHERE symbol='3045' AND side='buy'").all() as Array<{ shares: number }>
      assert.equal(sells2412.length, 1, '2412 must place exactly 1 sell order all day')
      assert.equal(sells2412[0].shares, 500, '2412 must sell all 500 shares in one shot')
      assert.equal(sells4904.length, 1, '4904 must place exactly 1 sell order all day')
      assert.equal(sells4904[0].shares, 667, '4904 must sell all 667 shares in one shot')
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='2412'").get() as any)?.shares ?? 0), 0)
      assert.equal(Number((f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='4904'").get() as any)?.shares ?? 0), 0)
      assert.ok(buys3045.length >= 1 && buys3045[0].shares > 0, '3045 must buy once both 2412 and 4904 exit completely')
      assert.equal(Number((f.sqls.paper.prepare('SELECT COUNT(*) n FROM l4_replan_outbox_v1').get() as any).n), 0)
    } finally {
      f.close()
    }
  }
})
