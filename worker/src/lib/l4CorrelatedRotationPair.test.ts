import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import test from 'node:test'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { readDomainSchema } from './domainSchemaReplay.testSupport'
import { hmmLineage } from './hmmLifecycle'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { l4TargetExecutionDecision, storeL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { flushL4Replans } from './l4Replan'
import { checkL4RotationGate } from './l4RotationGate'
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

test('Part B helper: requires ALL blocking peers to have effective target=0 AND exit_rules bound to candidate', async () => {
  const { plan: fixedPlan } = make1223Plan({ bind2412To: '3045', target2412: 0 })
  const reviewFixed = await sealDailyReview({
    plan: fixedPlan,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T08:40:00+08:00'),
    restrictions: [],
  })
  const activeFixed: L4PortfolioPlan = { ...fixedPlan, execution_review: reviewFixed }

  // 2412 target=0 and bound to 3045 -> defer (waiting exit).
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: activeFixed,
  }), true)

  // Before fix: 2412 target=0, but exit_rule bound to 2880 -> permanent block (false).
  const { plan: buggyPlan } = make1223Plan({ bind2412To: '2880', target2412: 0 })
  const reviewBuggy = await sealDailyReview({
    plan: buggyPlan,
    tradeDate: '2026-12-23',
    contextHash: 'e'.repeat(64),
    nowMs: Date.parse('2026-12-23T08:40:00+08:00'),
    restrictions: [],
  })
  assert.equal(isCorrelationWaitingForPairedExit({
    candidateSymbol: '3045',
    blockingPeers: [{ symbol: '2412' }],
    plan: { ...buggyPlan, execution_review: reviewBuggy },
  }), false)

  // SPEC §4.3 & §4.7: Counterparty target > 0 (even if exit_rule points at 3045) -> MUST NOT defer!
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

  // Multi-peer: 2412 qualifies, 4904 has target > 0 -> MUST NOT defer!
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

  // Multi-peer when ALL peers have target=0 AND bound to 3045 -> defer (true).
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

  // Empty blockingPeers (e.g. fail-closed invalid overlap) -> false.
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

async function run1223IntradayScenario(mode: 'before_fix_wrong_pair' | 'after_fix_paired_exit' | 'counterparty_nonzero_target') {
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

  f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'3045','台灣大','TWSE','通信網路'),(2,'2412','中華電','TWSE','通信網路'),(3,'2880','華南金','TWSE','金融保險'),(4,'0050','台灣50','TWSE','ETF')")
  const dates = build1223Dates(62)
  const priceRows = makeCorrelatedSeries(['3045', '2412', '2880'], dates, BASE_RETURNS.slice(0, dates.length - 1), {
    '3045': 1.0,
    '2412': 0.95, // corr ~ 1.0 >= 0.70 with 3045
    '2880': -0.8,
  })
  const idBySym: Record<string, number> = { '3045': 1, '2412': 2, '2880': 3 }
  for (const row of priceRows) {
    const c = row.date === signalDate ? (row.symbol === '3045' ? 112 : row.symbol === '2412' ? 120 : 25) : row.close
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?)')
      .run(idBySym[row.symbol], row.date, c, c * 1.01, c * 0.99, c, c, 5_000_000)
  }
  for (const d of dates) {
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(4,?,?)').run(d, d === signalDate ? 100 : 98)
  }

  // Existing holding: 2412 (300 shares @ 120 = 36,000, ~3.7% of NAV), cash = 916,130 -> NAV = 952,130.
  f.sqls.paper.exec("UPDATE paper_accounts SET cash=916130,initial_cash=952130 WHERE id=1")
  f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price)
    VALUES(1,'2412','中華電',300,120,'2026-12-10',120)`).run()
  f.sqls.paper.exec(`INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,'${signalDate}',916130,36000,952130,0,0)`)

  const envelope = make1223Plan({
    bind2412To: mode === 'before_fix_wrong_pair' ? '2880' : '3045',
    target2412: mode === 'counterparty_nonzero_target' ? 0.03 : 0,
    target3045: 0.1789,
    nav: 952_130,
    shares2412: 300,
    cash: 916_130,
    l3,
    modelChecksum,
    policyIdentity,
  })

  let bidDepth2412 = 10_000
  const makeQuote = (symbol: string, px: number, odd: boolean) => {
    const time = new Date(f.ports.nowMs).toISOString()
    const bidVol = symbol === '2412' ? bidDepth2412 : (odd ? 10_000 : 100)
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
  const pxFor = (sym: string) => (sym === '3045' ? 113 : sym === '2412' ? 120 : sym === '2880' ? 25.5 : 100)
  const openMs = Date.parse(`${tradeDate}T09:00:00+08:00`)

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['3045'], lot_type: 'odd_lot' })
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
      return Response.json({
        data: {
          '3045': makeQuote('3045', 113, odd),
          '2412': makeQuote('2412', 120, odd),
          '2880': makeQuote('2880', 25.5, odd),
          '0050': makeQuote('0050', 100, odd),
        },
      })
    }
    if (url.includes('/orderbook/')) {
      const sym = url.includes('2412') ? '2412' : url.includes('2880') ? '2880' : '3045'
      return Response.json({ data: makeQuote(sym, pxFor(sym), odd) })
    }
    if (url.includes('/snapshot/')) {
      const sym = url.includes('2412') ? '2412' : url.includes('2880') ? '2880' : '3045'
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

  return { f, plan: envelope.plan, tradeDate, signalDate, setBidDepth2412: (v: number) => { bidDepth2412 = v } }
}

test('SPEC §4.1, §4.3, §4.4, §4.5: 12/23 live intraday replay — before fix permanently blocks; after fix waits while 2412 held/partially sold, lets 2412 exit, then buys 3045', async () => {
  // 1. BEFORE FIX (2412 exit_rule bound to 2880): 3045 is permanently blocked with true reason, daily review zeroes it,
  //    and subsequent tick returns l4_target_zeroed_by_daily_review!
  {
    const { f, plan, signalDate } = await run1223IntradayScenario('before_fix_wrong_pair')
    try {
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const buyCount = Number((f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='buy'").get() as any).n)
      assert.equal(buyCount, 0)
      const outbox = f.sqls.paper.prepare('SELECT request_json FROM l4_replan_outbox_v1').all() as Array<{ request_json: string }>
      assert.equal(outbox.length, 1, 'before fix must enqueue permanent replan veto')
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

  // 3. COUNTERPARTY TARGET > 0: 2412 reducing to 3% (NOT 0), even if exit_rule bound to 3045 -> MUST permanently block!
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
