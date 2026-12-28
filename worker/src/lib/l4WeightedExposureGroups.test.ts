import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  l4TargetExecutionDecision,
  validateL4PortfolioPlan,
  type L4PortfolioPlan,
  type L4WeightedExposureGroup,
} from './l4PortfolioPlan'
import { checkL4RotationGate } from './l4RotationGate'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { withPaperExecutionScope } from './paperExecutionScope'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { replacePendingBuyState } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

const REPO_ROOT = fileURLToPath(new URL('../../..', import.meta.url))
const NEEDS_PY = process.env.NAV_TEST_PYTHON
  ? false
  : 'NAV_TEST_PYTHON unset: needs an interpreter with ml-controller deps'

function makePlan(overrides?: {
  weights?: Record<string, number>
  targets?: L4PortfolioPlan['targets']
  exposure_groups?: L4PortfolioPlan['constraints']['exposure_groups']
}): L4PortfolioPlan {
  const weights = overrides?.weights ?? { A: 0.1, B: 0.2, C: 0.2 }
  const targets = overrides?.targets ?? {
    A: { weight: weights.A, current_weight: 0, locked: false, expected_return_gross: 0.04 },
    B: { weight: weights.B, current_weight: 0, locked: false, expected_return_gross: 0.03 },
    C: { weight: weights.C, current_weight: 0, locked: false, expected_return_gross: 0.02 },
  }
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-10-20',
    parent_plan_id: null,
    plan_id: 'a'.repeat(64),
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 0,
      cash: 1_000_000,
      positions: [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights,
    targets,
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.3,
      min_weight: 0.03,
      max_positions: 3,
      ...(overrides?.exposure_groups ? { exposure_groups: overrides.exposure_groups } : {}),
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 1e-10,
      tolerance: 1e-8,
      evaluated_candidate_count: Object.keys(targets).length,
      preselection: false,
    },
    opb: { enabled: true, status: 'selected', arm_id: 'beta60' },
  }
}

test('validateL4PortfolioPlan accepts valid weighted groups (lower, upper, both, locked deficit) and rejects tampering/violations', () => {
  // Lower-only: (0.2*0.1 + 0.7*0.2 + 1.2*0.2) / 0.5 = 0.80 >= 0.60
  const lowerGroup: L4WeightedExposureGroup = {
    loadings: { A: 0.2, B: 0.7, C: 1.2 },
    lower: 0.6,
    upper: null,
    basis: 'invested_weight',
    effective_lower_rhs: 0,
    effective_upper_rhs: null,
    realized_loading: 0.8,
  }
  validateL4PortfolioPlan(makePlan({ exposure_groups: { 'beta:floor': lowerGroup } }))

  // Upper-only: realized 0.80 <= 0.90
  const upperGroup: L4WeightedExposureGroup = {
    loadings: { A: 0.2, B: 0.7, C: 1.2 },
    lower: null,
    upper: 0.9,
    basis: 'invested_weight',
    effective_lower_rhs: null,
    effective_upper_rhs: 0,
    realized_loading: 0.8,
  }
  validateL4PortfolioPlan(makePlan({ exposure_groups: { 'beta:cap': upperGroup } }))

  // Both bounds: 0.60 <= 0.80 <= 0.90
  const bothGroup: L4WeightedExposureGroup = {
    loadings: { A: 0.2, B: 0.7, C: 1.2 },
    lower: 0.6,
    upper: 0.9,
    basis: 'invested_weight',
    effective_lower_rhs: 0,
    effective_upper_rhs: 0,
  }
  validateL4PortfolioPlan(makePlan({ exposure_groups: { 'beta:band': bothGroup } }))

  // Locked deficit: A locked at 0.20 with loading 0.2 < lower 0.8 => c_L = (0.2 - 0.8) * 0.20 = -0.12
  // New buy C=0.10 with loading 1.2 gives Σ(ℓ-L)w = -0.12 + 0.04 = -0.08 >= -0.12
  const lockedPlan = makePlan({
    weights: { A: 0.2, B: 0, C: 0.1 },
    targets: {
      A: { weight: 0.2, current_weight: 0.2, locked: true, expected_return_gross: 0.01 },
      B: { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.02 },
      C: { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.03 },
    },
    exposure_groups: {
      'beta:floor': {
        loadings: { A: 0.2, B: 0.4, C: 1.2 },
        lower: 0.8,
        upper: null,
        basis: 'invested_weight',
        effective_lower_rhs: -0.12,
        effective_upper_rhs: null,
      },
    },
  })
  validateL4PortfolioPlan(lockedPlan)

  // Tampering effective_lower_rhs must fail with l4_plan_group_limit_exceeded
  const forgedRhs = structuredClone(lockedPlan)
  ;(forgedRhs.constraints.exposure_groups!['beta:floor'] as L4WeightedExposureGroup).effective_lower_rhs = -0.2
  assert.throws(() => validateL4PortfolioPlan(forgedRhs), /l4_plan_group_limit_exceeded/)

  const forgedZeroRhs = makePlan({
    exposure_groups: { 'beta:floor': { ...lowerGroup, effective_lower_rhs: -0.05 } },
  })
  assert.throws(() => validateL4PortfolioPlan(forgedZeroRhs), /l4_plan_group_limit_exceeded/)

  // Tampering effective_upper_rhs must fail with l4_plan_group_limit_exceeded
  const forgedUpperRhs = makePlan({
    exposure_groups: { 'beta:cap': { ...upperGroup, effective_upper_rhs: 0.05 } },
  })
  assert.throws(() => validateL4PortfolioPlan(forgedUpperRhs), /l4_plan_group_limit_exceeded/)

  // Weights violating lower bound (A=0.3 -> realized 0.2 < 0.6) must fail with l4_plan_group_limit_exceeded
  const violatedLower = makePlan({
    weights: { A: 0.3, B: 0, C: 0 },
    exposure_groups: { 'beta:floor': lowerGroup },
  })
  assert.throws(() => validateL4PortfolioPlan(violatedLower), /l4_plan_group_limit_exceeded/)

  // Weights violating upper bound (C=0.3 -> realized 1.2 > 0.9) must fail with l4_plan_group_limit_exceeded
  const violatedUpper = makePlan({
    weights: { A: 0, B: 0, C: 0.3 },
    exposure_groups: { 'beta:cap': upperGroup },
  })
  assert.throws(() => validateL4PortfolioPlan(violatedUpper), /l4_plan_group_limit_exceeded/)
})

test('validateL4PortfolioPlan rejects malformed weighted exposure_groups with l4_plan_exposure_group_invalid', () => {
  const badGroups: Record<string, any>[] = [
    // Mixed legacy + weighted shape
    { g: { symbols: ['A'], cap: 0.5, effective_cap: 0.5, locked_inherited_weight: 0, loadings: { A: 1 }, lower: 0.5, upper: null, basis: 'invested_weight', effective_lower_rhs: 0, effective_upper_rhs: null } },
    // Wrong basis
    { g: { loadings: { A: 1 }, lower: 0.5, upper: null, basis: 'nav', effective_lower_rhs: 0, effective_upper_rhs: null } },
    // Empty loadings
    { g: { loadings: {}, lower: 0.5, upper: null, basis: 'invested_weight', effective_lower_rhs: 0, effective_upper_rhs: null } },
    // Symbol not in plan.targets
    { g: { loadings: { A: 1, ZZ: 0.8 }, lower: 0.5, upper: null, basis: 'invested_weight', effective_lower_rhs: 0, effective_upper_rhs: null } },
    // Non-finite loading
    { g: { loadings: { A: Number.NaN }, lower: 0.5, upper: null, basis: 'invested_weight', effective_lower_rhs: 0, effective_upper_rhs: null } },
    // Neither lower nor upper
    { g: { loadings: { A: 1 }, lower: null, upper: null, basis: 'invested_weight', effective_lower_rhs: null, effective_upper_rhs: null } },
    // lower > upper
    { g: { loadings: { A: 1 }, lower: 0.9, upper: 0.6, basis: 'invested_weight', effective_lower_rhs: 0, effective_upper_rhs: 0 } },
    // Missing effective_lower_rhs when lower is set
    { g: { loadings: { A: 1 }, lower: 0.5, upper: null, basis: 'invested_weight', effective_lower_rhs: null, effective_upper_rhs: null } },
    // Stray effective_upper_rhs when upper is null
    { g: { loadings: { A: 1 }, lower: 0.5, upper: null, basis: 'invested_weight', effective_lower_rhs: 0, effective_upper_rhs: 0 } },
  ]
  for (const grp of badGroups) {
    assert.throws(
      () => validateL4PortfolioPlan(makePlan({ exposure_groups: grp })),
      /l4_plan_exposure_group_invalid/,
      `expected invalid for ${JSON.stringify(grp)}`,
    )
  }
})

test('legacy {symbols, cap} groups stay unchanged and coexist cleanly with weighted groups in l4TargetExecutionDecision', () => {
  const mixedPlan = makePlan({
    weights: { A: 0.25, B: 0.25, C: 0 },
    exposure_groups: {
      tech: { symbols: ['A', 'B'], cap: 0.5, effective_cap: 0.5, locked_inherited_weight: 0 },
      'beta:floor': {
        loadings: { A: 0.4, B: 1.0, C: 0.9 },
        lower: 0.6,
        upper: null,
        basis: 'invested_weight',
        effective_lower_rhs: 0,
        effective_upper_rhs: null,
      },
    },
  })
  validateL4PortfolioPlan(mixedPlan)
  // Legacy {symbols, cap} group still caps A at 10,000 when A=100k and B=390k (490k / 500k cap)
  const decision = l4TargetExecutionDecision({
    plan: mixedPlan,
    symbol: 'A',
    holdings: [
      { symbol: 'A', shares: 1000, avgCost: 100, lastPrice: 100 },
      { symbol: 'B', shares: 3900, avgCost: 100, lastPrice: 100 },
    ],
    nav: 1_000_000,
    cash: 500_000,
    dailyRemaining: 1_000_000,
    riskExposureCap: 0.8,
    nameCap: 0.3,
    maxPositions: 3,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
  })
  assert.ok(Math.abs(decision.budgetCap - 10_000) < 1e-8, `expected 10,000 legacy group cap, got ${decision.budgetCap}`)

  // Weighted-only plan does not throw and leaves full name room for A
  const weightedOnly = makePlan({
    weights: { A: 0.25, B: 0.25, C: 0 },
    exposure_groups: {
      'beta:floor': mixedPlan.constraints.exposure_groups!['beta:floor'],
    },
  })
  const weightedDecision = l4TargetExecutionDecision({
    plan: weightedOnly,
    symbol: 'A',
    holdings: [{ symbol: 'A', shares: 1000, avgCost: 100, lastPrice: 100 }],
    nav: 1_000_000,
    cash: 800_000,
    dailyRemaining: 1_000_000,
    riskExposureCap: 0.8,
    nameCap: 0.3,
    maxPositions: 3,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
  })
  assert.equal(weightedDecision.action, 'add')
  assert.ok(Math.abs(weightedDecision.budgetCap - 150_000) < 1e-8, `expected 150,000, got ${weightedDecision.budgetCap}`)
})

test('checkL4RotationGate ignores weighted exposure_groups without crashing while still enforcing legacy {symbols, cap} groups', async () => {
  const f = l4NativeFixture()
  const day = '2026-10-16'
  const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'a'.repeat(64)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const quote = {
      symbol: '2327', status: 'ok', source_time: time, received_at: time, confirmed_at: time, quote_age_ms: 0, source_age_ms: 0,
      lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100000,
      bid: 100.5, ask: 101, bid_prices: [100.5, 100, 99.9, 99.8, 99.7], ask_prices: [101, 101.5, 102, 102.5, 103],
      bid_volume: 10000, ask_volume: 10000, bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '2327': quote } })
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    throw new Error('unseeded_native_source:' + url)
  }

  const base: L4PortfolioPlan = {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
    signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
    nav_at_decision: 1e6,
    account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2327': 0.125, '2330': 0 },
    targets: {
      '2327': { weight: 0.125, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2330': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01 },
    },
    constraints: {
      exposure_cap: 0.45, name_cap: 0.125, min_weight: 0.03, max_positions: 5,
      exposure_groups: {
        'beta:floor': {
          loadings: { '2327': 1.1, '2330': 0.8 },
          lower: 0.6,
          upper: null,
          basis: 'invested_weight',
          effective_lower_rhs: 0,
          effective_upper_rhs: null,
        },
        legacy_cap: { symbols: ['2327', '2330'], cap: 0.125, effective_cap: 0.125, locked_inherited_weight: 0 },
      },
    },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2, preselection: false },
    opb: { enabled: true, status: 'selected', arm_id: 'beta60' },
  }
  validateL4PortfolioPlan(base)
  const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)

  const open = at('09:00')
  const bars = [100, 100, 100, 101].flatMap((close, n) =>
    Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })))
  const signal: any = {
    tradeDate: day, nowMs: at('09:20'), label: 'start', bars,
    benchmarkBars: bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({
      date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10),
      close: i === 59 ? 100 : 98,
    })),
    quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103,
    boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
  }
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
  await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
    pendingBuys: [{
      symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: 0.5,
      ml_entry_price: 100, ml_stop_loss: null, ml_target1: null, ml_target2: null,
      reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
    }],
  }))

  const rotationPlan: any = {
    ...base,
    execution_review: review,
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '3374': {
          mode: 'selected_ready_or_filled',
          reason: 'synthetic_sealed_rotation',
          credits: [{ symbol: '2327', credit_start: 0, credit_end: 100_000 }],
        },
      },
    },
  }
  f.ports.nowMs = at('09:25')
  try {
    const res = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: rotationPlan,
      symbol: '3374',
      reduceShares: 30,
      nav: 1_000_000,
      cfg: f.cfg,
      positions: [{ symbol: '3374', shares: 30, entry_date: '2026-10-15' }],
      prices: new Map([['3374', 20], ['2327', 101]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 } as any,
    }))).result
    assert.equal(res.satisfied, true, JSON.stringify(res))
    assert.equal(res.evidence!['2327'].preparedGross, 1000 * 101)

    // Holding 2330 (100k) consumes the shared legacy_cap (125k), leaving only 25k (< 30k minPositionValue) -> blocked
    const blockedByLegacy = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: rotationPlan,
      symbol: '3374',
      reduceShares: 30,
      nav: 1_000_000,
      cfg: f.cfg,
      positions: [
        { symbol: '3374', shares: 30, entry_date: '2026-10-15' },
        { symbol: '2330', shares: 1000, entry_date: '2026-10-15' },
      ],
      prices: new Map([['3374', 20], ['2327', 101], ['2330', 100]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 } as any,
    }))).result
    assert.equal(blockedByLegacy.satisfied, false, JSON.stringify(blockedByLegacy))
    assert.equal(blockedByLegacy.evidence!['2327'].preparedGross, 0)
  } finally {
    f.close()
  }
})

test('controller-produced beta60 plan passes validateL4PortfolioPlan and rejects tampered rhs or violated weights', { skip: NEEDS_PY }, () => {
  const pyCode = [
    'import json, os, sys',
    `root = ${JSON.stringify(REPO_ROOT)}`,
    'for p in (root, os.path.join(root, "ml-controller"), os.path.join(root, "ml-controller", "tests"), os.path.join(root, "ml-service")):',
    '    if p not in sys.path: sys.path.insert(0, p)',
    'from copy import deepcopy',
    'from services.l4_distribution_runtime import run',
    'from services.paired_nav_collection import capture_allocator_return_history',
    'from test_l4_beta_exposure_bounds import _synthetic_payloads, _v2_v3_policy',
    'dt = "2026-10-20"',
    '_, payloads, ref = _synthetic_payloads(signal_date=dt, seed=17)',
    'ctx_v4 = capture_allocator_return_history(payloads=payloads, signal_date=dt, held_payloads=[], lookback=80, beta_reference_payload=ref)',
    'recs, pol = _v2_v3_policy(signal_date=dt, extra_constraints={"beta_window_sessions": 60, "beta_exposure_floor": 0.6}, with_sealed=True)',
    'plan = run(deepcopy(recs), deepcopy(pol), return_history=ctx_v4["return_history"])[0]["_l4_portfolio_plan"]',
    'print("PLAN_JSON:" + json.dumps(plan))',
  ].join('\n')

  const r = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', pyCode], {
    cwd: path.join(REPO_ROOT, 'ml-controller'),
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
  })
  assert.equal(r.status, 0, r.stderr)
  const line = r.stdout.split('\n').find((l) => l.startsWith('PLAN_JSON:'))
  assert.ok(line, `missing PLAN_JSON line in stdout: ${r.stdout}`)
  const plan = JSON.parse(line.slice('PLAN_JSON:'.length)) as L4PortfolioPlan

  // Controller-produced plan has weighted beta:floor group and passes Worker validation
  const betaGroup = plan.constraints.exposure_groups?.['beta:floor'] as L4WeightedExposureGroup | undefined
  assert.ok(betaGroup && 'loadings' in betaGroup, 'controller plan must contain weighted beta:floor group')
  assert.equal(betaGroup.lower, 0.6)
  assert.equal(betaGroup.effective_lower_rhs, 0)
  const validated = validateL4PortfolioPlan(plan)
  assert.equal(validated.plan_id, plan.plan_id)

  // Execution decision handles the controller-produced beta60 plan cleanly
  const exec = l4TargetExecutionDecision({
    plan: validated,
    symbol: 'D',
    holdings: [],
    nav: 1_000_000,
    cash: 1_000_000,
    dailyRemaining: 1_000_000,
    riskExposureCap: 0.6,
    nameCap: 0.25,
    maxPositions: 4,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
  })
  assert.ok(exec.budgetCap >= 0)

  // Tampering effective_lower_rhs on the controller plan is blocked
  const badRhs = structuredClone(plan)
  ;(badRhs.constraints.exposure_groups!['beta:floor'] as L4WeightedExposureGroup).effective_lower_rhs = -0.1
  assert.throws(() => validateL4PortfolioPlan(badRhs), /l4_plan_group_limit_exceeded/)

  // Tampering weights to violate the beta floor is blocked
  const badWeights = structuredClone(plan)
  for (const sym of Object.keys(badWeights.weights)) {
    const w = sym === 'A' ? 0.2 : 0
    badWeights.weights[sym] = w
    badWeights.targets[sym].weight = w
  }
  assert.throws(() => validateL4PortfolioPlan(badWeights), /l4_plan_group_limit_exceeded/)
})
