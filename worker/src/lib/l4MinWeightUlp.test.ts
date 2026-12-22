// Card #739: L4 planner min_weight 1 ULP upward bump so exact-30k planned targets
// never land at 29999.999999999996 and get blocked by Worker's strict `budget < minPosVal`
// check (`allocator_budget_below_min` at paperEntryTasks.ts:2010).
// Worker comparison stays strict — single responsibility lives in the Python planner.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { delimiter, resolve } from 'node:path'
import test from 'node:test'
import { l4TargetExecutionDecision, type L4PortfolioPlan } from './l4PortfolioPlan'
import { riskNameCap } from './riskPositionSizing'

const PROD_CLIFF_NAV = 946_458.33
const MIN_POS_VAL = 30_000
const ML_CONTROLLER_PY_ENV = {
  ...process.env,
  PYTHONPATH: [
    resolve(process.cwd(), '..'),
    resolve(process.cwd(), '../ml-controller'),
    resolve(process.cwd(), '../ml-controller/tests'),
    process.env.PYTHONPATH ?? '',
  ]
    .filter(Boolean)
    .join(delimiter),
}

const makePlan = (weight: number, minWeight: number, nameCap: number, nav = PROD_CLIFF_NAV): L4PortfolioPlan => ({
  schema_version: 'l4-portfolio-plan-v1',
  owner: 'l4_distribution',
  account_id: 1,
  signal_date: '2026-12-16',
  plan_id: 'a'.repeat(64),
  parent_plan_id: null,
  policy_identity: 'b'.repeat(64),
  model_checksum: 'c'.repeat(64),
  nav_at_decision: nav,
  account_anchor: {
    order_watermark: 0,
    cash: nav,
    positions: [],
    settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
  },
  weights: { '2317': weight },
  targets: {
    '2317': {
      weight,
      current_weight: 0,
      locked: false,
      expected_return_gross: 0.026425,
    },
  },
  constraints: {
    exposure_cap: 0.5,
    name_cap: nameCap,
    min_weight: minWeight,
    max_positions: 5,
  },
  proof: {
    within_tolerance: true,
    absolute_objective_gap: 0,
    tolerance: 1e-8,
    evaluated_candidate_count: 1,
    preselection: false,
  },
  opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
})

const evalBudgetAndGate = (weight: number, minWeight: number, nameCap: number, nav = PROD_CLIFF_NAV) => {
  const plan = makePlan(weight, minWeight, nameCap, nav)
  const decision = l4TargetExecutionDecision({
    plan,
    symbol: '2317',
    holdings: [],
    nav,
    cash: nav,
    dailyRemaining: nav,
    riskExposureCap: 0.5,
    nameCap,
    maxPositions: 5,
    hardVeto: false,
    feeRate: 0.001425,
    minCommission: 20,
    hardNameCap: 0.25,
    minPositionValue: MIN_POS_VAL,
  })
  // Mirrors paperEntryTasks.ts:1998 & :2010 strict budget < minPosVal gate (no tolerance).
  const budget = Math.min(decision.budgetCap, nav * nameCap, nav)
  const blockedAsBelowMin = budget < MIN_POS_VAL
  return { decision, budget, blockedAsBelowMin }
}

test('un-bumped raw 30000/946458.33 hits strict budget < minPosVal cliff, while 1-ULP bumped weight passes', () => {
  // Negative control: raw division without ULP bump lands at 29999.999999999996 < 30000 -> blocked!
  const rawWeight = MIN_POS_VAL / PROD_CLIFF_NAV
  assert.equal(rawWeight * PROD_CLIFF_NAV < MIN_POS_VAL, true, 'precondition: raw weight rounds under 30k')
  const rawRes = evalBudgetAndGate(rawWeight, rawWeight, 0.25)
  assert.equal(rawRes.decision.action, 'buy')
  assert.equal(
    rawRes.blockedAsBelowMin,
    true,
    `expected un-bumped raw weight to trigger allocator_budget_below_min, got budget=${rawRes.budget}`,
  )

  // Positive case: 1-ULP bumped weight (matching riskNameCap & Python min_weight_for_value) clears strict gate.
  const bumpedWeight = rawWeight * (1 + Number.EPSILON)
  const cliffNameCap = riskNameCap({
    configuredSingleNameCap: 0.25,
    greenTargetExposure: 0.95,
    totalExposure: 0.1,
    halt: false,
    newBuyMinValue: { minPositionValue: MIN_POS_VAL, nav: PROD_CLIFF_NAV },
  })
  assert.equal(bumpedWeight, cliffNameCap, 'Python min_weight_for_value matches riskNameCap floor bit-for-bit')

  for (const nameCap of [0.25, cliffNameCap]) {
    const okRes = evalBudgetAndGate(bumpedWeight, bumpedWeight, nameCap)
    assert.equal(okRes.decision.action, 'buy')
    assert.equal(
      okRes.blockedAsBelowMin,
      false,
      `expected bumped weight (nameCap=${nameCap}) to clear strict budget < minPosVal, got budget=${okRes.budget}`,
    )
    assert.ok(okRes.budget >= MIN_POS_VAL, `budget=${okRes.budget} < ${MIN_POS_VAL}`)
  }
})

test(
  'Python planner (v2 risk_envelope + v1 runtime + allocate) emitted JSON weights clear Worker strict budget < minPosVal at prod NAV 946458.33',
  { skip: process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs ml-controller Python env' },
  () => {
    const pyCode = [
      'import json, sys, numpy as np',
      'from copy import deepcopy',
      'from services.l4_distribution_runtime import run',
      'from services.l4_opb_selection import risk_envelope',
      'from services.l4_portfolio import allocate',
      'from test_l4_distribution_runtime import fixture as v1_fixture',
      'from test_l4_opb_v2 import v2_fixture',
      'inp = json.loads(sys.stdin.read())',
      'nav = inp["nav"]',
      'min_val = inp["min_val"]',
      'cliff_cap = inp["cliff_cap"]',
      '# 1) Real v2 risk_envelope + binding allocate() at name_cap=0.25 (floor binds via optimizer)',
      'env_v2 = risk_envelope({"risk_limits": {"exposure_cap": 0.5, "name_cap": 0.25, "max_positions": 5, "min_trade_value": min_val}, "fees": {"buy_cost": 0.001425, "sell_cost": 0.004425}}, nav)',
      'alloc_binding = allocate(',
      '    symbols=["2330", "2317"],',
      '    expected_gross=[0.05, 0.026425],',
      '    covariance=np.array([[0.04, 0.0], [0.0, 0.25]]),',
      '    current_weights=[0.0, 0.0],',
      '    exposure_cap=env_v2["exposure_cap"],',
      '    name_cap=env_v2["name_cap"],',
      '    min_weight=env_v2["min_weight"],',
      '    max_positions=env_v2["max_positions"],',
      '    buy_cost=env_v2["buy_cost"],',
      '    sell_cost=env_v2["sell_cost"],',
      '    risk_aversion=2.0,',
      ')',
      '# 2) Real v2 l4_distribution_runtime.run at Red+P5 30k cliff (name_cap == cliff_cap)',
      'recs_v2, pol_v2, hist_v2 = v2_fixture()',
      'pol_v2["runtime"]["account"]["nav"] = nav',
      'pol_v2["runtime"]["account"]["available_cash"] = nav',
      'pol_v2["runtime"]["account"]["risk_limits"].update(exposure_cap=0.10, name_cap=cliff_cap, max_positions=5, min_trade_value=min_val)',
      'plan_v2 = run(deepcopy(recs_v2), deepcopy(pol_v2), return_history=hist_v2)[0]["_l4_portfolio_plan"]',
      '# 3) Real v1 l4_distribution_runtime.run at Red+P5 30k cliff',
      'recs_v1, pol_v1, hist_v1 = v1_fixture()',
      'pol_v1["constraints"]["min_weight"] = 0.0',
      'pol_v1["runtime"]["account"]["nav"] = nav',
      'pol_v1["runtime"]["account"]["available_cash"] = nav',
      'pol_v1["runtime"]["account"]["risk_limits"] = {"exposure_cap": 0.10, "name_cap": cliff_cap, "max_positions": 5, "min_trade_value": min_val, "buys_halted": False}',
      'pol_v1["runtime"]["account"]["fees"] = {"buy_cost": 0.001425, "sell_cost": 0.004425}',
      'plan_v1 = run(deepcopy(recs_v1), deepcopy(pol_v1), return_history=hist_v1)[0]["_l4_portfolio_plan"]',
      'print("RESULT_JSON:" + json.dumps({',
      '    "binding_min_weight": env_v2["min_weight"],',
      '    "binding_weight": alloc_binding["weights"]["2317"],',
      '    "v2_min_weight": plan_v2["constraints"]["min_weight"],',
      '    "v2_active": [w for w in plan_v2["weights"].values() if w > 1e-7],',
      '    "v1_min_weight": plan_v1["constraints"]["min_weight"],',
      '    "v1_active": [w for w in plan_v1["weights"].values() if w > 1e-7],',
      '}))',
    ].join('\n')

    const cliffCap = riskNameCap({
      configuredSingleNameCap: 0.25,
      greenTargetExposure: 0.95,
      totalExposure: 0.1,
      halt: false,
      newBuyMinValue: { minPositionValue: MIN_POS_VAL, nav: PROD_CLIFF_NAV },
    })

    const proc = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', pyCode], {
      input: JSON.stringify({ nav: PROD_CLIFF_NAV, min_val: MIN_POS_VAL, cliff_cap: cliffCap }),
      encoding: 'utf8',
      env: ML_CONTROLLER_PY_ENV,
    })
    assert.equal(proc.status, 0, proc.stderr)
    const jsonLine = proc.stdout
      .split(/\r?\n/)
      .find(line => line.startsWith('RESULT_JSON:'))
    assert.ok(jsonLine, `missing RESULT_JSON line in stdout: ${proc.stdout}`)
    const out = JSON.parse(jsonLine.slice('RESULT_JSON:'.length)) as {
      binding_min_weight: number
      binding_weight: number
      v2_min_weight: number
      v2_active: number[]
      v1_min_weight: number
      v1_active: number[]
    }

    // 1) Optimizer binding floor case (name_cap = 0.25 > min_weight).
    const binding = evalBudgetAndGate(out.binding_weight, out.binding_min_weight, 0.25)
    assert.equal(binding.decision.action, 'buy')
    assert.equal(
      binding.blockedAsBelowMin,
      false,
      `binding floor weight ${out.binding_weight} produced budget=${binding.budget} < ${MIN_POS_VAL}`,
    )

    // 2) v2 runtime Red+P5 30k cliff.
    assert.ok(out.v2_active.length >= 1, 'expected at least 1 active position in v2 plan')
    for (const w of out.v2_active) {
      const res = evalBudgetAndGate(w, out.v2_min_weight, cliffCap)
      assert.equal(res.decision.action, 'buy')
      assert.equal(res.blockedAsBelowMin, false, `v2 weight ${w} produced budget=${res.budget} < ${MIN_POS_VAL}`)
    }

    // 3) v1 runtime Red+P5 30k cliff.
    assert.ok(out.v1_active.length >= 1, 'expected at least 1 active position in v1 plan')
    for (const w of out.v1_active) {
      const res = evalBudgetAndGate(w, out.v1_min_weight, cliffCap)
      assert.equal(res.decision.action, 'buy')
      assert.equal(res.blockedAsBelowMin, false, `v1 weight ${w} produced budget=${res.budget} < ${MIN_POS_VAL}`)
    }
  },
)
