import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

import {
  L4_OPB_PRIOR_SCHEMA,
  L4_OPB_V3,
  L4_OPB_V3_REWARD,
  L4_OPB_V3_REWARD_EXEC_AWARE,
  l4OpbV3Error,
} from './l4PolicySchema'
import { planEffectiveMaxPerSector, validateL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { applySwingDecay, swingDecayEvidence, type SwingPositionState } from './paperSwingPolicy'
import { ehatFromPlanRow, type PlanTargetRow } from './positionEhat'
import { resolvedMaxPerSectorRange, validMaxPerSectorRange, normalizeRiskConfig } from './riskConfig'

const HEX = (ch: string) => ch.repeat(64)

function baseOpb(overrides: Record<string, unknown> = {}) {
  return {
    schema_version: L4_OPB_V3,
    enabled: true,
    reward: L4_OPB_V3_REWARD_EXEC_AWARE,
    reward_window_observations: 60,
    reward_half_life_observations: 20,
    family_error_rate: 0.10,
    hac_lag_sessions: 19,
    critical_value_simulations: 5000,
    min_exposure_ratio: 0.5,
    inert_counterfactual: { enabled: false, reference_exposure_cap: null, reference_name_cap: null },
    cutover_warm_start: { enabled: false, max_observations: 0 },
    arms: [{ id: 'base' }, { id: 'ra_3p5', risk_aversion: 3.5 }],
    ...overrides,
  }
}

function sampleHingeCal(scheme = 'family_equal') {
  return {
    schema_version: 'r33-roster-hinge-excess-v1',
    variant: 'mean_z',
    model_order: ['LightGBM', 'ExtraTrees', 'TabM', 'GNN'],
    horizon_sessions: 5,
    curve: { kind: 'hinge', intercept: -0.004, slope: 0.02, knot: 0.5, score_cap: 2.0 },
    inputs: { estimator: 'r33-purged-cv-hinge-v1', score_weighting: scheme, source_calibration_checksum: HEX('a') },
    payload_checksum: HEX('b'),
  }
}

function minimalPlan(overrides: Partial<L4PortfolioPlan> & Record<string, any> = {}): L4PortfolioPlan {
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'paper',
    account_id: 1,
    signal_date: '2026-12-15',
    parent_plan_id: null,
    plan_id: HEX('1'),
    policy_identity: HEX('2'),
    model_checksum: HEX('3'),
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 1,
      cash: 850_000,
      positions: [{ symbol: '2330', shares: 150 }],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights: { '2330': 0.15, '2317': 0.20, '2454': 0.20 },
    targets: {
      '2330': { weight: 0.15, current_weight: 0.15, locked: false, expected_return_gross: -0.004 },
      '2317': { weight: 0.20, current_weight: 0, locked: false, expected_return_gross: 0.025 },
      '2454': { weight: 0.20, current_weight: 0, locked: false, expected_return_gross: 0.022 },
    },
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.25,
      min_weight: 0.02,
      max_positions: 5,
      membership_groups: {
        'sector:TECH': { symbols: ['2330', '2317', '2454'], max_count: 3, effective_count: 3, inherited_count: 0 },
      },
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: 3,
      preselection: false,
    },
    opb: {
      enabled: true,
      status: 'learned_policy',
      arm_id: 'sector_3',
      effective_constraints: { max_per_sector: 3 },
    },
    ...overrides,
  }
}

test('l4OpbV3Error validates prior, score_weighting, score_weighting_calibrations, and max_per_sector', () => {
  // Baseline without prior or new keys still passes.
  assert.equal(l4OpbV3Error(baseOpb()), null)

  // Valid prior + score_weighting + max_per_sector passes.
  const valid = baseOpb({
    prior: {
      schema: L4_OPB_PRIOR_SCHEMA,
      evidence_sha256: HEX('c'),
      reward: L4_OPB_V3_REWARD_EXEC_AWARE,
      allocator_note: 'ten-year-2018-2026',
      equivalent_sessions: 250,
      arms: { [HEX('d')]: { mean: 0.002, standard_error: 0.0003, sessions: 2019 } },
    },
    score_weighting_calibrations: { family_equal: sampleHingeCal('family_equal') },
    arms: [
      { id: 'base' },
      { id: 'fam_eq', score_weighting: 'family_equal' },
      { id: 'sector_3', max_per_sector: 3 },
    ],
  })
  assert.equal(l4OpbV3Error(valid), null)

  // Prior with mismatched reward still passes structural validation so runtime fails closed with reason.
  assert.equal(l4OpbV3Error(baseOpb({
    prior: { ...(valid as any).prior, reward: L4_OPB_V3_REWARD },
  })), null)

  // Corrupted prior schema / non-positive SE / invalid equivalent_sessions rejected.
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, schema: 'bad-v0' } })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({
    prior: { ...(valid as any).prior, arms: { [HEX('d')]: { mean: 0.002, standard_error: 0, sessions: 100 } } },
  })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, equivalent_sessions: 0 } })), 'prior')

  // score_weighting arm without sealed score_weighting_calibrations rejected.
  assert.equal(l4OpbV3Error(baseOpb({
    arms: [{ id: 'base' }, { id: 'fam_eq', score_weighting: 'family_equal' }],
  })), 'score_weighting_calibrations')

  // Unknown score_weighting or non-positive/float max_per_sector rejected.
  assert.equal(l4OpbV3Error(baseOpb({
    arms: [{ id: 'base' }, { id: 'bad_w', score_weighting: 'custom' }],
  })), 'arms')
  assert.equal(l4OpbV3Error(baseOpb({
    arms: [{ id: 'base' }, { id: 'bad_s', max_per_sector: 2.5 }],
  })), 'arms')
  assert.equal(l4OpbV3Error(baseOpb({
    arms: [{ id: 'base' }, { id: 'bad_s0', max_per_sector: 0 }],
  })), 'arms')
})

test('SPEC §4.3 Test 8 (Worker): maxPerSectorRange bounds planEffectiveMaxPerSector and matches controller', () => {
  assert.equal(validMaxPerSectorRange([1, 3], 2), true)
  assert.equal(validMaxPerSectorRange([3, 4], 2), false) // base 2 outside range
  assert.equal(validMaxPerSectorRange([3, 1], 2), false) // inverted
  assert.equal(validMaxPerSectorRange([0, 3], 2), false) // < 1

  // Absent maxPerSectorRange => only current maxPerSector (2) allowed.
  const noRange = normalizeRiskConfig({ position: { maxPerSector: 2, maxSingleNamePct: 0.25, minCorrelationOverlap: 20 } })
  assert.deepEqual(resolvedMaxPerSectorRange(noRange.position), [2, 2])
  const plan3 = minimalPlan()
  assert.doesNotThrow(() => validateL4PortfolioPlan(plan3))
  assert.throws(() => planEffectiveMaxPerSector(plan3, noRange), /l4_plan_max_per_sector_out_of_range/)

  // With maxPerSectorRange=[1, 3], Worker accepts sealed 3 (same cap as controller!).
  const withRange = normalizeRiskConfig({
    position: { maxPerSector: 2, maxPerSectorRange: [1, 3], maxSingleNamePct: 0.25, minCorrelationOverlap: 20 },
  })
  assert.equal(planEffectiveMaxPerSector(plan3, withRange), 3)

  // Plan with max_per_sector=4 outside [1, 3] is rejected.
  const plan4 = minimalPlan({
    constraints: {
      exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.02, max_positions: 5,
      membership_groups: {
        'sector:TECH': { symbols: ['2330', '2317', '2454'], max_count: 4, effective_count: 4, inherited_count: 0 },
      },
    },
    opb: { enabled: true, status: 'learned_policy', arm_id: 'sector_4', effective_constraints: { max_per_sector: 4 } },
  })
  assert.throws(() => planEffectiveMaxPerSector(plan4, withRange), /l4_plan_max_per_sector_out_of_range/)

  // Plan whose opb.effective_constraints.max_per_sector disagrees with membership_groups fails validation.
  const mismatched = minimalPlan({
    opb: { enabled: true, status: 'learned_policy', arm_id: 'sector_1', effective_constraints: { max_per_sector: 1 } },
  })
  assert.throws(() => validateL4PortfolioPlan(mismatched), /l4_plan_max_per_sector_mismatch/)

  // Verify BOTH Worker enforcement sites (l4RotationGate.ts & paperEntryTasks.ts) use planEffectiveMaxPerSector.
  const rotationSrc = readFileSync('src/lib/l4RotationGate.ts', 'utf8')
  const entrySrc = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
  assert.match(rotationSrc, /planEffectiveMaxPerSector\(plan,\s*riskCfg\)/)
  assert.match(entrySrc, /planEffectiveMaxPerSector\(plan,\s*riskCfg\)/)
})

test('SPEC §4.3 Test 9 (Worker): entry, rotation, positionEhat, and decay exit read the exact same selected-arm Ê', () => {
  // Suppose on 2026-12-15 OPB chose fam_eq: 2330 has fam_eq Ê = -0.004 (base was +0.015), 2317 has +0.025.
  const plan = {
    ...minimalPlan({
      opb: {
        enabled: true, status: 'learned_policy', arm_id: 'fam_eq',
        effective_constraints: { score_weighting: 'family_equal' },
      },
    }),
    r33_projection: { score_weighting: 'family_equal', weighting_calibration_checksum: HEX('b') },
  }

  // 1. Entry & rotation target Ê on the plan
  const entryEhat2330 = plan.targets['2330'].expected_return_gross
  const entryEhat2317 = plan.targets['2317'].expected_return_gross
  assert.equal(entryEhat2330, -0.004)
  assert.equal(entryEhat2317, 0.025)

  // 2. positionEhat.ts (positions API)
  const row2330: PlanTargetRow = {
    plan_id: plan.plan_id,
    signal_date: plan.signal_date,
    payload_signal_date: plan.signal_date,
    r33: 'object',
    symbol: '2330',
    target: JSON.stringify(plan.targets['2330']),
  }
  const row2317: PlanTargetRow = {
    ...row2330,
    symbol: '2317',
    target: JSON.stringify(plan.targets['2317']),
  }
  const pos2330 = ehatFromPlanRow(row2330, '2330')
  const pos2317 = ehatFromPlanRow(row2317, '2317')
  assert.equal(pos2330.status, 'ok')
  assert.equal(pos2317.status, 'ok')
  assert.equal(pos2330.value, entryEhat2330)
  assert.equal(pos2317.value, entryEhat2317)

  // 3. paperSwingPolicy.ts decay exit reads the exact same Ê and triggers swing_ehat_decay on 2330 (-0.004 <= 0)!
  const decayEv2330 = swingDecayEvidence(plan as any, '2330', plan.signal_date)
  const decayEv2317 = swingDecayEvidence(plan as any, '2317', plan.signal_date)
  assert.ok('ehat' in decayEv2330 && decayEv2330.ehat === entryEhat2330)
  assert.ok('ehat' in decayEv2317 && decayEv2317.ehat === entryEhat2317)

  const state: SwingPositionState = {
    policy: 'or15-5m-orl8-20-v1',
    entryDate: '2026-12-10',
    entryPrice: 1000,
    entryOrLow: 980,
  }
  const nextState = applySwingDecay(state, decayEv2330, {
    signalDate: plan.signal_date,
    openMs: Date.parse('2026-12-16T09:05:00+08:00'),
  })
  assert.equal(nextState.pendingExit?.reason, 'swing_ehat_decay')
})
