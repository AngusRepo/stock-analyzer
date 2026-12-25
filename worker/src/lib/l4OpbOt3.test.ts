import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { readDomainSchema } from './domainSchemaReplay.testSupport'
import { hmmLineage } from './hmmLifecycle'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import {
  L4_OPB_PRIOR_SCHEMA,
  L4_OPB_V3,
  L4_OPB_V3_REWARD,
  L4_OPB_V3_REWARD_EXEC_AWARE,
  l4OpbV3Error,
} from './l4PolicySchema'
import { planEffectiveMaxPerSector, validateL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { checkL4RotationGate } from './l4RotationGate'
import { buildMarketRegimeState } from './marketRegimeState'
import { persistDailyReview, sealDailyReview } from './paperDailyPlan'
import { runIntradayCheck } from './paperEntryTasks'
import { withPaperExecutionScope } from './paperExecutionScope'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { SWING_POLICY_VERSION, applySwingDecay, swingDecayEvidence, type SwingPositionState } from './paperSwingPolicy'
import { replacePendingBuyState } from './pendingBuyStore'
import { ehatFromPlanRow, type PlanTargetRow } from './positionEhat'
import { normalizeRiskConfig, resolvedMaxPerSectorRange, validMaxPerSectorRange } from './riskConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { P7_R33_COHORT_SQL } from './riskChecks/p7Streak'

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

test('l4OpbV3Error validates prior (with required evidence_through and arm_reference_exposure_cap), score_weighting, calibrations, and max_per_sector', () => {
  assert.equal(l4OpbV3Error(baseOpb()), null)

  const valid = baseOpb({
    arm_reference_exposure_cap: 0.45,
    prior: {
      schema: L4_OPB_PRIOR_SCHEMA,
      evidence_sha256: HEX('c'),
      evidence_through: '2026-10-01',
      reward: L4_OPB_V3_REWARD_EXEC_AWARE,
      arm_reference_exposure_cap: 0.45,
      allocator_note: 'ten-year-2018-2026',
      equivalent_sessions: 250,
      live_bleed_guard_k: 2.5,
      arms: { [HEX('d')]: { mean: 0.002, standard_error: 0.0003, sessions: 2019, residual_std: 0.002 } },
    },
    score_weighting_calibrations: { family_equal: sampleHingeCal('family_equal') },
    arms: [
      { id: 'base' },
      { id: 'fam_eq', score_weighting: 'family_equal' },
      { id: 'sector_3', max_per_sector: 3 },
    ],
  })
  assert.equal(l4OpbV3Error(valid), null)

  // Prior with mismatched reward or arm_reference_exposure_cap still passes structural validation
  // so runtime fails closed by discarding prior + recording reason without halting buys (SPEC §11 #2).
  assert.equal(l4OpbV3Error(baseOpb({
    arm_reference_exposure_cap: 0.45,
    prior: { ...(valid as any).prior, reward: L4_OPB_V3_REWARD },
  })), null)
  assert.equal(l4OpbV3Error(baseOpb({
    arm_reference_exposure_cap: 0.30,
    prior: { ...(valid as any).prior, arm_reference_exposure_cap: 0.45 },
  })), null)

  // Missing or invalid live_bleed_guard_k (SPEC §15 #2) rejected (zero default).
  const withoutK = { ...(valid as any).prior }
  delete withoutK.live_bleed_guard_k
  assert.equal(l4OpbV3Error(baseOpb({ prior: withoutK })), 'prior')
  for (const badK of [null, undefined, true, false, 0, -2.5, 10.01, Number.NaN, Number.POSITIVE_INFINITY, '2.5']) {
    assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, live_bleed_guard_k: badK } })), 'prior')
  }
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, live_bleed_guard_k: 10 } })), null)

  // Missing or invalid arm_reference_exposure_cap (CR r3 F1 / SPEC §11 #2) rejected.
  const withoutEref = { ...(valid as any).prior }
  delete withoutEref.arm_reference_exposure_cap
  assert.equal(l4OpbV3Error(baseOpb({ prior: withoutEref })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, arm_reference_exposure_cap: null } })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, arm_reference_exposure_cap: 0 } })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, arm_reference_exposure_cap: 1.1 } })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, arm_reference_exposure_cap: '0.45' } })), 'prior')

  // Missing or invalid evidence_through (SPEC §8 #1 / F5) rejected.
  const withoutThrough = { ...(valid as any).prior }
  delete withoutThrough.evidence_through
  assert.equal(l4OpbV3Error(baseOpb({ prior: withoutThrough })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, evidence_through: '2026-02-30' } })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, evidence_through: 'not-a-date' } })), 'prior')

  // Missing or invalid residual_std (SPEC §17 #5) rejected (fail-closed, zero default).
  assert.equal(l4OpbV3Error(baseOpb({
    prior: { ...(valid as any).prior, arms: { [HEX('d')]: { mean: 0.002, standard_error: 0.0003, sessions: 2019 } } },
  })), 'prior')
  for (const badRs of [null, undefined, true, false, 0, -0.002, Number.NaN, Number.POSITIVE_INFINITY, '0.002']) {
    assert.equal(l4OpbV3Error(baseOpb({
      prior: { ...(valid as any).prior, arms: { [HEX('d')]: { mean: 0.002, standard_error: 0.0003, sessions: 2019, residual_std: badRs } } },
    })), 'prior')
  }

  // Corrupted prior schema / non-positive SE / invalid equivalent_sessions rejected.
  assert.equal(l4OpbV3Error(baseOpb({ prior: { ...(valid as any).prior, schema: 'bad-v0' } })), 'prior')
  assert.equal(l4OpbV3Error(baseOpb({
    prior: { ...(valid as any).prior, arms: { [HEX('d')]: { mean: 0.002, standard_error: 0, sessions: 100, residual_std: 0.002 } } },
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

test('SPEC §4.3 Test 8 (Worker): maxPerSectorRange bounds planEffectiveMaxPerSector', () => {
  assert.equal(validMaxPerSectorRange([1, 3], 2), true)
  assert.equal(validMaxPerSectorRange([3, 4], 2), false)
  assert.equal(validMaxPerSectorRange([3, 1], 2), false)
  assert.equal(validMaxPerSectorRange([0, 3], 2), false)

  const noRange = normalizeRiskConfig({ position: { maxPerSector: 2, maxSingleNamePct: 0.25, minCorrelationOverlap: 20 } })
  assert.deepEqual(resolvedMaxPerSectorRange(noRange.position), [2, 2])
  const plan3 = minimalPlan()
  assert.doesNotThrow(() => validateL4PortfolioPlan(plan3))
  assert.throws(() => planEffectiveMaxPerSector(plan3, noRange), /l4_plan_max_per_sector_out_of_range/)

  const withRange = normalizeRiskConfig({
    position: { maxPerSector: 2, maxPerSectorRange: [1, 3], maxSingleNamePct: 0.25, minCorrelationOverlap: 20 },
  })
  assert.equal(planEffectiveMaxPerSector(plan3, withRange), 3)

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

  const mismatched = minimalPlan({
    opb: { enabled: true, status: 'learned_policy', arm_id: 'sector_1', effective_constraints: { max_per_sector: 1 } },
  })
  assert.throws(() => validateL4PortfolioPlan(mismatched), /l4_plan_max_per_sector_mismatch/)
})

test('SPEC §4.3 Test 8 / F9 W1: real checkL4RotationGate enforces plan effectiveMaxPerSector (kills W1)', async () => {
  const f = l4NativeFixture()
  const day = '2026-10-16'
  const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)
  const planId = HEX('a')
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  // Risk config base maxPerSector=2, range=[1, 3].
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    position: { ...RISK_CONFIG_FIXTURE.position, maxPerSector: 2, maxPerSectorRange: [1, 3] },
  }))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  // Seed 3 TECH stocks (2330, 2317 held; 2327 replacement) and 1 FIN exiting stock (3374).
  f.sqls.core.exec(
    "INSERT INTO stocks(id,symbol,name,market,sector) VALUES"
    + "(1,'2330','tsmc','TWSE','TECH'),(2,'2317','honhai','TWSE','TECH'),"
    + "(3,'2327','yageo','TWSE','TECH'),(4,'3374','xintec','TWSE','FIN')",
  )
  f.ports.nowMs = at('09:30')
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const quote = {
      symbol: '2327', status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100000,
      bid: 100.5, ask: 101, bid_prices: [100.5, 100, 99.9, 99.8, 99.7], ask_prices: [101, 101.5, 102, 102.5, 103],
      bid_volume: 10000, ask_volume: 10000, bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '2327': quote } })
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    throw new Error('unseeded_native_source:' + url)
  }

  const open = at('09:00')
  const bars = [100, 100, 100, 101].flatMap((close, n) =>
    Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })),
  )
  const signal: any = {
    tradeDate: day, nowMs: at('09:20'), label: 'start', bars,
    benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({
      date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98,
    })),
    quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103,
    boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
  }
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
  await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
    pendingBuys: [{
      symbol: '2327', name: 'yageo', signal: 'HOLD', confidence: 0.5, ml_entry_price: 100,
      ml_stop_loss: null, ml_target1: null, ml_target2: null, reason: 'fixture',
      watch_points: ['l4_plan:' + planId], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
    }],
  }))

  const makePlan = (cap: number) => {
    const base: any = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
      signal_date: '2026-10-15', plan_id: planId, parent_plan_id: null,
      policy_identity: HEX('b'), model_checksum: HEX('c'), nav_at_decision: 4e6,
      account_anchor: { order_watermark: 0, cash: 3e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: { '2327': 0.125, '2330': 0.1, '2317': 0.1, '3374': 0 },
      targets: {
        '2327': { weight: 0.125, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2330': { weight: 0.1, current_weight: 0.1, locked: false, expected_return_gross: 0.02 },
        '2317': { weight: 0.1, current_weight: 0.1, locked: false, expected_return_gross: 0.02 },
        '3374': { weight: 0, current_weight: 0.05, locked: false, expected_return_gross: 0.01 },
      },
      constraints: {
        exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.02, max_positions: 5,
        membership_groups: { 'sector:TECH': { symbols: ['2330', '2317', '2327'], max_count: cap, effective_count: cap, inherited_count: 0 } },
      },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 4, preselection: false },
      opb: { enabled: true, status: 'learned_policy', arm_id: `sector_${cap}`, effective_constraints: { max_per_sector: cap } },
    }
    return base
  }
  const sealedExec = {
    schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
    exit_rules: { '3374': { mode: 'selected_ready_or_filled', reason: 'rotation_sector_cap_test', credits: [{ symbol: '2327', credit_start: 0, credit_end: 101_000 }] } },
  }

  try {
    // sector_3 plan: already holding 2 TECH stocks (2330, 2317) + exiting 3374 (FIN); 2327 is 3rd TECH -> MUST PASS!
    const p3 = makePlan(3)
    const rev3 = await sealDailyReview({ plan: p3, tradeDate: day, contextHash: HEX('d'), nowMs: at('08:00'), restrictions: [] })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(planId, p3.signal_date, p3.policy_identity, HEX('f'), JSON.stringify(p3))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(planId)
    await persistDailyReview(f.env.PAPER_DB, p3, rev3, rev3.finalizedAtMs)
    p3.execution_review = rev3
    p3.sealed_execution = sealedExec
    const res3 = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: p3, symbol: '3374', reduceShares: 100, nav: 4e6, cfg: f.cfg,
      positions: [
        { symbol: '3374', shares: 100, entry_date: '2026-10-15' },
        { symbol: '2330', shares: 400, entry_date: '2026-10-15' },
        { symbol: '2317', shares: 400, entry_date: '2026-10-15' },
      ],
      prices: new Map([['3374', 50], ['2330', 1000], ['2317', 1000], ['2327', 101]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 } as any,
    }))).result
    assert.equal(res3.satisfied, true, JSON.stringify(res3))

    // sector_1 plan: holding 1 TECH stock (2330); 2327 is 2nd TECH -> MUST BE BLOCKED (despite base maxPerSector=2)!
    const p1 = makePlan(1)
    const planId1 = HEX('2')
    p1.plan_id = planId1
    p1.weights = { '2327': 0.125, '2330': 0, '2317': 0, '3374': 0 }
    p1.targets['2330'].weight = 0
    p1.targets['2317'].weight = 0
    const rev1 = await sealDailyReview({ plan: p1, tradeDate: day, contextHash: HEX('e'), nowMs: at('08:00'), restrictions: [] })
    f.sqls.paper.exec('DELETE FROM paper_daily_plan_heads_v1; DELETE FROM paper_daily_plan_reviews_v1;')
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(planId1, p1.signal_date, p1.policy_identity, HEX('8'), JSON.stringify(p1))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(planId1)
    await persistDailyReview(f.env.PAPER_DB, p1, rev1, rev1.finalizedAtMs)
    p1.execution_review = rev1
    p1.sealed_execution = sealedExec
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
      pendingBuys: [{
        symbol: '2327', name: 'yageo', signal: 'HOLD', confidence: 0.5, ml_entry_price: 100,
        ml_stop_loss: null, ml_target1: null, ml_target2: null, reason: 'fixture',
        watch_points: ['l4_plan:' + planId1], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
      }],
    }))
    const res1 = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: p1, symbol: '3374', reduceShares: 100, nav: 4e6, cfg: f.cfg,
      positions: [
        { symbol: '3374', shares: 100, entry_date: '2026-10-15' },
        { symbol: '2330', shares: 400, entry_date: '2026-10-15' },
      ],
      prices: new Map([['3374', 50], ['2330', 1000], ['2327', 101]]),
      risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 } as any,
    }))).result
    assert.equal(res1.satisfied, false, JSON.stringify(res1))
    assert.equal(res1.evidence!['2327'].preparedGross, 0)
  } finally {
    f.close()
  }
})

test('SPEC §4.3 Test 8 / F9 W2: real paperEntryTasks (runIntradayCheck) enforces plan effectiveMaxPerSector (kills W2)', async () => {
  async function runEntryScenario(planCap: number, heldTechSymbols: string[]) {
    const f = l4NativeFixture()
    const day = '2026-09-14'
    const sigDay = '2026-09-11'
    const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
    f.ports.allocateL4Private = async () => null
    f.sqls.paper.exec(readDomainSchema('paper'))

    // Risk config base maxPerSector=2, range=[1, 3].
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      position: { ...RISK_CONFIG_FIXTURE.position, maxPerSector: 2, maxPerSectorRange: [1, 3] },
    }))
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS, recent_accuracy_30d: 0.6, computed_at: `${sigDay}T14:40:00+08:00`,
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    f.sqls.core.exec(`INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${sigDay}',30000,10,'green'),('2026-09-10',30000,10,'green')`)
    f.sqls.market.exec(`INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${sigDay}',.6,60)`)
    f.sqls.market.exec(`INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('${sigDay}','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','${sigDay}T14:00:00Z')`)
    f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: sigDay, computedAt: `${sigDay}T14:00:00Z` })))
    f.seedRiskQuality(sigDay)
    f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: HEX('a'), base_artifact_set_checksum: HEX('b') }
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
    useV2PrivatePolicy(f.cfg, { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: HEX('c'), l3_identity: l3 })
    f.cfg.l4Distribution.opb.approved_policy_identity = HEX('e')
    f.kvs.set('trading:config', JSON.stringify(f.cfg))

    f.sqls.core.exec(
      "INSERT INTO stocks(id,symbol,name,market,sector) VALUES"
      + "(1,'2330','tsmc','TWSE','TECH'),(2,'0050','benchmark','TWSE','ETF'),"
      + "(3,'2317','honhai','TWSE','TECH'),(4,'2454','mtk','TWSE','TECH')",
    )
    const dates: string[] = []
    for (let ms = Date.parse(`${sigDay}T00:00:00Z`); dates.length < 60; ms -= 86400000) {
      if (![0, 6].includes(new Date(ms).getUTCDay())) dates.unshift(new Date(ms).toISOString().slice(0, 10))
    }
    for (const d of dates) {
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(2,?,?)').run(d, d === dates.at(-1) ? 100 : 98)
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,?,20,20.5,19.5,20,20,1000000)').run(d)
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,50,51,49,50,50,1000000)').run(d)
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(4,?,80,82,78,80,80,1000000)').run(d)
    }
    for (const sym of heldTechSymbols) {
      const px = sym === '2317' ? 50 : 80
      f.sqls.paper.prepare(
        "INSERT INTO paper_positions(account_id,symbol,shares,avg_cost,entry_price,entry_date) VALUES(1,?,1000,?,?,'2026-09-10')",
      ).run(sym, px, px)
    }

    const planId = HEX('1')
    const planSymbols = planCap === 1 ? ['2330'] : ['2330', ...heldTechSymbols]
    const plan: any = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', execution_scope: 'private_research', account_id: 1,
      signal_date: sigDay, parent_plan_id: null, plan_id: planId,
      policy_identity: HEX('e'), model_checksum: HEX('c'), l3_identity: l3, nav_at_decision: 1_000_000,
      account_anchor: {
        order_watermark: 0, cash: 850_000,
        positions: heldTechSymbols.map(s => ({ symbol: s, shares: 1000 })),
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights: Object.fromEntries(planSymbols.map(s => [s, s === '2330' ? 0.10 : 0.08])),
      targets: Object.fromEntries(planSymbols.map(s => [
        s,
        s === '2330'
          ? { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 }
          : { weight: 0.08, current_weight: 0.08, locked: false, expected_return_gross: 0.02 },
      ])),
      constraints: {
        exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.02, max_positions: 5,
        membership_groups: { 'sector:TECH': { symbols: planSymbols, max_count: planCap, effective_count: planCap, inherited_count: 0 } },
      },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: planSymbols.length, preselection: false },
      opb: { enabled: true, status: 'learned_policy', arm_id: `sector_${planCap}`, effective_constraints: { max_per_sector: planCap } },
      hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)),
    }
    const review = await sealDailyReview({ plan, tradeDate: day, contextHash: HEX('f'), nowMs: at('08:00'), restrictions: [] })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(planId, sigDay, plan.policy_identity, HEX('9'), JSON.stringify(plan))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(planId)
    await persistDailyReview(f.env.PAPER_DB, plan, review, review.finalizedAtMs)

    f.ports.nowMs = at('09:25')
    const open = at('09:00')
    const bars = [20, 20, 20, 20.1].flatMap((close, n) =>
      Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })),
    )
    const sig: any = {
      tradeDate: day, nowMs: at('09:20'), label: 'start', bars,
      benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: 20, benchmarkPreviousClose: 100, previousSession: sigDay,
      benchmarkPriorCloses: dates.map((d, i) => ({ date: d, close: i === dates.length - 1 ? 100 : 98 })),
      quote: { price: 20.1, observedAtMs: at('09:20') }, limitUp: 22, maxBuyPrice: 20.3,
      boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    }
    const auth = authorizeSecondBreakout(sig, assessSecondBreakout(sig, atrPriorWarmupFromTrs([0, 0, 0, 0])))
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2330', auth))
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: day, sourceRecoDate: sigDay, status: 'ready',
      pendingBuys: [{
        symbol: '2330', name: 'tsmc', signal: 'HOLD', confidence: 0.5, ml_entry_price: 20,
        ml_stop_loss: null, ml_target1: null, ml_target2: null, reason: 'fixture',
        watch_points: ['l4_plan:' + planId, 'l4_execution_reference:canonical_signal_close'],
        debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
      }],
    }))

    f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
      const url = String(input)
      const time = new Date(f.ports.nowMs).toISOString()
      const mkQ = (sym: string, px: number) => ({
        symbol: sym, status: 'ok', source_time: time, received_at: time, confirmed_at: time,
        quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
        last: px, price: px, open: px, high: px, low: px, reference_price: px, total_volume: 100000,
        bid: px, ask: px, bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4],
        ask_prices: [px, px + 0.1, px + 0.2, px + 0.3, px + 0.4],
        bid_volume: 100, ask_volume: 100, bid_volumes: Array(5).fill(100), ask_volumes: Array(5).fill(100),
      })
      if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
        return Response.json({ data: { '2330': mkQ('2330', 20.1), '2317': mkQ('2317', 50), '2454': mkQ('2454', 80) } })
      }
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) {
        return Response.json({ data: mkQ('2330', 20.1) })
      }
      if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
      if (url.includes('twse.com.tw')) {
        if (url.includes('punish')) {
          return Response.json({ stat: 'OK', fields: ['公布日期', '證券代號', '證券名稱', '處置起迄時間'], data: [] })
        }
        if (url.includes('notice')) {
          return Response.json({ stat: 'OK', fields: ['證券代號', '證券名稱', '日期'], data: [['9999', 'dummy', '115.09.14']] })
        }
        return Response.json({ stat: 'OK', fields: ['證券代號', '證券名稱', '暫停交易日期', '恢復交易日期', '恢復交易時間'], data: [] })
      }
      if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
      if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['2330'], lot_type: 'odd_lot' })
      if (url.includes('/l5-market-data')) return Response.json({ status: 'ok', quotes: { '2330': { ...mkQ('2330', 20.1), provider: 'shioaji_proxy_orderbook' } } })
      if (url.includes('/kbars/')) {
        const px = url.includes('/0050') ? 100 : 20
        const openMs = at('09:00')
        return Response.json({
          status: 'ok', source: 'streaming_tick_accumulator', completed_only: true, subscribed_at: `${day}T08:55:00.000+08:00`,
          data: Array.from({ length: 25 }, (_, i) => {
            const c = px === 20 && i >= 20 ? 20.1 : px
            return { ts: new Date(openMs + i * 60000).toISOString(), open: c, high: c, low: c, close: c, volume: 100 }
          }),
        })
      }
      if (url.includes('taifex')) return new Response('', { status: 503 })
      throw new Error('unseeded_native_source:' + url)
    }

    try {
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const events = f.sqls.paper.prepare(
        "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE symbol='2330' ORDER BY id",
      ).all() as any[]
      const orders = f.sqls.paper.prepare("SELECT symbol, side, shares FROM paper_orders WHERE symbol='2330'").all() as any[]
      return { events, orders }
    } finally {
      f.close()
    }
  }

  // Case 1 (sector_3): already holding 2 TECH (2317, 2454); base maxPerSector=2, plan effectiveMaxPerSector=3 -> MUST fill 2330 (not hit position_sector_cap)!
  const r3 = await runEntryScenario(3, ['2317', '2454'])
  assert.equal(r3.events.some(e => e.reason === 'position_sector_cap'), false, JSON.stringify(r3.events))
  assert.equal(r3.orders.length, 1, `expected 2330 fill under sector_3: ${JSON.stringify(r3.events)}`)

  // Case 2 (sector_1): holding 1 TECH (2317); base maxPerSector=2, plan effectiveMaxPerSector=1 -> MUST hit position_sector_cap with cap=1!
  const r1 = await runEntryScenario(1, ['2317'])
  const capEvent = r1.events.find(e => e.reason === 'position_sector_cap')
  assert.ok(capEvent, `expected position_sector_cap under sector_1: ${JSON.stringify(r1.events)}`)
  assert.match(String(capEvent.detail_json), /cap=1/)
  assert.equal(r1.orders.length, 0)
})

test('SPEC §4.3 Test 9 (Worker + P7 SQL): entry, rotation, positionEhat, decay exit, and P7 read ONE selected-arm Ê', () => {
  const plan = {
    ...minimalPlan({
      opb: {
        enabled: true, status: 'learned_policy', arm_id: 'fam_eq',
        effective_constraints: { score_weighting: 'family_equal' },
      },
    }),
    r33_projection: { score_weighting: 'family_equal', weighting_calibration_checksum: HEX('b') },
  }

  const entryEhat2330 = plan.targets['2330'].expected_return_gross
  const entryEhat2317 = plan.targets['2317'].expected_return_gross
  assert.equal(entryEhat2330, -0.004)
  assert.equal(entryEhat2317, 0.025)

  // positionEhat.ts
  const row2330: PlanTargetRow = {
    plan_id: plan.plan_id, signal_date: plan.signal_date, payload_signal_date: plan.signal_date,
    r33: 'object', symbol: '2330', target: JSON.stringify(plan.targets['2330']),
  }
  const row2317: PlanTargetRow = { ...row2330, symbol: '2317', target: JSON.stringify(plan.targets['2317']) }
  const r2330 = ehatFromPlanRow(row2330, '2330')
  const r2317 = ehatFromPlanRow(row2317, '2317')
  assert.equal(r2330.status, 'ok')
  assert.equal(r2317.status, 'ok')
  assert.equal(r2330.value, entryEhat2330)
  assert.equal(r2317.value, entryEhat2317)

  // paperSwingPolicy.ts decay exit
  const decayEv2330 = swingDecayEvidence(plan as any, '2330', plan.signal_date)
  const decayEv2317 = swingDecayEvidence(plan as any, '2317', plan.signal_date)
  assert.ok('ehat' in decayEv2330 && decayEv2330.ehat === entryEhat2330)
  assert.ok('ehat' in decayEv2317 && decayEv2317.ehat === entryEhat2317)

  const state: SwingPositionState = {
    policy: 'or15-5m-orl8-20-v1', entryDate: '2026-12-10', entryPrice: 1000, entryOrLow: 980,
  }
  const nextState = applySwingDecay(state, decayEv2330, {
    signalDate: plan.signal_date, openMs: Date.parse('2026-12-16T09:05:00+08:00'),
  })
  assert.equal(nextState.pendingExit?.reason, 'swing_ehat_decay')

  // P7 (p7Streak.ts): synced predictions.ensemble_v2 reads the EXACT same selected-arm Ê (2317 pick > cost, 2330 not pick <= cost)
  const f = l4NativeFixture()
  try {
    f.sqls.learning.exec(
      'DROP TABLE IF EXISTS predictions;'
      + 'CREATE TABLE predictions(id INTEGER PRIMARY KEY AUTOINCREMENT, prediction_date TEXT, stock_id INTEGER, model_name TEXT, '
      + 'forecast_data TEXT, actual_return_pct REAL, generated_at TEXT, verified_at TEXT, '
      + 'verification_label_known_date TEXT, verification_label_end_date TEXT, verification_label_schema_version TEXT);'
      + 'CREATE INDEX idx_pred_model_verified_date ON predictions(model_name, verified_at, prediction_date);',
    )
    const mkForecast = (ehat: number) => JSON.stringify({
      ensemble_v2: {
        semantic_version: 'r33-roster-isotonic-v1',
        target_semantic_version: 'five_session_relative_pool_decimal',
        signal_policy: { schema_version: 'r33-ehat-round-trip-cost-signal-v1', round_trip_cost: 0.004 },
        forecast_horizon_bars: 5,
        artifact_id: 'r33-roster:2026-12:deadbeef',
        score_weighting: 'family_equal',
        forecast_return_5bar: ehat,
        r33: { role: 'pool', expected_excess: ehat, score_weighting: 'family_equal' },
      },
    })
    const ins = f.sqls.learning.prepare(
      "INSERT INTO predictions(prediction_date,stock_id,model_name,forecast_data,actual_return_pct,generated_at,verified_at,verification_label_known_date,verification_label_end_date,verification_label_schema_version) "
      + "VALUES('2026-12-15',?,'ensemble',?,?,'2026-12-15 15:00:00','2026-12-22 15:00:00','2026-12-22','2026-12-22','next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4')",
    )
    ins.run(1, mkForecast(entryEhat2330!), -0.05)  // 2330: fam_eq Ê = -0.004 (NOT picked by P7!)
    ins.run(2, mkForecast(entryEhat2317!), 0.04)   // 2317: fam_eq Ê = +0.025 > 0.004 (PICKED by P7!)
    const row = f.sqls.learning.prepare(P7_R33_COHORT_SQL).get(
      '2026-10-01', '2026-12-22 23:59:59', '2026-12-22 23:59:59', '2026-12-22', '2026-12-22',
    ) as any
    assert.equal(row.pool_n, 2)
    assert.equal(row.picks, 1) // ONLY 2317 cleared cost under fam_eq Ê
    assert.ok(Math.abs(row.excess - (0.04 - (-0.005))) < 1e-12)
  } finally {
    f.close()
  }
})
