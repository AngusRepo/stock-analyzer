// board#802 (Wei 12/21 AQ): A2 same-plan pooled rotation fallback, B unfillable-buy feedback, and KV schema.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  DEFAULT_TRADING_CONFIG,
  L4_ROTATION_CONFIG_DEFAULTS,
  L4_UNFILLABLE_FEEDBACK_DEFAULTS,
  buildChampionTradingConfig,
  computeConfigHash,
  invalidateConfigCache,
  resolveL4RotationConfig,
  resolveL4UnfillableFeedbackConfig,
  validateTradingConfig,
} from './tradingConfig'
import {
  POOLED_ROTATION_ORDERS_SQL,
  checkL4RotationGate,
  pooledRotationAllocation,
  pooledRotationLegSymbols,
} from './l4RotationGate'
import { evaluateL4ExitDecision } from './paperExitTasks'
import { l4TargetExitShares, type L4PortfolioPlan } from './l4PortfolioPlan'
import {
  INFRA_OR_NON_MARKET_REASONS,
  MARKET_STRUCTURE_UNFILLABLE_REASONS,
  UNFILLABLE_FEEDBACK_EVENTS_SQL,
  UNFILLABLE_FEEDBACK_ORDERS_SQL,
  UNFILLABLE_FEEDBACK_PLANS_SQL,
  computeUnfillableBuysFromRecords,
  isMarketStructureUnfillableReason,
  listRecentTradingDays,
  listUnfillableBuys,
  utcTimestampToTwDate,
} from './l4UnfillableFeedback'
import { captureL4AccountContext } from './l4AccountContext'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'

function makePlan1217For1218(overrides?: {
  backfills?: Array<{ fromSymbol: string; toSymbol: string; weight: number; cutoff: string; expectedReturnGross: number; roundTripCost: number; atMs: number }>
  extraTarget?: Record<string, { weight: number; current_weight: number; locked: boolean; expected_return_gross: number }>
}): L4PortfolioPlan {
  const planId = '6cca909b0479bb1ff7d1ea8241bc4890559c8ebe38a86a202e2d7fe3dbeff6aa'
  const weights: Record<string, number> = {
    '1216': 0.031531937232988215,
    '2412': 0.03630587253006263,
    '3045': 0.031531937232988215,
    '4763': 0,
    '6199': 0.04799867405659256,
    '8932': 0.052631578947368425,
  }
  const targets: L4PortfolioPlan['targets'] = {
    '1216': { weight: weights['1216'], current_weight: 0, locked: false, expected_return_gross: 0.011127621359338489 },
    '2412': { weight: weights['2412'], current_weight: weights['2412'], locked: false, expected_return_gross: 0.011516493979862007 },
    '3045': { weight: weights['3045'], current_weight: 0, locked: false, expected_return_gross: 0.01053042411251613 },
    '4763': { weight: 0, current_weight: 0.032162575977647975, locked: false, expected_return_gross: 0.0038640359604869665 },
    '6199': { weight: weights['6199'], current_weight: 0, locked: false, expected_return_gross: 0.012558117026918402 },
    '8932': { weight: weights['8932'], current_weight: 0, locked: false, expected_return_gross: 0.018780079040142363 },
    ...(overrides?.extraTarget ?? {}),
  }
  for (const [sym, t] of Object.entries(overrides?.extraTarget ?? {})) {
    weights[sym] = t.weight
  }
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-17',
    plan_id: planId,
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 945_860,
    account_anchor: {
      order_watermark: 146,
      cash: 850_323.33,
      positions: [{ symbol: '2412', shares: 202 }, { symbol: '4763', shares: 1000 }],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 35_951 },
    },
    weights,
    targets,
    constraints: { exposure_cap: 0.20, name_cap: 0.052631578947368425, min_weight: 0.031531937232988215, max_positions: 5 },
    proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '4763': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 0, credit_end: 30_421.24472626507 }],
        },
      },
    },
    execution_review: {
      schema: 'paper-daily-review-v1',
      tradeDate: '2026-12-18',
      planId,
      contextHash: 'e'.repeat(64),
      finalizedAtMs: Date.parse('2026-12-18T08:30:00+08:00'),
      weights: { ...weights },
      reasons: Object.fromEntries(Object.keys(weights).map((k) => [k, [] as string[]])),
      revision: overrides?.backfills?.length ? 1 : 0,
      previousHash: null,
      checksum: 'd'.repeat(64),
      ...(overrides?.backfills ? { backfills: overrides.backfills } : {}),
    },
  }
}

function makePlan1218ThreeRules(): L4PortfolioPlan {
  const planId = 'fb2e9240756e33456b1c0164b8ee54dd479e4acd2c478121a37bdc5d6521d395'
  const weights: Record<string, number> = {
    '1216': 0,
    '2412': 0,
    '4763': 0,
    '6199': 0.04706979983287456,
    '2880': 0.17894736842105266,
    '3045': 0.17894736842105266,
    '3293': 0.10083419276865711,
    '8932': 0.17420127055636303,
  }
  const targets: L4PortfolioPlan['targets'] = {
    '1216': { weight: 0, current_weight: 0.03173295488263915, locked: false, expected_return_gross: 0.013735778480475806 },
    '2412': { weight: 0, current_weight: 0.03663168747881614, locked: false, expected_return_gross: 0.013642979350182813 },
    '4763': { weight: 0, current_weight: 0.03253697022440407, locked: false, expected_return_gross: 0.00240102651645091 },
    '6199': { weight: weights['6199'], current_weight: weights['6199'], locked: false, expected_return_gross: 0.012953614283533348 },
    '2880': { weight: weights['2880'], current_weight: 0, locked: false, expected_return_gross: 0.015233821619702555 },
    '3045': { weight: weights['3045'], current_weight: 0, locked: false, expected_return_gross: 0.012714987976811656 },
    '3293': { weight: weights['3293'], current_weight: 0, locked: false, expected_return_gross: 0.012237735256855776 },
    '8932': { weight: weights['8932'], current_weight: 0, locked: false, expected_return_gross: 0.019993091697684335 },
  }
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-18',
    plan_id: planId,
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 945_669,
    account_anchor: {
      order_watermark: 148,
      cash: 886_274.33,
      positions: [
        { symbol: '1216', shares: 391 },
        { symbol: '2412', shares: 202 },
        { symbol: '4763', shares: 1000 },
        { symbol: '6199', shares: 244 },
      ],
      settlement: { unsettledBuyAmount: 75_802.9, unsettledSellAmount: 0 },
    },
    weights,
    targets,
    constraints: { exposure_cap: 0.68, name_cap: 0.17894736842105266, min_weight: 0.031538258698937706, max_positions: 5 },
    proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '1216': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 0, credit_end: 30_008.867853309035 }],
        },
        '2412': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 30_008.867853309035, credit_end: 64_650.267853309035 }],
        },
        '4763': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 64_650.267853309035, credit_end: 95_419.46785330904 }],
        },
      },
    },
    execution_review: {
      schema: 'paper-daily-review-v1',
      tradeDate: '2026-12-21',
      planId,
      contextHash: 'e'.repeat(64),
      finalizedAtMs: Date.parse('2026-12-21T08:30:00+08:00'),
      weights: { ...weights },
      reasons: Object.fromEntries(Object.keys(weights).map((k) => [k, [] as string[]])),
      revision: 0,
      previousHash: null,
      checksum: 'd'.repeat(64),
    },
  }
}

test('T3: KV resolvers degrade per-field with warnings, preserve Paper grant digest, and match manifest.json schema', async () => {
  assert.ok(!('l4Rotation' in DEFAULT_TRADING_CONFIG.position), 'DEFAULT_TRADING_CONFIG must omit l4Rotation')
  assert.ok(!('l4UnfillableFeedback' in DEFAULT_TRADING_CONFIG.position), 'DEFAULT_TRADING_CONFIG must omit l4UnfillableFeedback')

  const merged = buildChampionTradingConfig({})
  assert.ok(!('l4Rotation' in merged.position))
  assert.ok(!('l4UnfillableFeedback' in merged.position))
  const baselineHash = await computeConfigHash(merged)
  assert.equal(await computeConfigHash(buildChampionTradingConfig({ position: {} })), baselineHash)

  // Missing sections resolve to default OFF with zero warnings.
  assert.deepEqual(resolveL4RotationConfig(merged), { values: { pooledFallback: false }, warnings: [] })
  assert.deepEqual(resolveL4UnfillableFeedbackConfig(merged), {
    values: { enabled: false, consecutiveSessions: 2, blockSessions: 3 },
    warnings: [],
  })

  // Valid sections resolve verbatim.
  const validCfg = buildChampionTradingConfig({
    position: {
      maxPositions: 5,
      l4Rotation: { pooledFallback: true },
      l4UnfillableFeedback: { enabled: true, consecutiveSessions: 3, blockSessions: 5 },
    },
    exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
  })
  assert.deepEqual(validateTradingConfig(validCfg), [])
  assert.deepEqual(resolveL4RotationConfig(validCfg), { values: { pooledFallback: true }, warnings: [] })
  assert.deepEqual(resolveL4UnfillableFeedbackConfig(validCfg), {
    values: { enabled: true, consecutiveSessions: 3, blockSessions: 5 },
    warnings: [],
  })

  // Invalid fields degrade ONLY that field + warning without failing validateTradingConfig.
  const badCases = [
    { raw: 'bad', expectedField: 'position.l4Rotation', expected: { pooledFallback: false } },
    { raw: [], expectedField: 'position.l4Rotation', expected: { pooledFallback: false } },
    { raw: { pooledFallback: 'true' }, expectedField: 'position.l4Rotation.pooledFallback', expected: { pooledFallback: false } },
    { raw: { pooledFallback: true, unknownKnob: 1 }, expectedField: 'position.l4Rotation.unknownKnob', expected: { pooledFallback: true } },
  ]
  for (const tc of badCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, l4Rotation: tc.raw as any },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [])
    const res = resolveL4RotationConfig(cfg)
    assert.deepEqual(res.values, tc.expected)
    assert.ok(res.warnings.some((w) => w.field === tc.expectedField), JSON.stringify(res.warnings))
  }

  const badFeedbackCases = [
    { raw: 123, field: 'position.l4UnfillableFeedback', expected: { enabled: false, consecutiveSessions: 2, blockSessions: 3 } },
    { raw: { enabled: 'yes', consecutiveSessions: 4, blockSessions: 6 }, field: 'position.l4UnfillableFeedback.enabled', expected: { enabled: false, consecutiveSessions: 4, blockSessions: 6 } },
    { raw: { enabled: true, consecutiveSessions: 0, blockSessions: 5 }, field: 'position.l4UnfillableFeedback.consecutiveSessions', expected: { enabled: true, consecutiveSessions: 2, blockSessions: 5 } },
    { raw: { enabled: true, consecutiveSessions: 6, blockSessions: 5 }, field: 'position.l4UnfillableFeedback.consecutiveSessions', expected: { enabled: true, consecutiveSessions: 2, blockSessions: 5 } },
    { raw: { enabled: true, consecutiveSessions: 2.5, blockSessions: 5 }, field: 'position.l4UnfillableFeedback.consecutiveSessions', expected: { enabled: true, consecutiveSessions: 2, blockSessions: 5 } },
    { raw: { enabled: true, consecutiveSessions: 3, blockSessions: 0 }, field: 'position.l4UnfillableFeedback.blockSessions', expected: { enabled: true, consecutiveSessions: 3, blockSessions: 3 } },
    { raw: { enabled: true, consecutiveSessions: 3, blockSessions: 11 }, field: 'position.l4UnfillableFeedback.blockSessions', expected: { enabled: true, consecutiveSessions: 3, blockSessions: 3 } },
    { raw: { enabled: true, extra: 'x' }, field: 'position.l4UnfillableFeedback.extra', expected: { enabled: true, consecutiveSessions: 2, blockSessions: 3 } },
  ]
  for (const tc of badFeedbackCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, l4UnfillableFeedback: tc.raw as any },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [])
    const res = resolveL4UnfillableFeedbackConfig(cfg)
    assert.deepEqual(res.values, tc.expected)
    assert.ok(res.warnings.some((w) => w.field === tc.field), JSON.stringify(res.warnings))
  }

  // Manifest schema contract: defaults match, no value field, optional=true, optuna=false.
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const rotManifest = manifest.keys['trading:config'].fields['position.l4Rotation']
  const fbManifest = manifest.keys['trading:config'].fields['position.l4UnfillableFeedback']
  assert.deepEqual(rotManifest.default, L4_ROTATION_CONFIG_DEFAULTS)
  assert.deepEqual(fbManifest.default, L4_UNFILLABLE_FEEDBACK_DEFAULTS)
  assert.equal('value' in rotManifest, false)
  assert.equal('value' in fbManifest, false)
  assert.equal(rotManifest.optional, true)
  assert.equal(fbManifest.optional, true)
  assert.equal(rotManifest.optuna, false)
  assert.equal(fbManifest.optuna, false)
})

test('T1 (12/18 & 12/17 fixtures + switch-off snapshot): A2 pooled fallback releases 4763 at 11:16 (1000 shares), holds at 11:09 (0 shares), and leaves switch-off identical', async () => {
  const f = l4NativeFixture()
  const plan = makePlan1217For1218()
  const day = '2026-12-18'
  const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  const insertBuy = (sym: string, shares: number, price: number, utcTs: string, planId = plan.plan_id) => {
    f.sqls.paper.prepare(
      `INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
       VALUES(1,?,'buy',?,?,?,?,?)`,
    ).run(sym, shares, price, shares * price + 42, JSON.stringify({ l4_plan_id: planId }), utcTs)
  }

  // Risk halted so primary prepared-leg check does not hit network; isolates confirmed-fill pooling cleanly.
  const riskHalted = {
    halt: true, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.20,
  } as any
  const prices = new Map<string, number>([['4763', 30.5], ['2412', 170], ['1216', 76.9], ['6199', 187], ['8932', 45]])

  try {
    // 1. 12/17-like zero fills: switch ON still yields coverage=0, 0 shares.
    f.ports.nowMs = at('11:00')
    const cfgOn = { ...f.cfg, position: { ...f.cfg.position, l4Rotation: { pooledFallback: true } } }
    const cfgOff = { ...f.cfg, position: { ...f.cfg.position, l4Rotation: { pooledFallback: false } } }
    const basePositions = [
      { symbol: '2412', shares: 202, entry_date: '2026-12-15' },
      { symbol: '4763', shares: 1000, entry_date: '2026-12-16' },
    ]
    const zeroOn = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: basePositions, prices, nav: plan.nav_at_decision, cfg: cfgOn, risk: riskHalted,
    }))).result
    assert.equal(zeroOn.satisfied, false)
    assert.equal(zeroOn.coverage, 0)
    assert.deepEqual(zeroOn.pooled, [])
    assert.equal(zeroOn.pooled_enabled, true)

    // 2. 12/18 11:09 — order #147: 1216 fills 391 @ 76.9 (= 30,067.9 < 30,421.24).
    insertBuy('1216', 391, 76.9, '2026-12-18 03:09:31')
    const pos1109 = [...basePositions, { symbol: '1216', shares: 391, entry_date: day }]
    f.ports.nowMs = at('11:09')

    // Switch OFF snapshot: absent vs explicit false must be byte-for-byte identical, no pooled fields.
    const snapAbsent = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1109, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk: riskHalted,
    }))).result
    const snapFalse = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1109, prices, nav: plan.nav_at_decision, cfg: cfgOff, risk: riskHalted,
    }))).result
    assert.deepEqual(snapFalse, snapAbsent)
    assert.equal('pooled' in snapAbsent, false)
    assert.equal('pooled_enabled' in snapAbsent, false)
    assert.equal(snapAbsent.satisfied, false)
    assert.equal(snapAbsent.coverage, 0)

    // Switch ON at 11:09: coverage = 30,067.9 / 30,421.2447 ~= 0.988385 < 1 -> I2 blocks partial leaving <30k -> 0 shares!
    const gate1109 = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1109, prices, nav: plan.nav_at_decision, cfg: cfgOn, risk: riskHalted,
    }))).result
    assert.equal(gate1109.satisfied, false)
    assert.ok(gate1109.coverage > 0.988 && gate1109.coverage < 0.989, `unexpected 11:09 coverage=${gate1109.coverage}`)
    assert.equal(gate1109.pooled_enabled, true)
    assert.equal(gate1109.pooled?.length, 1)
    assert.equal(gate1109.pooled![0].leg, '1216')
    assert.ok(Math.abs(gate1109.pooled![0].amount - 391 * 76.9) < 1e-6)
    const shares1109 = l4TargetExitShares({
      plan, symbol: '4763', shares: 1000, originalShares: 1000, price: 30.5, nav: plan.nav_at_decision,
      minTradeValue: 30_000, rotationSatisfied: gate1109.satisfied, rotationCoverage: gate1109.coverage,
    })
    assert.equal(shares1109, 0, 'at 11:09 coverage 0.9884 < 1, 4763 must release 0 shares (cannot leave <30k residual)')

    // 3. 12/18 11:16 — order #148: 6199 fills 244 @ 187 (= 45,628). 6199 has higher E-hat than 1216!
    insertBuy('6199', 244, 187, '2026-12-18 03:16:26')
    const pos1116 = [...pos1109, { symbol: '6199', shares: 244, entry_date: day }]
    f.ports.nowMs = at('11:16')

    // Switch OFF at 11:16 still blocks 4763 completely!
    const offEvents: any[] = []
    const decOff1116 = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: day, symbol: '4763', shares: 1000, originalShares: 1000, currentPrice: 30.5,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: pos1116, prices, cfg: cfgOff, risk: riskHalted,
      recordEvent: async (_env, evt) => { offEvents.push(evt) },
    }))).result
    assert.equal(decOff1116, null)
    assert.equal(offEvents[0].detail.pooled_enabled, false)
    assert.deepEqual(offEvents[0].detail.pooled, [])

    // Switch ON at 11:16 releases full 1000 shares of 4763 from 6199 (higher E-hat than 1216)!
    const onEvents: any[] = []
    const decOn1116 = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: day, symbol: '4763', shares: 1000, originalShares: 1000, currentPrice: 30.5,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: pos1116, prices, cfg: cfgOn, risk: riskHalted,
      recordEvent: async (_env, evt) => { onEvents.push(evt) },
    }))).result
    assert.ok(decOn1116)
    assert.equal(decOn1116.action, 'full_sell')
    assert.equal(decOn1116.sellShares, 1000)
    assert.equal(onEvents.length, 1)
    assert.equal(onEvents[0].status, 'ready')
    assert.equal(onEvents[0].reason, 'l4_rotation_selected_leg_satisfied')
    assert.equal(onEvents[0].detail.pooled_enabled, true)
    assert.equal(onEvents[0].detail.pooled.length, 1)
    assert.equal(onEvents[0].detail.pooled[0].leg, '6199')
    assert.ok(Math.abs(onEvents[0].detail.pooled[0].amount - 30_421.24472626507) < 1e-4)

    // 4. Exited fill (position missing) or fill from a different l4_plan_id CANNOT enter pool!
    const exitedPos = basePositions // 1216 & 6199 exited intraday
    const exitedGate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: exitedPos, prices, nav: plan.nav_at_decision, cfg: cfgOn, risk: riskHalted,
    }))).result
    assert.equal(exitedGate.satisfied, false)
    assert.equal(exitedGate.coverage, 0)
    assert.deepEqual(exitedGate.pooled, [])

    f.sqls.paper.exec('DELETE FROM paper_orders')
    insertBuy('6199', 244, 187, '2026-12-18 03:16:26', 'f'.repeat(64))
    const wrongPlanGate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1116, prices, nav: plan.nav_at_decision, cfg: cfgOn, risk: riskHalted,
    }))).result
    assert.equal(wrongPlanGate.satisfied, false)
    assert.equal(wrongPlanGate.coverage, 0)
  } finally {
    f.close()
  }
})

test('T1 (multi-rule 95.4k & ① backfill): deterministic rule/leg priority, zero double-counting, tie-break, and backfill toSymbol inclusion', async () => {
  const plan = makePlan1218ThreeRules()
  const rules = plan.sealed_execution!.exit_rules

  // Verify leg ordering: expected_return_gross DESC (8932 > 2880 > 3045 > 3293).
  assert.deepEqual(pooledRotationLegSymbols(plan), ['8932', '2880', '3045', '3293'])

  // 2880 fills 50,000 while 8932 fills 0 -> 4763 (worst incumbent e=0.0024) gets 30,769.2 (cov=1),
  // 2412 (e=0.01364) gets remaining 19,230.8 (cov=0.5551), 1216 (e=0.01374) gets 0.
  const alloc50k = pooledRotationAllocation(plan, rules, { '2880': 50_000 })
  assert.equal(alloc50k['4763'].totalCoverage, 1)
  assert.ok(Math.abs(alloc50k['4763'].pooledAmount - 30_769.2) < 1e-4)
  assert.ok(Math.abs(alloc50k['2412'].pooledAmount - 19_230.8) < 1e-4)
  assert.ok(Math.abs(alloc50k['2412'].totalCoverage - 19_230.8 / 34_641.4) < 1e-4)
  assert.equal(alloc50k['1216'].pooledAmount, 0)
  assert.equal(alloc50k['1216'].totalCoverage, 0)
  const totalAllocated50k = Object.values(alloc50k).reduce((s, r) => s + r.pooledAmount, 0)
  assert.ok(totalAllocated50k <= 50_000 + 1e-9, `double-counting: ${totalAllocated50k} > 50000`)

  // Order invariance: reversing rule object keys produces identical result.
  const reversedRules = Object.fromEntries(Object.entries(rules).reverse())
  assert.deepEqual(pooledRotationAllocation(plan, reversedRules, { '2880': 50_000 }), alloc50k)

  // Primary leg overfill: if 8932 fills 120,000, maxSealedEnd('8932') = 95,419.47 -> only 24,580.53 is excess pool.
  const allocPrimaryOverfill = pooledRotationAllocation(plan, rules, { '8932': 120_000 })
  assert.equal(allocPrimaryOverfill['1216'].primaryCoverage, 1)
  assert.equal(allocPrimaryOverfill['2412'].primaryCoverage, 1)
  assert.equal(allocPrimaryOverfill['4763'].primaryCoverage, 1)
  assert.equal(allocPrimaryOverfill['4763'].pooledAmount, 0)

  // Tie-break by ASCII symbol ASC when expected_return_gross is identical (both legs & rules).
  const tiePlan = structuredClone(plan)
  tiePlan.targets['2412'].expected_return_gross = 0.01
  tiePlan.targets['1216'].expected_return_gross = 0.01
  tiePlan.targets['4763'].expected_return_gross = 0.02
  tiePlan.targets['3045'].expected_return_gross = 0.015
  tiePlan.targets['2880'].expected_return_gross = 0.015
  const tieAlloc = pooledRotationAllocation(tiePlan, tiePlan.sealed_execution!.exit_rules, { '3045': 20_000, '2880': 20_000 })
  // Rule order: 1216 (e=0.01, ASCII < 2412) first -> takes 20k from 2880 (e=0.015, ASCII < 3045) + 10,008.87 from 3045!
  assert.equal(tieAlloc['1216'].totalCoverage, 1)
  assert.deepEqual(tieAlloc['1216'].pooled.map((x) => x.leg), ['2880', '3045'])
  assert.ok(Math.abs(tieAlloc['2412'].pooledAmount - (40_000 - tieAlloc['1216'].pooledAmount)) < 1e-4)
  assert.equal(tieAlloc['4763'].pooledAmount, 0)

  // ① In-plan backfill destination `toSymbol` ('2330') enters pooled legs and releases 4763 when filled!
  const bfPlan = makePlan1217For1218({
    extraTarget: { '2330': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.015 } },
    backfills: [{ fromSymbol: '8932', toSymbol: '2330', weight: 0.05, cutoff: '10:30', expectedReturnGross: 0.015, roundTripCost: 0.0037125, atMs: Date.parse('2026-12-18T10:30:00+08:00') }],
  })
  assert.ok(pooledRotationLegSymbols(bfPlan).includes('2330'), 'backfill toSymbol must be in pooled leg set')
  const f = l4NativeFixture()
  f.ports.nowMs = Date.parse('2026-12-18T11:05:00+08:00')
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  try {
    f.sqls.paper.prepare(
      `INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
       VALUES(1,'2330','buy',40,1000,40057,?,'2026-12-18 03:01:00')`,
    ).run(JSON.stringify({ l4_plan_id: bfPlan.plan_id }))
    const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: bfPlan,
      symbol: '4763',
      reduceShares: 1000,
      positions: [
        { symbol: '4763', shares: 1000, entry_date: '2026-12-16' },
        { symbol: '2330', shares: 40, entry_date: '2026-12-18' },
      ],
      prices: new Map([['4763', 30.5], ['2330', 1000]]),
      nav: bfPlan.nav_at_decision,
      cfg: { ...f.cfg, position: { ...f.cfg.position, l4Rotation: { pooledFallback: true } } },
      risk: { halt: true, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.2 } as any,
    }))).result
    assert.equal(gate.satisfied, true)
    assert.equal(gate.coverage, 1)
    assert.equal(gate.reason, 'pooled_same_plan_fills_confirmed')
    assert.equal(gate.pooled?.[0].leg, '2330')
  } finally {
    f.close()
  }
})

// 45 historical new-buy target-days from board#802 evidence (`t1_newbuy_targets.csv`, 2026-11-24..2026-12-17 plans).
const HISTORICAL_T1_45: Array<{ planDate: string; execDate: string; symbol: string; filled: boolean; reasons: Record<string, number> }> = [
  { planDate: '2026-11-24', execDate: '2026-11-25', symbol: '2233', filled: false, reasons: { swing_recovery_expired: 618, or15_market_risk_guard: 22 } },
  { planDate: '2026-11-24', execDate: '2026-11-25', symbol: '6472', filled: false, reasons: { swing_recovery_expired: 618, or15_market_risk_guard: 56 } },
  { planDate: '2026-11-24', execDate: '2026-11-25', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 3, swing_second_breakout_waiting: 671, or15_market_data_unavailable: 14 } },
  { planDate: '2026-11-26', execDate: '2026-11-27', symbol: '2072', filled: true, reasons: { swing_chase_limit: 7 } },
  { planDate: '2026-11-26', execDate: '2026-11-27', symbol: '2206', filled: true, reasons: { swing_atr_waiting_first_signal: 48 } },
  { planDate: '2026-11-26', execDate: '2026-11-27', symbol: '9925', filled: true, reasons: { swing_atr_waiting_first_signal: 3 } },
  { planDate: '2026-11-27', execDate: '2026-11-30', symbol: '1563', filled: false, reasons: { or15_market_data_unavailable: 63, swing_second_breakout_waiting: 647 } },
  { planDate: '2026-11-27', execDate: '2026-11-30', symbol: '6732', filled: false, reasons: { or15_market_data_unavailable: 63, swing_atr_waiting_first_signal: 79 } },
  { planDate: '2026-12-01', execDate: '2026-12-02', symbol: '2356', filled: false, reasons: { swing_atr_waiting_first_signal: 141 } },
  { planDate: '2026-12-01', execDate: '2026-12-02', symbol: '5880', filled: false, reasons: { swing_atr_waiting_first_signal: 141 } },
  { planDate: '2026-12-01', execDate: '2026-12-02', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 141 } },
  { planDate: '2026-12-02', execDate: '2026-12-03', symbol: '2376', filled: false, reasons: { swing_atr_waiting_first_signal: 142 } },
  { planDate: '2026-12-02', execDate: '2026-12-03', symbol: '2543', filled: true, reasons: { swing_atr_waiting_first_signal: 18 } },
  { planDate: '2026-12-02', execDate: '2026-12-03', symbol: '9958', filled: true, reasons: { swing_atr_waiting_first_signal: 3, swing_buy_at_limit: 368, swing_chase_limit: 306 } },
  { planDate: '2026-12-03', execDate: '2026-12-04', symbol: '2412', filled: true, reasons: {} },
  { planDate: '2026-12-03', execDate: '2026-12-04', symbol: '4915', filled: false, reasons: { swing_atr_waiting_first_signal: 145 } },
  { planDate: '2026-12-03', execDate: '2026-12-04', symbol: '5880', filled: true, reasons: { swing_atr_waiting_first_signal: 12, swing_second_breakout_waiting: 45 } },
  { planDate: '2026-12-04', execDate: '2026-12-07', symbol: '1795', filled: false, reasons: { swing_atr_waiting_first_signal: 144, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-04', execDate: '2026-12-07', symbol: '4763', filled: false, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-04', execDate: '2026-12-07', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 144, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-07', execDate: '2026-12-08', symbol: '3211', filled: false, reasons: { swing_second_breakout_waiting: 718 } },
  { planDate: '2026-12-08', execDate: '2026-12-09', symbol: '2834', filled: false, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-08', execDate: '2026-12-09', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '2412', filled: false, reasons: {} },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '2603', filled: false, reasons: { or15_market_data_unavailable: 3, swing_second_breakout_waiting: 720 } },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '6199', filled: false, reasons: { or15_market_data_unavailable: 3, swing_second_breakout_waiting: 720 } },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '8046', filled: false, reasons: { or15_market_data_unavailable: 19, swing_atr_waiting_first_signal: 139 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '2891', filled: false, reasons: { swing_atr_waiting_first_signal: 141, swing_second_breakout_waiting: 18 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '4763', filled: false, reasons: { swing_atr_waiting_first_signal: 147 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '6199', filled: false, reasons: { swing_atr_waiting_first_signal: 147 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '6209', filled: false, reasons: { swing_atr_waiting_first_signal: 147 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '2376', filled: false, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '2412', filled: true, reasons: { swing_second_breakout_waiting: 495 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '8046', filled: false, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-15', execDate: '2026-12-16', symbol: '2376', filled: true, reasons: { swing_atr_waiting_first_signal: 27 } },
  { planDate: '2026-12-15', execDate: '2026-12-16', symbol: '4763', filled: true, reasons: { swing_atr_waiting_first_signal: 51, swing_chase_limit: 397 } },
  { planDate: '2026-12-15', execDate: '2026-12-16', symbol: '4958', filled: false, reasons: { swing_atr_waiting_first_signal: 66, swing_chase_limit: 390, swing_recovery_expired: 3 } },
  { planDate: '2026-12-16', execDate: '2026-12-17', symbol: '1216', filled: false, reasons: { swing_atr_waiting_first_signal: 147, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-16', execDate: '2026-12-17', symbol: '3045', filled: false, reasons: { swing_atr_waiting_first_signal: 147, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-16', execDate: '2026-12-17', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 145, or15_market_data_unavailable: 2 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '1216', filled: true, reasons: { swing_atr_waiting_first_signal: 33, execution_book_unavailable: 2 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '3045', filled: false, reasons: { swing_atr_waiting_first_signal: 3, swing_second_breakout_waiting: 708 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '6199', filled: true, reasons: { swing_atr_waiting_first_signal: 36, swing_second_breakout_waiting: 150 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '8932', filled: false, reasons: { swing_atr_waiting_first_signal: 147 } },
]

const TRADING_DAYS_1124_1218 = [
  '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27', '2026-11-30',
  '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07',
  '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11', '2026-12-14',
  '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18',
]

test('T2 (45 historical target-days + reason separation + held exclusion): matches replay_feedback_options.csv exactly', () => {
  // Disjointness invariant: no reason can appear in both market-structure and infra sets.
  for (const r of MARKET_STRUCTURE_UNFILLABLE_REASONS) {
    assert.equal(INFRA_OR_NON_MARKET_REASONS.has(r), false, `overlap on ${r}`)
  }
  assert.equal(isMarketStructureUnfillableReason('swing_atr_waiting_first_signal'), true)
  assert.equal(isMarketStructureUnfillableReason('swing_waiting_next_bar'), false, 'clock pacing must never count as market-structure unfillable')
  assert.equal(isMarketStructureUnfillableReason('or15_market_data_unavailable'), false)
  assert.equal(isMarketStructureUnfillableReason('execution_book_unavailable'), false)
  assert.equal(isMarketStructureUnfillableReason('market_in_call_auction'), false)
  assert.equal(utcTimestampToTwDate('2026-12-18 03:09:31'), '2026-12-18')
  assert.equal(utcTimestampToTwDate('2026-12-17 17:00:00'), '2026-12-18')

  const targetsByPlan = new Map<string, Set<string>>()
  const fillsByExec = new Map<string, Set<string>>()
  const reasonsByExec = new Map<string, Map<string, Record<string, number>>>()
  for (const row of HISTORICAL_T1_45) {
    if (!targetsByPlan.has(row.planDate)) targetsByPlan.set(row.planDate, new Set())
    targetsByPlan.get(row.planDate)!.add(row.symbol)
    if (row.filled) {
      if (!fillsByExec.has(row.execDate)) fillsByExec.set(row.execDate, new Set())
      fillsByExec.get(row.execDate)!.add(row.symbol)
    }
    if (!reasonsByExec.has(row.execDate)) reasonsByExec.set(row.execDate, new Map())
    reasonsByExec.get(row.execDate)!.set(row.symbol, row.reasons)
  }

  const evalForDate = (signalDate: string, consecutiveSessions: number, blockSessions: number, held?: Set<string>) => {
    const idx = TRADING_DAYS_1124_1218.indexOf(signalDate)
    assert.ok(idx >= 0)
    const need = consecutiveSessions + blockSessions
    const slice = TRADING_DAYS_1124_1218.slice(Math.max(0, idx - need + 1), idx + 1)
    return computeUnfillableBuysFromRecords({
      tradingDays: slice,
      newBuyTargetsByPlanDate: targetsByPlan,
      filledByExecDate: fillsByExec,
      reasonsByExecDateSymbol: reasonsByExec,
      cfg: { consecutiveSessions, blockSessions },
      heldSymbols: held,
    })
  }

  // B1b (consecutive=2, block=3):
  // - 2026-12-18 blocks ONLY ['3045', '8932'].
  assert.deepEqual(evalForDate('2026-12-18', 2, 3).blocked, ['3045', '8932'])
  // - 2026-12-17 does NOT block 6199 (6199 run ended on 12/14 -> blocked 12/14, 12/15, 12/16 only).
  assert.deepEqual(evalForDate('2026-12-17', 2, 3).blocked, [])
  assert.deepEqual(evalForDate('2026-12-14', 2, 3).blocked, ['6199'])
  assert.deepEqual(evalForDate('2026-12-15', 2, 3).blocked, ['6199'])
  assert.deepEqual(evalForDate('2026-12-16', 2, 3).blocked, ['6199'])

  // B1 (consecutive=2, block=5):
  // - 2026-12-17 DOES block 6199 (4th day of 5-day block), matching replay_feedback_options.csv!
  assert.deepEqual(evalForDate('2026-12-17', 2, 5).blocked, ['6199'])
  // - On 2026-12-18, 6199 actually FILLED on 12/18 -> clears its block even under block=5; only 3045 & 8932 remain!
  assert.deepEqual(evalForDate('2026-12-18', 2, 5).blocked, ['3045', '8932'])

  // Currently held symbol is NEVER put in blocked even if unfillable run triggered.
  const heldRes = evalForDate('2026-12-18', 2, 3, new Set(['8932']))
  assert.deepEqual(heldRes.blocked, ['3045'])
  assert.deepEqual(heldRes.heldSkipped, ['8932'])

  // Infra-only or pacing-only day breaks consecutive run and NEVER triggers block.
  const infraReasons = new Map(reasonsByExec)
  infraReasons.set('2026-12-17', new Map([
    ['8932', { or15_market_data_unavailable: 50, execution_book_unavailable: 10, market_in_call_auction: 5, swing_waiting_next_bar: 100 }],
    ['3045', {}],
  ]))
  const infraRes = computeUnfillableBuysFromRecords({
    tradingDays: ['2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18'],
    newBuyTargetsByPlanDate: targetsByPlan,
    filledByExecDate: fillsByExec,
    reasonsByExecDateSymbol: infraReasons,
    cfg: { consecutiveSessions: 2, blockSessions: 3 },
  })
  assert.deepEqual(infraRes.blocked, [])
})

test('T2 (D1 E2E, captureL4AccountContext wiring, holiday KV, fail-open, and EXPLAIN QUERY PLAN 0 SCAN)', async () => {
  invalidateConfigCache()
  const f = l4NativeFixture()
  const signalDate = '2026-12-18'
  f.ports.nowMs = Date.parse('2026-12-18T16:00:00+08:00')

  try {
    // 1. EXPLAIN QUERY PLAN hard-gate: ALL 4 SQL queries MUST use indexed SEARCH with 0 table SCAN!
    const plansExplain = f.sqls.paper.prepare(`EXPLAIN QUERY PLAN ${UNFILLABLE_FEEDBACK_PLANS_SQL}`)
      .all(1, '2026-12-14', '2026-12-17') as Array<{ detail: string }>
    const ordersExplain = f.sqls.paper.prepare(`EXPLAIN QUERY PLAN ${UNFILLABLE_FEEDBACK_ORDERS_SQL}`)
      .all(1, '2026-12-14 16:00:00', '2026-12-18 16:00:00') as Array<{ detail: string }>
    const eventsExplain = f.sqls.paper.prepare(`EXPLAIN QUERY PLAN ${UNFILLABLE_FEEDBACK_EVENTS_SQL}`)
      .all(1, '2026-12-15', '2026-12-18') as Array<{ detail: string }>
    const pooledExplain = f.sqls.paper.prepare(`EXPLAIN QUERY PLAN ${POOLED_ROTATION_ORDERS_SQL}`)
      .all(1, '2026-12-18 00:00:00', '2026-12-18 23:59:59') as Array<{ detail: string }>

    for (const [name, rows] of [
      ['UNFILLABLE_FEEDBACK_PLANS_SQL', plansExplain],
      ['UNFILLABLE_FEEDBACK_ORDERS_SQL', ordersExplain],
      ['UNFILLABLE_FEEDBACK_EVENTS_SQL', eventsExplain],
      ['POOLED_ROTATION_ORDERS_SQL', pooledExplain],
    ] as const) {
      const text = rows.map((r) => r.detail).join(' | ')
      assert.ok(text.includes('SEARCH'), `${name} must use indexed SEARCH, got: ${text}`)
      assert.ok(!/\bSCAN\b/.test(text), `${name} must have 0 table SCAN, got: ${text}`)
    }

    // 2. Holiday KV skipping check.
    f.kvs.set('holiday:2026-12-17', '1')
    const withHoliday = await listRecentTradingDays('2026-12-18', 4, f.env.KV)
    assert.deepEqual(withHoliday, ['2026-12-14', '2026-12-15', '2026-12-16', '2026-12-18'])
    f.kvs.delete('holiday:2026-12-17')

    // 3. Seed 12/16 & 12/17 plans, 12/18 fills (1216 & 6199), and 12/17-12/18 intraday_technical_decision events.
    const seedPlan = (sDate: string, pid: string, buySyms: string[]) => {
      const targets = Object.fromEntries(buySyms.map((s) => [s, { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.015 }]))
      f.sqls.paper.prepare(
        `INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated)
         VALUES(?,1,?,?,?,?,1)`,
      ).run(pid, sDate, 'c'.repeat(64), 'a'.repeat(64), JSON.stringify({ targets }))
    }
    seedPlan('2026-12-16', '1'.repeat(64), ['1216', '3045', '8932'])
    seedPlan('2026-12-17', '2'.repeat(64), ['1216', '3045', '6199', '8932'])

    f.sqls.paper.prepare(
      `INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
       VALUES(1,'1216','buy',391,76.9,30109.9,'{}','2026-12-18 03:09:31'),
             (1,'6199','buy',244,187,45693,'{}','2026-12-18 03:16:26')`,
    ).run()

    const addEvent = (tDate: string, sym: string, reason: string) => {
      f.sqls.paper.prepare(
        `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,source,created_at)
         VALUES(1,?,?,'buy','intraday_technical_decision','defer',?,'or15-5m-orl8-20-v1',datetime('now'))`,
      ).run(tDate, sym, reason)
    }
    addEvent('2026-12-17', '1216', 'swing_atr_waiting_first_signal')
    addEvent('2026-12-17', '3045', 'swing_atr_waiting_first_signal')
    addEvent('2026-12-17', '8932', 'swing_atr_waiting_first_signal')
    addEvent('2026-12-17', '8932', 'or15_market_data_unavailable')
    addEvent('2026-12-18', '3045', 'swing_second_breakout_waiting')
    addEvent('2026-12-18', '8932', 'swing_atr_waiting_first_signal')

    // 4. Switch OFF (default) in captureL4AccountContext: forbidden_buys does NOT include 3045/8932, 0 audit events written.
    invalidateConfigCache()
    const ctxOff = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.equal(ctxOff.forbidden_buys.includes('8932'), false)
    assert.equal(ctxOff.forbidden_buys.includes('3045'), false)
    const fbEventsOff = f.sqls.paper.prepare("SELECT * FROM paper_execution_events WHERE event_type='l4_unfillable_feedback'").all()
    assert.equal(fbEventsOff.length, 0)

    // 5. Switch ON in captureL4AccountContext: merges ['3045', '8932'] into forbidden_buys and emits 1 audit event.
    invalidateConfigCache()
    f.cfg.position.l4UnfillableFeedback = { enabled: true, consecutiveSessions: 2, blockSessions: 3 }
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    const ctxOn = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.ok(ctxOn.forbidden_buys.includes('8932'), `expected 8932 in forbidden_buys: ${JSON.stringify(ctxOn.forbidden_buys)}`)
    assert.ok(ctxOn.forbidden_buys.includes('3045'), `expected 3045 in forbidden_buys: ${JSON.stringify(ctxOn.forbidden_buys)}`)
    assert.equal(ctxOn.forbidden_buys.includes('1216'), false, '1216 filled on 12/18 and must not be blocked')
    assert.equal(ctxOn.forbidden_buys.includes('6199'), false, '6199 filled on 12/18 and must not be blocked')

    const fbEventsOn = f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='l4_unfillable_feedback'",
    ).all() as Array<{ status: string; reason: string; detail_json: string }>
    assert.equal(fbEventsOn.length, 1)
    assert.equal(fbEventsOn[0].status, 'blocked')
    const detail = JSON.parse(fbEventsOn[0].detail_json)
    assert.deepEqual(detail.blocked, ['3045', '8932'])
    assert.equal(detail.config.consecutiveSessions, 2)
    assert.equal(detail.config.blockSessions, 3)

    // 6. Fail-open on D1 read failure: returns [] + writes status='warning' event + never throws!
    const origPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
    ;(f.env.PAPER_DB as any).prepare = (sql: string) => {
      if (sql.includes('INSERT INTO paper_execution_events')) {
        return origPrepare(sql)
      }
      throw new Error('simulated_d1_timeout')
    }
    let failOpen: Awaited<ReturnType<typeof listUnfillableBuys>>
    try {
      failOpen = (await withPaperExecutionScope(f.ports, () => listUnfillableBuys(
        f.env,
        signalDate,
        { enabled: true, consecutiveSessions: 2, blockSessions: 3 },
      ))).result
    } finally {
      ;(f.env.PAPER_DB as any).prepare = origPrepare
    }
    assert.deepEqual(failOpen.blocked, [])
    assert.match(failOpen.warning ?? '', /simulated_d1_timeout/)
    const warnEvents = f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='l4_unfillable_feedback' AND status='warning'",
    ).all() as Array<{ status: string; reason: string; detail_json: string }>
    assert.equal(warnEvents.length, 1)
    assert.equal(warnEvents[0].reason, 'l4_unfillable_feedback_read_failed')
    assert.equal(JSON.parse(warnEvents[0].detail_json).fail_open, true)
  } finally {
    f.close()
  }
})
