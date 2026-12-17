import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  calibrateStoredRiskV2Score,
  computeStoredRiskV2,
  marketRiskLevelPolicy,
  scoreToRiskLevel,
  storedRiskV2FromQuality,
  storedRiskV2MemberRulesDigest,
  validMemberRule,
  validStoredRiskV2MemberRules,
  validStoredRiskV2Policy,
} from './marketRiskStressV2'
import {
  buildRiskConfigRepairPlan,
  getRiskConfig,
  riskConfigOwnershipAudit,
  validConstructiveVolatilePolicy,
  validRegimeFamilyLevels,
} from './riskConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { REGIME_CONFIRMATION_LOOKBACK_SESSIONS, buildCanonicalMarketRiskContext, combineMarketRiskLevel, confirmRegimeFamily } from './marketRiskRuntime'
import { fiveSlotSlotFloorRatio, inferFiveSlotTargetExposureFromContext } from './fiveSlotCapitalAllocator'
import { checkP3MarketRisk } from './riskChecks/p3MarketRisk'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { fixtureProvenance, fixtureQuality, fixtureStoredRiskV2 } from './riskProtocol.testSupport'

const portfolio = RISK_CONFIG_FIXTURE.portfolio
const levels = marketRiskLevelPolicy(portfolio)!
const benign = { vix: 12, twiiVol20: 10, twiiBias: 1, foreignConsecutiveSell: 0, foreignNet5d: 1, marginRatio: 1,
  adlTrend: 'up', bullAlignmentPct: 60 }
const v2 = (inputs: Record<string, unknown>, extra: Record<string, unknown> = {}) => computeStoredRiskV2({
  date: '2026-11-20', inputs, thresholds: levels.storedV2, v1Thresholds: levels.storedV1, policy: levels.storedRiskV2, ...extra,
})

// Fixture values equal the decided behaviour (KV-owned, no program defaults).
assert.deepEqual(portfolio.riskLevelThresholds, { storedV1: [25, 45, 65, 85], storedV2: [37.2, 56.4, 73.1, 91], factorPacket: [25, 45, 65, 85] })
assert.deepEqual(portfolio.storedRiskV2.groupCaps, { volatility: 35, trend: 15, flow: 20, leverage: 0, breadth: 8 })
assert.deepEqual(portfolio.storedRiskV2.marginRatioPct, { elevated: 3.7, extreme: 3.8 })
assert.equal('foreignNet5dTrigger' in (portfolio.storedRiskV2 as any), false)
assert.equal(portfolio.regimeConfirmSessions, 2)
assert.equal(portfolio.storedBlackRequiresFastConfirmation, true)
assert.equal(portfolio.blackTargetExposure, 0)
assert.deepEqual(portfolio.regimeFamilyLevels, { bear: 'red', volatile: 'orange', volatileConstructive: 'green', sideways: 'yellow', bull: 'green' })
assert.deepEqual(portfolio.constructiveVolatile, { minBullAlignmentPct: 55, minAdvanceRatio: 0.58, maxVol10dShockMultiple: 3 })

// Each group counts once: VOL takes max(vix, vol20) × 35, not the sum.
const benignResult = v2(benign)
assert.equal(benignResult.score, 0)
assert.equal(benignResult.level, 'green')
assert.equal(benignResult.status, 'complete')
const bothVol = v2({ ...benign, vix: 45, twiiVol20: 45 })
const vixOnly = v2({ ...benign, vix: 45 })
assert.equal(bothVol.score, vixOnly.score)
assert.equal(bothVol.groups.volatility.points, 35)
assert.equal(bothVol.score, Math.round(35 * 100 / 78 * 10) / 10)

// Foreign 5-day net: any net sell triggers (sign only via memberRules), never an amount threshold; foreignNet5dTrigger retired.
assert.equal(v2({ ...benign, foreignNet5d: -0.01 }).groups.flow.members.foreign_net_5d.severity, 1)
assert.equal(v2({ ...benign, foreignNet5d: 0 }).groups.flow.members.foreign_net_5d.severity, 0)
assert.equal(v2({ ...benign, foreignNet5d: -5000 }).groups.flow.points, 20)
const fnetResult = v2({ ...benign, foreignNet5d: -5000 })
assert.equal('foreign_net_5d_trigger' in (fnetResult.policy as any), false)
assert.deepEqual(fnetResult.policy.member_rules, portfolio.storedRiskV2.memberRules)
assert.equal(fnetResult.policy.member_rules_digest, storedRiskV2MemberRulesDigest(portfolio.storedRiskV2.memberRules))
assert.match(fnetResult.policy.member_rules_digest, /^[0-9a-f]{64}$/)

// Exact IEEE double severities for all 7 members across cut boundaries.
assert.equal(v2({ ...benign, vix: 40 }).groups.volatility.members.vix.severity, 1)
assert.equal(v2({ ...benign, vix: 30 }).groups.volatility.members.vix.severity, 25 / 35)
assert.equal(v2({ ...benign, vix: 20 }).groups.volatility.members.vix.severity, 15 / 35)
assert.equal(v2({ ...benign, vix: 15 }).groups.volatility.members.vix.severity, 5 / 35)
assert.equal(v2({ ...benign, vix: 14.99 }).groups.volatility.members.vix.severity, 0)
assert.equal(v2({ ...benign, twiiVol20: 40 }).groups.volatility.members.twii_vol20.severity, 1)
assert.equal(v2({ ...benign, twiiVol20: 25 }).groups.volatility.members.twii_vol20.severity, 12 / 20)
assert.equal(v2({ ...benign, twiiVol20: 18 }).groups.volatility.members.twii_vol20.severity, 6 / 20)
assert.equal(v2({ ...benign, twiiVol20: 17.99 }).groups.volatility.members.twii_vol20.severity, 0)
assert.equal(v2({ ...benign, twiiBias: -10 }).groups.trend.members.twii_bias.severity, 1)
assert.equal(v2({ ...benign, twiiBias: -6 }).groups.trend.members.twii_bias.severity, 8 / 15)
assert.equal(v2({ ...benign, twiiBias: 3 }).groups.trend.members.twii_bias.severity, 3 / 15)
assert.equal(v2({ ...benign, twiiBias: -2.99 }).groups.trend.members.twii_bias.severity, 0)
assert.equal(v2({ ...benign, foreignConsecutiveSell: -5 }).groups.flow.members.foreign_consecutive_sell.severity, 1)
assert.equal(v2({ ...benign, foreignConsecutiveSell: -3 }).groups.flow.members.foreign_consecutive_sell.severity, 12 / 20)
assert.equal(v2({ ...benign, foreignConsecutiveSell: -1 }).groups.flow.members.foreign_consecutive_sell.severity, 5 / 20)
assert.equal(v2({ ...benign, foreignConsecutiveSell: 0 }).groups.flow.members.foreign_consecutive_sell.severity, 0)
assert.equal(v2({ ...benign, adlTrend: 'up' }).groups.breadth.members.adl_trend.severity, 0)
assert.equal(v2({ ...benign, adlTrend: 'flat' }).groups.breadth.members.adl_trend.severity, 0)
assert.equal(v2({ ...benign, adlTrend: 'down' }).groups.breadth.members.adl_trend.severity, 1)
assert.equal(v2({ ...benign, bullAlignmentPct: 19.99 }).groups.breadth.members.bull_alignment_pct.severity, 1)
assert.equal(v2({ ...benign, bullAlignmentPct: 20 }).groups.breadth.members.bull_alignment_pct.severity, 0.5)
assert.equal(v2({ ...benign, bullAlignmentPct: 30 }).groups.breadth.members.bull_alignment_pct.severity, 0)

// Category unlisted value = missing (upper_bound -> severity 1, omit -> severity 0; prototype keys never match).
for (const unlisted of ['sideways', 'unknown', '', 'toString', 'constructor', '__proto__', null, 123]) {
  const upper = v2({ ...benign, adlTrend: unlisted })
  assert.equal(upper.groups.breadth.members.adl_trend.missing, true, String(unlisted))
  assert.equal(upper.groups.breadth.members.adl_trend.severity, 1, String(unlisted))
  assert.ok(upper.missing.includes('adl_trend'), String(unlisted))
  assert.equal(upper.status, 'bounded', String(unlisted))
  const omitted = v2({ ...benign, adlTrend: unlisted }, { missingPolicy: 'omit' })
  assert.equal(omitted.groups.breadth.members.adl_trend.missing, true, String(unlisted))
  assert.equal(omitted.groups.breadth.members.adl_trend.severity, 0, String(unlisted))
}

// Missing inputs: upper_bound scores the member at full severity; omit scores 0; FLOW missing iff the 5-day net is.
const missingFlow = v2({ ...benign, foreignNet5d: null })
assert.equal(missingFlow.status, 'bounded')
assert.deepEqual(missingFlow.missing, ['foreign_consecutive_sell', 'foreign_net_5d'])
assert.equal(missingFlow.groups.flow.points, 20)
assert.equal(v2({ ...benign, foreignNet5d: null }, { missingPolicy: 'omit' }).groups.flow.points, 0)
// Bounded margin receipt scores its upper ratio (leverage cap is 0 by default, so test with a cap).
const levPolicy = { ...levels.storedRiskV2, groupCaps: { ...levels.storedRiskV2.groupCaps, leverage: 10 } }
const bounded = v2({ ...benign, marginRatio: null }, { policy: levPolicy, marginSource: { status: 'bounded', ratio_lower: 3.0, ratio_upper: 3.75 } })
assert.equal(bounded.groups.leverage.members.margin_ratio.severity, 0.5)
assert.equal(bounded.groups.leverage.members.margin_ratio.value, 3.75)
assert.ok(bounded.missing.includes('margin_ratio'))
assert.equal(v2({ ...benign, marginRatio: 3.8 }, { policy: levPolicy }).groups.leverage.members.margin_ratio.severity, 1)
assert.equal(v2({ ...benign, marginRatio: 3.69 }, { policy: levPolicy }).groups.leverage.members.margin_ratio.severity, 0)

// Thresholds are inclusive upper cuts; calibration maps v2 cuts onto v1 cuts piecewise linearly.
assert.equal(scoreToRiskLevel(37.2, levels.storedV2), 'green')
assert.equal(scoreToRiskLevel(37.3, levels.storedV2), 'yellow')
assert.equal(scoreToRiskLevel(91.1, levels.storedV2), 'black')
assert.equal(calibrateStoredRiskV2Score(0, levels.storedV2, levels.storedV1), 0)
assert.equal(calibrateStoredRiskV2Score(37.2, levels.storedV2, levels.storedV1), 25)
assert.equal(calibrateStoredRiskV2Score(91, levels.storedV2, levels.storedV1), 85)
assert.equal(calibrateStoredRiskV2Score(100, levels.storedV2, levels.storedV1), 100)
for (const score of [0, 10, 37.2, 50, 56.4, 73.1, 80, 91, 95, 100]) {
  assert.equal(scoreToRiskLevel(calibrateStoredRiskV2Score(score, levels.storedV2, levels.storedV1), levels.storedV1),
    scoreToRiskLevel(score, levels.storedV2), `calibrated score keeps the level at ${score}`)
}

// Two-step zero-downtime retirement of foreignNet5dTrigger (board#750 / Wei 12/17 AQ):
// (a) Transition KV (memberRules + legacy foreignNet5dTrigger: 'net_sell'): accepted, ignored in scoring, omitted from persisted policy.
// (b) Final KV (memberRules, no foreignNet5dTrigger): accepted, bit-identical scoring.
// (c) Invalid foreignNet5dTrigger value or any other unknown key: rejected fail-closed.
{
  const transitionPolicy = { ...levels.storedRiskV2, foreignNet5dTrigger: 'net_sell' } as any
  assert.equal(validStoredRiskV2Policy(transitionPolicy), true, 'transition KV with foreignNet5dTrigger="net_sell" must pass')
  assert.equal(validStoredRiskV2Policy(levels.storedRiskV2), true, 'final KV without foreignNet5dTrigger must pass')
  const transitionPortfolio = { ...portfolio, storedRiskV2: transitionPolicy }
  assert.ok(marketRiskLevelPolicy(transitionPortfolio), 'marketRiskLevelPolicy accepts transition KV')
  for (const sample of [
    benign,
    { ...benign, foreignNet5d: -0.01 },
    { ...benign, foreignNet5d: 0 },
    { ...benign, foreignNet5d: -5000, vix: 35, twiiBias: -7 },
    { ...benign, foreignNet5d: null },
  ]) {
    const resTransition = v2(sample, { policy: transitionPolicy })
    const resFinal = v2(sample, { policy: levels.storedRiskV2 })
    assert.deepEqual(resTransition, resFinal, 'transition KV and final KV must produce bit-identical results')
    assert.equal('foreignNet5dTrigger' in (resTransition.policy as any), false, 'persisted policy must omit foreignNet5dTrigger')
    assert.equal('foreign_net_5d_trigger' in (resTransition.policy as any), false, 'persisted policy must omit foreign_net_5d_trigger')
    const qResTransition = storedRiskV2FromQuality({ date: '2026-11-20', inputs: sample }, transitionPortfolio)
    const qResFinal = storedRiskV2FromQuality({ date: '2026-11-20', inputs: sample }, portfolio)
    assert.deepEqual(qResTransition, qResFinal, 'storedRiskV2FromQuality bit-identical across transition and final KV')
  }
  // Even if memberRules.foreign_net_5d uses a custom threshold, legacy foreignNet5dTrigger is completely ignored during scoring.
  const customFlowPolicy = {
    ...levels.storedRiskV2,
    foreignNet5dTrigger: 'net_sell',
    memberRules: {
      ...levels.storedRiskV2.memberRules,
      foreign_net_5d: { kind: 'bands', transform: 'none', interp: 'step', bands: [{ op: '<', cut: -100, severity: 1 }], otherwise: 0 },
    },
  } as any
  assert.equal(v2({ ...benign, foreignNet5d: -50 }, { policy: customFlowPolicy }).groups.flow.members.foreign_net_5d.severity, 0)
  // Invalid values of foreignNet5dTrigger and any other unknown key MUST still be rejected fail-closed.
  for (const [label, badValue] of [
    ['other string', 'other'],
    ['empty string', ''],
    ['uppercase', 'NET_SELL'],
    ['null', null],
    ['undefined', undefined],
    ['number', 123],
    ['boolean', true],
    ['object', {}],
  ] as const) {
    const badPolicy = { ...levels.storedRiskV2, foreignNet5dTrigger: badValue } as any
    assert.equal(validStoredRiskV2Policy(badPolicy), false, `invalid foreignNet5dTrigger (${label}) must fail closed`)
    assert.equal(marketRiskLevelPolicy({ ...portfolio, storedRiskV2: badPolicy }), null, `marketRiskLevelPolicy rejects invalid foreignNet5dTrigger (${label})`)
  }
  assert.equal(validStoredRiskV2Policy({ ...levels.storedRiskV2, unknownKey: 'net_sell' } as any), false, 'unknown key must fail closed')
  assert.equal(validStoredRiskV2Policy({ ...levels.storedRiskV2, foreign_net_5d_trigger: 'net_sell' } as any), false, 'snake_case key must fail closed')
  // Old prod KV (foreignNet5dTrigger='net_sell' without memberRules) must fail closed.
  const { memberRules: _dropRules, ...oldProdPolicy } = transitionPolicy
  assert.equal(validStoredRiskV2Policy(oldProdPolicy), false, 'old prod KV without memberRules must fail closed')
}
// Invalid policies fail closed (runtime blocks instead of guessing).
assert.equal(validStoredRiskV2Policy({ ...levels.storedRiskV2, groupCaps: { volatility: 0, trend: 0, flow: 0, leverage: 0, breadth: 0 } }), false)
assert.equal(validStoredRiskV2Policy({ ...levels.storedRiskV2, marginRatioPct: { elevated: 3.8, extreme: 3.7 } }), false)
// MemberRule validation: wrong type, interp !== 'step', invalid transform, empty bands, severity/otherwise outside [0,1], invalid category map.
const validVixRule = levels.storedRiskV2.memberRules.vix as Extract<typeof levels.storedRiskV2.memberRules.vix, { kind: 'bands' }>
const withVixRule = (rule: unknown) => ({ ...levels.storedRiskV2, memberRules: { ...levels.storedRiskV2.memberRules, vix: rule } })
const withAdlRule = (rule: unknown) => ({ ...levels.storedRiskV2, memberRules: { ...levels.storedRiskV2.memberRules, adl_trend: rule } })
for (const [label, badRule] of [
  ['wrong type string', 'bands'],
  ['wrong type null', null],
  ['wrong type array', []],
  ['interp linear', { ...validVixRule, interp: 'linear' }],
  ['interp missing', { kind: 'bands', transform: 'none', bands: validVixRule.bands, otherwise: 0 }],
  ['transform invalid', { ...validVixRule, transform: 'log' }],
  ['transform missing', { kind: 'bands', interp: 'step', bands: validVixRule.bands, otherwise: 0 }],
  ['empty bands', { ...validVixRule, bands: [] }],
  ['invalid band op', { ...validVixRule, bands: [{ op: '==', cut: 40, severity: 1 }] }],
  ['non-finite cut', { ...validVixRule, bands: [{ op: '>=', cut: Number.NaN, severity: 1 }] }],
  ['severity negative', { ...validVixRule, bands: [{ op: '>=', cut: 40, severity: -0.01 }] }],
  ['severity > 1', { ...validVixRule, bands: [{ op: '>=', cut: 40, severity: 1.01 }] }],
  ['severity NaN', { ...validVixRule, bands: [{ op: '>=', cut: 40, severity: Number.NaN }] }],
  ['severity Infinity', { ...validVixRule, bands: [{ op: '>=', cut: 40, severity: Number.POSITIVE_INFINITY }] }],
  ['otherwise negative', { ...validVixRule, otherwise: -0.1 }],
  ['otherwise > 1', { ...validVixRule, otherwise: 1.1 }],
  ['otherwise NaN', { ...validVixRule, otherwise: Number.NaN }],
  ['wrong kind category on numeric member', { kind: 'category', map: { up: 0 } }],
] as const) {
  assert.equal(validStoredRiskV2Policy(withVixRule(badRule)), false, `vix rule rejected: ${label}`)
}
for (const [label, badAdl] of [
  ['empty map', { kind: 'category', map: {} }],
  ['non-object map', { kind: 'category', map: ['up'] }],
  ['value > 1', { kind: 'category', map: { up: 0, down: 1.5 } }],
  ['value < 0', { kind: 'category', map: { up: -0.1, down: 1 } }],
  ['value NaN', { kind: 'category', map: { up: Number.NaN } }],
  ['wrong kind bands on adl_trend', validVixRule],
] as const) {
  assert.equal(validStoredRiskV2Policy(withAdlRule(badAdl)), false, `adl_trend rule rejected: ${label}`)
}
assert.equal(validMemberRule({ kind: 'unknown' }), false)
assert.equal(validStoredRiskV2MemberRules({ ...levels.storedRiskV2.memberRules, extra: validVixRule }), false)
{
  const { vix: _missingVix, ...incompleteRules } = levels.storedRiskV2.memberRules
  assert.equal(validStoredRiskV2MemberRules(incompleteRules), false)
}
// Runtime constants validation: regimeFamilyLevels & constructiveVolatile.
assert.equal(validRegimeFamilyLevels(portfolio.regimeFamilyLevels), true)
assert.equal(validRegimeFamilyLevels({ ...portfolio.regimeFamilyLevels, bear: 'purple' }), false)
assert.equal(validRegimeFamilyLevels({ ...portfolio.regimeFamilyLevels, extra: 'green' }), false)
assert.equal(validRegimeFamilyLevels({ bear: 'red', volatile: 'orange', sideways: 'yellow', bull: 'green' }), false)
assert.equal(validConstructiveVolatilePolicy(portfolio.constructiveVolatile), true)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, minBullAlignmentPct: -1 }), false)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, minBullAlignmentPct: 101 }), false)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, minAdvanceRatio: -0.01 }), false)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, minAdvanceRatio: 1.01 }), false)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, maxVol10dShockMultiple: 0 }), false)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, maxVol10dShockMultiple: Number.NaN }), false)
assert.equal(validConstructiveVolatilePolicy({ ...portfolio.constructiveVolatile, extra: 1 }), false)
// Unknown group keys (which would change the rescale denominator) are rejected, and only the 5 groups count.
assert.equal(validStoredRiskV2Policy({ ...levels.storedRiskV2, groupCaps: { ...levels.storedRiskV2.groupCaps, sentiment: 100 } as any }), false)
assert.equal(validStoredRiskV2Policy({ ...levels.storedRiskV2, groupCaps: { ...levels.storedRiskV2.groupCaps, note: 'x' } as any }), false)
assert.equal(v2({ ...benign, vix: 45 }, { policy: { ...levels.storedRiskV2, groupCaps: { ...levels.storedRiskV2.groupCaps, sentiment: 100 } } }).score,
  v2({ ...benign, vix: 45 }).score)
assert.equal(marketRiskLevelPolicy({ ...portfolio, riskLevelThresholds: { ...portfolio.riskLevelThresholds, storedV2: [50, 40, 60, 70] as any } }), null)
assert.equal(storedRiskV2FromQuality({ date: '2026-11-20' }, portfolio), null)
assert.equal(storedRiskV2FromQuality({ date: '2026-11-20', inputs: benign }, portfolio)!.level, 'green')
assert.equal(storedRiskV2FromQuality({ date: '2026-11-20', status: 'blocked', inputs: benign }, portfolio)!.status, 'blocked')

// Regime confirmation: a family takes effect after N consecutive verified sessions; nulls neither confirm nor reset.
assert.equal(confirmRegimeFamily(['bull', 'bull', 'bear'], 2), 'bull')
assert.equal(confirmRegimeFamily(['bull', 'bull', 'bear', 'bear'], 2), 'bear')
assert.equal(confirmRegimeFamily(['bull', 'bull', 'bear', null, 'bear'], 2), 'bear')
// No family confirmed inside the window: the severer of the oldest and today's family, never the milder.
assert.equal(confirmRegimeFamily(['bull', 'bear', 'bull', 'bear'], 2), 'bear')
assert.equal(confirmRegimeFamily(['bear', 'bull', 'sideways', 'bull', 'sideways', 'bull'], 2), 'bear')
assert.equal(confirmRegimeFamily(['sideways', 'bull', 'volatile', 'bull'], 2), 'sideways')
assert.equal(confirmRegimeFamily(['bear'], 2), 'bear')
assert.equal(confirmRegimeFamily(['sideways', 'bear'], 1), 'bear')
assert.equal(confirmRegimeFamily([], 2), null)

// Level owner: stored black without a fast confirmation is capped at red; HMM family mapping comes from KV regimeFamilyLevels.
const combine = (extra: Record<string, unknown>) => combineMarketRiskLevel({ factorPacketLevel: 'yellow', storedRiskLevel: 'black',
  shockLevel: null, breadthLevel: null, regimeFamily: 'bull', constructiveVolatile: false, storedBlackRequiresFastConfirmation: true,
  regimeFamilyLevels: portfolio.regimeFamilyLevels, ...extra } as any)
assert.deepEqual([combine({}).level, combine({}).storedBlackCapped], ['red', true])
assert.equal(combine({ shockLevel: 'red' }).level, 'black')
assert.equal(combine({ breadthLevel: 'black' }).level, 'black')
assert.equal(combine({ breadthLevel: 'orange' }).level, 'red')
assert.equal(combine({ storedBlackRequiresFastConfirmation: false }).level, 'black')
assert.equal(combine({ storedRiskLevel: 'green', breadthLevel: 'black' }).level, 'black')
assert.equal(combine({ storedRiskLevel: 'green', regimeFamily: 'bear' }).level, 'red')
assert.equal(combine({ storedRiskLevel: 'green', factorPacketLevel: 'green', regimeFamily: 'sideways',
  regimeFamilyLevels: { ...portfolio.regimeFamilyLevels, sideways: 'orange' } }).level, 'orange')

// Constructive volatile relief thresholds come from KV constructiveVolatile (not hardcoded 55 / 0.58 / 3).
{
  const date = '2026-10-06'
  const q = fixtureQuality(date, 0)
  const volatileInput: any = {
    marketRiskRows: [{ date, twii_close: 30000, risk_score: 0, risk_level: 'green' }, { date: '2026-10-05', twii_close: 29900, risk_score: 0, risk_level: 'green' }],
    factorPacket: { date, score: 0, level: 'green' },
    breadth: { date, advance_ratio: 0.60, bull_alignment_pct: 60 },
    regimeState: {
      source: 'hmm', family: 'volatile', run_date: date,
      regime_evidence: {
        hmm_provenance: fixtureProvenance(date, q.checksum),
        evidence: {
          price_trend: { status: 'available', stance: 'bullish', metrics: { twii_bias_20d: 2, twii_return_5d: 1 } },
          global_risk: { status: 'available', stance: 'bullish' },
          atr_vturn: { metrics: { realized_vol_10d: 0.008 } },
        },
      },
    },
    quality: q, storedRiskV2: fixtureStoredRiskV2(date, 0, 'green'), policy: portfolio, expectedSession: date,
  }
  assert.equal(buildCanonicalMarketRiskContext(volatileInput).level, 'green')
  assert.equal(buildCanonicalMarketRiskContext({
    ...volatileInput,
    policy: { ...portfolio, constructiveVolatile: { ...portfolio.constructiveVolatile, minBullAlignmentPct: 65 } },
  }).level, 'orange')
  assert.equal(buildCanonicalMarketRiskContext({
    ...volatileInput,
    policy: { ...portfolio, constructiveVolatile: { ...portfolio.constructiveVolatile, minAdvanceRatio: 0.65 } },
  }).level, 'orange')
  assert.equal(buildCanonicalMarketRiskContext({
    ...volatileInput,
    policy: { ...portfolio, constructiveVolatile: { ...portfolio.constructiveVolatile, maxVol10dShockMultiple: 4 } },
  }).level, 'orange')
}

// Five-slot black exposure comes from KV (default 0); a positive KV value is honoured and capped.
assert.equal(inferFiveSlotTargetExposureFromContext({ marketRiskLevel: 'black', riskScore: 95 }), 0)
assert.equal(inferFiveSlotTargetExposureFromContext({ marketRiskLevel: 'black', riskScore: 95, blackTargetExposure: 0.2, targetExposureCap: 0.2 }), 0.2)
assert.equal(inferFiveSlotTargetExposureFromContext({ marketRiskLevel: 'black', riskScore: 95, blackTargetExposure: 0.2, targetExposureCap: 0.1 }), 0.1)
// Blocked runtime (no cap): black stays 0 even when KV admits black exposure.
assert.equal(inferFiveSlotTargetExposureFromContext({ marketRiskLevel: 'black', riskScore: 95, blackTargetExposure: 0.2, targetExposureCap: null }), 0)
const topCandidate: any = { symbol: '2330', buySignal: true, l5Pass: true, s12Ready: true, rank: 95, confidence: 0.9 }
// Slot floor caps come from KV slotFloorCapByLevel only (board#736); the KV values equal the previous hardcoded caps.
assert.deepEqual(portfolio.slotFloorCapByLevel, { green: 0.75, yellow: 0.65, orange: 0.55, red: 0.45, black: 0 })
assert.equal(portfolio.blackHaltsNewBuys, true)
assert.equal(fiveSlotSlotFloorRatio(topCandidate, 'black', portfolio.slotFloorCapByLevel).ratio, 0)
assert.equal(fiveSlotSlotFloorRatio(topCandidate, 'red', portfolio.slotFloorCapByLevel).ratio, 0.45)
assert.equal(fiveSlotSlotFloorRatio(topCandidate, 'green', portfolio.slotFloorCapByLevel).ratio, 0.75)
// Without KV caps nothing is floored (fail closed), never a program default.
assert.equal(fiveSlotSlotFloorRatio(topCandidate, 'green').ratio, 0)
assert.equal(fiveSlotSlotFloorRatio(topCandidate, 'black', { ...portfolio.slotFloorCapByLevel, black: 0.3 }).ratio, 0.3)
assert.equal(fiveSlotSlotFloorRatio(topCandidate, 'red', { ...portfolio.slotFloorCapByLevel, red: Number.NaN }).ratio, 0)

// P3: black halts new buys exactly when the runtime says so (KV blackHaltsNewBuys); a non-halting black sizes like red.
const p3Deps: any = { defaults: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 }, effectiveBuy: 0.6, effectiveSell: 0.65 }
const p3Config = { ...DEFAULT_TRADING_CONFIG, circuit: { ...DEFAULT_TRADING_CONFIG.circuit, positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } } } }
const p3Context: any = { status: 'ready', level: 'black', score: 90, date: '2026-11-20', reasons: ['x'], blockers: [], targetExposureCap: 0, deRiskExistingPositions: true }
void (async () => {
  const halted: any = await checkP3MarketRisk({ ...p3Context, haltNewBuys: true }, p3Config, p3Deps)
  assert.equal(halted.halt, true); assert.equal(halted.maxPositionPct, 0)
  const open: any = await checkP3MarketRisk({ ...p3Context, haltNewBuys: false }, p3Config, p3Deps)
  const red: any = await checkP3MarketRisk({ ...p3Context, level: 'red', haltNewBuys: false }, p3Config, p3Deps)
  assert.notEqual(open.halt, true); assert.equal(open.maxPositionPct, red.maxPositionPct)
})().catch(error => { console.error(error); process.exit(1) })

// KV owns each policy object whole (board#736): a nested object is never merged with or filled from a program value.
void (async () => {
  const kvWith = (portfolio: Record<string, unknown>) => ({ get: async () => JSON.parse(JSON.stringify({ ...RISK_CONFIG_FIXTURE,
    portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, ...portfolio } })) }) as any
  const cfg = await getRiskConfig(kvWith({ riskLevelThresholds: { ...RISK_CONFIG_FIXTURE.portfolio.riskLevelThresholds, storedV2: [30, 50, 70, 90] } }))
  assert.deepEqual(cfg.portfolio.riskLevelThresholds.storedV2, [30, 50, 70, 90])
  assert.equal(cfg.portfolio.regimeConfirmSessions, 2)
  assert.ok(marketRiskLevelPolicy(cfg.portfolio))
  const partial = await getRiskConfig(kvWith({ riskLevelThresholds: { storedV2: [30, 50, 70, 90] }, storedRiskV2: { groupCaps: { leverage: 5 } } }))
  assert.equal(partial.portfolio.riskLevelThresholds.storedV1, undefined)
  assert.equal(partial.portfolio.storedRiskV2.groupCaps.volatility, undefined)
  assert.equal(marketRiskLevelPolicy(partial.portfolio), null)
  // A nested field with the wrong container type is kept, so the level policy blocks instead of defaulting.
  for (const portfolio of [{ riskLevelThresholds: [1, 2, 3, 4] }, { storedRiskV2: 'garbage' }, { storedRiskV2: { groupCaps: [35] } },
    { storedBlackRequiresFastConfirmation: 'false' }]) {
    const bad = await getRiskConfig(kvWith(portfolio))
    assert.equal(marketRiskLevelPolicy(bad.portfolio), null, JSON.stringify(portfolio))
  }
  // board#750 F1 repair-plan + runtime-blocker contract for all 3 states of foreignNet5dTrigger.
  const transitionKv = kvWith({ storedRiskV2: { ...RISK_CONFIG_FIXTURE.portfolio.storedRiskV2, foreignNet5dTrigger: 'net_sell' } })
  const transitionPlan = await buildRiskConfigRepairPlan(transitionKv)
  assert.equal(transitionPlan.needsRepair, false, `transition KV needsRepair must be false: ${transitionPlan.repairReasons}`)
  assert.deepEqual(transitionPlan.repairReasons, [])
  assert.equal((await riskConfigOwnershipAudit(transitionKv)).ok, true)
  const finalKv = kvWith({})
  const finalPlan = await buildRiskConfigRepairPlan(finalKv)
  assert.equal(finalPlan.needsRepair, false)
  assert.deepEqual(finalPlan.repairReasons, [])
  for (const badVal of ['foo', '', null, 123]) {
    const badKv = kvWith({ storedRiskV2: { ...RISK_CONFIG_FIXTURE.portfolio.storedRiskV2, foreignNet5dTrigger: badVal } })
    const badPlan = await buildRiskConfigRepairPlan(badKv)
    assert.equal(badPlan.needsRepair, true, `invalid FNT=${JSON.stringify(badVal)} must trigger needsRepair`)
    assert.ok(badPlan.repairReasons.includes('invalid_portfolio.storedRiskV2'), `invalid FNT=${JSON.stringify(badVal)}: ${badPlan.repairReasons}`)
    const badCfg = await getRiskConfig(badKv)
    const date = '2026-10-06'
    const q = fixtureQuality(date, 0)
    const badCtx = buildCanonicalMarketRiskContext({
      marketRiskRows: [{ date, twii_close: 30000, risk_score: 0, risk_level: 'green' }, { date: '2026-10-05', twii_close: 29900, risk_score: 0, risk_level: 'green' }],
      factorPacket: { date, score: 0, level: 'green' }, breadth: { date, advance_ratio: 0.6, bull_alignment_pct: 60 },
      regimeState: { source: 'hmm', family: 'bull', run_date: date, regime_evidence: { hmm_provenance: fixtureProvenance(date, q.checksum), evidence: {} } },
      quality: q, storedRiskV2: fixtureStoredRiskV2(date, 0, 'green'), policy: badCfg.portfolio, expectedSession: date,
    } as any)
    assert.equal(badCtx.status, 'blocked')
    assert.equal(badCtx.haltNewBuys, true)
    assert.ok(badCtx.blockers.includes('risk_level_policy_invalid'), `invalid FNT=${JSON.stringify(badVal)} blockers=${badCtx.blockers}`)
  }
  console.log('marketRiskStressV2 tests passed')
})().catch(error => { console.error(error); process.exit(1) })

// Manifest contract (board#534, board#736, board#750): trading:risk_config KV-owned fields are hand-changed,
// KV-only (no program default, optuna=false), and retired foreignNet5dTrigger is absent.
{
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const riskFields = manifest.keys['trading:risk_config'].fields
  const field = riskFields['portfolio.regimeConfirmSessions']
  assert.equal(field.owner, 'trading:risk_config')
  assert.equal(field.optuna, false)
  assert.equal(field.optional, false)
  assert.equal(field.no_default, true)
  assert.ok(!('default' in field) && !('default_owner' in field))
  assert.equal(field.range, `[1, ${REGIME_CONFIRMATION_LOOKBACK_SESSIONS}]`)
  assert.match(field.note, /board#416/)
  assert.match(field.note, /board#423/)
  for (const key of ['portfolio.storedRiskV2.memberRules', 'portfolio.regimeFamilyLevels', 'portfolio.constructiveVolatile']) {
    const entry = riskFields[key]
    assert.ok(entry, `manifest missing ${key}`)
    assert.equal(entry.owner, 'trading:risk_config', key)
    assert.equal(entry.optuna, false, key)
    assert.equal(entry.optional, false, key)
    assert.equal(entry.no_default, true, key)
    assert.ok(!('default' in entry) && !('default_owner' in entry), key)
  }
  assert.equal('portfolio.storedRiskV2.foreignNet5dTrigger' in riskFields, false)
}

// Contract (board#750): live decision path (marketRiskRuntime.ts, marketRiskStressV2.ts, riskConfig.ts) must NEVER
// import or read LEGACY_V2_MEMBER_RULES_20261217 / marketRiskStressV2LegacySnapshot.
{
  for (const file of ['./marketRiskStressV2.ts', './marketRiskRuntime.ts', './riskConfig.ts']) {
    const src = readFileSync(new URL(file, import.meta.url), 'utf8')
    assert.doesNotMatch(src, /LEGACY_V2_MEMBER_RULES_20261217|marketRiskStressV2LegacySnapshot/, `${file} must never reference legacy member rules snapshot`)
  }
}
