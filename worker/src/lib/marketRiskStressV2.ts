/**
 * Stored market risk v2: every factor group is counted once.
 *
 * Member severities come solely from `trading:risk_config.portfolio.storedRiskV2.memberRules` (board#750 /
 * #732 D3 Phase 1), except `margin_ratio` which uses KV percent cuts `marginRatioPct` (margin balance /
 * margin limit). A group contributes max(member severity) × group cap; the total is rescaled to 0–100 over
 * the active caps. Levels use `riskLevelThresholds.storedV2`, calibrated so the v2 level distribution matches
 * the v1 stored distribution. `calibrated_score` maps the v2 score onto the v1 scale piecewise linearly
 * through the two threshold sets, so score consumers keep the v1 scale.
 */
import { createHash } from 'node:crypto'
import type {
  MemberRule,
  MemberRuleBandOp,
  RiskConfig,
  StoredRiskV2MemberRules,
  StoredRiskV2Policy,
  StoredRiskV2RuleMember,
} from './riskConfig'
import { STORED_RISK_V2_RULE_MEMBERS } from './riskConfig'
import { canonicalRiskJson } from './riskPacketCodec'

export type RiskLevel = 'green' | 'yellow' | 'orange' | 'red' | 'black'
export const RISK_LEVELS: readonly RiskLevel[] = ['green', 'yellow', 'orange', 'red', 'black']
export const STORED_RISK_V2_SCHEMA = 'market-risk-stress-v2'
export type StoredRiskV2Group = keyof StoredRiskV2Policy['groupCaps']
export type StoredRiskV2MissingPolicy = 'upper_bound' | 'omit'

const BAND_OPS: readonly MemberRuleBandOp[] = ['<', '<=', '>', '>=']
const BAND_TRANSFORMS = ['none', 'abs'] as const
const BAND_RULE_KEYS = ['kind', 'transform', 'interp', 'bands', 'otherwise'] as const
const BAND_KEYS = ['op', 'cut', 'severity'] as const
const CATEGORY_RULE_KEYS = ['kind', 'map'] as const
const POLICY_KEYS = ['groupCaps', 'marginRatioPct', 'memberRules'] as const
// board#750 / Wei 12/17 AQ (two-step zero-downtime retirement): tolerate legacy `foreignNet5dTrigger: 'net_sell'`
// during Step 1 so live main and PR #706 accept the same transition KV; ignored during scoring and never persisted.
const TRANSITION_LEGACY_FNT_KEY = 'foreignNet5dTrigger'
const TRANSITION_LEGACY_FNT_VALUE = 'net_sell'
const CATEGORY_MEMBERS: ReadonlySet<StoredRiskV2RuleMember> = new Set(['adl_trend'])

const finite = (value: unknown): value is number => typeof value === 'number' && Number.isFinite(value)
const validSeverity = (value: unknown): value is number => finite(value) && value >= 0 && value <= 1
const isPlainRecord = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === 'object' && !Array.isArray(value)

export function validRiskLevelThresholds(value: unknown): value is [number, number, number, number] {
  return Array.isArray(value) && value.length === 4
    && value.every((cut, index) => typeof cut === 'number' && Number.isFinite(cut) && cut >= 0 && cut <= 100
      && (index === 0 || cut > value[index - 1]))
}

/** Each cut is the inclusive upper bound of green, yellow, orange and red; above the last is black. */
export function scoreToRiskLevel(score: number, thresholds: readonly number[]): RiskLevel {
  for (let index = 0; index < 4; index += 1) if (score <= thresholds[index]) return RISK_LEVELS[index]
  return 'black'
}

export function validMemberRule(rule: unknown, expectedKind?: 'bands' | 'category'): rule is MemberRule {
  if (!isPlainRecord(rule)) return false
  if (expectedKind !== undefined && rule.kind !== expectedKind) return false
  if (rule.kind === 'bands') {
    if (!Object.keys(rule).every(key => (BAND_RULE_KEYS as readonly string[]).includes(key))) return false
    if (!(BAND_TRANSFORMS as readonly string[]).includes(rule.transform as string)) return false
    // Phase 1 accepts only 'step'; any other interpolation value fails closed as a runtime blocker.
    if (rule.interp !== 'step') return false
    if (!Array.isArray(rule.bands) || rule.bands.length === 0) return false
    if (!validSeverity(rule.otherwise)) return false
    return rule.bands.every(band =>
      isPlainRecord(band)
      && Object.keys(band).every(key => (BAND_KEYS as readonly string[]).includes(key))
      && BAND_OPS.includes(band.op as MemberRuleBandOp)
      && finite(band.cut)
      && validSeverity(band.severity),
    )
  }
  if (rule.kind === 'category') {
    if (!Object.keys(rule).every(key => (CATEGORY_RULE_KEYS as readonly string[]).includes(key))) return false
    if (!isPlainRecord(rule.map)) return false
    const entries = Object.entries(rule.map)
    if (entries.length === 0) return false
    return entries.every(([key, value]) => key.length > 0 && validSeverity(value))
  }
  return false
}

export function validStoredRiskV2MemberRules(rules: unknown): rules is StoredRiskV2MemberRules {
  if (!isPlainRecord(rules)) return false
  const keys = Object.keys(rules)
  if (keys.length !== STORED_RISK_V2_RULE_MEMBERS.length) return false
  if (!keys.every(key => (STORED_RISK_V2_RULE_MEMBERS as readonly string[]).includes(key))) return false
  return STORED_RISK_V2_RULE_MEMBERS.every(member => {
    if (!Object.prototype.hasOwnProperty.call(rules, member)) return false
    const expectedKind = CATEGORY_MEMBERS.has(member) ? 'category' : 'bands'
    return validMemberRule(rules[member], expectedKind)
  })
}

export function storedRiskV2MemberRulesDigest(memberRules: StoredRiskV2MemberRules): string {
  return createHash('sha256').update(canonicalRiskJson(memberRules)).digest('hex')
}

export function validStoredRiskV2Policy(policy: unknown): policy is StoredRiskV2Policy {
  if (!isPlainRecord(policy)) return false
  // Reject unknown keys; tolerate only legacy `foreignNet5dTrigger: 'net_sell'` for Step-1 zero-downtime retirement.
  for (const key of Object.keys(policy)) {
    if (key === TRANSITION_LEGACY_FNT_KEY) {
      if (policy[key] !== TRANSITION_LEGACY_FNT_VALUE) return false
      continue
    }
    if (!(POLICY_KEYS as readonly string[]).includes(key)) return false
  }
  const caps = policy.groupCaps
  if (!isPlainRecord(caps)) return false
  const named = ['volatility', 'trend', 'flow', 'leverage', 'breadth'] as const
  // Unknown group keys would change the rescale denominator without a group behind them: reject.
  if (!Object.keys(caps).every(key => (named as readonly string[]).includes(key))) return false
  const capValues = named.map(key => caps[key])
  if (!capValues.every(cap => finite(cap) && cap >= 0)) return false
  if ((capValues as number[]).reduce((sum, cap) => sum + cap, 0) <= 0) return false
  const margin = policy.marginRatioPct
  if (!isPlainRecord(margin)) return false
  if (!finite(margin.elevated) || !finite(margin.extreme) || margin.elevated <= 0 || margin.extreme <= margin.elevated) return false
  return validStoredRiskV2MemberRules(policy.memberRules)
}

/** Null when any threshold set or the v2 policy is unusable; the runtime then fails closed. */
export function marketRiskLevelPolicy(portfolio: RiskConfig['portfolio']) {
  if (portfolio.configUnavailable === true) return null   // KV unreadable: never score with program defaults
  const thresholds = portfolio.riskLevelThresholds
  if (!validRiskLevelThresholds(thresholds?.storedV1) || !validRiskLevelThresholds(thresholds?.storedV2)
    || !validRiskLevelThresholds(thresholds?.factorPacket) || !validStoredRiskV2Policy(portfolio.storedRiskV2)
    || typeof portfolio.storedBlackRequiresFastConfirmation !== 'boolean') return null
  return { storedV1: thresholds.storedV1, storedV2: thresholds.storedV2, factorPacket: thresholds.factorPacket, storedRiskV2: portfolio.storedRiskV2 }
}

/** Monotone piecewise-linear map from the v2 scale to the v1 scale through matching threshold cuts. */
export function calibrateStoredRiskV2Score(score: number, v2: readonly number[], v1: readonly number[]): number {
  const from = [0, ...v2, 100], to = [0, ...v1, 100]
  for (let index = 1; index < from.length; index += 1) {
    if (score <= from[index]) {
      const span = from[index] - from[index - 1]
      const value = span <= 0 ? to[index] : to[index - 1] + (score - from[index - 1]) / span * (to[index] - to[index - 1])
      return Math.round(value * 10) / 10
    }
  }
  return 100
}

export interface StoredRiskV2Inputs {
  vix?: unknown
  twiiVol20?: unknown
  twiiBias?: unknown
  foreignConsecutiveSell?: unknown
  foreignNet5d?: unknown
  marginRatio?: unknown
  adlTrend?: unknown
  bullAlignmentPct?: unknown
}

export interface StoredRiskV2Member {
  value: number | string | null
  severity: number
  missing: boolean
}

export interface StoredRiskV2Result {
  schema_version: typeof STORED_RISK_V2_SCHEMA
  date: string
  status: 'complete' | 'bounded' | 'blocked'
  score: number
  calibrated_score: number
  level: RiskLevel
  groups: Record<StoredRiskV2Group, { cap: number; severity: number; points: number; members: Record<string, StoredRiskV2Member> }>
  missing: string[]
  missing_policy: StoredRiskV2MissingPolicy
  policy: {
    group_caps: StoredRiskV2Policy['groupCaps']
    margin_ratio_pct: StoredRiskV2Policy['marginRatioPct']
    member_rules: StoredRiskV2MemberRules
    member_rules_digest: string
    thresholds: number[]
    v1_thresholds: number[]
  }
}

function matchBandOp(op: MemberRuleBandOp, value: number, cut: number): boolean {
  return op === '<' ? value < cut : op === '<=' ? value <= cut : op === '>' ? value > cut : value >= cut
}

export function evaluateBandsRule(rule: Extract<MemberRule, { kind: 'bands' }>, rawValue: number): number {
  const value = rule.transform === 'abs' ? Math.abs(rawValue) : rawValue
  for (const band of rule.bands) {
    if (matchBandOp(band.op, value, band.cut)) return band.severity
  }
  return rule.otherwise
}

export function evaluateCategoryRule(rule: Extract<MemberRule, { kind: 'category' }>, rawValue: unknown): number | null {
  if (typeof rawValue !== 'string' || !Object.prototype.hasOwnProperty.call(rule.map, rawValue)) return null
  return rule.map[rawValue]
}

/**
 * `upper_bound` (production) scores a missing member at full severity, like market-risk-quality-v1; a bounded
 * margin receipt scores its upper ratio. `omit` scores missing members 0 and is only for replaying rows written
 * before the quality receipt existed, when v1 itself added nothing for absent inputs.
 */
export function computeStoredRiskV2(input: {
  date: string
  inputs: StoredRiskV2Inputs
  marginSource?: unknown
  thresholds: readonly number[]
  v1Thresholds: readonly number[]
  policy: StoredRiskV2Policy
  missingPolicy?: StoredRiskV2MissingPolicy
  /** The v1 quality receipt status; a blocked receipt (critical input such as twii_close missing) stays blocked. */
  qualityStatus?: unknown
}): StoredRiskV2Result {
  if (!validStoredRiskV2MemberRules(input.policy?.memberRules)) {
    throw new Error('stored_risk_v2_member_rules_invalid')
  }
  const rules = input.policy.memberRules
  const missingPolicy = input.missingPolicy ?? 'upper_bound'
  const data = input.inputs ?? {}
  const missing: string[] = []
  const absent = missingPolicy === 'upper_bound' ? 1 : 0
  const member = (key: string, value: unknown, valid: boolean, severity: () => number): StoredRiskV2Member => {
    if (!valid) missing.push(key)
    return { value: finite(value) || typeof value === 'string' ? value as number | string : null, severity: valid ? severity() : absent, missing: !valid }
  }
  const bandsRule = (name: Exclude<StoredRiskV2RuleMember, 'adl_trend'>) =>
    rules[name] as Extract<MemberRule, { kind: 'bands' }>
  const adlRule = rules.adl_trend as Extract<MemberRule, { kind: 'category' }>
  const vix = data.vix, vol = data.twiiVol20, bias = data.twiiBias, net = data.foreignNet5d
  const margin = data.marginRatio, adl = data.adlTrend, alignment = data.bullAlignmentPct
  const flowValid = finite(net)
  const marginValid = finite(margin) && margin >= 0
  const receipt = input.marginSource as { status?: unknown; ratio_lower?: unknown; ratio_upper?: unknown } | null | undefined
  const marginBound = receipt?.status === 'bounded' && finite(receipt.ratio_lower) && finite(receipt.ratio_upper)
    && receipt.ratio_lower >= 0 && receipt.ratio_upper >= receipt.ratio_lower ? receipt.ratio_upper : null
  const marginCuts = input.policy.marginRatioPct
  const marginSeverity = (ratio: number) => ratio >= marginCuts.extreme ? 1 : ratio >= marginCuts.elevated ? 0.5 : 0
  const boundedMargin = (upper: number): StoredRiskV2Member => {
    missing.push('margin_ratio')
    return { value: upper, severity: marginSeverity(upper), missing: true }
  }
  const adlSeverity = evaluateCategoryRule(adlRule, adl)
  const members: Record<StoredRiskV2Group, Record<string, StoredRiskV2Member>> = {
    volatility: {
      vix: member('vix', vix, finite(vix) && vix > 0, () => evaluateBandsRule(bandsRule('vix'), vix as number)),
      twii_vol20: member('twii_vol20', vol, finite(vol) && vol >= 0, () => evaluateBandsRule(bandsRule('twii_vol20'), vol as number)),
    },
    trend: {
      twii_bias: member('twii_bias', bias, finite(bias), () => evaluateBandsRule(bandsRule('twii_bias'), bias as number)),
    },
    flow: {
      // The v1 receipt marks the whole foreign-flow source missing when the 5-day net is absent.
      foreign_consecutive_sell: member('foreign_consecutive_sell', data.foreignConsecutiveSell, flowValid,
        () => evaluateBandsRule(bandsRule('foreign_consecutive_sell'), finite(data.foreignConsecutiveSell) ? data.foreignConsecutiveSell : 0)),
      foreign_net_5d: member('foreign_net_5d', net, flowValid,
        () => evaluateBandsRule(bandsRule('foreign_net_5d'), net as number)),
    },
    leverage: {
      margin_ratio: marginValid || marginBound == null || missingPolicy === 'omit'
        ? member('margin_ratio', margin, marginValid, () => marginSeverity(margin as number))
        : boundedMargin(marginBound),
    },
    breadth: {
      adl_trend: member('adl_trend', adl, adlSeverity !== null, () => adlSeverity as number),
      bull_alignment_pct: member('bull_alignment_pct', alignment, finite(alignment) && alignment >= 0 && alignment <= 100,
        () => evaluateBandsRule(bandsRule('bull_alignment_pct'), alignment as number)),
    },
  }
  const caps = input.policy.groupCaps
  const activeCap = (Object.keys(members) as StoredRiskV2Group[]).reduce((sum, group) => sum + caps[group], 0)
  let total = 0
  const groups = {} as StoredRiskV2Result['groups']
  for (const group of Object.keys(members) as StoredRiskV2Group[]) {
    const severity = Math.max(...Object.values(members[group]).map(item => item.severity))
    const points = severity * caps[group]
    total += points
    groups[group] = { cap: caps[group], severity: Math.round(severity * 10000) / 10000, points: Math.round(points * 100) / 100, members: members[group] }
  }
  const score = Math.round(total * 100 / activeCap * 10) / 10
  return {
    schema_version: STORED_RISK_V2_SCHEMA,
    date: input.date,
    status: input.qualityStatus === 'blocked' ? 'blocked' : missing.length ? 'bounded' : 'complete',
    score,
    calibrated_score: calibrateStoredRiskV2Score(score, input.thresholds, input.v1Thresholds),
    level: scoreToRiskLevel(score, input.thresholds),
    groups,
    missing,
    missing_policy: missingPolicy,
    policy: {
      group_caps: { ...caps },
      margin_ratio_pct: { ...input.policy.marginRatioPct },
      member_rules: structuredClone(rules),
      member_rules_digest: storedRiskV2MemberRulesDigest(rules),
      thresholds: [...input.thresholds],
      v1_thresholds: [...input.v1Thresholds],
    },
  }
}

/** v2 from a decoded market-risk-quality-v1 receipt (its `inputs` and margin source). */
export function storedRiskV2FromQuality(decoded: any, portfolio: RiskConfig['portfolio']): StoredRiskV2Result | null {
  const levels = marketRiskLevelPolicy(portfolio)
  if (!levels || !decoded || typeof decoded.date !== 'string' || !decoded.inputs || typeof decoded.inputs !== 'object') return null
  return computeStoredRiskV2({
    date: decoded.date,
    inputs: decoded.inputs,
    marginSource: decoded.sources?.margin,
    thresholds: levels.storedV2,
    v1Thresholds: levels.storedV1,
    policy: levels.storedRiskV2,
    qualityStatus: decoded.status,
  })
}
