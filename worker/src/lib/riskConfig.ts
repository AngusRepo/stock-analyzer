/**
 * riskConfig.ts — #20/#26 R3 (2026-04-21)
 *
 * Independent KV key `trading:risk_config` (separate from `trading:config`)
 * per design doc: kill switch must be updatable in < 1 sec, can't share KV
 * with 200+ strategy params.
 *
 * Defaults chosen conservatively — user will tune via KV / dashboard.
 */

import { validFactorPacketPolicy } from './marketRegimeFactorPacket'
import { RISK_LEVELS, validRiskLevelThresholds, validStoredRiskV2MemberRules, validStoredRiskV2Policy, type RiskLevel } from './marketRiskStressV2'

export type MemberRuleBandOp = '<' | '<=' | '>' | '>='
export interface MemberRuleBand { op: MemberRuleBandOp; cut: number; severity: number }
export type MemberRule =
  | { kind: 'bands'; transform: 'none' | 'abs'; interp: 'step'; bands: MemberRuleBand[]; otherwise: number }
  | { kind: 'category'; map: Record<string, number> }

export const STORED_RISK_V2_RULE_MEMBERS = [
  'vix', 'twii_vol20', 'twii_bias', 'foreign_consecutive_sell', 'foreign_net_5d', 'adl_trend', 'bull_alignment_pct',
] as const
export type StoredRiskV2RuleMember = typeof STORED_RISK_V2_RULE_MEMBERS[number]
export type StoredRiskV2MemberRules = Record<StoredRiskV2RuleMember, MemberRule>

export interface RegimeFamilyLevelsPolicy {
  bear: RiskLevel
  volatile: RiskLevel
  volatileConstructive: RiskLevel
  sideways: RiskLevel
  bull: RiskLevel
}

export interface ConstructiveVolatilePolicy {
  minBullAlignmentPct: number
  minAdvanceRatio: number
  maxVol10dShockMultiple: number
}

export type FactorPacketBandOp = '<' | '<=' | '>' | '>='
export interface FactorPacketBand { op: FactorPacketBandOp; cut: number; score: number }
/** First matching band wins; no match scores `otherwise`. `warn` only sets the tile status. */
export interface FactorPacketRule { bands: FactorPacketBand[]; otherwise: number; warn?: { op: FactorPacketBandOp; cut: number } }
export interface FactorPacketPolicy {
  missingScore: number
  weights: { price_trend: number; business_cycle: number; chips: number; leverage: number; volatility: number; macro: number; global: number; event_monitors: number }
  priceTrend: FactorPacketRule
  businessCycle: FactorPacketRule
  chips: FactorPacketRule
  leverage: FactorPacketRule
  volatilityVix: FactorPacketRule
  volatilityVol20: FactorPacketRule
  evidenceStanceScores: { bearish: number; bullish: number; neutral: number }
  eventMonitorWarn: number
}

export interface RiskConfig {
  system: {
    killSwitch: boolean                     // emergency stop (manual)
    // SPEC §F.3: 以下 4 個欄位目前無 runtime 讀取端；保留於 schema 避免改動 trading:risk_config digest，不改名、不刪除。
    quoteStalenessTolerance: number         // [unused] 保留欄位；實際盤中報價逾期由 trading:config.position.maxQuoteAgeMs 等控制
    dailyDataStalenessTolerance: number     // [unused] 保留欄位；實際日線新鮮度由各資料管線與品質檢查各自驗證
    haltOnProxyFailure: boolean             // [unused] 保留欄位；實際 Shioaji proxy 失敗處理由各報價／下單路徑各自 fail-closed
    clockSkewTolerance: number              // [unused] 保留欄位；目前無 runtime 讀取端
  }
  portfolio: {
    dailyPnlLossLimit: number               // NT$ absolute, P8
    dailyPnlLossLimitPct: number            // fraction of account equity, P8
    intradayDrawdownHalt: number            // fraction, P9 (peak-to-trough intraday)
    // 30-day rolling drawdown P1 halt threshold (distinct from P9 intradayDrawdownHalt);
    // KV-owned required field with no program default (Wei 10/28 NEW-H1e, Card #589, board#688).
    drawdownHalt: number
    marketShockOrangePct: number            // fraction, one-day TWII shock overlay
    marketShockRedPct: number               // fraction, one-day TWII severe shock overlay
    marketShockBlackPct: number             // fraction, one-day TWII emergency halt
    breadthOrangeAdvanceRatio: number       // fraction, advancing names / compared names
    breadthRedAdvanceRatio: number
    breadthBlackAdvanceRatio: number
    greenTargetExposure: number             // portfolio exposure caps consumed by allocator + exits
    yellowTargetExposure: number
    orangeTargetExposure: number
    redTargetExposure: number
    blackTargetExposure: number              // also the five-slot black exposure owner
    // Five-slot per-candidate slot floor cap by canonical market level (fraction of one slot).
    slotFloorCapByLevel: { green: number; yellow: number; orange: number; red: number; black: number }
    blackHaltsNewBuys: boolean                // canonical black blocks new buys (a blocked runtime always does)
    // Single owner of every factor-packet tile score band, weight and warn cut (market-regime-factor-packet-v1).
    factorPacketPolicy: FactorPacketPolicy
    // Set only on FAIL_CLOSED_RISK_CONFIG (KV missing / unreadable); never read from KV. Market-risk consumers
    // treat it as unavailable: no stored v2 / packet write and a blocked runtime, never program defaults.
    configUnavailable?: true
    // Single owner of every score→level cut (upper bound, inclusive) for green/yellow/orange/red.
    // storedV1 = frozen market_risk.risk_score; storedV2 = deduplicated stress; factorPacket = packet score.
    riskLevelThresholds: { storedV1: number[]; storedV2: number[]; factorPacket: number[] }
    storedRiskV2: StoredRiskV2Policy
    regimeConfirmSessions: number            // HMM family must repeat this many sessions before it maps to a level
    storedBlackRequiresFastConfirmation: boolean // stored black without shock/breadth >= red is capped at red
    // Single owner of HMM family -> canonical market risk level mapping (board#750 / #732 D3 Phase 1).
    regimeFamilyLevels: RegimeFamilyLevelsPolicy
    // Single owner of constructive-volatile relief thresholds (board#750 / #732 D3 Phase 1).
    constructiveVolatile: ConstructiveVolatilePolicy
  }
  position: {
    maxPerSector: number                    // N1: max holdings per sector
    maxSingleNamePct: number                // N2: fraction of portfolio
    correlationThreshold: number            // N3: pairwise 60d return corr
    correlationWindow: number               // trading days
    minCorrelationOverlap: number           // N3: shared daily returns needed before a pair is judged
  }
  order: {
    maxSingleOrderValue: number             // G5 fat finger, NT$
    maxPriceDeviationPct: number            // G6 deviation from ref close
    maxDailyBuyOrders: number
    maxDailySellOrders: number
    enforceRegularLots: boolean             // G7 台股整股 1000 shares
    maxVolumeParticipation: number          // G14 fraction of 20d avg volume
  }
}

export interface StoredRiskV2Policy {
  groupCaps: { volatility: number; trend: number; flow: number; leverage: number; breadth: number }
  marginRatioPct: { elevated: number; extreme: number } // 融資餘額 / 融資限額（%）
  // Single owner of the 7 stored_risk_v2 member severity curves (board#750 / #732 D3 Phase 1).
  // Step-1 transition tolerates legacy `foreignNet5dTrigger: 'net_sell'` in KV (ignored in scoring, never persisted);
  // Step-2 deletes the KV field and a follow-up PR removes the validator tolerance.
  memberRules: StoredRiskV2MemberRules
}

// K16a / C28-01: KV is the only owner of these fields. They have no program default:
// a missing or invalid value fails closed (to 0) at runtime and is never seeded.
export const KV_OWNED_POSITION_FIELDS = ['maxSingleNamePct', 'minCorrelationOverlap'] as const
type KvOwnedPositionField = typeof KV_OWNED_POSITION_FIELDS[number]

// board#736 / board#750: KV is the only owner of these market-risk policy fields; they have no program default.
// A missing one makes market risk unavailable (configUnavailable): new buys stop, existing positions keep
// de-risking on the outage policy below. An invalid one is reported for repair and blocked by its runtime check.
export const KV_OWNED_PORTFOLIO_FIELDS = [
  'slotFloorCapByLevel', 'blackHaltsNewBuys', 'factorPacketPolicy', 'riskLevelThresholds', 'storedRiskV2',
  'storedRiskV2.memberRules', 'regimeConfirmSessions', 'storedBlackRequiresFastConfirmation', 'drawdownHalt',
  'regimeFamilyLevels', 'constructiveVolatile',
] as const
type KvOwnedPortfolioField = typeof KV_OWNED_PORTFOLIO_FIELDS[number]
type KvOwnedPortfolioTopField = Extract<KvOwnedPortfolioField, keyof RiskConfig['portfolio']>

export type RiskConfigDefaults = Omit<RiskConfig, 'position' | 'portfolio'> & {
  portfolio: Omit<RiskConfig['portfolio'], KvOwnedPortfolioTopField>
  position: Omit<RiskConfig['position'], KvOwnedPositionField>
}

export const DEFAULT_RISK_CONFIG: RiskConfigDefaults = {
  system: {
    killSwitch: false,
    // SPEC §F.3: 以下 4 個預設值目前無任何 runtime 讀取端；保留欄位與預設值避免破壞既有 KV config digest，不改名、不刪除。
    quoteStalenessTolerance: 120,           // [unused] 目前未讀取
    dailyDataStalenessTolerance: 86400,     // [unused] 目前未讀取
    haltOnProxyFailure: true,               // [unused] 目前未讀取
    clockSkewTolerance: 30,                 // [unused] 目前未讀取
  },
  portfolio: {
    dailyPnlLossLimit: -30000,
    dailyPnlLossLimitPct: -0.03,
    intradayDrawdownHalt: 0.05,
    marketShockOrangePct: -0.03,
    marketShockRedPct: -0.05,
    marketShockBlackPct: -0.08,
    breadthOrangeAdvanceRatio: 0.25,
    breadthRedAdvanceRatio: 0.15,
    breadthBlackAdvanceRatio: 0.08,
    greenTargetExposure: 0.95,
    yellowTargetExposure: 0.68,
    orangeTargetExposure: 0.45,
    redTargetExposure: 0.20,
    blackTargetExposure: 0,
  },
  position: {
    maxPerSector: 2,
    correlationThreshold: 0.7,
    correlationWindow: 60,
  },
  order: {
    maxSingleOrderValue: 300000,
    maxPriceDeviationPct: 0.07,
    maxDailyBuyOrders: 5,
    maxDailySellOrders: 10,
    enforceRegularLots: true,
    maxVolumeParticipation: 0.05,
  },
}

/**
 * Outage-only de-risk policy, a separate concept from the KV-owned fields (not a copy of them; CR board#736):
 * used only while market risk is unavailable (trading:risk_config unreadable, or a KV-owned portfolio field
 * missing), and only to keep de-risking existing positions. Deliberately not in KV: it is needed exactly when KV
 * cannot be read. Values are what main hardcoded before #256, chips at its most conservative. Reached only through
 * riskScoringPolicy when configUnavailable === true (and FAIL_CLOSED_RISK_CONFIG); on that path the runtime keeps
 * the risk_config_unavailable blocker, so new buys stay blocked. With KV complete it is never read.
 */
const OUTAGE_SCORING_PORTFOLIO: RiskConfig['portfolio'] = {
  ...DEFAULT_RISK_CONFIG.portfolio,
    drawdownHalt: 0, // fail-closed sentinel during KV outage (invalid in (0,1), so P1 stays halted)
    slotFloorCapByLevel: { green: 0.75, yellow: 0.65, orange: 0.55, red: 0.45, black: 0 },
    blackHaltsNewBuys: true,
    factorPacketPolicy: {
      missingScore: 45,
      weights: { price_trend: 0.20, business_cycle: 0.15, chips: 0.15, leverage: 0.15, volatility: 0.10, macro: 0.10, global: 0.10, event_monitors: 0.05 },
      // twii_bias % vs MA20.
      priceTrend: { bands: [{ op: '<=', cut: -6, score: 85 }, { op: '<=', cut: -3, score: 65 }, { op: '>=', cut: 3, score: 20 }], otherwise: 40, warn: { op: '<=', cut: -3 } },
      // 景氣對策信號 score (light boundaries 16/22/31/37).
      businessCycle: { bands: [{ op: '<=', cut: 16, score: 85 }, { op: '<=', cut: 22, score: 62 }, { op: '<=', cut: 31, score: 38 }, { op: '<=', cut: 37, score: 55 }], otherwise: 72 },
      // Three-institution 5-day net (億元): the pointwise maximum of the decided sign rule and main's old bands
      // (< -250 / < -80 -> 85 / 65, > 120 -> 20), so a de-risk decision is never looser than main's.
      chips: { bands: [{ op: '<', cut: 0, score: 85 }, { op: '<=', cut: 120, score: 40 }], otherwise: 20, warn: { op: '<', cut: 0 } },
      // Margin balance day-over-day change %.
      leverage: { bands: [{ op: '>', cut: 8, score: 75 }, { op: '>', cut: 3, score: 55 }, { op: '<', cut: -5, score: 25 }], otherwise: 40, warn: { op: '>', cut: 3 } },
      volatilityVix: { bands: [{ op: '>=', cut: 35, score: 85 }, { op: '>=', cut: 25, score: 65 }, { op: '<=', cut: 16, score: 25 }], otherwise: 40, warn: { op: '>=', cut: 25 } },
      // Used only when VIX is missing.
      volatilityVol20: { bands: [{ op: '>=', cut: 35, score: 80 }, { op: '>=', cut: 24, score: 60 }], otherwise: 35, warn: { op: '>=', cut: 25 } },
      evidenceStanceScores: { bearish: 75, bullish: 15, neutral: 40 },
      eventMonitorWarn: 0.7,
    },
    riskLevelThresholds: {
      storedV1: [25, 45, 65, 85],
      // Percentile matching (rc3 rule, deterministic): sort the replay v2 scores ascending; with c_k the cumulative
      // count of stored v1 days at level <= k, cut_k = sorted[c_k - 1]. Ties at the cut fall to the lower (milder)
      // level, so the realised counts can exceed c_k (green 63 vs 48, <=yellow 133 vs 127). The nearest-count
      // alternative [35.9, 55.1, 73.1, 91] replays +7.31% vs +10.80% at the same MDD -10.02%, so rc3 stays.
      storedV2: [37.2, 56.4, 73.1, 91],
      factorPacket: [25, 45, 65, 85],
    },
    storedRiskV2: {
      groupCaps: { volatility: 35, trend: 15, flow: 20, leverage: 0, breadth: 8 },
      marginRatioPct: { elevated: 3.7, extreme: 3.8 },
      memberRules: {
        vix: {
          kind: 'bands', transform: 'none', interp: 'step',
          bands: [
            { op: '>=', cut: 40, severity: 1 },
            { op: '>=', cut: 30, severity: 25 / 35 },
            { op: '>=', cut: 20, severity: 15 / 35 },
            { op: '>=', cut: 15, severity: 5 / 35 },
          ],
          otherwise: 0,
        },
        twii_vol20: {
          kind: 'bands', transform: 'none', interp: 'step',
          bands: [
            { op: '>=', cut: 40, severity: 1 },
            { op: '>=', cut: 25, severity: 12 / 20 },
            { op: '>=', cut: 18, severity: 6 / 20 },
          ],
          otherwise: 0,
        },
        twii_bias: {
          kind: 'bands', transform: 'abs', interp: 'step',
          bands: [
            { op: '>=', cut: 10, severity: 1 },
            { op: '>=', cut: 6, severity: 8 / 15 },
            { op: '>=', cut: 3, severity: 3 / 15 },
          ],
          otherwise: 0,
        },
        foreign_consecutive_sell: {
          kind: 'bands', transform: 'none', interp: 'step',
          bands: [
            { op: '<=', cut: -5, severity: 1 },
            { op: '<=', cut: -3, severity: 12 / 20 },
            { op: '<=', cut: -1, severity: 5 / 20 },
          ],
          otherwise: 0,
        },
        foreign_net_5d: {
          kind: 'bands', transform: 'none', interp: 'step',
          bands: [{ op: '<', cut: 0, severity: 1 }],
          otherwise: 0,
        },
        adl_trend: { kind: 'category', map: { up: 0, flat: 0, down: 1 } },
        bull_alignment_pct: {
          kind: 'bands', transform: 'none', interp: 'step',
          bands: [{ op: '<', cut: 20, severity: 1 }, { op: '<', cut: 30, severity: 0.5 }],
          otherwise: 0,
        },
      },
    },
    regimeConfirmSessions: 2,
    storedBlackRequiresFastConfirmation: true,
    regimeFamilyLevels: { bear: 'red', volatile: 'orange', volatileConstructive: 'green', sideways: 'yellow', bull: 'green' },
    constructiveVolatile: { minBullAlignmentPct: 55, minAdvanceRatio: 0.58, maxVol10dShockMultiple: 3 },
}

export const FAIL_CLOSED_RISK_CONFIG: RiskConfig = {
  ...DEFAULT_RISK_CONFIG,
  portfolio: { ...OUTAGE_SCORING_PORTFOLIO, configUnavailable: true },
  system: {
    ...DEFAULT_RISK_CONFIG.system,
    killSwitch: true,
    haltOnProxyFailure: true,
  },
  position: {
    ...DEFAULT_RISK_CONFIG.position,
    maxSingleNamePct: 0,
    minCorrelationOverlap: 0,
  },
  order: {
    ...DEFAULT_RISK_CONFIG.order,
    maxSingleOrderValue: 0,
    maxDailyBuyOrders: 0,
    maxDailySellOrders: 0,
    maxVolumeParticipation: 0,
  },
}

export interface RiskConfigRepairPlan {
  key: string
  exists: boolean
  source: 'kv' | 'missing' | 'error'
  effective: RiskConfig
  seedConfig: RiskConfig
  runtimeKillSwitchActive: boolean
  complete: boolean
  needsRepair: boolean
  repairReasons: string[]
  error?: string
}

function isPlainRecord(value: unknown): value is Record<string, any> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function plainRecord(value: unknown): Record<string, any> {
  return isPlainRecord(value) ? value : {}
}

// Program defaults fill only the non-owned portfolio fields. A KV-owned field is carried whole from KV, never
// merged with or filled from a program value (missing -> market risk unavailable, see failClosedOwnedPortfolio).
function mergePortfolioDefaults(partial: unknown): RiskConfig['portfolio'] {
  const { configUnavailable: _ignored, ...kvFields } = plainRecord(partial)   // only FAIL_CLOSED_RISK_CONFIG may carry it
  return { ...DEFAULT_RISK_CONFIG.portfolio, ...kvFields } as RiskConfig['portfolio']
}

/**
 * Deep-merge user-supplied partial over program defaults (one level deep per section).
 * KV-owned fields are carried only when the partial has them; nothing fills them in.
 */
function mergeProgramDefaults(partial: any): RiskConfig {
  const raw = partial && typeof partial === 'object' ? partial : {}
  return {
    system:    { ...DEFAULT_RISK_CONFIG.system,    ...(raw.system    ?? {}) },
    portfolio: mergePortfolioDefaults(raw.portfolio),
    position:  { ...DEFAULT_RISK_CONFIG.position,  ...(raw.position  ?? {}) } as RiskConfig['position'],
    order:     { ...DEFAULT_RISK_CONFIG.order,     ...(raw.order     ?? {}) },
  }
}

function validSingleNameCap(value: unknown): boolean {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 && value <= 1
}

/** Same bounds as the backtest contract (FormalPositionRiskParams.validate). */
function validMinCorrelationOverlap(value: unknown, position: Record<string, unknown>): boolean {
  return typeof value === 'number' && Number.isInteger(value) && value >= 3 && value <= Number(position.correlationWindow)
}

const VALID_OWNED_POSITION_FIELD: Record<KvOwnedPositionField, (value: unknown, position: Record<string, unknown>) => boolean> = {
  maxSingleNamePct: validSingleNameCap,
  minCorrelationOverlap: validMinCorrelationOverlap,
}

/** Runtime view: a missing or invalid owned field is 0, which admits no new position (no cap / no correlation verdict). */
function failClosedOwnedFields(cfg: RiskConfig): RiskConfig {
  const position = { ...cfg.position }
  for (const key of KV_OWNED_POSITION_FIELDS) {
    if (VALID_OWNED_POSITION_FIELD[key](position[key], position)) continue
    console.warn(`[RiskConfig] trading:risk_config.position.${key} missing or invalid, fails closed to 0`)
    position[key] = 0
  }
  return { ...cfg, position }
}

function readNestedValue(root: unknown, dottedPath: string): unknown {
  let current: unknown = root
  for (const segment of dottedPath.split('.')) {
    if (!isPlainRecord(current) || !(segment in current)) return undefined
    current = current[segment]
  }
  return current
}

/**
 * Why market risk is unavailable under this KV value, or null: no portfolio object, or a KV-owned portfolio
 * field absent / null. Market-risk consumers then score only on the outage policy and block new risk.
 */
function marketRiskUnavailableReason(raw: unknown): string | null {
  if (!isPlainRecord(raw) || !isPlainRecord(raw.portfolio)) return 'trading:risk_config.portfolio missing or invalid'
  const portfolio = raw.portfolio
  const missing = KV_OWNED_PORTFOLIO_FIELDS.filter(key => {
    if (!key.includes('.')) return portfolio[key] == null
    const parts = key.split('.')
    let parent: unknown = portfolio
    for (const seg of parts.slice(0, -1)) {
      if (!isPlainRecord(parent)) return false
      parent = parent[seg]
    }
    return isPlainRecord(parent) && parent[parts[parts.length - 1]] == null
  })
  return missing.length ? `trading:risk_config.portfolio.{${missing.join(',')}} missing` : null
}

function failClosedOwnedPortfolio(cfg: RiskConfig, raw: unknown): RiskConfig {
  return marketRiskUnavailableReason(raw) == null ? cfg : { ...cfg, portfolio: { ...cfg.portfolio, configUnavailable: true } }
}

// The HMM family history window: regimeConfirmSessions can ask for at most this many confirming sessions.
export const REGIME_CONFIRMATION_LOOKBACK_SESSIONS = 10

const RISK_LEVELS_ASCENDING = ['black', 'red', 'orange', 'yellow', 'green'] as const
const REGIME_FAMILY_LEVEL_KEYS = ['bear', 'volatile', 'volatileConstructive', 'sideways', 'bull'] as const
const CONSTRUCTIVE_VOLATILE_KEYS = ['minBullAlignmentPct', 'minAdvanceRatio', 'maxVol10dShockMultiple'] as const

/** Each level a fraction of one slot, never larger at a riskier level (the runtime's slot_floor_policy_invalid). */
export function validSlotFloorCapByLevel(value: unknown): boolean {
  const caps = RISK_LEVELS_ASCENDING.map(level => (value as Record<string, unknown> | null)?.[level])
  return isPlainRecord(value) && caps.every((cap, index) => typeof cap === 'number' && Number.isFinite(cap) && cap >= 0 && cap <= 1
    && (index === 0 || cap >= (caps[index - 1] as number)))
}

export function validRegimeFamilyLevels(value: unknown): value is RegimeFamilyLevelsPolicy {
  if (!isPlainRecord(value)) return false
  const keys = Object.keys(value)
  if (keys.length !== REGIME_FAMILY_LEVEL_KEYS.length) return false
  return REGIME_FAMILY_LEVEL_KEYS.every(key =>
    Object.prototype.hasOwnProperty.call(value, key)
    && typeof value[key] === 'string'
    && (RISK_LEVELS as readonly string[]).includes(value[key] as string),
  )
}

export function validConstructiveVolatilePolicy(value: unknown): value is ConstructiveVolatilePolicy {
  if (!isPlainRecord(value)) return false
  const keys = Object.keys(value)
  if (keys.length !== CONSTRUCTIVE_VOLATILE_KEYS.length) return false
  if (!keys.every(key => (CONSTRUCTIVE_VOLATILE_KEYS as readonly string[]).includes(key))) return false
  const { minBullAlignmentPct, minAdvanceRatio, maxVol10dShockMultiple } = value
  return typeof minBullAlignmentPct === 'number' && Number.isFinite(minBullAlignmentPct) && minBullAlignmentPct >= 0 && minBullAlignmentPct <= 100
    && typeof minAdvanceRatio === 'number' && Number.isFinite(minAdvanceRatio) && minAdvanceRatio >= 0 && minAdvanceRatio <= 1
    && typeof maxVol10dShockMultiple === 'number' && Number.isFinite(maxVol10dShockMultiple) && maxVol10dShockMultiple > 0
}

/** Same shape checks the market-risk consumers apply; a failing field is reported as invalid_portfolio.<key>. */
const VALID_OWNED_PORTFOLIO_FIELD: Record<KvOwnedPortfolioField, (value: unknown) => boolean> = {
  slotFloorCapByLevel: validSlotFloorCapByLevel,
  blackHaltsNewBuys: value => typeof value === 'boolean',
  factorPacketPolicy: validFactorPacketPolicy,
  riskLevelThresholds: value => isPlainRecord(value) && validRiskLevelThresholds(value.storedV1)
    && validRiskLevelThresholds(value.storedV2) && validRiskLevelThresholds(value.factorPacket),
  storedRiskV2: validStoredRiskV2Policy,
  'storedRiskV2.memberRules': validStoredRiskV2MemberRules,
  regimeConfirmSessions: value => typeof value === 'number' && Number.isSafeInteger(value) && value >= 1
    && value <= REGIME_CONFIRMATION_LOOKBACK_SESSIONS,
  storedBlackRequiresFastConfirmation: value => typeof value === 'boolean',
  drawdownHalt: value => typeof value === 'number' && Number.isFinite(value) && value > 0 && value < 1,
  regimeFamilyLevels: validRegimeFamilyLevels,
  constructiveVolatile: validConstructiveVolatilePolicy,
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function collectMissingFields(raw: unknown): string[] {
  if (!isRecord(raw)) return ['missing_or_invalid_risk_config']
  const reasons: string[] = []
  for (const [section, defaults] of Object.entries(DEFAULT_RISK_CONFIG) as Array<[keyof RiskConfig, Record<string, unknown>]>) {
    const sectionValue = raw[section]
    if (!isRecord(sectionValue)) {
      reasons.push(`missing_${section}_section`)
      continue
    }
    for (const key of Object.keys(defaults)) {
      if (!(key in sectionValue)) reasons.push(`missing_${section}.${key}`)
    }
  }
  if (isRecord(raw.position)) {
    const merged = mergeProgramDefaults(raw).position as unknown as Record<string, unknown>
    for (const key of KV_OWNED_POSITION_FIELDS) {
      if (!(key in raw.position)) reasons.push(`missing_position.${key}`)
      else if (!VALID_OWNED_POSITION_FIELD[key](raw.position[key], merged)) reasons.push(`invalid_position.${key}`)
    }
  }
  if (isRecord(raw.portfolio)) {
    for (const key of KV_OWNED_PORTFOLIO_FIELDS) {
      if (!key.includes('.')) {
        if (raw.portfolio[key] == null) reasons.push(`missing_portfolio.${key}`)
        else if (!VALID_OWNED_PORTFOLIO_FIELD[key](raw.portfolio[key])) reasons.push(`invalid_portfolio.${key}`)
      } else {
        const parts = key.split('.')
        let parent: unknown = raw.portfolio
        for (const seg of parts.slice(0, -1)) parent = isRecord(parent) ? parent[seg] : undefined
        if (isRecord(parent)) {
          const leaf = parent[parts[parts.length - 1]]
          if (leaf == null) reasons.push(`missing_portfolio.${key}`)
          else if (!VALID_OWNED_PORTFOLIO_FIELD[key](leaf)) reasons.push(`invalid_portfolio.${key}`)
        }
      }
    }
  }
  if (isRecord(raw.system) && typeof raw.system.killSwitch !== 'boolean') {
    reasons.push('missing_system.killSwitch_boolean')
  }
  return [...new Set(reasons)]
}

function cloneRiskConfig(cfg: RiskConfig): RiskConfig {
  return {
    system: { ...cfg.system },
    portfolio: structuredClone(cfg.portfolio),
    position: { ...cfg.position },
    order: { ...cfg.order },
  }
}

const RISK_CONFIG_KV_KEY = 'trading:risk_config'

export function normalizeRiskConfig(partial: unknown): RiskConfig {
  // Same rule as getRiskConfig, so the admin view matches the runtime.
  return cloneRiskConfig(failClosedOwnedPortfolio(failClosedOwnedFields(mergeProgramDefaults(isRecord(partial) ? partial : {})), partial))
}

function runtimeKillSwitchFromRaw(raw: unknown): boolean {
  if (!isRecord(raw)) return true
  if (!isRecord(raw.system)) return true
  return typeof raw.system.killSwitch === 'boolean' ? raw.system.killSwitch : true
}

export async function buildRiskConfigRepairPlan(kv: KVNamespace | undefined): Promise<RiskConfigRepairPlan> {
  if (!kv) {
    return {
      key: RISK_CONFIG_KV_KEY,
      exists: false,
      source: 'error',
      effective: cloneRiskConfig(FAIL_CLOSED_RISK_CONFIG),
      seedConfig: mergeProgramDefaults({}),
      runtimeKillSwitchActive: true,
      complete: false,
      needsRepair: true,
      repairReasons: ['missing_kv_binding'],
      error: 'KV binding missing',
    }
  }
  try {
    const raw = await kv.get(RISK_CONFIG_KV_KEY, 'json')
    const exists = isRecord(raw)
    const repairReasons = collectMissingFields(raw)
    const complete = exists && repairReasons.length === 0
    // The seed never invents a KV-owned field; the effective view fails it closed.
    const seedConfig = cloneRiskConfig(mergeProgramDefaults(isRecord(raw) ? raw : {}))
    return {
      key: RISK_CONFIG_KV_KEY,
      exists,
      source: exists ? 'kv' : 'missing',
      effective: exists ? normalizeRiskConfig(raw) : cloneRiskConfig(FAIL_CLOSED_RISK_CONFIG),
      seedConfig,
      runtimeKillSwitchActive: runtimeKillSwitchFromRaw(raw),
      complete,
      needsRepair: !complete,
      repairReasons,
    }
  } catch (error: any) {
    return {
      key: RISK_CONFIG_KV_KEY,
      exists: false,
      source: 'error',
      effective: cloneRiskConfig(FAIL_CLOSED_RISK_CONFIG),
      seedConfig: mergeProgramDefaults({}),
      runtimeKillSwitchActive: true,
      complete: false,
      needsRepair: true,
      repairReasons: ['risk_config_read_error'],
      error: error?.message ?? String(error),
    }
  }
}

/** board#736 ③a: the single needsRepair verdict. /api/admin/risk-config returns the plan it comes from, and the
 * public /api/health flag (workerHealth.ts) reads it here; a KV read error or missing binding is true (fail-closed). */
export async function riskConfigNeedsRepair(kv: KVNamespace | undefined): Promise<boolean> {
  return (await buildRiskConfigRepairPlan(kv)).needsRepair !== false
}

export async function seedRiskConfigDefaults(kv: KVNamespace | undefined): Promise<RiskConfigRepairPlan & { written: boolean }> {
  if (!kv) throw new Error('KV binding missing')
  const plan = await buildRiskConfigRepairPlan(kv)
  if (plan.source === 'error') throw new Error(plan.error ?? 'risk_config_read_error')
  if (!plan.needsRepair) return { ...plan, written: false }
  // The seed never invents a KV-owned field, so a value missing one is refused, not written (restore it from GCS).
  const missingOwned = missingKvOwnedFields(plan.seedConfig)
  if (missingOwned.length) throw new Error('risk_config_write_refused_missing_kv_owned:' + JSON.stringify(missingOwned))
  await kv.put(RISK_CONFIG_KV_KEY, JSON.stringify(plan.seedConfig))
  return { ...plan, written: true }
}

const KV_OWNED_FIELD_PATHS: readonly string[] = [
  ...KV_OWNED_POSITION_FIELDS.map(key => `position.${key}`),
  ...KV_OWNED_PORTFOLIO_FIELDS.map(key => `portfolio.${key}`),
]

/** board#736 / board#750: KV-owned paths a full trading:risk_config value lacks (section not an object, field absent or null).
 * Writers refuse such a value: it would stop new buys. tools/risk_config_owned_fields.py parses the two lists above. */
export function missingKvOwnedFields(config: unknown): string[] {
  return KV_OWNED_FIELD_PATHS.filter(path => readNestedValue(config, path) == null)
}

function fieldsFromDefault(raw: unknown): string[] {
  return collectMissingFields(raw).filter(reason => /^missing_[a-z]+\.[A-Za-z0-9_.]+$/.test(reason))
    .map(reason => reason.slice('missing_'.length))
    .filter(field => !KV_OWNED_FIELD_PATHS.includes(field))
}

/** Audit only: risk fields the merged config takes from program defaults, not KV (KV-owned fields never are). */
export async function riskConfigFieldsFromDefault(kv: KVNamespace | undefined): Promise<string[]> {
  return fieldsFromDefault(kv ? await kv.get(RISK_CONFIG_KV_KEY, 'json') : null)
}

/**
 * Nightly gate (board#736 ③b, kv-config-drift task): fails when the daily packet's config_fields_from_default
 * would be non-empty, or on any other repair reason (a KV-owned field missing / invalid fails closed at runtime).
 */
export async function riskConfigOwnershipAudit(kv: KVNamespace | undefined): Promise<{
  ok: boolean; fieldsFromDefault: string[]; repairReasons: string[]; summary: string
}> {
  const raw = kv ? await kv.get(RISK_CONFIG_KV_KEY, 'json') : null
  const repairReasons = collectMissingFields(raw), fromDefault = fieldsFromDefault(raw)
  const ok = repairReasons.length === 0 && fromDefault.length === 0
  return { ok, fieldsFromDefault: fromDefault, repairReasons, summary: ok ? 'risk_config_ownership ok'
    : `risk_config_ownership failed config_fields_from_default=${JSON.stringify(fromDefault)} repair_reasons=${JSON.stringify(repairReasons)}` }
}

export async function getRiskConfig(kv: KVNamespace | undefined): Promise<RiskConfig> {
  if (!kv) {
    console.warn('[RiskConfig] KV binding missing, using fail-closed config')
    return cloneRiskConfig(FAIL_CLOSED_RISK_CONFIG)
  }
  try {
    const raw = await kv.get(RISK_CONFIG_KV_KEY, 'json')
    if (!isRecord(raw)) {
      console.warn('[RiskConfig] trading:risk_config missing, using fail-closed config')
      return cloneRiskConfig(FAIL_CLOSED_RISK_CONFIG)
    }
    // No portfolio object or a missing KV-owned portfolio field: never score with program values (board#736).
    const unavailable = marketRiskUnavailableReason(raw)
    if (unavailable) console.warn(`[RiskConfig] ${unavailable}, market risk fails closed`)
    return failClosedOwnedPortfolio(failClosedOwnedFields(mergeProgramDefaults(raw)), raw)
  } catch (e) {
    console.warn('[RiskConfig] getRiskConfig failed, using fail-closed config:', e)
    return cloneRiskConfig(FAIL_CLOSED_RISK_CONFIG)
  }
}

/** Kill switch fast-path: read ONLY the kill switch boolean without full merge. */
export async function isKillSwitchActive(kv: KVNamespace | undefined): Promise<boolean> {
  return (await readKillSwitchState(kv)) !== 'inactive'
}

/** 'unavailable' (missing or unreadable config) still halts; it is kept apart from a switch that was turned on. */
export async function readKillSwitchState(kv: KVNamespace | undefined): Promise<'active' | 'inactive' | 'unavailable'> {
  if (!kv) return 'unavailable'
  try {
    const raw = (await kv.get(RISK_CONFIG_KV_KEY, 'json')) as any
    if (typeof raw?.system?.killSwitch !== 'boolean') return 'unavailable'
    return raw.system.killSwitch ? 'active' : 'inactive'
  } catch {
    return 'unavailable'
  }
}

export { RISK_CONFIG_KV_KEY }

/** True for the fail-closed config returned when trading:risk_config is missing or unreadable. */
export function riskConfigUnavailable(cfg: Pick<RiskConfig, 'portfolio'> | null | undefined): boolean {
  return !cfg || cfg.portfolio?.configUnavailable === true
}

/**
 * The portfolio policy that scores market risk. When market risk is unavailable this is the built-in outage
 * policy (OUTAGE_SCORING_PORTFOLIO), used only to keep de-risking existing positions; anything that adds risk is
 * blocked by the runtime's risk_config_unavailable blocker.
 */
export function riskScoringPolicy(policy: RiskConfig['portfolio']): RiskConfig['portfolio'] {
  return policy.configUnavailable === true ? OUTAGE_SCORING_PORTFOLIO : policy
}
