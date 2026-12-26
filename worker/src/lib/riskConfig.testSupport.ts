import { DEFAULT_RISK_CONFIG, type RiskConfig } from './riskConfig'

/**
 * The KV-owned trading:risk_config.portfolio fields (board#736, board#688, board#750): what production KV holds
 * (#256 values + #687 drawdownHalt + #750 stored v2 rules / runtime lamps). Tests provide them explicitly; the
 * program has no default for them.
 */
export const KV_OWNED_PORTFOLIO_FIXTURE: Pick<RiskConfig['portfolio'], 'slotFloorCapByLevel' | 'blackHaltsNewBuys'
  | 'factorPacketPolicy' | 'riskLevelThresholds' | 'storedRiskV2' | 'regimeConfirmSessions'
  | 'storedBlackRequiresFastConfirmation' | 'drawdownHalt' | 'regimeFamilyLevels' | 'constructiveVolatile'> = {
  drawdownHalt: 0.15,
  slotFloorCapByLevel: { green: 0.75, yellow: 0.65, orange: 0.55, red: 0.45, black: 0 },
  blackHaltsNewBuys: true,
  factorPacketPolicy: {
    missingScore: 45,
    weights: { price_trend: 0.20, business_cycle: 0.15, chips: 0.15, leverage: 0.15, volatility: 0.10, macro: 0.10, global: 0.10, event_monitors: 0.05 },
    priceTrend: { bands: [{ op: '<=', cut: -6, score: 85 }, { op: '<=', cut: -3, score: 65 }, { op: '>=', cut: 3, score: 20 }], otherwise: 40, warn: { op: '<=', cut: -3 } },
    businessCycle: { bands: [{ op: '<=', cut: 16, score: 85 }, { op: '<=', cut: 22, score: 62 }, { op: '<=', cut: 31, score: 38 }, { op: '<=', cut: 37, score: 55 }], otherwise: 72 },
    chips: { bands: [{ op: '<', cut: 0, score: 85 }, { op: '>', cut: 0, score: 20 }], otherwise: 40, warn: { op: '<', cut: 0 } },
    leverage: { bands: [{ op: '>', cut: 8, score: 75 }, { op: '>', cut: 3, score: 55 }, { op: '<', cut: -5, score: 25 }], otherwise: 40, warn: { op: '>', cut: 3 } },
    volatilityVix: { bands: [{ op: '>=', cut: 35, score: 85 }, { op: '>=', cut: 25, score: 65 }, { op: '<=', cut: 16, score: 25 }], otherwise: 40, warn: { op: '>=', cut: 25 } },
    volatilityVol20: { bands: [{ op: '>=', cut: 35, score: 80 }, { op: '>=', cut: 24, score: 60 }], otherwise: 35, warn: { op: '>=', cut: 25 } },
    evidenceStanceScores: { bearish: 75, bullish: 15, neutral: 40 },
    eventMonitorWarn: 0.7,
  },
  riskLevelThresholds: {
    storedV1: [25, 45, 65, 85],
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

/** A complete `trading:risk_config`. The KV-owned fields have no program default (K16a, C28-01, Card #589, board#736, board#750). */
export const RISK_CONFIG_FIXTURE: RiskConfig = {
  ...DEFAULT_RISK_CONFIG,
  portfolio: { ...DEFAULT_RISK_CONFIG.portfolio, ...structuredClone(KV_OWNED_PORTFOLIO_FIXTURE) },
  position: { ...DEFAULT_RISK_CONFIG.position, maxSingleNamePct: 0.25, minCorrelationOverlap: 20 },
}
