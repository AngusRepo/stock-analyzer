/**
 * Frozen pre-cutover snapshot of the 7 stored_risk_v2 member severity curves (board#750 / #732 D3 Phase 1).
 *
 * ONLY for replaying and drift-checking historical `market_risk_stress_v2` rows written before #750 cutover
 * (rows whose echoed `policy` predates `member_rules`).
 *
 * NEVER import or read this module from live decision paths (`marketRiskRuntime.ts`, `marketRiskStressV2.ts`,
 * `riskConfig.ts`): live scoring MUST read `trading:risk_config.portfolio.storedRiskV2.memberRules` from KV only.
 */
import type { StoredRiskV2MemberRules } from './riskConfig'

function deepFreeze<T>(value: T): Readonly<T> {
  if (value && typeof value === 'object') {
    Object.freeze(value)
    for (const child of Object.values(value as Record<string, unknown>)) deepFreeze(child)
  }
  return value
}

export const LEGACY_V2_MEMBER_RULES_20261217: Readonly<StoredRiskV2MemberRules> = deepFreeze<StoredRiskV2MemberRules>({
  vix: {
    kind: 'bands',
    transform: 'none',
    interp: 'step',
    bands: [
      { op: '>=', cut: 40, severity: 1 },
      { op: '>=', cut: 30, severity: 25 / 35 },
      { op: '>=', cut: 20, severity: 15 / 35 },
      { op: '>=', cut: 15, severity: 5 / 35 },
    ],
    otherwise: 0,
  },
  twii_vol20: {
    kind: 'bands',
    transform: 'none',
    interp: 'step',
    bands: [
      { op: '>=', cut: 40, severity: 1 },
      { op: '>=', cut: 25, severity: 12 / 20 },
      { op: '>=', cut: 18, severity: 6 / 20 },
    ],
    otherwise: 0,
  },
  twii_bias: {
    kind: 'bands',
    transform: 'abs',
    interp: 'step',
    bands: [
      { op: '>=', cut: 10, severity: 1 },
      { op: '>=', cut: 6, severity: 8 / 15 },
      { op: '>=', cut: 3, severity: 3 / 15 },
    ],
    otherwise: 0,
  },
  foreign_consecutive_sell: {
    kind: 'bands',
    transform: 'none',
    interp: 'step',
    bands: [
      { op: '<=', cut: -5, severity: 1 },
      { op: '<=', cut: -3, severity: 12 / 20 },
      { op: '<=', cut: -1, severity: 5 / 20 },
    ],
    otherwise: 0,
  },
  foreign_net_5d: {
    kind: 'bands',
    transform: 'none',
    interp: 'step',
    bands: [
      { op: '<', cut: 0, severity: 1 },
    ],
    otherwise: 0,
  },
  adl_trend: {
    kind: 'category',
    map: { up: 0, flat: 0, down: 1 },
  },
  bull_alignment_pct: {
    kind: 'bands',
    transform: 'none',
    interp: 'step',
    bands: [
      { op: '<', cut: 20, severity: 1 },
      { op: '<', cut: 30, severity: 0.5 },
    ],
    otherwise: 0,
  },
})
