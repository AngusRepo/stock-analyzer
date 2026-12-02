// trading:config.regimePolicy: the single KV owner of the regime-conditional knobs (Wei 2026-12-02,
// card REGIME-STRATEGY). Optional block: absent from the merged config unless trading:config sets it,
// so the live config identity is unchanged and every reader falls back to the program defaults below,
// which equal the values the code carried before the move.
//   strategySupportedRegimes  per-strategy L1 regime scope (overrides strategy_spec_registry.supported_regimes_json)
//   l1VetoConfirmSessions     HMM family must repeat N sessions before the L1 hard veto switches (1 = today's family)
//   exposureAdjustment        five-slot allocator exposure tilt per HMM family
import type { AlphaFrameworkRegime } from './tradingConfig'
import type { StrategySpec } from './strategySpec'

export const REGIME_POLICY_FAMILIES: readonly AlphaFrameworkRegime[] = ['bull', 'sideways', 'volatile', 'bear']
export type RegimeExposureAdjustment = Record<AlphaFrameworkRegime, number>

export interface RegimePolicyConfig {
  strategySupportedRegimes?: Record<string, AlphaFrameworkRegime[]>
  l1VetoConfirmSessions?: number
  exposureAdjustment?: RegimeExposureAdjustment
}

export const DEFAULT_L1_VETO_CONFIRM_SESSIONS = 1
// Same bound as the risk level's regimeConfirmSessions (marketRiskRuntime REGIME_CONFIRMATION_LOOKBACK_SESSIONS).
export const L1_VETO_CONFIRM_MAX_SESSIONS = 10
export const DEFAULT_REGIME_EXPOSURE_ADJUSTMENT: Readonly<RegimeExposureAdjustment> = Object.freeze({
  bull: 0.04,
  sideways: -0.01,
  volatile: -0.04,
  bear: -0.06,
})
const EXPOSURE_ADJUSTMENT_BOUND = 0.5

export function validateRegimePolicy(policy: unknown): string[] {
  if (policy === undefined) return []
  if (!policy || typeof policy !== 'object' || Array.isArray(policy)) return ['regimePolicy must be an object']
  const p = policy as Record<string, unknown>
  const errors: string[] = []
  const unknown = Object.keys(p).filter((key) => !['strategySupportedRegimes', 'l1VetoConfirmSessions', 'exposureAdjustment'].includes(key))
  if (unknown.length) errors.push(`regimePolicy has unknown fields: ${unknown.join(',')}`)
  if (p.strategySupportedRegimes !== undefined) {
    const map = p.strategySupportedRegimes
    if (!map || typeof map !== 'object' || Array.isArray(map)) {
      errors.push('regimePolicy.strategySupportedRegimes must map strategy id to a regime list')
    } else {
      for (const [id, regimes] of Object.entries(map as Record<string, unknown>)) {
        const valid = Array.isArray(regimes) && regimes.length > 0
          && regimes.every((r) => REGIME_POLICY_FAMILIES.includes(r as AlphaFrameworkRegime))
          && new Set(regimes).size === regimes.length
        if (!id.trim() || !valid) errors.push(`regimePolicy.strategySupportedRegimes.${id} must be a non-empty list of distinct bull|sideways|volatile|bear`)
      }
    }
  }
  if (p.l1VetoConfirmSessions !== undefined) {
    const n = p.l1VetoConfirmSessions
    if (typeof n !== 'number' || !Number.isSafeInteger(n) || n < 1 || n > L1_VETO_CONFIRM_MAX_SESSIONS) {
      errors.push(`regimePolicy.l1VetoConfirmSessions must be an integer in [1, ${L1_VETO_CONFIRM_MAX_SESSIONS}]`)
    }
  }
  if (p.exposureAdjustment !== undefined) {
    const adj = p.exposureAdjustment
    const ok = adj && typeof adj === 'object' && !Array.isArray(adj)
      && Object.keys(adj).length === REGIME_POLICY_FAMILIES.length
      && REGIME_POLICY_FAMILIES.every((family) => {
        const v = (adj as Record<string, unknown>)[family]
        return typeof v === 'number' && Number.isFinite(v) && Math.abs(v) <= EXPOSURE_ADJUSTMENT_BOUND
      })
    if (!ok) errors.push(`regimePolicy.exposureAdjustment must set bull, sideways, volatile, bear to numbers in [-${EXPOSURE_ADJUSTMENT_BOUND}, ${EXPOSURE_ADJUSTMENT_BOUND}]`)
  }
  return errors
}

/** Specs with trading:config's supported regimes; the same array when the policy sets none. */
export function applyRegimePolicyToSpecs<T extends Pick<StrategySpec, 'id' | 'supportedRegimes'>>(
  specs: T[],
  policy: RegimePolicyConfig | null | undefined,
): T[] {
  const map = policy?.strategySupportedRegimes
  if (!map || Object.keys(map).length === 0) return specs
  return specs.map((spec) => {
    const regimes = Object.hasOwn(map, spec.id) ? map[spec.id] : undefined
    return regimes ? { ...spec, supportedRegimes: [...regimes] } : spec
  })
}

export function l1VetoConfirmSessions(policy: RegimePolicyConfig | null | undefined): number {
  return policy?.l1VetoConfirmSessions ?? DEFAULT_L1_VETO_CONFIRM_SESSIONS
}

/** Five-slot exposure tilt for the HMM family: trading:config's table, else the program defaults; 0 for others. */
export function regimeExposureAdjustmentFor(
  regimeFamily: string | null | undefined,
  table: Partial<Record<string, number>> | null | undefined,
): number {
  const family = String(regimeFamily ?? '').toLowerCase()
  const source: Partial<Record<string, number>> = table ?? DEFAULT_REGIME_EXPOSURE_ADJUSTMENT
  const value = Object.hasOwn(source, family) ? source[family] : undefined
  return typeof value === 'number' && Number.isFinite(value) ? value : 0
}

/**
 * trading:config.regimePolicy read straight from KV, for jobs that do not otherwise load trading:config
 * (post-market strategy evidence). Absent key or block = null (registry / program defaults); an invalid
 * block fails like getTradingConfig would.
 */
export async function readRegimePolicy(kv: Pick<KVNamespace, 'get'> | null | undefined): Promise<RegimePolicyConfig | null> {
  if (!kv) return null
  const raw = await kv.get('trading:config', 'json') as Record<string, unknown> | null
  if (!raw || typeof raw !== 'object' || Array.isArray(raw) || raw.regimePolicy === undefined) return null
  const errors = validateRegimePolicy(raw.regimePolicy)
  if (errors.length) throw new Error(`trading_config_regime_policy_invalid: ${errors.join('; ')}`)
  return raw.regimePolicy as RegimePolicyConfig
}
