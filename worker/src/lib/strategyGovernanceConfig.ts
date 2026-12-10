/**
 * E-7 KV Single Owner for strategy governance numeric guardrails (`trading:config.strategyGovernance`).
 *
 * Intentionally kept standalone outside `tradingConfig.ts` so runtime governance
 * wiring stays `native_input=False` (`reuse`) and Paper grant `mergedConfig`
 * identity remains unchanged.
 *
 * Zero code fallback defaults: missing or invalid KV values always fail closed.
 */

const TRADING_CONFIG_KV_KEY = 'trading:config'

export const STRATEGY_GOVERNANCE_CONFIG_KEY = 'strategyGovernance' as const

export const STRATEGY_GOVERNANCE_ALLOWED_KEYS = [
  'minEvaluableDecisions',
  'minRewardSamples',
  'minMatureDates',
  'minActiveStrategies',
  'maxMonthlyRosterChanges',
] as const

export type StrategyGovernanceFieldKey = (typeof STRATEGY_GOVERNANCE_ALLOWED_KEYS)[number]

/** Schema validation bounds only (aligned with config/kv/manifest.json); NEVER fallback defaults. */
export const STRATEGY_GOVERNANCE_FIELD_BOUNDS: Readonly<
  Record<StrategyGovernanceFieldKey, Readonly<{ min: number; max: number }>>
> = Object.freeze({
  minEvaluableDecisions: Object.freeze({ min: 1, max: 10000 }),
  minRewardSamples: Object.freeze({ min: 1, max: 10000 }),
  minMatureDates: Object.freeze({ min: 1, max: 250 }),
  minActiveStrategies: Object.freeze({ min: 1, max: 26 }),
  maxMonthlyRosterChanges: Object.freeze({ min: 1, max: 26 }),
})

const ALLOWED_KEY_SET = new Set<string>(STRATEGY_GOVERNANCE_ALLOWED_KEYS)

export interface StrategyGovernanceConfig {
  minEvaluableDecisions: number
  minRewardSamples: number
  minMatureDates: number
  minActiveStrategies: number
  maxMonthlyRosterChanges: number
}

export interface StrategyGovernanceThresholds {
  min_evaluable_decisions: number
  min_reward_samples: number
  min_mature_dates: number
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value))
}

/**
 * Strictly validate a `trading:config.strategyGovernance` block.
 * Fails closed on missing block, unknown keys, non-integer values, or out-of-range values.
 */
export function validateStrategyGovernanceConfig(raw: unknown): StrategyGovernanceConfig {
  if (raw === undefined || raw === null) {
    throw new Error('strategy_governance_config_missing')
  }
  if (!isPlainRecord(raw)) {
    throw new Error('strategy_governance_config_invalid:strategyGovernance')
  }

  for (const key of Object.keys(raw).sort()) {
    if (!ALLOWED_KEY_SET.has(key)) {
      throw new Error(`strategy_governance_config_invalid:${key}`)
    }
  }

  const validated: Record<string, number> = {}
  for (const field of STRATEGY_GOVERNANCE_ALLOWED_KEYS) {
    const bounds = STRATEGY_GOVERNANCE_FIELD_BOUNDS[field]
    const value = raw[field]
    if (
      !Object.prototype.hasOwnProperty.call(raw, field) ||
      typeof value !== 'number' ||
      !Number.isSafeInteger(value) ||
      value < bounds.min ||
      value > bounds.max
    ) {
      throw new Error(`strategy_governance_config_invalid:${field}`)
    }
    validated[field] = value
  }

  return {
    minEvaluableDecisions: validated.minEvaluableDecisions,
    minRewardSamples: validated.minRewardSamples,
    minMatureDates: validated.minMatureDates,
    minActiveStrategies: validated.minActiveStrategies,
    maxMonthlyRosterChanges: validated.maxMonthlyRosterChanges,
  }
}

export function extractStrategyGovernanceThresholds(
  config: StrategyGovernanceConfig,
): StrategyGovernanceThresholds {
  return {
    min_evaluable_decisions: config.minEvaluableDecisions,
    min_reward_samples: config.minRewardSamples,
    min_mature_dates: config.minMatureDates,
  }
}

/**
 * Read and strictly validate `trading:config.strategyGovernance` directly from raw KV.
 * Fails closed if `trading:config` or `strategyGovernance` is absent or invalid.
 */
export async function readStrategyGovernanceConfig(
  kv: Pick<KVNamespace, 'get'>,
): Promise<StrategyGovernanceConfig> {
  const raw = await kv.get(TRADING_CONFIG_KV_KEY, 'json')
  if (!isPlainRecord(raw) || !Object.prototype.hasOwnProperty.call(raw, STRATEGY_GOVERNANCE_CONFIG_KEY)) {
    throw new Error('strategy_governance_config_missing')
  }
  const block = raw[STRATEGY_GOVERNANCE_CONFIG_KEY]
  if (block === undefined || block === null) {
    throw new Error('strategy_governance_config_missing')
  }
  return validateStrategyGovernanceConfig(block)
}

/** Deterministic SHA-256 hex digest over canonical validated strategyGovernance config. */
export async function computeStrategyGovernanceChecksum(
  config: StrategyGovernanceConfig,
): Promise<string> {
  const validated = validateStrategyGovernanceConfig(config)
  const canonical = Object.fromEntries(
    Object.keys(validated)
      .sort()
      .map((key) => [key, validated[key as StrategyGovernanceFieldKey]]),
  )
  const bytes = new TextEncoder().encode(JSON.stringify(canonical))
  const digest = await crypto.subtle.digest('SHA-256', bytes)
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, '0')).join('')
}

/**
 * Pure helper: strictly mirror any existing `strategyGovernance` block from `rawTradingConfig`
 * onto a shallow copy of `nextConfig`.
 * - When `rawTradingConfig` has `strategyGovernance` (not `undefined`), attach a deep clone onto a shallow copy.
 * - When `rawTradingConfig` lacks `strategyGovernance` (or is not a plain object / value is `undefined`),
 *   strip `strategyGovernance` from a shallow copy if `nextConfig` carried one; otherwise return `nextConfig` unchanged.
 */
export function preserveStrategyGovernanceFromRaw<T extends Record<string, any>>(
  rawTradingConfig: unknown,
  nextConfig: T,
): T {
  const hasRaw = isPlainRecord(rawTradingConfig)
    && Object.prototype.hasOwnProperty.call(rawTradingConfig, STRATEGY_GOVERNANCE_CONFIG_KEY)
    && rawTradingConfig[STRATEGY_GOVERNANCE_CONFIG_KEY] !== undefined
  if (!hasRaw) {
    if (!Object.prototype.hasOwnProperty.call(nextConfig, STRATEGY_GOVERNANCE_CONFIG_KEY)) {
      return nextConfig
    }
    const copy = { ...nextConfig }
    delete copy[STRATEGY_GOVERNANCE_CONFIG_KEY]
    return copy
  }
  return {
    ...nextConfig,
    [STRATEGY_GOVERNANCE_CONFIG_KEY]: structuredClone(
      (rawTradingConfig as Record<string, unknown>)[STRATEGY_GOVERNANCE_CONFIG_KEY],
    ),
  }
}

/**
 * Read raw `trading:config` from KV and strictly mirror any existing `strategyGovernance`
 * property onto a shallow copy of `nextConfig` (stripping caller-supplied `strategyGovernance`
 * when raw KV has none, or returning `nextConfig` unchanged when neither has it).
 */
export async function preserveStrategyGovernanceBlock<T extends Record<string, any>>(
  kv: Pick<KVNamespace, 'get'>,
  nextConfig: T,
): Promise<T> {
  const raw = await kv.get(TRADING_CONFIG_KV_KEY, 'json')
  return preserveStrategyGovernanceFromRaw(raw, nextConfig)
}
