import { StrategyOutcomeStream } from './strategyOutcomeStream'
import {
  STRATEGY_FORMAL_LABELER_VERSIONS,
} from './strategySpec'
import { navOwnsStrategyReplacement, legacyAtomicPromotionGuard } from './strategyAtomicNavReceipt'
import {
  createLearningReadPacer,
  createLearningReadPacingSharedState,
  createPacedLearningD1,
  type LearningReadPacingOptions,
  type LearningReadPacingStats,
} from './learningReadPacing'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

export const STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION_V6 = 'strategy-marginal-edge-v6'
export const STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION = 'strategy-marginal-edge-v7'
const MIN_EDGE_DATES = 10
const REPLACEMENT_MDD_TOLERANCE = 0.02
const REPLACEMENT_TURNOVER_TOLERANCE = 0.15
const REPLACEMENT_DUPLICATE_CORRELATION = 0.95
const EDGE_LOOKBACK_CALENDAR_DAYS = 540
// Each signal date is read in one query. Rows read follow the rows returned
// (LIMIT stops the walk), so 5000-row pages saved no reads; they only added
// about 250 in-date pauses and round trips (339 pages for ~85 dates, 2026-12-04).
// A date above this bound (~20k rows a date in 2026-12) keeps paging with the
// same keyset cursor, so memory and response size stay bounded. Rows and their
// order do not depend on the bound.
const EDGE_DATE_ROW_BOUND = 30_000
const T_PLUS_OUTCOME_HORIZON_TRADING_DAYS = 5
const REPLACEMENT_HAC_LAG = T_PLUS_OUTCOME_HORIZON_TRADING_DAYS - 1
const MIN_EFFECTIVE_PAIRED_DATES = 30
const MINIMUM_ECONOMIC_PAIRED_DELTA = 0.001
const MIN_REPLACEMENT_POWER = 0.8
const REPLACEMENT_FAMILYWISE_ALPHA = 0.05
const ONE_SIDED_95_Z = 1.6448536269514722
// planning-v3: the absolute cost-net LCB gates (candidate and final portfolio) use EWC +
// Student-t; under the real T+5 absolute series the Bartlett(4)+z gate rejected a zero mean
// 14-24% of the time at 30-76 dates (nominal 5%). The paired-delta test is unchanged.
export const STRATEGY_REPLACEMENT_POLICY_VERSION_V7 = 'strategy-replacement-policy-v7-hac4-ewcabs-holm-planning-v3'
// Run ids carry the policy generation so a new policy never reuses an old policy's run row.
const STRATEGY_MARGINAL_EDGE_RUN_GENERATION = 'planning-v3'
// Equal-weighted cosine long-run variance (Lazarus, Lewis, Stock and Watson 2018, "HAR Inference:
// Recommendations for Practice", JBES): nu = round(0.4 * T^(2/3)) cosine terms, Student-t(nu)
// critical values. A statistical rule, not a trading parameter: no KV entry.
const EWC_DEGREES_OF_FREEDOM_COEFFICIENT = 0.4
const EWC_DEGREES_OF_FREEDOM_EXPONENT = 2 / 3

export const STRATEGY_REPLACEMENT_POLICY_V6 = Object.freeze({
  schema_version: STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION_V6,
  min_paired_dates: MIN_EDGE_DATES,
  min_paired_delta_lcb90_exclusive: 0,
  min_candidate_absolute_cost_net_mean_exclusive: 0,
  max_drawdown_degradation: REPLACEMENT_MDD_TOLERANCE,
  max_turnover_increase: REPLACEMENT_TURNOVER_TOLERANCE,
  max_duplicate_return_correlation: REPLACEMENT_DUPLICATE_CORRELATION,
  requires_full_portfolio_gates: true,
  replacement_mode: 'atomic_one_in_one_out' as const,
  outcome: 'sector_or_market_neutral_cost_net_return' as const,
})

export const STRATEGY_REPLACEMENT_POLICY_V7 = Object.freeze({
  schema_version: STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION,
  policy_version: STRATEGY_REPLACEMENT_POLICY_VERSION_V7,
  outcome_horizon_trading_days: T_PLUS_OUTCOME_HORIZON_TRADING_DAYS,
  dependence_adjustment: 'newey_west_bartlett' as const,
  hac_lag: REPLACEMENT_HAC_LAG,
  absolute_dependence_adjustment: 'equal_weighted_cosine_student_t' as const,
  absolute_ewc_degrees_of_freedom_rule: 'round(0.4*dates^(2/3))' as const,
  candidate_prefilter_min_observation_dates: MIN_EDGE_DATES,
  candidate_prefilter_min_marginal_edge_lcb90_exclusive: 0,
  candidate_prefilter_min_absolute_hit_return_mean_exclusive: 0,
  min_paired_dates: MIN_EDGE_DATES,
  min_effective_paired_dates: MIN_EFFECTIVE_PAIRED_DATES,
  min_paired_delta_lcb95_hac_exclusive: 0,
  minimum_economic_paired_delta: MINIMUM_ECONOMIC_PAIRED_DELTA,
  min_power_at_minimum_economic_delta: MIN_REPLACEMENT_POWER,
  power_role: 'sensitivity_diagnostic_not_promotion_gate' as const,
  power_variance_source: 'observed_hac_not_independent_ex_ante_estimate' as const,
  multiple_testing: 'holm_bonferroni' as const,
  familywise_alpha: REPLACEMENT_FAMILYWISE_ALPHA,
  min_candidate_absolute_cost_net_mean_exclusive: 0,
  min_candidate_absolute_cost_net_lcb95_hac_exclusive: 0,
  min_final_portfolio_absolute_cost_net_lcb95_hac_exclusive: 0,
  max_drawdown_degradation: REPLACEMENT_MDD_TOLERANCE,
  max_turnover_increase: REPLACEMENT_TURNOVER_TOLERANCE,
  max_duplicate_return_correlation: REPLACEMENT_DUPLICATE_CORRELATION,
  requires_full_portfolio_gates: true,
  replacement_mode: 'atomic_one_in_one_out' as const,
  outcome: 'sector_or_market_neutral_cost_net_return' as const,
})

// One-sided 90% lower confidence bound. Small date cohorts require Student-t,
// not a normal approximation that understates uncertainty.
function lcb90CriticalValue(sampleSize: number): number | null {
  if (sampleSize < 2) return null
  const byDf = [
    0, 3.077684, 1.885618, 1.637744, 1.533206, 1.475884,
    1.439756, 1.414924, 1.396815, 1.383029, 1.372184,
    1.363430, 1.356217, 1.350171, 1.345030, 1.340606,
    1.336757, 1.333379, 1.330391, 1.327728, 1.325341,
    1.323188, 1.321237, 1.319460, 1.317836, 1.316345,
    1.314972, 1.313703, 1.312527, 1.311434, 1.310415,
  ]
  const df = sampleSize - 1
  return df < byDf.length ? byDf[df] : 1.281552
}

export interface OutcomeCell {
  signal_date: string
  symbol: string
  strategy_id: string
  strategy_version: string
  family_id: string
  production_owner: number | string
  strategy_hit: number | string
  absolute_return_net: number | string
  residual_return_net: number | string
}

export interface StrategyEdgeResult {
  strategyId: string
  strategyVersion: string
  observationDates: number
  candidateObservations: number
  marginalEdgeMean: number | null
  marginalEdgeLcb90: number | null
  positiveDateRate: number | null
  absoluteHitReturnMean: number | null
  productionEligible: boolean
  productionWeightRaw: number
}

function finite(value: unknown): number | null {
  if (value == null || typeof value === 'boolean' || (typeof value === 'string' && !value.trim())) return null
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function mean(values: number[]): number | null {
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null
}

function sampleStandardDeviation(values: number[], average: number): number | null {
  if (values.length < 2) return null
  return Math.sqrt(values.reduce((sum, value) => sum + (value - average) ** 2, 0) / (values.length - 1))
}

export function evaluateStrategyMarginalEdgesV4(cells: OutcomeCell[]): StrategyEdgeResult[] {
  const byDate = new Map<string, OutcomeCell[]>()
  const strategyKeys = new Map<string, { id: string; version: string }>()
  for (const cell of cells) {
    const residual = finite(cell.residual_return_net)
    const absolute = finite(cell.absolute_return_net)
    if (residual == null || absolute == null) continue
    const dateRows = byDate.get(cell.signal_date) ?? []
    dateRows.push(cell)
    byDate.set(cell.signal_date, dateRows)
    strategyKeys.set(`${cell.strategy_id}|${cell.strategy_version}`, { id: cell.strategy_id, version: cell.strategy_version })
  }

  const edges = new Map<string, number[]>()
  const hitAbsolute = new Map<string, number[]>()
  const observationSymbols = new Map<string, Set<string>>()
  for (const dateRows of byDate.values()) {
    const outcomes = new Map<string, { residual: number; absolute: number }>()
    const hitsBySymbol = new Map<string, Set<string>>()
    for (const row of dateRows) {
      outcomes.set(row.symbol, { residual: Number(row.residual_return_net), absolute: Number(row.absolute_return_net) })
      const key = `${row.strategy_id}|${row.strategy_version}`
      if (Number(row.strategy_hit) === 1) {
        const hits = hitsBySymbol.get(row.symbol) ?? new Set<string>()
        hits.add(key)
        hitsBySymbol.set(row.symbol, hits)
        const absolute = hitAbsolute.get(key) ?? []
        absolute.push(Number(row.absolute_return_net))
        hitAbsolute.set(key, absolute)
        const symbols = observationSymbols.get(key) ?? new Set<string>()
        symbols.add(`${row.signal_date}|${row.symbol}`)
        observationSymbols.set(key, symbols)
      }
    }
    const allSelected = [...hitsBySymbol.entries()].filter(([, hits]) => hits.size > 0).map(([symbol]) => symbol)
    if (!allSelected.length) continue
    const allValue = mean(allSelected.map((symbol) => outcomes.get(symbol)!.residual))!
    for (const key of strategyKeys.keys()) {
      const without = [...hitsBySymbol.entries()]
        .filter(([, hits]) => [...hits].some((hit) => hit !== key))
        .map(([symbol]) => symbol)
      const strategyContributes = allSelected.some((symbol) => hitsBySymbol.get(symbol)?.has(key))
      if (!strategyContributes) continue
      const withoutValue = without.length ? mean(without.map((symbol) => outcomes.get(symbol)!.residual))! : 0
      const values = edges.get(key) ?? []
      values.push(allValue - withoutValue)
      edges.set(key, values)
    }
  }

  return [...strategyKeys.entries()].map(([key, strategy]) => {
    const dateEdges = edges.get(key) ?? []
    const edgeMean = mean(dateEdges)
    const sd = edgeMean == null ? null : sampleStandardDeviation(dateEdges, edgeMean)
    const critical = lcb90CriticalValue(dateEdges.length)
    const lcb = edgeMean != null && sd != null && critical != null
      ? edgeMean - critical * sd / Math.sqrt(dateEdges.length)
      : null
    const absoluteMean = mean(hitAbsolute.get(key) ?? [])
    const eligible = dateEdges.length >= MIN_EDGE_DATES
      && lcb != null && lcb > 0
      && absoluteMean != null && absoluteMean > 0
    return {
      strategyId: strategy.id,
      strategyVersion: strategy.version,
      observationDates: dateEdges.length,
      candidateObservations: observationSymbols.get(key)?.size ?? 0,
      marginalEdgeMean: edgeMean,
      marginalEdgeLcb90: lcb,
      positiveDateRate: dateEdges.length ? dateEdges.filter((value) => value > 0).length / dateEdges.length : null,
      absoluteHitReturnMean: absoluteMean,
      productionEligible: eligible,
      productionWeightRaw: eligible ? lcb! : 0,
    }
  }).sort((left, right) => left.strategyId.localeCompare(right.strategyId))
}

export interface StrategyPortfolioDateReturnV4 {
  signalDate: string
  residualReturn: number
  absoluteReturn: number
}

interface ConfidenceSummary {
  dates: number
  mean: number | null
  lcb90: number | null
}

function confidenceSummary(values: number[]): ConfidenceSummary {
  const average = mean(values)
  const sd = average == null ? null : sampleStandardDeviation(values, average)
  const critical = lcb90CriticalValue(values.length)
  return {
    dates: values.length,
    mean: average,
    lcb90: average != null && sd != null && critical != null
      ? average - critical * sd / Math.sqrt(values.length)
      : null,
  }
}

export interface DependenceAdjustedConfidenceV7 {
  dates: number
  mean: number | null
  hacLag: number
  hacLongRunVariance: number | null
  hacStandardError: number | null
  effectiveDates: number | null
  lcb95Hac: number | null
  oneSidedPValue: number | null
  powerAtMinimumEconomicDelta: number | null
  longRunVarianceEstimator?: 'newey_west_bartlett' | 'equal_weighted_cosine'
  degreesOfFreedom?: number | null
}

export interface HolmCorrectionInputV7 {
  key: string
  pValue: number | null
}

export interface HolmCorrectionResultV7 {
  key: string
  familySize: number
  rank: number
  rawPValue: number
  adjustedPValue: number
  criticalAlpha: number
  rejected: boolean
}

function standardNormalCdf(value: number): number {
  if (value === Infinity) return 1
  if (value === -Infinity) return 0
  const absolute = Math.abs(value)
  const t = 1 / (1 + 0.2316419 * absolute)
  const density = 0.3989422804014327 * Math.exp(-0.5 * absolute * absolute)
  const tail = density * t * (
    0.319381530 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429)))
  )
  const cdf = 1 - tail
  return value >= 0 ? cdf : 1 - cdf
}

function oneSidedNormalCritical(alpha: number): number | null {
  if (!Number.isFinite(alpha) || alpha <= 0 || alpha >= 0.5) return null
  let lower = 0
  let upper = 8
  for (let iteration = 0; iteration < 80; iteration += 1) {
    const midpoint = (lower + upper) / 2
    if (1 - standardNormalCdf(midpoint) > alpha) lower = midpoint
    else upper = midpoint
  }
  return (lower + upper) / 2
}

export function evaluatePowerAtMinimumEconomicDeltaV7(
  standardError: number | null,
  alpha: number,
): number | null {
  if (standardError == null || !Number.isFinite(standardError) || standardError < 0) return null
  if (standardError <= Number.EPSILON) return 1
  const critical = oneSidedNormalCritical(alpha)
  if (critical == null) return null
  return Math.max(0, Math.min(1, standardNormalCdf(
    MINIMUM_ECONOMIC_PAIRED_DELTA / standardError - critical,
  )))
}

/**
 * Newey-West/Bartlett inference for chronological T+5 overlapping returns.
 * The long-run variance is conservatively floored at the IID variance so
 * negative sample autocorrelation cannot manufacture extra effective dates.
 */
export function evaluateDependenceAdjustedMeanV7(
  input: number[],
  requestedLag = REPLACEMENT_HAC_LAG,
): DependenceAdjustedConfidenceV7 {
  const values = input.filter((value) => Number.isFinite(value))
  const dates = values.length
  const average = mean(values)
  const requestedLagInteger = Number.isFinite(requestedLag) ? Math.trunc(requestedLag) : REPLACEMENT_HAC_LAG
  const lag = Math.min(Math.max(REPLACEMENT_HAC_LAG, requestedLagInteger), Math.max(0, dates - 1))
  if (average == null || dates < 2) {
    return {
      dates,
      mean: average,
      hacLag: lag,
      hacLongRunVariance: null,
      hacStandardError: null,
      effectiveDates: null,
      lcb95Hac: null,
      oneSidedPValue: null,
      powerAtMinimumEconomicDelta: null,
    }
  }

  const centered = values.map((value) => value - average)
  const gamma0 = centered.reduce((sum, value) => sum + value * value, 0) / dates
  let rawLongRunVariance = gamma0
  for (let offset = 1; offset <= lag; offset += 1) {
    let covariance = 0
    for (let index = offset; index < dates; index += 1) {
      covariance += centered[index] * centered[index - offset]
    }
    covariance /= dates
    const bartlettWeight = 1 - offset / (lag + 1)
    rawLongRunVariance += 2 * bartlettWeight * covariance
  }
  const longRunVariance = Math.max(0, gamma0, rawLongRunVariance)
  const standardError = Math.sqrt(longRunVariance / dates)
  const effectiveDates = gamma0 <= Number.EPSILON || longRunVariance <= Number.EPSILON
    ? dates
    : Math.max(1, Math.min(dates, dates * gamma0 / longRunVariance))
  const lcb95Hac = average - ONE_SIDED_95_Z * standardError
  const zScore = standardError <= Number.EPSILON
    ? (average > 0 ? Infinity : average < 0 ? -Infinity : 0)
    : average / standardError
  const oneSidedPValue = Math.max(0, Math.min(1, 1 - standardNormalCdf(zScore)))
  const powerAtMinimumEconomicDelta = evaluatePowerAtMinimumEconomicDeltaV7(standardError, 0.05)
  return {
    dates,
    mean: average,
    hacLag: lag,
    hacLongRunVariance: longRunVariance,
    hacStandardError: standardError,
    effectiveDates,
    lcb95Hac,
    oneSidedPValue,
    powerAtMinimumEconomicDelta,
  }
}

// One-sided 95% Student-t quantiles, df 1..30 (scipy.stats.t.ppf(0.95, df), 6 d.p.).
const ONE_SIDED_95_T_BY_DF = [
  6.313752, 2.919986, 2.353363, 2.131847, 2.015048, 1.94318, 1.894579, 1.859548, 1.833113, 1.812461,
  1.795885, 1.782288, 1.770933, 1.76131, 1.75305, 1.745884, 1.739607, 1.734064, 1.729133, 1.724718,
  1.720743, 1.717144, 1.713872, 1.710882, 1.708141, 1.705618, 1.703288, 1.701131, 1.699127, 1.697261,
]

export function oneSided95StudentTCritical(degreesOfFreedom: number): number | null {
  if (!Number.isInteger(degreesOfFreedom) || degreesOfFreedom < 1) return null
  if (degreesOfFreedom <= ONE_SIDED_95_T_BY_DF.length) return ONE_SIDED_95_T_BY_DF[degreesOfFreedom - 1]
  // Cornish-Fisher expansion of t(df) around the normal quantile; |error| < 1e-4 for df > 30.
  const z = ONE_SIDED_95_Z
  const df = degreesOfFreedom
  return z + (z ** 3 + z) / (4 * df) + (5 * z ** 5 + 16 * z ** 3 + 3 * z) / (96 * df ** 2)
    + (3 * z ** 7 + 19 * z ** 5 + 17 * z ** 3 - 15 * z) / (384 * df ** 3)
}

export function ewcDegreesOfFreedom(dates: number): number {
  return Math.max(1, Math.min(dates - 1,
    Math.round(EWC_DEGREES_OF_FREEDOM_COEFFICIENT * dates ** EWC_DEGREES_OF_FREEDOM_EXPONENT)))
}

/**
 * One-sided 95% LCB of a chronological T+5 mean with an equal-weighted cosine (EWC)
 * long-run variance and Student-t(nu) critical values. The t-statistic is
 * asymptotically pivotal under weak dependence (fixed-b), so the overlap does not
 * need a lag guess; no iid floor (it would break the t(nu) calibration).
 */
export function evaluateAbsoluteMeanEwcV7(input: number[]): DependenceAdjustedConfidenceV7 {
  const values = input.filter((value) => Number.isFinite(value))
  const dates = values.length
  const average = mean(values)
  const empty = {
    dates, mean: average, hacLag: 0, hacLongRunVariance: null, hacStandardError: null, effectiveDates: null,
    lcb95Hac: null, oneSidedPValue: null, powerAtMinimumEconomicDelta: null,
    longRunVarianceEstimator: 'equal_weighted_cosine' as const, degreesOfFreedom: null,
  }
  if (average == null || dates < 2) return empty
  const degreesOfFreedom = ewcDegreesOfFreedom(dates)
  const centered = values.map((value) => value - average)
  const gamma0 = centered.reduce((sum, value) => sum + value * value, 0) / dates
  let longRunVariance = 0
  for (let term = 1; term <= degreesOfFreedom; term += 1) {
    let projection = 0
    for (let index = 0; index < dates; index += 1) {
      projection += centered[index] * Math.cos(Math.PI * term * (index + 0.5) / dates)
    }
    longRunVariance += 2 * projection * projection / dates
  }
  longRunVariance /= degreesOfFreedom
  const critical = oneSided95StudentTCritical(degreesOfFreedom)!
  const standardError = Math.sqrt(longRunVariance / dates)
  const effectiveDates = gamma0 <= Number.EPSILON || longRunVariance <= Number.EPSILON
    ? dates
    : Math.max(1, Math.min(dates, dates * gamma0 / longRunVariance))
  return {
    ...empty,
    hacLongRunVariance: longRunVariance,
    hacStandardError: standardError,
    effectiveDates,
    lcb95Hac: average - critical * standardError,
    degreesOfFreedom,
  }
}

export function applyHolmCorrectionV7(
  inputs: HolmCorrectionInputV7[],
  alpha = REPLACEMENT_FAMILYWISE_ALPHA,
): HolmCorrectionResultV7[] {
  const familySize = inputs.length
  if (!familySize) return []
  const sorted = inputs.map((row, originalIndex) => ({
    key: row.key,
    originalIndex,
    pValue: row.pValue == null || !Number.isFinite(row.pValue)
      ? 1
      : Math.max(0, Math.min(1, row.pValue)),
  })).sort((left, right) => left.pValue - right.pValue
    || left.key.localeCompare(right.key)
    || left.originalIndex - right.originalIndex)
  const output = new Array<HolmCorrectionResultV7>(familySize)
  let priorAdjusted = 0
  let rejectionSequenceOpen = true
  sorted.forEach((row, index) => {
    const remaining = familySize - index
    const criticalAlpha = alpha / remaining
    const adjustedPValue = Math.min(1, Math.max(priorAdjusted, row.pValue * remaining))
    const rejected = rejectionSequenceOpen && row.pValue <= criticalAlpha
    if (!rejected) rejectionSequenceOpen = false
    priorAdjusted = adjustedPValue
    output[row.originalIndex] = {
      key: row.key,
      familySize,
      rank: index + 1,
      rawPValue: row.pValue,
      adjustedPValue,
      criticalAlpha,
      rejected,
    }
  })
  return output
}

export function evaluateStrategyPortfolioEdgeV4(
  cells: OutcomeCell[],
  strategyWeights: Map<string, number>,
): StrategyPortfolioDateReturnV4[] {
  const byDate = new Map<string, OutcomeCell[]>()
  for (const cell of cells) {
    const rows = byDate.get(cell.signal_date) ?? []
    rows.push(cell)
    byDate.set(cell.signal_date, rows)
  }
  const output: StrategyPortfolioDateReturnV4[] = []
  for (const [signalDate, rows] of byDate.entries()) {
    const symbols = new Map<string, { residual: number; absolute: number; hits: Set<string> }>()
    for (const row of rows) {
      const residual = finite(row.residual_return_net)
      const absolute = finite(row.absolute_return_net)
      if (residual == null || absolute == null) continue
      const item = symbols.get(row.symbol) ?? { residual, absolute, hits: new Set<string>() }
      if (Number(row.strategy_hit) === 1) item.hits.add(`${row.strategy_id}|${row.strategy_version}`)
      symbols.set(row.symbol, item)
    }
    let totalWeight = 0
    let residualSum = 0
    let absoluteSum = 0
    for (const item of symbols.values()) {
      const weight = [...item.hits].reduce((sum, key) => sum + Math.max(0, strategyWeights.get(key) ?? 0), 0)
      if (weight <= 0) continue
      totalWeight += weight
      residualSum += item.residual * weight
      absoluteSum += item.absolute * weight
    }
    if (totalWeight > 0) {
      output.push({
        signalDate,
        residualReturn: residualSum / totalWeight,
        absoluteReturn: absoluteSum / totalWeight,
      })
    }
  }
  return output.sort((left, right) => left.signalDate.localeCompare(right.signalDate))
}


export interface StrategyReplacementProposalV6 {
  candidateKey: string
  incumbentKey: string
  familyId: string
  incumbentFamilyId: string
  replacementScope: 'same_family' | 'cross_family'
  pairedDates: number
  pairedDeltaMean: number | null
  pairedDeltaLcb90: number | null
  candidateAbsoluteMean: number | null
  candidateMaxDrawdown: number | null
  incumbentMaxDrawdown: number | null
  candidateTurnover: number | null
  incumbentTurnover: number | null
  returnCorrelation: number | null
  pass: boolean
  rejectionReasons: string[]
}

export interface StrategyReplacementProposalV7 extends StrategyReplacementProposalV6 {
  statisticalPolicyVersion: typeof STRATEGY_REPLACEMENT_POLICY_VERSION_V7
  hacLag: number
  effectivePairedDates: number | null
  pairedDeltaHacStandardError: number | null
  pairedDeltaLcb95Hac: number | null
  pairedDeltaOneSidedPValue: number | null
  pairedDeltaPowerAtMinimumEconomicDelta: number | null
  candidateAbsoluteEffectiveDates: number | null
  candidateAbsoluteHacStandardError: number | null
  candidateAbsoluteLcb95Hac: number | null
  holmFamilySize: number
  holmRank: number | null
  holmCriticalAlpha: number | null
  holmAdjustedPValue: number | null
  holmRejected: boolean
}

export interface StrategyPairedConfidenceV7 extends DependenceAdjustedConfidenceV7 {
  lcb90IidDiagnostic: number | null
}

function strategyKey(row: Pick<OutcomeCell, 'strategy_id' | 'strategy_version'>): string {
  return row.strategy_id + '|' + row.strategy_version
}

function maxDrawdown(values: number[]): number | null {
  if (!values.length) return null
  let wealth = 1
  let peak = 1
  let worst = 0
  for (const value of values) {
    wealth *= 1 + value
    peak = Math.max(peak, wealth)
    worst = Math.min(worst, peak > 0 ? wealth / peak - 1 : -1)
  }
  return worst
}

function pearson(left: number[], right: number[]): number | null {
  if (left.length !== right.length || left.length < 2) return null
  const leftMean = mean(left)!
  const rightMean = mean(right)!
  let numerator = 0
  let leftSq = 0
  let rightSq = 0
  for (let index = 0; index < left.length; index += 1) {
    const l = left[index] - leftMean
    const r = right[index] - rightMean
    numerator += l * r
    leftSq += l * l
    rightSq += r * r
  }
  return leftSq > 0 && rightSq > 0 ? numerator / Math.sqrt(leftSq * rightSq) : null
}

function strategyDateSeries(
  cells: OutcomeCell[],
  key: string,
): Array<{ date: string; residual: number; absolute: number; symbols: Set<string> }> {
  const byDate = new Map<string, { residual: number[]; absolute: number[]; symbols: Set<string> }>()
  for (const cell of cells) {
    if (strategyKey(cell) !== key || Number(cell.strategy_hit) !== 1) continue
    const residual = finite(cell.residual_return_net)
    const absolute = finite(cell.absolute_return_net)
    if (residual == null || absolute == null) continue
    const bucket = byDate.get(cell.signal_date) ?? { residual: [], absolute: [], symbols: new Set<string>() }
    if (!bucket.symbols.has(cell.symbol)) {
      bucket.symbols.add(cell.symbol)
      bucket.residual.push(residual)
      bucket.absolute.push(absolute)
    }
    byDate.set(cell.signal_date, bucket)
  }
  return [...byDate.entries()]
    .map(([date, bucket]) => ({
      date,
      residual: mean(bucket.residual)!,
      absolute: mean(bucket.absolute)!,
      symbols: bucket.symbols,
    }))
    .sort((left, right) => left.date.localeCompare(right.date))
}

function strategyTurnover(series: Array<{ symbols: Set<string> }>): number | null {
  if (series.length < 2) return null
  const turns: number[] = []
  for (let index = 1; index < series.length; index += 1) {
    const previous = series[index - 1].symbols
    const current = series[index].symbols
    const union = new Set([...previous, ...current])
    if (!union.size) continue
    let intersection = 0
    for (const symbol of previous) if (current.has(symbol)) intersection += 1
    turns.push(1 - intersection / union.size)
  }
  return mean(turns)
}

function pairedPortfolioSummary(
  candidate: StrategyPortfolioDateReturnV4[],
  incumbent: StrategyPortfolioDateReturnV4[],
): ConfidenceSummary {
  const incumbentByDate = new Map(incumbent.map((row) => [row.signalDate, row.residualReturn]))
  return confidenceSummary(candidate
    .filter((row) => incumbentByDate.has(row.signalDate))
    .map((row) => row.residualReturn - incumbentByDate.get(row.signalDate)!))
}

function pairedPortfolioSummaryV7(
  candidate: StrategyPortfolioDateReturnV4[],
  incumbent: StrategyPortfolioDateReturnV4[],
): StrategyPairedConfidenceV7 {
  const incumbentByDate = new Map(incumbent.map((row) => [row.signalDate, row.residualReturn]))
  const deltas = candidate
    .filter((row) => incumbentByDate.has(row.signalDate))
    .map((row) => row.residualReturn - incumbentByDate.get(row.signalDate)!)
  return {
    ...evaluateDependenceAdjustedMeanV7(deltas),
    lcb90IidDiagnostic: confidenceSummary(deltas).lcb90,
  }
}

function pairedPortfolioCorrelation(
  candidate: StrategyPortfolioDateReturnV4[],
  incumbent: StrategyPortfolioDateReturnV4[],
): number | null {
  const incumbentByDate = new Map(incumbent.map((row) => [row.signalDate, row.residualReturn]))
  const paired = candidate.filter((row) => incumbentByDate.has(row.signalDate))
  return pearson(
    paired.map((row) => row.residualReturn),
    paired.map((row) => incumbentByDate.get(row.signalDate)!),
  )
}

function strategyPortfolioSelections(
  cells: OutcomeCell[],
  strategyWeights: Map<string, number>,
): Array<{ date: string; symbols: Set<string> }> {
  const byDate = new Map<string, Set<string>>()
  for (const cell of cells) {
    if (Number(cell.strategy_hit) !== 1 || (strategyWeights.get(strategyKey(cell)) ?? 0) <= 0) continue
    const symbols = byDate.get(cell.signal_date) ?? new Set<string>()
    symbols.add(cell.symbol)
    byDate.set(cell.signal_date, symbols)
  }
  return [...byDate.entries()]
    .map(([date, symbols]) => ({ date, symbols }))
    .sort((left, right) => left.date.localeCompare(right.date))
}

export function evaluatePairedStrategyReplacementsV6(
  cells: OutcomeCell[],
  edges: StrategyEdgeResult[],
  baselineWeights: Map<string, number>,
): {
  proposals: StrategyReplacementProposalV6[]
  accepted: StrategyReplacementProposalV6[]
  finalWeights: Map<string, number>
  baselineDates: StrategyPortfolioDateReturnV4[]
  finalDates: StrategyPortfolioDateReturnV4[]
  globalPaired: ConfidenceSummary
  globalAbsoluteMean: number | null
  globalReturnCorrelation: number | null
  baselineMaxDrawdown: number | null
  finalMaxDrawdown: number | null
  baselineTurnover: number | null
  finalTurnover: number | null
  globalCorrelationPass: boolean
  globalTurnoverPass: boolean
  globalRiskPass: boolean
} {
  const familyByKey = new Map<string, string>()
  for (const cell of cells) {
    const key = strategyKey(cell)
    if (!familyByKey.has(key)) familyByKey.set(key, String(cell.family_id || 'UNKNOWN'))
  }
  const baselineDates = evaluateStrategyPortfolioEdgeV4(cells, baselineWeights)
  const proposals: StrategyReplacementProposalV6[] = []
  for (const edge of edges.filter((row) => row.productionEligible)) {
    const candidateKey = edge.strategyId + '|' + edge.strategyVersion
    if (baselineWeights.has(candidateKey)) continue
    const familyId = familyByKey.get(candidateKey) ?? 'UNKNOWN'
    const candidateSeries = strategyDateSeries(cells, candidateKey)
    const candidateByDate = new Map(candidateSeries.map((row) => [row.date, row]))
    for (const [incumbentKey, incumbentWeight] of baselineWeights.entries()) {
      const incumbentFamilyId = familyByKey.get(incumbentKey) ?? 'UNKNOWN'
      const replacementScope = incumbentFamilyId === familyId ? 'same_family' : 'cross_family'
      const incumbentSeries = strategyDateSeries(cells, incumbentKey)
      const incumbentByDate = new Map(incumbentSeries.map((row) => [row.date, row]))
      const proposalWeights = new Map(baselineWeights)
      proposalWeights.delete(incumbentKey)
      proposalWeights.set(candidateKey, incumbentWeight > 0 ? incumbentWeight : 1)
      const proposalDates = evaluateStrategyPortfolioEdgeV4(cells, proposalWeights)
      const paired = pairedPortfolioSummary(proposalDates, baselineDates)
      const pairedIndividualDates = [...candidateByDate.keys()].filter((date) => incumbentByDate.has(date))
      const returnCorrelation = pearson(
        pairedIndividualDates.map((date) => candidateByDate.get(date)!.residual),
        pairedIndividualDates.map((date) => incumbentByDate.get(date)!.residual),
      )
      const candidateMaxDrawdown = maxDrawdown(candidateSeries.map((row) => row.absolute))
      const incumbentMaxDrawdown = maxDrawdown(incumbentSeries.map((row) => row.absolute))
      const candidateTurnover = strategyTurnover(candidateSeries)
      const incumbentTurnover = strategyTurnover(incumbentSeries)
      const candidateAbsoluteMean = mean(candidateSeries.map((row) => row.absolute))
      const rejectionReasons: string[] = []
      if (paired.dates < MIN_EDGE_DATES) rejectionReasons.push('paired_dates_below_minimum')
      if (paired.lcb90 == null || paired.lcb90 <= 0) rejectionReasons.push('paired_delta_lcb90_not_positive')
      if (candidateAbsoluteMean == null || candidateAbsoluteMean <= 0) rejectionReasons.push('candidate_absolute_cost_net_mean_not_positive')
      if (candidateMaxDrawdown == null || incumbentMaxDrawdown == null) {
        rejectionReasons.push('drawdown_evidence_missing')
      } else if (candidateMaxDrawdown < incumbentMaxDrawdown - REPLACEMENT_MDD_TOLERANCE) {
        rejectionReasons.push('candidate_drawdown_materially_worse')
      }
      if (candidateTurnover == null || incumbentTurnover == null) {
        rejectionReasons.push('turnover_evidence_missing')
      } else if (candidateTurnover > incumbentTurnover + REPLACEMENT_TURNOVER_TOLERANCE) {
        rejectionReasons.push('candidate_turnover_materially_worse')
      }
      if (returnCorrelation == null) {
        rejectionReasons.push('paired_return_correlation_missing')
      } else if (
        returnCorrelation > REPLACEMENT_DUPLICATE_CORRELATION
        && candidateMaxDrawdown != null
        && incumbentMaxDrawdown != null
        && candidateTurnover != null
        && incumbentTurnover != null
        && candidateMaxDrawdown <= incumbentMaxDrawdown
        && candidateTurnover >= incumbentTurnover
      ) {
        rejectionReasons.push('highly_correlated_without_risk_or_turnover_improvement')
      }
      proposals.push({
        candidateKey,
        incumbentKey,
        familyId,
        incumbentFamilyId,
        replacementScope,
        pairedDates: paired.dates,
        pairedDeltaMean: paired.mean,
        pairedDeltaLcb90: paired.lcb90,
        candidateAbsoluteMean,
        candidateMaxDrawdown,
        incumbentMaxDrawdown,
        candidateTurnover,
        incumbentTurnover,
        returnCorrelation,
        pass: rejectionReasons.length === 0,
        rejectionReasons,
      })
    }
  }

  const accepted: StrategyReplacementProposalV6[] = []
  const usedCandidates = new Set<string>()
  const usedIncumbents = new Set<string>()
  for (const proposal of proposals
    .filter((row) => row.pass)
    .sort((left, right) => (right.pairedDeltaLcb90 ?? -Infinity) - (left.pairedDeltaLcb90 ?? -Infinity))) {
    if (usedCandidates.has(proposal.candidateKey) || usedIncumbents.has(proposal.incumbentKey)) continue
    accepted.push(proposal)
    usedCandidates.add(proposal.candidateKey)
    usedIncumbents.add(proposal.incumbentKey)
  }

  const finalWeights = new Map(baselineWeights)
  for (const proposal of accepted) {
    const weight = finalWeights.get(proposal.incumbentKey) ?? 1
    finalWeights.delete(proposal.incumbentKey)
    finalWeights.set(proposal.candidateKey, weight)
  }
  const finalDates = evaluateStrategyPortfolioEdgeV4(cells, finalWeights)
  const globalPaired = pairedPortfolioSummary(finalDates, baselineDates)
  const globalAbsoluteMean = mean(finalDates.map((row) => row.absoluteReturn))
  const baselineMdd = maxDrawdown(baselineDates.map((row) => row.absoluteReturn))
  const finalMdd = maxDrawdown(finalDates.map((row) => row.absoluteReturn))
  const baselineTurnover = strategyTurnover(strategyPortfolioSelections(cells, baselineWeights))
  const finalTurnover = strategyTurnover(strategyPortfolioSelections(cells, finalWeights))
  const globalReturnCorrelation = pairedPortfolioCorrelation(finalDates, baselineDates)
  const globalTurnoverPass = baselineTurnover != null
    && finalTurnover != null
    && finalTurnover <= baselineTurnover + REPLACEMENT_TURNOVER_TOLERANCE
  const globalCorrelationPass = globalReturnCorrelation != null
    && (
      globalReturnCorrelation <= REPLACEMENT_DUPLICATE_CORRELATION
      || (baselineMdd != null && finalMdd != null && finalMdd > baselineMdd)
      || (baselineTurnover != null && finalTurnover != null && finalTurnover < baselineTurnover)
    )
  const globalRiskPass = accepted.length > 0
    && globalPaired.dates >= MIN_EDGE_DATES
    && globalPaired.lcb90 != null
    && globalPaired.lcb90 > 0
    && globalAbsoluteMean != null
    && globalAbsoluteMean > 0
    && baselineMdd != null
    && finalMdd != null
    && finalMdd >= baselineMdd - REPLACEMENT_MDD_TOLERANCE
    && globalTurnoverPass
    && globalCorrelationPass
  if (!globalRiskPass) {
    accepted.splice(0, accepted.length)
    return {
      proposals,
      accepted,
      finalWeights: new Map(baselineWeights),
      baselineDates,
      finalDates: baselineDates,
      globalPaired,
      globalAbsoluteMean,
      globalReturnCorrelation,
      baselineMaxDrawdown: baselineMdd,
      finalMaxDrawdown: finalMdd,
      baselineTurnover,
      finalTurnover,
      globalCorrelationPass,
      globalTurnoverPass,
      globalRiskPass: false,
    }
  }
  return {
    proposals,
    accepted,
    finalWeights,
    baselineDates,
    finalDates,
    globalPaired,
    globalAbsoluteMean,
    globalReturnCorrelation,
    baselineMaxDrawdown: baselineMdd,
    finalMaxDrawdown: finalMdd,
    baselineTurnover,
    finalTurnover,
    globalCorrelationPass,
    globalTurnoverPass,
    globalRiskPass: true,
  }
}

export interface StrategyReplacementEvaluationV7 {
  proposals: StrategyReplacementProposalV7[]
  accepted: StrategyReplacementProposalV7[]
  finalWeights: Map<string, number>
  baselineDates: StrategyPortfolioDateReturnV4[]
  finalDates: StrategyPortfolioDateReturnV4[]
  globalPaired: StrategyPairedConfidenceV7
  globalAbsoluteMean: number | null
  globalAbsoluteConfidence: DependenceAdjustedConfidenceV7
  globalReturnCorrelation: number | null
  baselineMaxDrawdown: number | null
  finalMaxDrawdown: number | null
  baselineTurnover: number | null
  finalTurnover: number | null
  globalCorrelationPass: boolean
  globalTurnoverPass: boolean
  globalEffectiveSamplePass: boolean
  globalPowerPass: boolean
  globalRiskPass: boolean
  globalRejectionReasons: string[]
  holmFamilySize: number
}

/**
 * V7 preserves the V6 atomic/risk contract and adds a separate statistical
 * policy: T+5 HAC(4), one-sided 95% LCB, Holm family-wise control, effective
 * sample size. Power at the reference effect is a sensitivity diagnostic,
 * not a second veto after the paired confidence test.
 */
export function evaluatePairedStrategyReplacementsV7(
  cells: OutcomeCell[],
  edges: StrategyEdgeResult[],
  baselineWeights: Map<string, number>,
  candidateFamilyKeys?: string[],
): StrategyReplacementEvaluationV7 {
  const familyByKey = new Map<string, string>()
  for (const cell of cells) {
    const key = strategyKey(cell)
    if (!familyByKey.has(key)) familyByKey.set(key, String(cell.family_id || 'UNKNOWN'))
  }
  const baselineDates = evaluateStrategyPortfolioEdgeV4(cells, baselineWeights)
  const proposals: StrategyReplacementProposalV7[] = []
  for (const edge of edges.filter((row) => row.productionEligible)) {
    const candidateKey = edge.strategyId + '|' + edge.strategyVersion
    if (baselineWeights.has(candidateKey)) continue
    const familyId = familyByKey.get(candidateKey) ?? 'UNKNOWN'
    const candidateSeries = strategyDateSeries(cells, candidateKey)
    const candidateByDate = new Map(candidateSeries.map((row) => [row.date, row]))
    for (const [incumbentKey, incumbentWeight] of baselineWeights.entries()) {
      const incumbentFamilyId = familyByKey.get(incumbentKey) ?? 'UNKNOWN'
      const replacementScope = incumbentFamilyId === familyId ? 'same_family' : 'cross_family'
      const incumbentSeries = strategyDateSeries(cells, incumbentKey)
      const incumbentByDate = new Map(incumbentSeries.map((row) => [row.date, row]))
      const proposalWeights = new Map(baselineWeights)
      proposalWeights.delete(incumbentKey)
      proposalWeights.set(candidateKey, incumbentWeight > 0 ? incumbentWeight : 1)
      const proposalDates = evaluateStrategyPortfolioEdgeV4(cells, proposalWeights)
      const pairedLegacy = pairedPortfolioSummary(proposalDates, baselineDates)
      const paired = pairedPortfolioSummaryV7(proposalDates, baselineDates)
      const pairedIndividualDates = [...candidateByDate.keys()].filter((date) => incumbentByDate.has(date))
      const returnCorrelation = pearson(
        pairedIndividualDates.map((date) => candidateByDate.get(date)!.residual),
        pairedIndividualDates.map((date) => incumbentByDate.get(date)!.residual),
      )
      const candidateMaxDrawdown = maxDrawdown(candidateSeries.map((row) => row.absolute))
      const incumbentMaxDrawdown = maxDrawdown(incumbentSeries.map((row) => row.absolute))
      const candidateTurnover = strategyTurnover(candidateSeries)
      const incumbentTurnover = strategyTurnover(incumbentSeries)
      const candidateAbsoluteMean = mean(candidateSeries.map((row) => row.absolute))
      const candidateAbsoluteConfidence = evaluateAbsoluteMeanEwcV7(candidateSeries.map((row) => row.absolute))
      const rejectionReasons: string[] = []
      if (paired.dates < MIN_EDGE_DATES) rejectionReasons.push('paired_dates_below_minimum')
      if (paired.effectiveDates == null || paired.effectiveDates < MIN_EFFECTIVE_PAIRED_DATES) {
        rejectionReasons.push('effective_paired_dates_below_minimum')
      }
      if (paired.lcb95Hac == null || paired.lcb95Hac <= 0) {
        rejectionReasons.push('paired_delta_lcb95_hac_not_positive')
      }
      if (candidateAbsoluteMean == null || candidateAbsoluteMean <= 0) {
        rejectionReasons.push('candidate_absolute_cost_net_mean_not_positive')
      }
      if (candidateAbsoluteConfidence.lcb95Hac == null || candidateAbsoluteConfidence.lcb95Hac <= 0) {
        rejectionReasons.push('candidate_absolute_cost_net_lcb95_hac_not_positive')
      }
      if (candidateMaxDrawdown == null || incumbentMaxDrawdown == null) {
        rejectionReasons.push('drawdown_evidence_missing')
      } else if (candidateMaxDrawdown < incumbentMaxDrawdown - REPLACEMENT_MDD_TOLERANCE) {
        rejectionReasons.push('candidate_drawdown_materially_worse')
      }
      if (candidateTurnover == null || incumbentTurnover == null) {
        rejectionReasons.push('turnover_evidence_missing')
      } else if (candidateTurnover > incumbentTurnover + REPLACEMENT_TURNOVER_TOLERANCE) {
        rejectionReasons.push('candidate_turnover_materially_worse')
      }
      if (returnCorrelation == null) {
        rejectionReasons.push('paired_return_correlation_missing')
      } else if (
        returnCorrelation > REPLACEMENT_DUPLICATE_CORRELATION
        && candidateMaxDrawdown != null
        && incumbentMaxDrawdown != null
        && candidateTurnover != null
        && incumbentTurnover != null
        && candidateMaxDrawdown <= incumbentMaxDrawdown
        && candidateTurnover >= incumbentTurnover
      ) {
        rejectionReasons.push('highly_correlated_without_risk_or_turnover_improvement')
      }
      proposals.push({
        candidateKey,
        incumbentKey,
        familyId,
        incumbentFamilyId,
        replacementScope,
        pairedDates: paired.dates,
        pairedDeltaMean: paired.mean,
        pairedDeltaLcb90: pairedLegacy.lcb90,
        statisticalPolicyVersion: STRATEGY_REPLACEMENT_POLICY_VERSION_V7,
        hacLag: paired.hacLag,
        effectivePairedDates: paired.effectiveDates,
        pairedDeltaHacStandardError: paired.hacStandardError,
        pairedDeltaLcb95Hac: paired.lcb95Hac,
        pairedDeltaOneSidedPValue: paired.oneSidedPValue,
        pairedDeltaPowerAtMinimumEconomicDelta: paired.powerAtMinimumEconomicDelta,
        candidateAbsoluteEffectiveDates: candidateAbsoluteConfidence.effectiveDates,
        candidateAbsoluteHacStandardError: candidateAbsoluteConfidence.hacStandardError,
        candidateAbsoluteLcb95Hac: candidateAbsoluteConfidence.lcb95Hac,
        holmFamilySize: 0,
        holmRank: null,
        holmCriticalAlpha: null,
        holmAdjustedPValue: null,
        holmRejected: false,
        candidateAbsoluteMean,
        candidateMaxDrawdown,
        incumbentMaxDrawdown,
        candidateTurnover,
        incumbentTurnover,
        returnCorrelation,
        pass: false,
        rejectionReasons,
      })
    }
  }

  // Prefilter sees the same outcomes. Excluding its failures from the family
  // would condition the multiplicity penalty on favourable performance.
  // Reserve every registered candidate/incumbent pair; untested pairs get p=1.
  const family = new Map<string, number | null>()
  for (const key of candidateFamilyKeys ?? edges.map((edge) => edge.strategyId + '|' + edge.strategyVersion)) {
    if (baselineWeights.has(key)) continue
    for (const incumbentKey of baselineWeights.keys()) family.set(key + '->' + incumbentKey, null)
  }
  for (const proposal of proposals) family.set(proposal.candidateKey + '->' + proposal.incumbentKey, proposal.pairedDeltaOneSidedPValue)
  const holm = applyHolmCorrectionV7([...family].map(([key, pValue]) => ({ key, pValue })))
  const corrections = new Map(holm.map((item) => [item.key, item]))
  proposals.forEach((proposal) => {
    const correction = corrections.get(proposal.candidateKey + '->' + proposal.incumbentKey)
    proposal.holmFamilySize = correction?.familySize ?? proposals.length
    proposal.holmRank = correction?.rank ?? null
    proposal.holmCriticalAlpha = correction?.criticalAlpha ?? null
    proposal.holmAdjustedPValue = correction?.adjustedPValue ?? null
    proposal.holmRejected = correction?.rejected === true
    proposal.pairedDeltaPowerAtMinimumEconomicDelta = evaluatePowerAtMinimumEconomicDeltaV7(
      proposal.pairedDeltaHacStandardError,
      proposal.holmCriticalAlpha ?? 0,
    )
    if (!proposal.holmRejected) proposal.rejectionReasons.push('holm_familywise_significance_not_met')
    proposal.pass = proposal.rejectionReasons.length === 0
  })

  const accepted: StrategyReplacementProposalV7[] = []
  const usedCandidates = new Set<string>()
  const usedIncumbents = new Set<string>()
  for (const proposal of proposals
    .filter((row) => row.pass)
    .sort((left, right) => (right.pairedDeltaLcb95Hac ?? -Infinity) - (left.pairedDeltaLcb95Hac ?? -Infinity)
      || left.candidateKey.localeCompare(right.candidateKey)
      || left.incumbentKey.localeCompare(right.incumbentKey))) {
    if (usedCandidates.has(proposal.candidateKey) || usedIncumbents.has(proposal.incumbentKey)) continue
    accepted.push(proposal)
    usedCandidates.add(proposal.candidateKey)
    usedIncumbents.add(proposal.incumbentKey)
  }

  const finalWeights = new Map(baselineWeights)
  for (const proposal of accepted) {
    const weight = finalWeights.get(proposal.incumbentKey) ?? 1
    finalWeights.delete(proposal.incumbentKey)
    finalWeights.set(proposal.candidateKey, weight)
  }
  const finalDates = evaluateStrategyPortfolioEdgeV4(cells, finalWeights)
  const globalPaired = pairedPortfolioSummaryV7(finalDates, baselineDates)
  const globalAbsoluteMean = mean(finalDates.map((row) => row.absoluteReturn))
  const globalAbsoluteConfidence = evaluateAbsoluteMeanEwcV7(finalDates.map((row) => row.absoluteReturn))
  const baselineMdd = maxDrawdown(baselineDates.map((row) => row.absoluteReturn))
  const finalMdd = maxDrawdown(finalDates.map((row) => row.absoluteReturn))
  const baselineTurnover = strategyTurnover(strategyPortfolioSelections(cells, baselineWeights))
  const finalTurnover = strategyTurnover(strategyPortfolioSelections(cells, finalWeights))
  const globalReturnCorrelation = pairedPortfolioCorrelation(finalDates, baselineDates)
  const globalTurnoverPass = baselineTurnover != null
    && finalTurnover != null
    && finalTurnover <= baselineTurnover + REPLACEMENT_TURNOVER_TOLERANCE
  const globalCorrelationPass = globalReturnCorrelation != null
    && (
      globalReturnCorrelation <= REPLACEMENT_DUPLICATE_CORRELATION
      || (baselineMdd != null && finalMdd != null && finalMdd > baselineMdd)
      || (baselineTurnover != null && finalTurnover != null && finalTurnover < baselineTurnover)
    )
  const globalEffectiveSamplePass = globalPaired.effectiveDates != null
    && globalPaired.effectiveDates >= MIN_EFFECTIVE_PAIRED_DATES
  const globalPowerPass = globalPaired.powerAtMinimumEconomicDelta != null
    && globalPaired.powerAtMinimumEconomicDelta >= MIN_REPLACEMENT_POWER
  const globalRejectionReasons: string[] = []
  if (!accepted.length) globalRejectionReasons.push('no_holm_accepted_replacement')
  if (globalPaired.dates < MIN_EDGE_DATES) globalRejectionReasons.push('full_portfolio_paired_dates_below_minimum')
  if (!globalEffectiveSamplePass) globalRejectionReasons.push('full_portfolio_effective_dates_below_minimum')
  if (globalPaired.lcb95Hac == null || globalPaired.lcb95Hac <= 0) {
    globalRejectionReasons.push('full_portfolio_delta_lcb95_hac_not_positive')
  }
  if (globalAbsoluteMean == null || globalAbsoluteMean <= 0) {
    globalRejectionReasons.push('full_portfolio_absolute_cost_net_mean_not_positive')
  }
  if (globalAbsoluteConfidence.lcb95Hac == null || globalAbsoluteConfidence.lcb95Hac <= 0) {
    globalRejectionReasons.push('full_portfolio_absolute_cost_net_lcb95_hac_not_positive')
  }
  if (baselineMdd == null || finalMdd == null) {
    globalRejectionReasons.push('full_portfolio_drawdown_evidence_missing')
  } else if (finalMdd < baselineMdd - REPLACEMENT_MDD_TOLERANCE) {
    globalRejectionReasons.push('full_portfolio_drawdown_materially_worse')
  }
  if (!globalTurnoverPass) globalRejectionReasons.push('full_portfolio_turnover_gate_failed')
  if (!globalCorrelationPass) globalRejectionReasons.push('full_portfolio_correlation_gate_failed')
  const globalRiskPass = globalRejectionReasons.length === 0

  if (!globalRiskPass) {
    for (const proposal of accepted) {
      proposal.pass = false
      proposal.rejectionReasons.push(...globalRejectionReasons)
    }
    accepted.splice(0, accepted.length)
    return {
      proposals,
      accepted,
      finalWeights: new Map(baselineWeights),
      baselineDates,
      finalDates: baselineDates,
      globalPaired,
      globalAbsoluteMean,
      globalAbsoluteConfidence,
      globalReturnCorrelation,
      baselineMaxDrawdown: baselineMdd,
      finalMaxDrawdown: finalMdd,
      baselineTurnover,
      finalTurnover,
      globalCorrelationPass,
      globalTurnoverPass,
      globalEffectiveSamplePass,
      globalPowerPass,
      globalRiskPass: false,
      globalRejectionReasons,
      holmFamilySize: holm.length,
    }
  }
  return {
    proposals,
    accepted,
    finalWeights,
    baselineDates,
    finalDates,
    globalPaired,
    globalAbsoluteMean,
    globalAbsoluteConfidence,
    globalReturnCorrelation,
    baselineMaxDrawdown: baselineMdd,
    finalMaxDrawdown: finalMdd,
    baselineTurnover,
    finalTurnover,
    globalCorrelationPass,
    globalTurnoverPass,
    globalEffectiveSamplePass,
    globalPowerPass,
    globalRiskPass: true,
    globalRejectionReasons,
    holmFamilySize: holm.length,
  }
}

/** Streams the canonical outcome cells of the lookback window, one signal date per query, in
 * (signal_date, symbol, strategy_id, strategy_version) order; the source fingerprint hashes that order. */
export async function loadStrategyMarginalEdgeSource(
  db: D1Database,
  asOfDate: string,
  startDate: string,
  canonicalRunIds: Record<string, string> | undefined,
  options: {
    pagePauseMs?: number
    dateRowBound?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
  } = {},
): Promise<{ source: StrategyOutcomeStream; queries: number; pacing: LearningReadPacingStats }> {
  const rowBound = Math.max(1, Math.floor(options.dateRowBound ?? EDGE_DATE_ROW_BOUND))
  const formalLabelerPlaceholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')
  const source = new StrategyOutcomeStream()
  const pacer = createLearningReadPacer({
    ...options.pacing,
    stage: 'marginal_edge',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  const canonicalOwners = Object.entries(canonicalRunIds ?? {})
    .filter(([signalDate, producerRunId]) => (
      signalDate >= startDate && signalDate <= asOfDate && producerRunId.trim().length > 0
    ))
    .sort(([left], [right]) => left.localeCompare(right))
  let completed = false
  try {
    if (canonicalOwners.length > 0) {
      // Preload the two small reference lists once per run (mr ~104 rows,
      // eligible_owner ~40 rows) so the per-date matrix query does not repeat
      // per-row EXISTS/JOIN lookups. Fail-closed: read errors propagate and
      // empty lists short-circuit to zero rows (never "allow all").
      const readyRunsResult = await pacer.runAuxQuery(() => db.prepare(`
        SELECT mr.producer_run_id, mr.signal_date, mr.labeler_version
          FROM strategy_label_matrix_runs_v4 mr
         WHERE mr.signal_date >= ?
           AND mr.signal_date <= ?
           AND mr.status='ready'
           AND mr.labeler_version IN (${formalLabelerPlaceholders})
      `).bind(startDate, asOfDate, ...STRATEGY_FORMAL_LABELER_VERSIONS).all<{
        producer_run_id: string
        signal_date: string
        labeler_version: string
      }>())
      const eligibleOwnersResult = await pacer.runAuxQuery(() => db.prepare(`
        SELECT eligible_owner.strategy_id, eligible_owner.version
          FROM strategy_spec_registry eligible_owner
         WHERE eligible_owner.owner_type='strategy'
           AND eligible_owner.status IN ('active','candidate')
           AND eligible_owner.promotion_status <> 'retired'
           AND eligible_owner.variant_id NOT LIKE 's12_%'
      `).all<{ strategy_id: string; version: string }>())

      const readyLabelerByOwner = new Map<string, string>()
      for (const row of readyRunsResult.results ?? []) {
        if (row.signal_date != null && row.producer_run_id != null && row.labeler_version != null) {
          readyLabelerByOwner.set(`${row.signal_date}\0${row.producer_run_id}`, String(row.labeler_version))
        }
      }
      const eligibleOwnerKeys = new Set<string>()
      for (const row of eligibleOwnersResult.results ?? []) {
        if (row.strategy_id != null && row.version != null) {
          eligibleOwnerKeys.add(`${row.strategy_id}\0${row.version}`)
        }
      }

      if (readyLabelerByOwner.size > 0 && eligibleOwnerKeys.size > 0) {
        for (const [signalDate, producerRunId] of canonicalOwners) {
          const readyLabelerVersion = readyLabelerByOwner.get(`${signalDate}\0${producerRunId}`)
          if (readyLabelerVersion === undefined) continue
          let cursorSymbol = ''
          let cursorStrategyId = ''
          let cursorStrategyVersion = ''
          for (;;) {
            // Eligible-owner filtering is applied in TypeScript against the
            // preloaded registry set. Pagination termination and cursor MUST
            // use the raw D1 rows before filtering (same pattern as #867).
            const page = await pacer.runPage(() => db.prepare(`
              SELECT m.signal_date, m.symbol, m.strategy_id, m.strategy_version,
                     m.family_id, m.production_owner, m.strategy_hit,
                     l.absolute_return_net, l.residual_return_net
                FROM strategy_label_matrix_v4 m
                JOIN canonical_selection_labels_v4 l
                  ON l.signal_date=m.signal_date
                 AND l.symbol=m.symbol
                 AND l.producer_run_id=m.producer_run_id
                 AND l.label_schema_version='canonical-strategy-selection-label-v4'
               WHERE m.signal_date=?
                 AND m.producer_run_id=?
                 AND l.outcome_known_date <= ?
                 AND m.labeler_version=?
                 AND m.strategy_status IN ('active', 'candidate')
                 AND (m.symbol, m.producer_run_id, m.strategy_id, m.strategy_version) > (?, ?, ?, ?)
               ORDER BY m.symbol, m.producer_run_id, m.strategy_id, m.strategy_version
               LIMIT ?
            `).bind(
              signalDate, producerRunId, asOfDate, readyLabelerVersion,
              cursorSymbol, producerRunId, cursorStrategyId, cursorStrategyVersion,
              rowBound,
            ).all<OutcomeCell>())
            const rows = page.results ?? []
            const eligibleRows = rows.filter((row) => (
              eligibleOwnerKeys.has(`${row.strategy_id}\0${row.strategy_version}`)
            ))
            if (eligibleRows.length > 0) source.append(eligibleRows)
            if (rows.length < rowBound) break
            const last = rows.at(-1)!
            cursorSymbol = last.symbol
            cursorStrategyId = last.strategy_id
            cursorStrategyVersion = last.strategy_version
          }
        }
      }
    }
    completed = true
  } finally {
    pacer.finish(completed ? 'ok' : 'error')
  }
  const pacing = pacer.stats()
  return { source, queries: pacing.queries, pacing }
}

export async function refreshStrategyMarginalEdgeV4(
  db: D1Database,
  asOfDate: string,
  options: {
    allowPromotion?: boolean
    canonicalRunIds?: Record<string, string>
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
  } = {},
): Promise<{ runId: string; status: 'shadow' | 'promoted'; sampleDates: number; eligibleStrategies: number }> {
  const asOfMs = Date.parse(`${asOfDate}T00:00:00Z`)
  if (!Number.isFinite(asOfMs)) throw new Error(`invalid_strategy_edge_as_of_date:${asOfDate}`)
  const startDate = new Date(asOfMs - EDGE_LOOKBACK_CALENDAR_DAYS * 86_400_000).toISOString().slice(0, 10)
  const sharedState = options.pacing?.sharedState ?? createLearningReadPacingSharedState()
  const { source } = await loadStrategyMarginalEdgeSource(db, asOfDate, startDate, options.canonicalRunIds, {
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
    pacing: { ...options.pacing, sharedState },
  })
  await options.assertLease?.()
  const writePacer = createLearningReadPacer({
    ...options.pacing,
    stage: 'marginal_edge_writes',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
    sharedState,
  })
  const rawDb = db
  const pacedDb = createPacedLearningD1(db, writePacer)
  let writesCompleted = false
  try {
    return await persistStrategyMarginalEdgeV4(pacedDb, rawDb, asOfDate, source, options)
  } finally {
    writePacer.finish(writesCompleted ? 'ok' : 'error')
  }

  async function persistStrategyMarginalEdgeV4(
    db: D1Database,
    txTargetDb: D1Database,
    asOfDate: string,
    source: StrategyOutcomeStream,
    options: { allowPromotion?: boolean; assertLease?: () => Promise<void> },
  ): Promise<{ runId: string; status: 'shadow' | 'promoted'; sampleDates: number; eligibleStrategies: number }> {
  const cells = source.cells
  const fingerprint = source.finish()
  const edges = evaluateStrategyMarginalEdgesV4(cells)
  const eligible = edges.filter((row) => row.productionEligible)
  const previousHead = await db.prepare("SELECT run_id FROM strategy_marginal_edge_head_v4 WHERE owner_key='production'")
    .first<{ run_id?: string }>()
  const registryActiveRows = await db.prepare(`
    SELECT strategy_id, version
      FROM strategy_spec_registry
     WHERE owner_type='strategy' AND status='active' AND promotion_status='production'
       AND variant_id NOT LIKE 's12_%'
     ORDER BY strategy_id, version
  `).all<{ strategy_id: string; version: string }>()
  const registryActiveKeys = new Set((registryActiveRows.results ?? []).map((row) => row.strategy_id + '|' + row.version))
  const previousWeightRows = previousHead?.run_id
    ? await db.prepare(`
        SELECT strategy_id, strategy_version, production_weight_raw
          FROM strategy_marginal_edge_v4
         WHERE run_id=?
           AND production_eligible=1
           AND edge_schema_version IN (?, ?)
      `).bind(
        previousHead.run_id, STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION, STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION_V6,
      )
        .all<{ strategy_id: string; strategy_version: string; production_weight_raw: number | string }>()
    : { results: [] }
  const championWeights = new Map((previousWeightRows.results ?? []).map((row) => [
    `${row.strategy_id}|${row.strategy_version}`,
    Math.max(0, Number(row.production_weight_raw) || 0),
  ]))
  if (!championWeights.size) {
    const cellKeys = new Set(cells.map((cell) => strategyKey(cell)))
    for (const key of registryActiveKeys) if (cellKeys.has(key)) championWeights.set(key, 1)
  }
  const servingCoverageComplete = registryActiveKeys.size === championWeights.size
    && [...registryActiveKeys].every((key) => championWeights.has(key))
  const familyRows = await db.prepare(`
    SELECT strategy_id, version FROM strategy_spec_registry
     WHERE owner_type='strategy' AND status IN ('active','candidate')
       AND promotion_status <> 'retired' AND variant_id NOT LIKE 's12_%'
     ORDER BY strategy_id, version
  `).all<{ strategy_id: string; version: string }>()
  const replacement = evaluatePairedStrategyReplacementsV7(cells, edges, championWeights,
    (familyRows.results ?? []).map((row) => row.strategy_id + '|' + row.version))
  const candidateDates = replacement.finalDates
  const championDates = replacement.baselineDates
  const championByDate = new Map(championDates.map((row) => [row.signalDate, row]))
  const candidateResidual = confidenceSummary(candidateDates.map((row) => row.residualReturn))
  const candidateAbsoluteMean = replacement.globalAbsoluteMean
  const candidateAbsoluteConfidence = replacement.globalAbsoluteConfidence
  const paired = replacement.globalPaired
  const finalOwnerKeys = new Set(replacement.finalWeights.keys())

  const runId = `strategy-marginal-edge-v7-${asOfDate}-${fingerprint}-${STRATEGY_MARGINAL_EDGE_RUN_GENERATION}`
  const navOwnsRegistry = await navOwnsStrategyReplacement(db)
  if (!navOwnsRegistry && previousHead?.run_id === runId) {
    const existing = await db.prepare('SELECT status FROM strategy_marginal_edge_runs_v4 WHERE run_id=?')
      .bind(runId).first<{ status?: string }>()
    if (existing?.status === 'promoted') {
      return { runId, status: 'promoted', sampleDates: candidateDates.length, eligibleStrategies: eligible.length }
    }
  }
  const promotionAllowed = options.allowPromotion === true && !navOwnsRegistry
  const cutoverRiskPass = replacement.globalRiskPass && servingCoverageComplete
  const status: 'shadow' | 'promoted' = promotionAllowed && replacement.accepted.length > 0 && cutoverRiskPass
    ? 'promoted'
    : 'shadow'
  const sampleDates = candidateDates.length
  const replacementOwner = navOwnsRegistry ? 'original_paired_daily_nav' : 'legacy_atomic_v7'
  if (status === 'shadow') {
    const existingShadow = await db.prepare(`
      SELECT status, error_code, strategy_count, eligible_strategy_count, sample_dates, evidence_json
        FROM strategy_marginal_edge_runs_v4
       WHERE run_id=?
    `).bind(runId).first<{
      status?: string | null
      error_code?: string | null
      strategy_count?: number | string | null
      eligible_strategy_count?: number | string | null
      sample_dates?: number | string | null
      evidence_json?: string | null
    }>()
    let metadataMatches = false
    if (
      existingShadow?.status === 'shadow'
      && (existingShadow.error_code == null || String(existingShadow.error_code) === '')
      && Number(existingShadow.strategy_count) === edges.length
      && Number(existingShadow.eligible_strategy_count) === replacement.accepted.length
      && Number(existingShadow.sample_dates) === sampleDates
    ) {
      try {
        const parsed = existingShadow.evidence_json ? JSON.parse(existingShadow.evidence_json) : null
        metadataMatches = Boolean(
          parsed
          && parsed.replacement_owner === replacementOwner
          && parsed.promotion_gates?.promotion_allowed_for_business_date === promotionAllowed
          && (parsed.champion_comparison?.champion_run_id ?? null) === (previousHead?.run_id ?? null),
        )
      } catch {
        metadataMatches = false
      }
    }
    if (metadataMatches) {
      const expectedReplacementCount = new Set(
        replacement.proposals.map((proposal) => `${proposal.candidateKey}|${proposal.incumbentKey}`),
      ).size
      const [edgeCountRow, dateCountRow, decisionCountRow] = await Promise.all([
        db.prepare('SELECT COUNT(*) AS cnt FROM strategy_marginal_edge_v4 WHERE run_id=?')
          .bind(runId).first<{ cnt?: number | string | null }>(),
        db.prepare('SELECT COUNT(*) AS cnt FROM strategy_marginal_edge_dates_v4 WHERE run_id=?')
          .bind(runId).first<{ cnt?: number | string | null }>(),
        db.prepare('SELECT COUNT(*) AS cnt FROM strategy_replacement_decisions_v5 WHERE run_id=?')
          .bind(runId).first<{ cnt?: number | string | null }>(),
      ])
      if (
        Number(edgeCountRow?.cnt) === edges.length
        && Number(dateCountRow?.cnt) === sampleDates
        && Number(decisionCountRow?.cnt) === expectedReplacementCount
      ) {
        return { runId, status: 'shadow', sampleDates, eligibleStrategies: eligible.length }
      }
    }
  }
  const candidateQuality = eligible.reduce((sum, row) => sum + row.productionWeightRaw, 0)
  await options.assertLease?.()

  await db.prepare(`
    INSERT INTO strategy_marginal_edge_runs_v4 (
      run_id, as_of_date, status, strategy_count, eligible_strategy_count, sample_dates, evidence_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(run_id) DO UPDATE SET
      status=excluded.status, strategy_count=excluded.strategy_count,
      eligible_strategy_count=excluded.eligible_strategy_count,
      sample_dates=excluded.sample_dates, evidence_json=excluded.evidence_json, error_code=NULL
  `).bind(runId, asOfDate, 'shadow', edges.length, replacement.accepted.length, sampleDates, JSON.stringify({
    schema_version: STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION,
    replacement_policy: STRATEGY_REPLACEMENT_POLICY_V7,
    source: 'strategy_label_matrix_v4+canonical_selection_labels_v4',
    replacement_owner: navOwnsRegistry ? 'original_paired_daily_nav' : 'legacy_atomic_v7',
    source_fingerprint: fingerprint,
    lookback_start_date: startDate,
    pagination: { page_size: EDGE_DATE_ROW_BOUND, per_signal_date: true, complete: true },
    min_production_dates: MIN_EDGE_DATES,
    candidate_strategy_lcb_sum_diagnostic_only: candidateQuality,
    production_owner_count_before: registryActiveKeys.size,
    production_owner_count_after: replacement.finalWeights.size,
    serving_owner_coverage_complete: servingCoverageComplete,
    candidate_portfolio: {
      dates: candidateResidual.dates,
      residual_mean: candidateResidual.mean,
      residual_lcb90: candidateResidual.lcb90,
      absolute_mean: candidateAbsoluteMean,
      absolute_effective_dates: candidateAbsoluteConfidence.effectiveDates,
      absolute_hac_standard_error: candidateAbsoluteConfidence.hacStandardError,
      absolute_lcb95_hac: candidateAbsoluteConfidence.lcb95Hac,
    },
    champion_comparison: {
      champion_run_id: previousHead?.run_id ?? null,
      paired_dates: paired.dates,
      hac_lag: paired.hacLag,
      effective_paired_dates: paired.effectiveDates,
      paired_residual_delta_mean: paired.mean,
      paired_residual_delta_lcb90_iid_diagnostic_only: paired.lcb90IidDiagnostic,
      paired_residual_delta_hac_standard_error: paired.hacStandardError,
      paired_residual_delta_lcb95_hac: paired.lcb95Hac,
      paired_residual_delta_one_sided_p_value: paired.oneSidedPValue,
      power_at_minimum_economic_delta: paired.powerAtMinimumEconomicDelta,
      minimum_economic_delta: MINIMUM_ECONOMIC_PAIRED_DELTA,
    },
    replacements: {
      evaluated: replacement.proposals.length,
      accepted: replacement.accepted,
      rejected: replacement.proposals.filter((row) => !replacement.accepted.includes(row)),
    },
    portfolio_risk: {
      baseline_max_drawdown: replacement.baselineMaxDrawdown,
      final_max_drawdown: replacement.finalMaxDrawdown,
      baseline_turnover: replacement.baselineTurnover,
      final_turnover: replacement.finalTurnover,
      return_correlation: replacement.globalReturnCorrelation,
      correlation_pass: replacement.globalCorrelationPass,
      turnover_pass: replacement.globalTurnoverPass,
    },
    promotion_gates: {
      accepted_hac_holm_replacement_exists: replacement.accepted.length > 0,
      statistical_policy_version: STRATEGY_REPLACEMENT_POLICY_VERSION_V7,
      holm_family_size: replacement.holmFamilySize,
      full_portfolio_positive_cost_net_lcb95_hac: paired.lcb95Hac != null && paired.lcb95Hac > 0,
      full_portfolio_absolute_cost_net_lcb95_hac: candidateAbsoluteConfidence.lcb95Hac != null && candidateAbsoluteConfidence.lcb95Hac > 0,
      full_portfolio_effective_sample_pass: replacement.globalEffectiveSamplePass,
      full_portfolio_power_80pct_diagnostic: replacement.globalPowerPass,
      full_portfolio_correlation_pass: replacement.globalCorrelationPass,
      full_portfolio_turnover_pass: replacement.globalTurnoverPass,
      full_portfolio_all_gates_pass: replacement.globalRiskPass,
      full_portfolio_rejection_reasons: replacement.globalRejectionReasons,
      registry_and_serving_owner_coverage_complete: servingCoverageComplete,
      paired_champion_improvement_lcb95_hac: paired.lcb95Hac != null && paired.lcb95Hac > 0,
      active_count_unchanged: championWeights.size === replacement.finalWeights.size,
      no_hard_top_k: true,
      candidate_strategies_evaluated: true,
      s12_execution_owner_excluded_from_selection_replacement: true,
      registry_cutover_is_atomic_one_in_one_out: true,
      promotion_allowed_for_business_date: promotionAllowed,
    },
  })).run()

  try {
    const strategyStatements = edges.map((row) => db.prepare(`
      INSERT INTO strategy_marginal_edge_v4 (
        run_id, as_of_date, strategy_id, strategy_version, edge_schema_version,
        observation_dates, candidate_observations, marginal_edge_mean, marginal_edge_lcb90,
        positive_date_rate, absolute_hit_return_mean, production_eligible,
        production_weight_raw, evidence_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(run_id, strategy_id, strategy_version) DO UPDATE SET
        observation_dates=excluded.observation_dates,
        candidate_observations=excluded.candidate_observations,
        marginal_edge_mean=excluded.marginal_edge_mean,
        marginal_edge_lcb90=excluded.marginal_edge_lcb90,
        positive_date_rate=excluded.positive_date_rate,
        absolute_hit_return_mean=excluded.absolute_hit_return_mean,
        production_eligible=excluded.production_eligible,
        production_weight_raw=excluded.production_weight_raw,
        evidence_json=excluded.evidence_json
    `).bind(
      runId, asOfDate, row.strategyId, row.strategyVersion, STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION,
      row.observationDates, row.candidateObservations, row.marginalEdgeMean, row.marginalEdgeLcb90,
      row.positiveDateRate, row.absoluteHitReturnMean,
      finalOwnerKeys.has(row.strategyId + '|' + row.strategyVersion) ? 1 : 0,
      replacement.finalWeights.get(row.strategyId + '|' + row.strategyVersion) ?? 0,
      JSON.stringify({
        method: 'date_clustered_leave_one_strategy_out_then_hac_holm_cross_family_replacement_v7',
        outcome: 'sector_or_market_neutral_cost_net_return',
        candidate_prefilter_eligible: row.productionEligible,
        candidate_prefilter_weight_raw: row.productionWeightRaw,
        production_owner_effective: finalOwnerKeys.has(row.strategyId + '|' + row.strategyVersion),
        production_owner_weight_raw: replacement.finalWeights.get(row.strategyId + '|' + row.strategyVersion) ?? 0,
        candidate_prefilter_lcb_diagnostic: 'student_t_one_sided_90pct_date_clustered',
        replacement_lcb: 'newey_west_hac4_one_sided_95pct',
        multiple_testing: 'holm_bonferroni_familywise_5pct',
        min_effective_dates: MIN_EFFECTIVE_PAIRED_DATES,
        min_power: MIN_REPLACEMENT_POWER,
        power_role: STRATEGY_REPLACEMENT_POLICY_V7.power_role,
        minimum_economic_delta: MINIMUM_ECONOMIC_PAIRED_DELTA,
        min_dates: MIN_EDGE_DATES,
        lookback_calendar_days: EDGE_LOOKBACK_CALENDAR_DAYS,
        no_hard_top_k: true,
      }),
    ))
    for (let offset = 0; offset < strategyStatements.length; offset += 200) {
      await db.batch(strategyStatements.slice(offset, offset + 200))
    }

    const dateStatements = candidateDates.map((candidate) => {
      const champion = championByDate.get(candidate.signalDate)
      return db.prepare(`
        INSERT INTO strategy_marginal_edge_dates_v4 (
          run_id, signal_date, candidate_residual_return, candidate_absolute_return,
          champion_residual_return, champion_absolute_return, paired_residual_delta
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_id, signal_date) DO UPDATE SET
          candidate_residual_return=excluded.candidate_residual_return,
          candidate_absolute_return=excluded.candidate_absolute_return,
          champion_residual_return=excluded.champion_residual_return,
          champion_absolute_return=excluded.champion_absolute_return,
          paired_residual_delta=excluded.paired_residual_delta
      `).bind(
        runId, candidate.signalDate, candidate.residualReturn, candidate.absoluteReturn,
        champion?.residualReturn ?? null, champion?.absoluteReturn ?? null,
        champion ? candidate.residualReturn - champion.residualReturn : null,
      )
    })
    for (let offset = 0; offset < dateStatements.length; offset += 200) {
      await db.batch(dateStatements.slice(offset, offset + 200))
    }

    const acceptedPairs = new Set(replacement.accepted.map((row) => row.candidateKey + '->' + row.incumbentKey))
    const replacementDb = status === 'promoted' ? txTargetDb : db
    const replacementStatements = replacement.proposals.map((proposal) => {
      const [candidateId, candidateVersion] = proposal.candidateKey.split('|')
      const [incumbentId, incumbentVersion] = proposal.incumbentKey.split('|')
      const accepted = acceptedPairs.has(proposal.candidateKey + '->' + proposal.incumbentKey)
      const decisionStatus = accepted ? (promotionAllowed && cutoverRiskPass ? 'accepted' : 'proposed') : 'rejected'
      const rejectionReasons = accepted || proposal.rejectionReasons.length > 0
        ? proposal.rejectionReasons
        : ['pair_conflict_or_lower_paired_edge']
      return replacementDb.prepare(`
        INSERT INTO strategy_replacement_decisions_v5 (
          decision_id, run_id, as_of_date, family_id,
          candidate_strategy_id, candidate_strategy_version,
          replaced_strategy_id, replaced_strategy_version, status,
          paired_dates, paired_delta_mean, paired_delta_lcb90, candidate_absolute_mean,
          candidate_max_drawdown, replaced_max_drawdown,
          candidate_turnover, replaced_turnover, return_correlation, evidence_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_id, candidate_strategy_id, candidate_strategy_version, replaced_strategy_id, replaced_strategy_version)
        DO UPDATE SET
          status=excluded.status,
          paired_dates=excluded.paired_dates,
          paired_delta_mean=excluded.paired_delta_mean,
          paired_delta_lcb90=excluded.paired_delta_lcb90,
          candidate_absolute_mean=excluded.candidate_absolute_mean,
          candidate_max_drawdown=excluded.candidate_max_drawdown,
          replaced_max_drawdown=excluded.replaced_max_drawdown,
          candidate_turnover=excluded.candidate_turnover,
          replaced_turnover=excluded.replaced_turnover,
          return_correlation=excluded.return_correlation,
          evidence_json=excluded.evidence_json
      `).bind(
        `strategy-replacement-v7:${runId}:${candidateId}:${incumbentId}`,
        runId, asOfDate, proposal.familyId,
        candidateId, candidateVersion, incumbentId, incumbentVersion,
        decisionStatus,
        proposal.pairedDates, proposal.pairedDeltaMean, proposal.pairedDeltaLcb90,
        proposal.candidateAbsoluteMean, proposal.candidateMaxDrawdown, proposal.incumbentMaxDrawdown,
        proposal.candidateTurnover, proposal.incumbentTurnover, proposal.returnCorrelation,
        JSON.stringify({
          schema_version: STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION,
          statistical_policy_version: proposal.statisticalPolicyVersion,
          hac_lag: proposal.hacLag,
          effective_paired_dates: proposal.effectivePairedDates,
          paired_delta_hac_standard_error: proposal.pairedDeltaHacStandardError,
          paired_delta_lcb95_hac: proposal.pairedDeltaLcb95Hac,
          paired_delta_one_sided_p_value: proposal.pairedDeltaOneSidedPValue,
          paired_delta_power_at_minimum_economic_delta: proposal.pairedDeltaPowerAtMinimumEconomicDelta,
          candidate_absolute_effective_dates: proposal.candidateAbsoluteEffectiveDates,
          candidate_absolute_hac_standard_error: proposal.candidateAbsoluteHacStandardError,
          candidate_absolute_lcb95_hac: proposal.candidateAbsoluteLcb95Hac,
          minimum_economic_delta: MINIMUM_ECONOMIC_PAIRED_DELTA,
          holm_family_size: proposal.holmFamilySize,
          holm_rank: proposal.holmRank,
          holm_critical_alpha: proposal.holmCriticalAlpha,
          holm_adjusted_p_value: proposal.holmAdjustedPValue,
          holm_rejected: proposal.holmRejected,
          paired_delta_lcb90_column_is_legacy_iid_diagnostic: true,
          rejection_reasons: decisionStatus === 'accepted' ? [] : rejectionReasons,
          promotion_allowed: promotionAllowed,
          no_hard_top_k: true,
          replacement_scope: proposal.replacementScope,
          candidate_family_id: proposal.familyId,
          incumbent_family_id: proposal.incumbentFamilyId,
          cross_family_requires_full_portfolio_gates: true,
          outcome: 'sector_or_market_neutral_cost_net_return',
        }),
      )
    })

    if (status === 'promoted') {
      // SA #3 (Card #1034): the cutover batch runs on the unpaced `txTargetDb`; the pacer wraps the whole call, so
      // the pause and the overload retry wait stay outside the advisory lock and every attempt takes the lock again.
      const prefixStatements: D1PreparedStatement[] = [legacyAtomicPromotionGuard(txTargetDb), ...replacementStatements]
      for (const proposal of replacement.accepted) {
        const [candidateId, candidateVersion] = proposal.candidateKey.split('|')
        const [incumbentId, incumbentVersion] = proposal.incumbentKey.split('|')
        prefixStatements.push(txTargetDb.prepare(`
          INSERT INTO strategy_replacement_cutover_guards_v5(
            guard_id, run_id, phase, precondition_ok, evidence_json
          )
          SELECT ?, ?, 'pre',
                 CASE WHEN EXISTS (
                   SELECT 1 FROM strategy_spec_registry
                    WHERE strategy_id=? AND version=? AND owner_type='strategy'
                      AND status='candidate' AND promotion_status='candidate'
                 ) AND EXISTS (
                   SELECT 1 FROM strategy_spec_registry
                    WHERE strategy_id=? AND version=? AND owner_type='strategy'
                      AND status='active' AND promotion_status='production'
                 ) THEN 1 ELSE 0 END, ?
        `).bind(
          `strategy-replacement-guard-pre:${runId}:${candidateId}:${incumbentId}`,
          runId, candidateId, candidateVersion, incumbentId, incumbentVersion,
          JSON.stringify({ candidate: proposal.candidateKey, incumbent: proposal.incumbentKey }),
        ))
        prefixStatements.push(txTargetDb.prepare(`
          UPDATE strategy_spec_registry
             SET status='active', promotion_status='production', updated_at=CURRENT_TIMESTAMP
           WHERE strategy_id=? AND version=?
             AND owner_type='strategy'
             AND status='candidate'
             AND promotion_status='candidate'
        `).bind(candidateId, candidateVersion))
        prefixStatements.push(txTargetDb.prepare(`
          UPDATE strategy_spec_registry
             SET status='candidate', promotion_status='candidate', updated_at=CURRENT_TIMESTAMP
           WHERE strategy_id=? AND version=?
             AND owner_type='strategy'
             AND status='active'
             AND promotion_status='production'
        `).bind(incumbentId, incumbentVersion))
        prefixStatements.push(txTargetDb.prepare(`
          INSERT INTO strategy_replacement_cutover_guards_v5(
            guard_id, run_id, phase, precondition_ok, evidence_json
          )
          SELECT ?, ?, 'post',
                 CASE WHEN EXISTS (
                   SELECT 1 FROM strategy_spec_registry
                    WHERE strategy_id=? AND version=? AND owner_type='strategy'
                      AND status='active' AND promotion_status='production'
                 ) AND EXISTS (
                   SELECT 1 FROM strategy_spec_registry
                    WHERE strategy_id=? AND version=? AND owner_type='strategy'
                      AND status='candidate' AND promotion_status='candidate'
                 ) THEN 1 ELSE 0 END, ?
        `).bind(
          `strategy-replacement-guard-post:${runId}:${candidateId}:${incumbentId}`,
          runId, candidateId, candidateVersion, incumbentId, incumbentVersion,
          JSON.stringify({ candidate: proposal.candidateKey, incumbent: proposal.incumbentKey }),
        ))
      }
      prefixStatements.push(txTargetDb.prepare(`
        INSERT INTO strategy_replacement_cutover_guards_v5(
          guard_id, run_id, phase, precondition_ok, evidence_json
        )
        SELECT ?, ?, 'portfolio_post',
               CASE WHEN (
                 SELECT COUNT(*) FROM strategy_spec_registry
                  WHERE owner_type='strategy' AND status='active' AND promotion_status='production'
               )=? THEN 1 ELSE 0 END, ?
      `).bind(
        `strategy-replacement-guard-portfolio:${runId}`, runId, registryActiveKeys.size,
        JSON.stringify({ expected_active_count: registryActiveKeys.size }),
      ))
      prefixStatements.push(txTargetDb.prepare(`
        INSERT INTO strategy_marginal_edge_head_v4(owner_key, run_id, previous_run_id, promoted_at)
        VALUES ('production', ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(owner_key) DO UPDATE SET
          run_id=excluded.run_id, previous_run_id=strategy_marginal_edge_head_v4.run_id,
          promoted_at=CURRENT_TIMESTAMP
      `).bind(runId, previousHead?.run_id ?? null))
      const promotionEventId = `strategy-edge-v7-promotion:${runId}`
      const suffixStatements: D1PreparedStatement[] = [
        txTargetDb.prepare("UPDATE strategy_marginal_edge_runs_v4 SET status='promoted' WHERE run_id=?").bind(runId),
      ]
      await writePacer.runPage(() => persistStrategyPromotionCutoverBatch(txTargetDb, {
        promotionEventId,
        asOfDate,
        summary: `replacements=${replacement.accepted.map((row) => row.candidateKey + '->' + row.incumbentKey).join(',')}`,
        evidenceJson: JSON.stringify({
          schema_version: STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION,
          statistical_policy_version: STRATEGY_REPLACEMENT_POLICY_VERSION_V7,
          run_id: runId,
          replacements: replacement.accepted,
          production_owner_count_before: registryActiveKeys.size,
          production_owner_count_after: replacement.finalWeights.size,
          paired_champion_delta_lcb95_hac: paired.lcb95Hac,
          effective_paired_dates: paired.effectiveDates,
          power_at_minimum_economic_delta: paired.powerAtMinimumEconomicDelta,
          final_portfolio_absolute_lcb95_hac: candidateAbsoluteConfidence.lcb95Hac,
          holm_family_size: replacement.holmFamilySize,
          no_hard_top_k: true,
        }),
        prefixStatements,
        suffixStatements,
        beforeLock: async () => {
          await options.assertLease?.()
        },
      }))
    } else if (replacementStatements.length) {
      for (let offset = 0; offset < replacementStatements.length; offset += 100) {
        await db.batch(replacementStatements.slice(offset, offset + 100))
      }
    }
  } catch (error) {
    await db.prepare(`
      UPDATE strategy_marginal_edge_runs_v4
         SET status='failed', error_code=? WHERE run_id=?
    `).bind(error instanceof Error ? error.message.slice(0, 500) : String(error).slice(0, 500), runId).run().catch(() => {})
    throw error
  }
  writesCompleted = true
  return { runId, status, sampleDates, eligibleStrategies: eligible.length }
  }
}

/**
 * Commit the atomic strategy promotion cutover batch under the `ops:observability_event` advisory lock.
 *
 * Card #1034 CR r1 SA #2 & #3:
 * - The lease check (`beforeLock`) executes strictly BEFORE acquiring the PG advisory lock, so only the DB batch
 *   runs inside the lock. The caller wraps this function in `writePacer.runPage(...)` for the pause and overload retry.
 * - Exported so live 2-connection PG16 contention tests exercise this exact production function.
 */
export async function persistStrategyPromotionCutoverBatch(
  txTargetDb: D1Database,
  input: {
    promotionEventId: string
    asOfDate: string
    summary: string
    evidenceJson: string
    prefixStatements?: readonly D1PreparedStatement[]
    suffixStatements?: readonly D1PreparedStatement[]
    beforeLock?: () => Promise<void>
  },
): Promise<D1Result<unknown>[]> {
  await input.beforeLock?.()
  return withDomainTransaction(
    txTargetDb,
    'ops',
    [advisoryLock('ops', `ops:observability_event:${input.promotionEventId}:${input.asOfDate}`)],
    () => {
      const eventStatement = txTargetDb.prepare(`
        INSERT INTO observability_events(
          event_id, date, severity, domain, source, status, title, summary,
          owner, impact, next_action, evidence, created_at
        )
        SELECT ?, ?, 'info', 'strategy', 'strategy_marginal_edge_v7', 'promoted',
               'Atomic strategy replacement promoted', ?, 'strategy-learning',
               'Production active count remains stable through edge-gated one-in-one-out replacement.',
               'Monitor date-clustered cost-net edge, risk and turnover parity.', ?, CURRENT_TIMESTAMP
         WHERE NOT EXISTS (
           SELECT 1 FROM observability_events WHERE event_id=? AND date=?
         )
      `).bind(
        input.promotionEventId,
        input.asOfDate,
        input.summary,
        input.evidenceJson,
        input.promotionEventId,
        input.asOfDate,
      )
      return txTargetDb.batch([
        ...(input.prefixStatements ?? []),
        eventStatement,
        ...(input.suffixStatements ?? []),
      ])
    },
  )
}

export async function loadPromotedStrategyMarginalEdgeWeightsV4(
  db: D1Database,
  strategyIds: string[],
): Promise<{ runId: string | null; weights: Record<string, number> } | null> {
  const head = await db.prepare(`
    SELECT h.run_id
      FROM strategy_marginal_edge_head_v4 h
      JOIN strategy_marginal_edge_runs_v4 r ON r.run_id=h.run_id AND r.status='promoted'
     WHERE h.owner_key='production'
  `).first<{ run_id?: string }>()
  if (!head?.run_id) return null
  const rows = await db.prepare(`
    SELECT strategy_id, production_weight_raw
      FROM strategy_marginal_edge_v4
     WHERE run_id=?
  `).bind(head.run_id).all<{ strategy_id: string; production_weight_raw: number | string }>()
  const raw = new Map<string, number>()
  for (const row of rows.results ?? []) {
    raw.set(row.strategy_id, (raw.get(row.strategy_id) ?? 0) + Math.max(0, Number(row.production_weight_raw) || 0))
  }
  const total = [...raw.values()].reduce((sum, value) => sum + value, 0)
  const weights = Object.fromEntries(strategyIds.map((id) => [id, total > 0 ? (raw.get(id) ?? 0) / total : 0]))
  return { runId: head.run_id, weights }
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL & locks (additive; D1 unchanged) ──
//
// Shared writers on `learning.strategy_spec_registry` (ALL share `learning:nav_adoption`):
//   - worker/src/lib/strategyAtomicNavAdoption.ts (954 Batch 1)
//   - worker/src/lib/strategyRouteNavAdoption.ts (954 Batch 1)
//   - worker/src/lib/strategyRouteCalibration.ts (954 Batch 1)
//   - worker/src/lib/strategyProductionPolicyStore.ts (954-b2, PR #930)
//   - worker/src/lib/strategyLearning.ts (954-b2, PR #930)
//   - worker/src/lib/strategyMarginalEdgeV4.ts (954-b5):
//     STRATEGY_MARGINAL_EDGE_SPEC_PROMOTE_PG_SQL, STRATEGY_MARGINAL_EDGE_SPEC_DEMOTE_PG_SQL,
//     STRATEGY_MARGINAL_EDGE_GUARD_PRE_INSERT_PG_SQL, STRATEGY_MARGINAL_EDGE_GUARD_POST_INSERT_PG_SQL,
//     STRATEGY_MARGINAL_EDGE_GUARD_PORTFOLIO_POST_INSERT_PG_SQL
//
// Shared writers on `ops.observability_events`:
//   - worker/src/lib/strategyMarginalEdgeV4.ts (954-b5): STRATEGY_MARGINAL_EDGE_OBS_EVENT_INSERT_PG_SQL
//   - worker/src/lib/observabilityEvents.ts (954-b5): OBSERVABILITY_EVENT_INSERT_PG_SQL
//   - worker/src/lib/chipInstitutionalReconcile.ts (ops)
//
// Transaction lock sequence for the promotion cutover (READ COMMITTED). D1 runs all of it in ONE
// atomic `db.batch`, so PG runs all of it in ONE transaction. Lock order is ops -> learning (SPEC #4):
//   1. STRATEGY_MARGINAL_EDGE_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. STRATEGY_MARGINAL_EDGE_LOCK_OBS_EVENT_PG_SQL (`ops:observability_event:<event_id>:<date>`)
//   3. STRATEGY_MARGINAL_EDGE_LOCK_NAV_ADOPTION_PG_SQL (`learning:nav_adoption`, same bytes as PR #930 and Batch 1)
//   4. STRATEGY_MARGINAL_EDGE_GUARD_LOCK_OBS_SHARE_PG_SQL (`FOR SHARE` on existing event rows)
//   5. STRATEGY_MARGINAL_EDGE_ROW_LOCK_SPEC_PAIR_PG_SQL (`FOR UPDATE` on candidate + incumbent rows)
//   6. STRATEGY_MARGINAL_EDGE_GUARD_LOCK_SPECS_SHARE_PG_SQL (`FOR SHARE` on strategy_spec_registry)
//   7. STRATEGY_ATOMIC_NAV_LEGACY_PROMOTION_GUARD_PG_SQL (strategyAtomicNavReceipt.ts, Batch 1 / PR #905), then
//      STRATEGY_MARGINAL_EDGE_DECISION_UPSERT_PG_SQL (one per replacement decision),
//      STRATEGY_MARGINAL_EDGE_GUARD_PRE_INSERT_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_SPEC_PROMOTE_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_SPEC_DEMOTE_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_GUARD_POST_INSERT_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_GUARD_PORTFOLIO_POST_INSERT_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_HEAD_UPSERT_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_OBS_EVENT_INSERT_PG_SQL,
//      STRATEGY_MARGINAL_EDGE_RUN_MARK_PROMOTED_PG_SQL

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const STRATEGY_MARGINAL_EDGE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const STRATEGY_MARGINAL_EDGE_LOCK_NAV_ADOPTION_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"

export const STRATEGY_MARGINAL_EDGE_ROW_LOCK_SPEC_PAIR_PG_SQL = `
SELECT strategy_id, version
  FROM learning.strategy_spec_registry
 WHERE (strategy_id = $1 AND version = $2)
    OR (strategy_id = $3 AND version = $4)
 ORDER BY strategy_id ASC, version ASC
   FOR UPDATE
`.trim()

export const STRATEGY_MARGINAL_EDGE_GUARD_LOCK_SPECS_SHARE_PG_SQL = `
SELECT strategy_id, version
  FROM learning.strategy_spec_registry
 WHERE owner_type = 'strategy'
 ORDER BY strategy_id ASC, version ASC
   FOR SHARE
`.trim()

export const STRATEGY_MARGINAL_EDGE_LOCK_OBS_EVENT_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:observability_event:' || $1::text || ':' || $2::text, 0))"

export const STRATEGY_MARGINAL_EDGE_GUARD_LOCK_OBS_SHARE_PG_SQL = `
SELECT id
  FROM ops.observability_events
 WHERE event_id = $1
   AND date = $2
 ORDER BY id ASC
   FOR SHARE
`.trim()

export function buildStrategyMarginalEdgeReadyRunsPgSql(
  labelerVersionCount = STRATEGY_FORMAL_LABELER_VERSIONS.length,
): string {
  const n = Math.floor(labelerVersionCount)
  if (!Number.isInteger(n) || n <= 0) throw new Error(`invalid_labeler_version_count:${labelerVersionCount}`)
  const placeholders = Array.from({ length: n }, (_, i) => `$${i + 3}`).join(', ')
  return `
SELECT mr.producer_run_id, mr.signal_date, mr.labeler_version
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE mr.signal_date >= $1
   AND mr.signal_date <= $2
   AND mr.status = 'ready'
   AND mr.labeler_version IN (${placeholders})
`.trim()
}

export const STRATEGY_MARGINAL_EDGE_ELIGIBLE_OWNERS_PG_SQL = `
SELECT eligible_owner.strategy_id, eligible_owner.version
  FROM learning.strategy_spec_registry eligible_owner
 WHERE eligible_owner.owner_type = 'strategy'
   AND eligible_owner.status IN ('active', 'candidate')
   AND eligible_owner.promotion_status <> 'retired'
   AND eligible_owner.variant_id NOT ILIKE 's12_%'
`.trim()

export const STRATEGY_MARGINAL_EDGE_SOURCE_PAGE_PG_SQL = `
SELECT m.signal_date, m.symbol, m.strategy_id, m.strategy_version,
       m.family_id, m.production_owner, m.strategy_hit,
       l.absolute_return_net, l.residual_return_net
  FROM learning.strategy_label_matrix_v4 m
  JOIN learning.canonical_selection_labels_v4 l
    ON l.signal_date = m.signal_date
   AND l.symbol = m.symbol
   AND l.producer_run_id = m.producer_run_id
   AND l.label_schema_version = 'canonical-strategy-selection-label-v4'
 WHERE m.signal_date = $1
   AND m.producer_run_id = $2
   AND l.outcome_known_date <= $3
   AND m.labeler_version = $4
   AND m.strategy_status IN ('active', 'candidate')
   AND (m.symbol, m.producer_run_id, m.strategy_id, m.strategy_version) > ($5, $6, $7, $8)
 ORDER BY m.symbol ASC, m.producer_run_id ASC, m.strategy_id ASC, m.strategy_version ASC
 LIMIT $9
`.trim()

export const STRATEGY_MARGINAL_EDGE_PREVIOUS_HEAD_PG_SQL = `
SELECT run_id
  FROM learning.strategy_marginal_edge_head_v4
 WHERE owner_key = 'production'
`.trim()

export const STRATEGY_MARGINAL_EDGE_ACTIVE_REGISTRY_PG_SQL = `
SELECT strategy_id, version
  FROM learning.strategy_spec_registry
 WHERE owner_type = 'strategy'
   AND status = 'active'
   AND promotion_status = 'production'
   AND variant_id NOT ILIKE 's12_%'
 ORDER BY strategy_id ASC, version ASC
`.trim()

export const STRATEGY_MARGINAL_EDGE_PREVIOUS_WEIGHTS_PG_SQL = `
SELECT strategy_id, strategy_version, production_weight_raw
  FROM learning.strategy_marginal_edge_v4
 WHERE run_id = $1
   AND production_eligible = 1
   AND edge_schema_version IN ($2, $3)
`.trim()

export const STRATEGY_MARGINAL_EDGE_FAMILY_ROWS_PG_SQL = `
SELECT strategy_id, version
  FROM learning.strategy_spec_registry
 WHERE owner_type = 'strategy'
   AND status IN ('active', 'candidate')
   AND promotion_status <> 'retired'
   AND variant_id NOT ILIKE 's12_%'
 ORDER BY strategy_id ASC, version ASC
`.trim()

export const STRATEGY_MARGINAL_EDGE_EXISTING_RUN_STATUS_PG_SQL = `
SELECT status
  FROM learning.strategy_marginal_edge_runs_v4
 WHERE run_id = $1
`.trim()

export const STRATEGY_MARGINAL_EDGE_EXISTING_SHADOW_RUN_PG_SQL = `
SELECT status, error_code, strategy_count, eligible_strategy_count, sample_dates, evidence_json
  FROM learning.strategy_marginal_edge_runs_v4
 WHERE run_id = $1
`.trim()

export const STRATEGY_MARGINAL_EDGE_COUNT_EDGES_PG_SQL = `
SELECT COUNT(*)::bigint AS cnt
  FROM learning.strategy_marginal_edge_v4
 WHERE run_id = $1
`.trim()

export const STRATEGY_MARGINAL_EDGE_COUNT_DATES_PG_SQL = `
SELECT COUNT(*)::bigint AS cnt
  FROM learning.strategy_marginal_edge_dates_v4
 WHERE run_id = $1
`.trim()

export const STRATEGY_MARGINAL_EDGE_COUNT_DECISIONS_PG_SQL = `
SELECT COUNT(*)::bigint AS cnt
  FROM learning.strategy_replacement_decisions_v5
 WHERE run_id = $1
`.trim()

export const STRATEGY_MARGINAL_EDGE_RUN_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_marginal_edge_runs_v4 (
  run_id, as_of_date, status, strategy_count, eligible_strategy_count, sample_dates, evidence_json
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (run_id) DO UPDATE SET
  status = EXCLUDED.status,
  strategy_count = EXCLUDED.strategy_count,
  eligible_strategy_count = EXCLUDED.eligible_strategy_count,
  sample_dates = EXCLUDED.sample_dates,
  evidence_json = EXCLUDED.evidence_json,
  error_code = NULL
`.trim()

export const STRATEGY_MARGINAL_EDGE_ROW_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_marginal_edge_v4 (
  run_id, as_of_date, strategy_id, strategy_version, edge_schema_version,
  observation_dates, candidate_observations, marginal_edge_mean, marginal_edge_lcb90,
  positive_date_rate, absolute_hit_return_mean, production_eligible,
  production_weight_raw, evidence_json
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT (run_id, strategy_id, strategy_version) DO UPDATE SET
  observation_dates = EXCLUDED.observation_dates,
  candidate_observations = EXCLUDED.candidate_observations,
  marginal_edge_mean = EXCLUDED.marginal_edge_mean,
  marginal_edge_lcb90 = EXCLUDED.marginal_edge_lcb90,
  positive_date_rate = EXCLUDED.positive_date_rate,
  absolute_hit_return_mean = EXCLUDED.absolute_hit_return_mean,
  production_eligible = EXCLUDED.production_eligible,
  production_weight_raw = EXCLUDED.production_weight_raw,
  evidence_json = EXCLUDED.evidence_json
`.trim()

export const STRATEGY_MARGINAL_EDGE_DATE_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_marginal_edge_dates_v4 (
  run_id, signal_date, candidate_residual_return, candidate_absolute_return,
  champion_residual_return, champion_absolute_return, paired_residual_delta
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (run_id, signal_date) DO UPDATE SET
  candidate_residual_return = EXCLUDED.candidate_residual_return,
  candidate_absolute_return = EXCLUDED.candidate_absolute_return,
  champion_residual_return = EXCLUDED.champion_residual_return,
  champion_absolute_return = EXCLUDED.champion_absolute_return,
  paired_residual_delta = EXCLUDED.paired_residual_delta
`.trim()

export const STRATEGY_MARGINAL_EDGE_DECISION_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_replacement_decisions_v5 (
  decision_id, run_id, as_of_date, family_id,
  candidate_strategy_id, candidate_strategy_version,
  replaced_strategy_id, replaced_strategy_version, status,
  paired_dates, paired_delta_mean, paired_delta_lcb90, candidate_absolute_mean,
  candidate_max_drawdown, replaced_max_drawdown,
  candidate_turnover, replaced_turnover, return_correlation, evidence_json
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
ON CONFLICT (run_id, candidate_strategy_id, candidate_strategy_version, replaced_strategy_id, replaced_strategy_version)
DO UPDATE SET
  status = EXCLUDED.status,
  paired_dates = EXCLUDED.paired_dates,
  paired_delta_mean = EXCLUDED.paired_delta_mean,
  paired_delta_lcb90 = EXCLUDED.paired_delta_lcb90,
  candidate_absolute_mean = EXCLUDED.candidate_absolute_mean,
  candidate_max_drawdown = EXCLUDED.candidate_max_drawdown,
  replaced_max_drawdown = EXCLUDED.replaced_max_drawdown,
  candidate_turnover = EXCLUDED.candidate_turnover,
  replaced_turnover = EXCLUDED.replaced_turnover,
  return_correlation = EXCLUDED.return_correlation,
  evidence_json = EXCLUDED.evidence_json
`.trim()

export const STRATEGY_MARGINAL_EDGE_GUARD_PRE_INSERT_PG_SQL = `
INSERT INTO learning.strategy_replacement_cutover_guards_v5 (
  guard_id, run_id, phase, precondition_ok, evidence_json
)
SELECT $1, $2, 'pre',
       CASE WHEN EXISTS (
         SELECT 1
           FROM learning.strategy_spec_registry
          WHERE strategy_id = $3 AND version = $4 AND owner_type = 'strategy'
            AND status = 'candidate' AND promotion_status = 'candidate'
       ) AND EXISTS (
         SELECT 1
           FROM learning.strategy_spec_registry
          WHERE strategy_id = $5 AND version = $6 AND owner_type = 'strategy'
            AND status = 'active' AND promotion_status = 'production'
       ) THEN 1 ELSE 0 END,
       $7
`.trim()

export const STRATEGY_MARGINAL_EDGE_SPEC_PROMOTE_PG_SQL = `
UPDATE learning.strategy_spec_registry
   SET status = 'active',
       promotion_status = 'production',
       updated_at = ${PG_NOW_UTC_EXPR}
 WHERE strategy_id = $1
   AND version = $2
   AND owner_type = 'strategy'
   AND status = 'candidate'
   AND promotion_status = 'candidate'
`.trim()

export const STRATEGY_MARGINAL_EDGE_SPEC_DEMOTE_PG_SQL = `
UPDATE learning.strategy_spec_registry
   SET status = 'candidate',
       promotion_status = 'candidate',
       updated_at = ${PG_NOW_UTC_EXPR}
 WHERE strategy_id = $1
   AND version = $2
   AND owner_type = 'strategy'
   AND status = 'active'
   AND promotion_status = 'production'
`.trim()

export const STRATEGY_MARGINAL_EDGE_GUARD_POST_INSERT_PG_SQL = `
INSERT INTO learning.strategy_replacement_cutover_guards_v5 (
  guard_id, run_id, phase, precondition_ok, evidence_json
)
SELECT $1, $2, 'post',
       CASE WHEN EXISTS (
         SELECT 1
           FROM learning.strategy_spec_registry
          WHERE strategy_id = $3 AND version = $4 AND owner_type = 'strategy'
            AND status = 'active' AND promotion_status = 'production'
       ) AND EXISTS (
         SELECT 1
           FROM learning.strategy_spec_registry
          WHERE strategy_id = $5 AND version = $6 AND owner_type = 'strategy'
            AND status = 'candidate' AND promotion_status = 'candidate'
       ) THEN 1 ELSE 0 END,
       $7
`.trim()

export const STRATEGY_MARGINAL_EDGE_GUARD_PORTFOLIO_POST_INSERT_PG_SQL = `
INSERT INTO learning.strategy_replacement_cutover_guards_v5 (
  guard_id, run_id, phase, precondition_ok, evidence_json
)
SELECT $1, $2, 'portfolio_post',
       CASE WHEN (
         SELECT COUNT(*)
           FROM learning.strategy_spec_registry
          WHERE owner_type = 'strategy'
            AND status = 'active'
            AND promotion_status = 'production'
       ) = $3 THEN 1 ELSE 0 END,
       $4
`.trim()

export const STRATEGY_MARGINAL_EDGE_HEAD_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_marginal_edge_head_v4 (owner_key, run_id, previous_run_id, promoted_at)
VALUES ('production', $1, $2, ${PG_NOW_UTC_EXPR})
ON CONFLICT (owner_key) DO UPDATE SET
  run_id = EXCLUDED.run_id,
  previous_run_id = learning.strategy_marginal_edge_head_v4.run_id,
  promoted_at = ${PG_NOW_UTC_EXPR}
`.trim()

export const STRATEGY_MARGINAL_EDGE_OBS_EVENT_INSERT_PG_SQL = `
INSERT INTO ops.observability_events (
  event_id, date, severity, domain, source, status, title, summary,
  owner, impact, next_action, evidence, created_at
)
SELECT $1, $2, 'info', 'strategy', 'strategy_marginal_edge_v7', 'promoted',
       'Atomic strategy replacement promoted', $3, 'strategy-learning',
       'Production active count remains stable through edge-gated one-in-one-out replacement.',
       'Monitor date-clustered cost-net edge, risk and turnover parity.', $4, ${PG_NOW_UTC_EXPR}
 WHERE NOT EXISTS (
   SELECT 1
     FROM ops.observability_events
    WHERE event_id = $5
      AND date = $6
 )
`.trim()

export const STRATEGY_MARGINAL_EDGE_RUN_MARK_PROMOTED_PG_SQL = `
UPDATE learning.strategy_marginal_edge_runs_v4
   SET status = 'promoted'
 WHERE run_id = $1
`.trim()

export const STRATEGY_MARGINAL_EDGE_RUN_MARK_FAILED_PG_SQL = `
UPDATE learning.strategy_marginal_edge_runs_v4
   SET status = 'failed',
       error_code = $1
 WHERE run_id = $2
`.trim()

export const STRATEGY_MARGINAL_EDGE_PROMOTED_HEAD_PG_SQL = `
SELECT h.run_id
  FROM learning.strategy_marginal_edge_head_v4 h
  JOIN learning.strategy_marginal_edge_runs_v4 r
    ON r.run_id = h.run_id
   AND r.status = 'promoted'
 WHERE h.owner_key = 'production'
`.trim()

export const STRATEGY_MARGINAL_EDGE_PROMOTED_WEIGHTS_PG_SQL = `
SELECT strategy_id, production_weight_raw
  FROM learning.strategy_marginal_edge_v4
 WHERE run_id = $1
`.trim()
