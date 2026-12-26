import { appendGroup } from './groupedRows'
import { readMetricSnapshot, publishMetricSnapshot } from './strategyMetricSnapshots'
import type { Bindings } from '../types'
import { databaseForDataDomain, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import {
  listStrategyEvidenceProfiles,
  type StrategyEvidenceMetric,
  type StrategyEvidenceProfile,
} from './strategyEvidenceProfile'
import { listStrategySpecsForLearning } from './strategyLearning'
import { applyRegimePolicyToSpecs, readRegimePolicy } from './regimePolicyConfig'
import { STRATEGY_EVIDENCE_HORIZON_DAYS } from './priceHorizonProjection'
import { buildStrategyFormalMatureCompatibilitySql } from './selectionReferenceEvidence'

export const STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION = 'strategy-evidence-metrics-v4'
export const STRATEGY_EVIDENCE_MIN_SAMPLES = 20
export const STRATEGY_EVIDENCE_MIN_MATURE_DATES = 5
const FORMAL_MATRIX_COMPATIBILITY = buildStrategyFormalMatureCompatibilitySql('mr')
export const STRATEGY_METRIC_READER_REVISION = 'formal-matrix-v3-v4-r1'
export function strategyMetricPublicationScope(scope: string): string {
  const revised = `${scope}:reader:${STRATEGY_METRIC_READER_REVISION}`
  if (!scope.trim() || revised.length > 500) throw new Error('invalid_strategy_metric_publication_scope')
  return revised
}

async function sha256Hex(value: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value))
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('')
}

type CanonicalScreenerRunIds = Record<string, string>

async function loadCanonicalScreenerRunIds(
  opsDb: D1Database,
  outcomeAsOfDate: string,
): Promise<CanonicalScreenerRunIds> {
  const result = await opsDb.prepare(`
    SELECT logical_run_key, run_id
      FROM canonical_run_heads
     WHERE logical_run_key GLOB 'screener:????-??-??:TW:production:market_screener'
       AND substr(logical_run_key, 10, 10) <= ?
     ORDER BY logical_run_key
  `).bind(outcomeAsOfDate).all<{ logical_run_key: string; run_id: string }>()
  const canonicalRunIds: CanonicalScreenerRunIds = {}
  for (const row of result.results ?? []) {
    const signalDate = String(row.logical_run_key).slice('screener:'.length, 'screener:'.length + 10)
    if (/^\d{4}-\d{2}-\d{2}$/.test(signalDate) && String(row.run_id).trim()) {
      canonicalRunIds[signalDate] = String(row.run_id).trim()
    }
  }
  if (Object.keys(canonicalRunIds).length === 0) {
    throw new Error(`strategy_evidence_canonical_screener_heads_missing:${outcomeAsOfDate}`)
  }
  return canonicalRunIds
}

export type StrategyEvidenceMetricStatus =
  | 'ready'
  | 'insufficient_samples'
  | 'dependency_pending'
  | 'not_available'

export type StrategyEvidenceObservation = {
  signal_date: string
  symbol: string
  producer_run_id: string
  strategy_id: string
  strategy_version: string
  strategy_status: string
  alpha_bucket: string
  affinity: number | string | null
  affinity_version?: string | null
  affinity_evidence_count?: number | string | null
  challenger_affinity?: number | string | null
  challenger_affinity_version?: string | null
  position_weight: number | string | null
  overlap: number | string | null
  horizon_days: number | string
  outcome_known_date: string
  absolute_return_net: number | string
  benchmark_return_net: number | string
  residual_return_net: number | string
  cross_section_rank: number | string
  entry_date?: string | null
  exit_date?: string | null
  alpha_context?: string | null
  market_regime?: string | null
  maximum_adverse_excursion?: number | null
  fundamental_revision_persistence?: number | null
  fundamental_revision_persistence_mode?: string | null
}

export type StrategyEvidenceMatrixRow = Pick<StrategyEvidenceObservation,
  'signal_date' | 'symbol' | 'producer_run_id' | 'strategy_id' | 'strategy_version'
  | 'strategy_status' | 'alpha_bucket' | 'affinity' | 'affinity_version'
  | 'affinity_evidence_count' | 'challenger_affinity' | 'challenger_affinity_version'
  | 'position_weight' | 'overlap'>

export type StrategyEvidenceOutcomeRow = Pick<StrategyEvidenceObservation,
  'signal_date' | 'symbol' | 'producer_run_id' | 'horizon_days' | 'outcome_known_date'
  | 'absolute_return_net' | 'benchmark_return_net' | 'residual_return_net' | 'cross_section_rank'
  | 'entry_date' | 'exit_date' | 'alpha_context' | 'market_regime'>

function strategyEvidenceJoinKey(row: Pick<StrategyEvidenceObservation,
  'signal_date' | 'symbol' | 'producer_run_id'>): string {
  return `${row.signal_date}|${row.symbol}|${row.producer_run_id}`
}

export function joinStrategyEvidenceObservations(
  matrixRows: StrategyEvidenceMatrixRow[],
  outcomeRows: StrategyEvidenceOutcomeRow[],
): StrategyEvidenceObservation[] {
  return joinStrategyEvidenceObservationsFromIndex(
    matrixRows,
    indexStrategyEvidenceOutcomes(outcomeRows),
  )
}

function indexStrategyEvidenceOutcomes(
  outcomeRows: StrategyEvidenceOutcomeRow[],
): Map<string, StrategyEvidenceOutcomeRow[]> {
  const outcomesBySelection = new Map<string, StrategyEvidenceOutcomeRow[]>()
  for (const outcome of outcomeRows) {
    const key = strategyEvidenceJoinKey(outcome)
    const existing = outcomesBySelection.get(key)
    if (existing) existing.push(outcome)
    else outcomesBySelection.set(key, [outcome])
  }
  return outcomesBySelection
}

function joinStrategyEvidenceObservationsFromIndex(
  matrixRows: StrategyEvidenceMatrixRow[],
  outcomesBySelection: Map<string, StrategyEvidenceOutcomeRow[]>,
): StrategyEvidenceObservation[] {
  return matrixRows.flatMap((matrix) => (
    (outcomesBySelection.get(strategyEvidenceJoinKey(matrix)) ?? []).map((outcome) => ({ ...matrix, ...outcome }))
  ))
}

export type StrategyEvidenceMetricRow = {
  strategy_id: string
  strategy_version: string
  strategy_status: string
  alpha_bucket: string
  primary_horizon_days: number
  metric_name: StrategyEvidenceMetric
  metric_value: number | null
  metric_status: StrategyEvidenceMetricStatus
  sample_count: number
  mature_dates: number
  date_start: string | null
  date_end: string | null
  outcome_as_of_date: string
  definition_version: typeof STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION
  evidence_json: string
}


function finite(value: unknown): number | null {
  if (value == null || (typeof value === 'string' && value.trim() === '')) {
    return null
  }
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function round6(value: number | null): number | null {
  return value == null || !Number.isFinite(value) ? null : Math.round(value * 1_000_000) / 1_000_000
}

function mean(values: number[]): number | null {
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null
}

const FORMAL_CONTINUOUS_AFFINITY_VERSION = 'strategy-threshold-margin-affinity-v2'

function evidenceAffinity(row: StrategyEvidenceObservation): {
  value: number | null
  source: 'formal_continuous_affinity' | 'unavailable'
} {
  const challenger = finite(row.challenger_affinity)
  const evidenceCount = finite(row.affinity_evidence_count) ?? 0
  if (
    challenger != null
    && evidenceCount > 0
    && row.challenger_affinity_version === FORMAL_CONTINUOUS_AFFINITY_VERSION
  ) {
    return { value: challenger, source: 'formal_continuous_affinity' }
  }
  return { value: null, source: 'unavailable' }
}

function dateClusteredValues(rows: StrategyEvidenceObservation[], read: (row: StrategyEvidenceObservation) => number | null): number[] {
  const byDate = new Map<string, number[]>()
  for (const row of rows) {
    const value = read(row)
    if (value == null) continue
    appendGroup(byDate, row.signal_date, value)
  }
  return [...byDate.keys()].sort().map((date) => mean(byDate.get(date) ?? [])!).filter(Number.isFinite)
}

function lcb90(values: number[]): number | null {
  if (values.length < 2) return null
  const average = mean(values)!
  const variance = values.reduce((sum, value) => sum + (value - average) ** 2, 0) / (values.length - 1)
  return round6(average - 1.281551565545 * Math.sqrt(Math.max(0, variance) / values.length))
}

const RECORDED_REGIMES = ['bull', 'bear', 'volatile', 'sideways'] as const

function recordedMarketRegime(alphaContext: string | null | undefined): string | null {
  if (!alphaContext) return null
  try {
    const parsed = JSON.parse(alphaContext) as Record<string, unknown>
    const nested = parsed.market_regime_context && typeof parsed.market_regime_context === 'object'
      ? parsed.market_regime_context as Record<string, unknown>
      : null
    if (nested?.point_in_time === false) return null
    const bucket = String(nested?.regime_bucket ?? parsed.regime ?? '').toLowerCase()
    if ((RECORDED_REGIMES as readonly string[]).includes(bucket)) return bucket
    const surface = (nested?.regime_surface ?? parsed.regime_surface) as Record<string, unknown> | undefined
    if (!surface || typeof surface !== 'object') return null
    return RECORDED_REGIMES.map((regime) => ({ regime, value: finite(surface[regime]) ?? 0 }))
      .sort((left, right) => right.value - left.value)[0]?.value > 0
      ? RECORDED_REGIMES.map((regime) => ({ regime, value: finite(surface[regime]) ?? 0 }))
        .sort((left, right) => right.value - left.value)[0].regime
      : null
  } catch {
    return null
  }
}

export function strategyEvidenceRegimeProjectionSql(alphaContextExpression: string): string {
  return `json_object(
    'market_regime_context', json_object(
      'point_in_time', json_extract(${alphaContextExpression}, '$.market_regime_context.point_in_time'),
      'regime_bucket', json_extract(${alphaContextExpression}, '$.market_regime_context.regime_bucket'),
      'regime_surface', json_extract(${alphaContextExpression}, '$.market_regime_context.regime_surface')
    ),
    'regime', json_extract(${alphaContextExpression}, '$.regime'),
    'regime_surface', json_extract(${alphaContextExpression}, '$.regime_surface')
  )`
}

// strategyEvidenceRegimeProjectionSql over a NULL alpha_context: what
// strategy_evidence_observations_v1 projects for a selection without an
// allocator snapshot. strategyEvidenceReadCost.test.ts pins it to SQLite.
export const STRATEGY_EVIDENCE_EMPTY_REGIME_PROJECTION =
  '{"market_regime_context":{"point_in_time":null,"regime_bucket":null,"regime_surface":null},"regime":null,"regime_surface":null}'

export type StrategyEvidenceRegimeProjections = Map<string, string>

function regimeProjectionKey(signalDate: string, symbol: string): string {
  return `${signalDate}|${symbol}`
}

// The latest allocator snapshot per (snapshot_date, symbol), projected once
// per task instead of a correlated subquery per observation row. Ties on
// generated_at keep the lowest rowid: the row the former subquery reached
// first on idx_allocator_ev_snapshots_date.
export async function loadStrategyEvidenceRegimeProjections(
  db: D1Database,
  canonicalRunIds: CanonicalScreenerRunIds,
): Promise<StrategyEvidenceRegimeProjections> {
  const dates = Object.keys(canonicalRunIds).sort()
  const projections: StrategyEvidenceRegimeProjections = new Map()
  if (!dates.length) return projections
  const result = await db.prepare(`
    SELECT snapshot_date, symbol, ${strategyEvidenceRegimeProjectionSql('alpha_context')} AS alpha_context
      FROM (
        SELECT snapshot_date, symbol, alpha_context,
               ROW_NUMBER() OVER (
                 PARTITION BY snapshot_date, symbol ORDER BY generated_at DESC, rowid
               ) AS recency
          FROM allocator_ev_feature_snapshots
         WHERE snapshot_date>=? AND snapshot_date<=?
      )
     WHERE recency=1
  `).bind(dates[0], dates.at(-1)).all<{ snapshot_date: string; symbol: string; alpha_context: string }>()
  for (const row of result.results ?? []) {
    projections.set(regimeProjectionKey(row.snapshot_date, row.symbol), row.alpha_context)
  }
  return projections
}

function regimeConsistency(
  rows: StrategyEvidenceObservation[],
  supportedRegimes: string[],
): { value: number | null; samples: number; dates: number; evidence: Record<string, unknown> } {
  const supported = new Set(supportedRegimes.map((value) => value.toLowerCase()))
  const byRegime = new Map<string, StrategyEvidenceObservation[]>()
  for (const row of rows) {
    const regime = row.market_regime ?? recordedMarketRegime(row.alpha_context)
    if (!regime || (supported.size && !supported.has(regime))) continue
    appendGroup(byRegime, regime, row)
  }
  const observedPartitions = [...byRegime.entries()].map(([regime, regimeRows]) => {
    const values = dateClusteredValues(regimeRows, (row) => finite(row.residual_return_net))
    return { regime, samples: regimeRows.length, dates: values.length, lcb90: lcb90(values) }
  }).sort((left, right) => left.regime.localeCompare(right.regime))
  const eligiblePartitions = observedPartitions.filter((item) => item.lcb90 != null)
  const value = eligiblePartitions.length >= 2
    ? Math.min(...eligiblePartitions.map((item) => item.lcb90!))
    : null
  return {
    value: round6(value),
    samples: observedPartitions.reduce((sum, item) => sum + item.samples, 0),
    dates: eligiblePartitions.length >= 2
      ? Math.min(...eligiblePartitions.map((item) => item.dates))
      : 0,
    evidence: {
      semantic: 'minimum_supported_regime_date_clustered_residual_return_lcb90',
      required_regime_partitions: 2,
      required_mature_dates_per_partition: 2,
      supported_regimes: [...supported],
      observed_partitions: observedPartitions,
      eligible_partitions: eligiblePartitions,
      observed_regime_count: observedPartitions.length,
      eligible_regime_count: eligiblePartitions.length,
      missing_reason: eligiblePartitions.length >= 2 ? null : 'fewer_than_two_supported_regimes_with_two_mature_dates',
    },
  }
}

function maxDrawdown(values: number[]): number | null {
  if (!values.length) return null
  let equity = 1
  let peak = 1
  let drawdown = 0
  for (const value of values) {
    equity *= Math.max(0, 1 + value)
    peak = Math.max(peak, equity)
    drawdown = Math.min(drawdown, peak > 0 ? equity / peak - 1 : -1)
  }
  return round6(drawdown)
}

export function ranks(values: number[]): number[] {
  const ordered = values.map((value, index) => ({ value, index })).sort((a, b) => a.value - b.value)
  const output = Array(values.length).fill(0)
  for (let start = 0; start < ordered.length;) {
    let end = start + 1
    while (end < ordered.length && ordered[end].value === ordered[start].value) end += 1
    const rank = (start + end - 1) / 2
    for (let index = start; index < end; index += 1) output[ordered[index].index] = rank
    start = end
  }
  return output
}

export function pearson(left: number[], right: number[]): number | null {
  if (left.length !== right.length || left.length < 3) return null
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

export function spearmanRankCorrelation(
  left: number[],
  right: number[],
  minPairs = 3,
): number | null {
  if (left.length !== right.length) return null
  const cleanLeft: number[] = []
  const cleanRight: number[] = []
  for (let index = 0; index < left.length; index += 1) {
    const x = left[index]
    const y = right[index]
    if (Number.isFinite(x) && Number.isFinite(y)) {
      cleanLeft.push(x)
      cleanRight.push(y)
    }
  }
  if (cleanLeft.length < minPairs) return null
  return pearson(ranks(cleanLeft), ranks(cleanRight))
}

function rankIc(rows: StrategyEvidenceObservation[]): {
  value: number | null
  dates: number
  observationDates: number
  pairEligibleDates: number
  insufficientPairDates: number
  constantAffinityDates: number
  constantRewardDates: number
  formalContinuousPairs: number
  excludedLegacyBinaryPairs: number
} {
  const byDate = new Map<string, StrategyEvidenceObservation[]>()
  for (const row of rows) appendGroup(byDate, row.signal_date, row)
  const values: number[] = []
  let pairEligibleDates = 0
  let insufficientPairDates = 0
  let constantAffinityDates = 0
  let constantRewardDates = 0
  let formalContinuousPairs = 0
  let excludedLegacyBinaryPairs = 0
  for (const dateRows of byDate.values()) {
    const resolved = dateRows.map((row) => ({
      ...evidenceAffinity(row),
      legacyAffinity: finite(row.affinity),
      reward: finite(row.residual_return_net),
    }))
    excludedLegacyBinaryPairs += resolved.filter((row) => (
      row.source === 'unavailable' && row.legacyAffinity != null
    )).length
    const pairs = resolved.filter((row): row is typeof row & { value: number; source: 'formal_continuous_affinity'; reward: number } => (
      row.source === 'formal_continuous_affinity' && row.value != null && row.reward != null
    ))
    if (pairs.length < 3) {
      insufficientPairDates += 1
      continue
    }
    pairEligibleDates += 1
    formalContinuousPairs += pairs.length
    const affinities = pairs.map((row) => row.value)
    const rewards = pairs.map((row) => row.reward)
    if (new Set(affinities).size < 2) constantAffinityDates += 1
    if (new Set(rewards).size < 2) constantRewardDates += 1
    const value = spearmanRankCorrelation(affinities, rewards)
    if (value != null) values.push(value)
  }
  return {
    value: round6(mean(values)),
    dates: values.length,
    observationDates: byDate.size,
    pairEligibleDates,
    insufficientPairDates,
    constantAffinityDates,
    constantRewardDates,
    formalContinuousPairs,
    excludedLegacyBinaryPairs,
  }
}

function turnoverEfficiency(rows: StrategyEvidenceObservation[]): { value: number | null; turnover: number | null; dates: number } {
  const byDate = new Map<string, Map<string, number>>()
  for (const row of rows) {
    const weights = byDate.get(row.signal_date) ?? new Map<string, number>()
    weights.set(row.symbol, Math.max(0, finite(row.position_weight) ?? 1))
    byDate.set(row.signal_date, weights)
  }
  const dates = [...byDate.keys()].sort()
  const normalized = dates.map((date) => {
    const raw = byDate.get(date)!
    const total = [...raw.values()].reduce((sum, value) => sum + value, 0)
    return new Map([...raw.entries()].map(([symbol, value]) => [symbol, total > 0 ? value / total : 1 / raw.size]))
  })
  const turnovers: number[] = []
  for (let index = 1; index < normalized.length; index += 1) {
    const symbols = new Set([...normalized[index - 1].keys(), ...normalized[index].keys()])
    const oneWay = [...symbols].reduce((sum, symbol) => (
      sum + Math.abs((normalized[index].get(symbol) ?? 0) - (normalized[index - 1].get(symbol) ?? 0))
    ), 0) / 2
    turnovers.push(oneWay)
  }
  const turnover = mean(turnovers)
  const costNetMean = mean(rows.map((row) => finite(row.absolute_return_net)).filter((value): value is number => value != null))
  return {
    value: turnover != null && turnover > 0 && costNetMean != null ? round6(costNetMean / turnover) : null,
    turnover: round6(turnover),
    dates: dates.length,
  }
}

function tailCvar95(values: number[]): { value: number | null; tailSamples: number } {
  if (!values.length) return { value: null, tailSamples: 0 }
  const tailSamples = Math.max(1, Math.ceil(values.length * 0.05))
  return { value: round6(mean([...values].sort((a, b) => a - b).slice(0, tailSamples))), tailSamples }
}

function timeToReversion(rows: StrategyEvidenceObservation[], horizons: number[]): { value: number | null; samples: number; resolved: number } {
  const allowed = new Set(horizons)
  const bySignal = new Map<string, StrategyEvidenceObservation[]>()
  for (const row of rows) {
    if (!allowed.has(Number(row.horizon_days))) continue
    const key = `${row.signal_date}|${row.symbol}|${row.producer_run_id}`
    appendGroup(bySignal, key, row)
  }
  const resolved: number[] = []
  for (const signalRows of bySignal.values()) {
    const first = signalRows
      .filter((row) => (finite(row.residual_return_net) ?? Number.NEGATIVE_INFINITY) > 0)
      .sort((left, right) => Number(left.horizon_days) - Number(right.horizon_days))[0]
    if (first) resolved.push(Number(first.horizon_days))
  }
  return { value: round6(mean(resolved)), samples: bySignal.size, resolved: resolved.length }
}

function downsideCapture(rows: StrategyEvidenceObservation[]): { value: number | null; samples: number } {
  const downside = rows.filter((row) => (finite(row.benchmark_return_net) ?? 0) < 0)
  const strategyMean = mean(downside.map((row) => finite(row.absolute_return_net)).filter((value): value is number => value != null))
  const benchmarkMean = mean(downside.map((row) => finite(row.benchmark_return_net)).filter((value): value is number => value != null))
  return {
    value: strategyMean != null && benchmarkMean != null && Math.abs(benchmarkMean) > 1e-9
      ? round6(strategyMean / benchmarkMean)
      : null,
    samples: downside.length,
  }
}

function crowdingDecay(rows: StrategyEvidenceObservation[]): { value: number | null; samples: number } {
  const values = rows.map((row) => ({ overlap: finite(row.overlap), reward: finite(row.residual_return_net) }))
    .filter((row): row is { overlap: number; reward: number } => row.overlap != null && row.reward != null)
    .sort((left, right) => left.overlap - right.overlap)
  const width = Math.floor(values.length / 4)
  if (width < 2) return { value: null, samples: values.length }
  const low = mean(values.slice(0, width).map((row) => row.reward))!
  const high = mean(values.slice(-width).map((row) => row.reward))!
  return { value: round6(high - low), samples: values.length }
}

function metricStatus(value: number | null, samples: number, matureDates: number): StrategyEvidenceMetricStatus {
  if (value == null) return 'not_available'
  return samples >= STRATEGY_EVIDENCE_MIN_SAMPLES && matureDates >= STRATEGY_EVIDENCE_MIN_MATURE_DATES
    ? 'ready'
    : 'insufficient_samples'
}

export function computeStrategyEvidenceMetricRows(
  profile: StrategyEvidenceProfile,
  observations: StrategyEvidenceObservation[],
  outcomeAsOfDate: string,
): StrategyEvidenceMetricRow[] {
  const primary = observations.filter((row) => Number(row.horizon_days) === profile.primary_horizon_days)
  const dates = [...new Set(primary.map((row) => row.signal_date))].sort()
  const base = {
    strategy_id: profile.strategy_id,
    strategy_version: profile.strategy_version,
    strategy_status: profile.strategy_status,
    alpha_bucket: observations[0]?.alpha_bucket ?? 'unknown',
    primary_horizon_days: profile.primary_horizon_days,
    date_start: dates[0] ?? null,
    date_end: dates.at(-1) ?? null,
    outcome_as_of_date: outcomeAsOfDate,
    definition_version: STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
  } as const
  const absolute = primary.map((row) => finite(row.absolute_return_net)).filter((value): value is number => value != null)
  const residualByDate = dateClusteredValues(primary, (row) => finite(row.residual_return_net))
  const absoluteByDate = dateClusteredValues(primary, (row) => finite(row.absolute_return_net))

  return profile.required_metrics.map((metric): StrategyEvidenceMetricRow => {
    let value: number | null = null
    let samples = primary.length
    let matureDates = dates.length
    let evidence: Record<string, unknown> = {}
    if (metric === 'regime_consistency') {
      const result = regimeConsistency(primary, profile.supported_regimes)
      value = result.value
      samples = result.samples
      matureDates = result.dates
      evidence = result.evidence
    } else if (metric === 'maximum_adverse_excursion') {
      const maeByDate = dateClusteredValues(primary, (row) => finite(row.maximum_adverse_excursion))
      value = round6(mean(maeByDate))
      samples = primary.filter((row) => finite(row.maximum_adverse_excursion) != null).length
      matureDates = maeByDate.length
      evidence = {
        semantic: 'date_clustered_equal_weight_mean_adjusted_intrahorizon_maximum_adverse_excursion',
        price_source: STRATEGY_EVIDENCE_PRICE_SOURCE,
        path_window: 'canonical_selection_outcomes_v1.entry_date_through_exit_date',
        missing_reason: value == null ? 'canonical_adjusted_price_path_unavailable' : null,
      }
    } else if (metric === 'fundamental_revision_persistence') {
      const persistenceByDate = dateClusteredValues(primary, (row) => finite(row.fundamental_revision_persistence))
      value = round6(mean(persistenceByDate))
      samples = primary.filter((row) => finite(row.fundamental_revision_persistence) != null).length
      matureDates = persistenceByDate.length
      const estimatorModes = [...new Set(primary
        .map((row) => row.fundamental_revision_persistence_mode)
        .filter((mode): mode is string => Boolean(mode)))]
      evidence = {
        semantic: 'date_clustered_signed_persistence_of_consecutive_pit_revenue_change',
        source: 'market.canonical_revenue_observations_v2',
        range: [-1, 1],
        estimator_modes: estimatorModes,
        missing_reason: value == null ? 'fewer_than_three_distinct_pit_revenue_months' : null,
      }
    } else if (metric === 'residual_return_lcb90') {
      value = lcb90(residualByDate)
      samples = primary.length
      matureDates = residualByDate.length
      evidence = { semantic: 'date_clustered_equal_weight_residual_return_lcb90', z90: 1.281551565545 }
    } else if (metric === 'rank_ic') {
      const result = rankIc(primary)
      value = result.value
      matureDates = result.dates
      evidence = {
        semantic: 'mean_daily_spearman_formal_continuous_affinity_vs_residual_return',
        affinity_owner: 'strategy-threshold-margin-affinity-v2',
        fallback_owner: null,
        retired_input: 'strategy-affinity-binary-pit-reconstruction-v1',
        formal_continuous_pairs: result.formalContinuousPairs,
        excluded_legacy_binary_pairs: result.excludedLegacyBinaryPairs,
        observation_dates: result.observationDates,
        estimable_dates: result.dates,
        pair_eligible_dates: result.pairEligibleDates,
        insufficient_pair_dates: result.insufficientPairDates,
        constant_affinity_dates: result.constantAffinityDates,
        constant_reward_dates: result.constantRewardDates,
        missing_reason: result.value == null && result.formalContinuousPairs === 0
          ? 'formal_continuous_affinity_unavailable'
          : result.value == null && result.pairEligibleDates >= 2 && result.constantAffinityDates > 0
            ? 'rank_ic_cross_section_not_identifiable'
            : null,
        root_cause_class: result.value == null && result.formalContinuousPairs === 0
          ? 'projection_lineage'
          : result.value == null && result.constantAffinityDates > 0
            ? 'signal_variation'
            : null,
        remediation: result.value == null
          ? 'materialize_current_contract_continuous_affinity_without_backdating_legacy_binary_affinity'
          : null,
      }
    } else if (metric === 'max_drawdown') {
      value = maxDrawdown(absoluteByDate)
      matureDates = absoluteByDate.length
      evidence = { semantic: 'date_clustered_equal_weight_compounded_cost_net_absolute_return' }
    } else if (metric === 'turnover_after_cost') {
      const result = turnoverEfficiency(primary)
      value = result.value
      matureDates = result.dates
      evidence = { semantic: 'cost_net_mean_return_per_one_way_turnover', average_one_way_turnover: result.turnover }
    } else if (metric === 'false_breakout_rate') {
      value = absolute.length ? round6(absolute.filter((item) => item <= 0).length / absolute.length) : null
      samples = absolute.length
      evidence = { semantic: 'primary_horizon_cost_net_return_non_positive_rate' }
    } else if (metric === 'tail_loss_cvar95') {
      const result = tailCvar95(absolute)
      value = result.value
      samples = absolute.length
      evidence = { semantic: 'mean_worst_five_percent_cost_net_absolute_return', tail_samples: result.tailSamples }
    } else if (metric === 'time_to_reversion') {
      const result = timeToReversion(observations, profile.evaluation_horizon_days)
      value = result.value
      samples = result.samples
      evidence = { semantic: 'earliest_discrete_evidence_horizon_with_positive_residual_return', resolved_samples: result.resolved, censored_samples: result.samples - result.resolved }
    } else if (metric === 'downside_capture') {
      const result = downsideCapture(primary)
      value = result.value
      samples = result.samples
      evidence = { semantic: 'cost_net_strategy_return_divided_by_benchmark_return_when_benchmark_negative' }
    } else if (metric === 'crowding_decay') {
      const result = crowdingDecay(primary)
      value = result.value
      samples = result.samples
      evidence = { semantic: 'high_overlap_quartile_minus_low_overlap_quartile_residual_return' }
    }
    if (primary.length === 0) {
      evidence = {
        ...evidence,
        missing_reason: 'no_strategy_hits_in_observation_window',
        root_cause_class: 'strategy_coverage',
        remediation: 'shadow_coverage_diagnostics_before_threshold_change',
        observation_window_end: outcomeAsOfDate,
      }
    } else if (value == null && evidence.missing_reason == null) {
      evidence = {
        ...evidence,
        missing_reason: matureDates < 2 ? 'insufficient_mature_dates_for_estimator' : 'metric_estimator_not_resolved',
        root_cause_class: 'evidence_maturity',
        remediation: 'accumulate_distinct_mature_dates_without_threshold_change',
      }
    }
    return {
      ...base,
      metric_name: metric,
      metric_value: value,
      metric_status: metricStatus(value, samples, matureDates),
      sample_count: samples,
      mature_dates: matureDates,
      evidence_json: JSON.stringify({ ...evidence, production_effect: false }),
    }
  })
}

function isCanonicalRunRow(
  canonicalRunIds: CanonicalScreenerRunIds,
  row: { signal_date: string; producer_run_id: string },
): boolean {
  return Object.prototype.hasOwnProperty.call(canonicalRunIds, row.signal_date)
    && canonicalRunIds[row.signal_date] === row.producer_run_id
}

export async function loadObservationsAcrossDatabases(
  matrixDb: D1Database,
  outcomeDb: D1Database,
  outcomeAsOfDate: string,
  canonicalRunIds: CanonicalScreenerRunIds,
): Promise<StrategyEvidenceObservation[]> {
  const outcomeRows: StrategyEvidenceOutcomeRow[] = []
  const regimeProjections = await loadStrategyEvidenceRegimeProjections(outcomeDb, canonicalRunIds)
  let outcomeRowId = 0
  for (;;) {
    const page = await outcomeDb.prepare(`
      SELECT rowid source_row_id, signal_date, symbol, producer_run_id,
             horizon_days, outcome_known_date, entry_date, exit_date,
             absolute_return_net, benchmark_return_net, residual_return_net, cross_section_rank
        FROM canonical_selection_outcomes_v1
       WHERE outcome_known_date<=? AND rowid>?
       ORDER BY rowid
       LIMIT 2000
    `).bind(outcomeAsOfDate, outcomeRowId).all<StrategyEvidenceOutcomeRow & { source_row_id: number }>()
    const rows = page.results ?? []
    outcomeRows.push(...rows
      .filter((row) => isCanonicalRunRow(canonicalRunIds, row))
      .map((row) => {
        const alphaContext = regimeProjections.get(regimeProjectionKey(row.signal_date, row.symbol)) ?? null
        return { ...row, alpha_context: alphaContext, market_regime: recordedMarketRegime(alphaContext) }
      }))
    if (rows.length < 2000) break
    outcomeRowId = Number(rows.at(-1)!.source_row_id)
  }

  const observations: StrategyEvidenceObservation[] = []
  // Build the cross-D1 outcome index once. Rebuilding all outcomes for every
  // matrix page made the post-verify Worker CPU cost O(pages * outcomes).
  const outcomesBySelection = indexStrategyEvidenceOutcomes(outcomeRows)
  let matrixRowId = 0
  for (;;) {
    // Canonical run filtering is applied in TypeScript rather than json_each(?)
    // so SQLite never scans the date->run virtual table once per matrix hit.
    // Pagination termination and cursor MUST use the raw D1 rows before filtering.
    const page = await matrixDb.prepare(`
      SELECT m.rowid source_row_id, m.signal_date, m.symbol, m.producer_run_id,
             m.strategy_id, m.strategy_version, m.strategy_status, m.alpha_bucket,
             m.affinity, m.affinity_version, m.affinity_evidence_count,
             m.challenger_affinity, m.challenger_affinity_version, m.position_weight, m.overlap
        FROM strategy_label_matrix_v4 m
        JOIN selection_reference_snapshots_v1 r
          ON r.signal_date=m.signal_date AND r.symbol=m.symbol AND r.producer_run_id=m.producer_run_id
        JOIN strategy_label_matrix_runs_v4 mr
          ON mr.producer_run_id=m.producer_run_id
       WHERE m.strategy_hit=1 AND m.evaluable=1 AND m.rowid>?
         AND ${FORMAL_MATRIX_COMPATIBILITY.sql}
         AND r.feature_contract_version=m.reference_contract_version
         AND r.strategy_matrix_status='ready'
         AND r.strategy_labeler_version=m.labeler_version
         AND r.strategy_registry_checksum=m.strategy_registry_checksum
         AND mr.status='ready'
         AND mr.expected_cell_count>0
         AND mr.persisted_cell_count=mr.expected_cell_count
         AND mr.labeler_version=m.labeler_version
         AND mr.strategy_registry_checksum=m.strategy_registry_checksum
         AND mr.reference_contract_version=m.reference_contract_version
       ORDER BY m.rowid
       LIMIT 2000
    `).bind(
      matrixRowId,
      ...FORMAL_MATRIX_COMPATIBILITY.binds,
    ).all<StrategyEvidenceMatrixRow & { source_row_id: number }>()
    const rows = page.results ?? []
    const canonicalRows = rows.filter((row) => isCanonicalRunRow(canonicalRunIds, row))
    observations.push(...joinStrategyEvidenceObservationsFromIndex(canonicalRows, outcomesBySelection))
    if (rows.length < 2000) break
    matrixRowId = Number(rows.at(-1)!.source_row_id)
  }
  return observations
}

export async function loadObservations(
  db: D1Database,
  outcomeAsOfDate: string,
  canonicalRunIds: CanonicalScreenerRunIds,
  profile?: Pick<StrategyEvidenceProfile, 'strategy_id' | 'strategy_version'>,
  regimeProjections?: StrategyEvidenceRegimeProjections,
): Promise<StrategyEvidenceObservation[]> {
  const output: StrategyEvidenceObservation[] = []
  const projections = regimeProjections ?? await loadStrategyEvidenceRegimeProjections(db, canonicalRunIds)
  let matrixRowId = 0
  let horizonDays = 0
  // Reads the base tables of strategy_evidence_observations_v1 with the same
  // join, filters and derived columns. Through the VIEW, each json_extract of
  // alpha_context became a correlated subquery over a whole snapshot date,
  // about 1.8M rows read per page; the projection now comes from one task read.
  // Canonical run filtering is applied in TypeScript rather than json_each(?)
  // so SQLite never scans the date->run virtual table once per matrix hit.
  // Pagination termination and cursor MUST use the raw D1 rows before filtering.
  const matrixSource = profile
    ? 'strategy_label_matrix_v4 m INDEXED BY idx_strategy_label_matrix_v4_profile_evidence'
    : 'strategy_label_matrix_v4 m'
  const profilePredicate = profile
    ? 'AND m.strategy_id=? AND m.strategy_version=?'
    : ''
  const profileParams = profile
    ? [profile.strategy_id, profile.strategy_version]
    : []
  for (;;) {
    const page = await db.prepare(`
      SELECT m.rowid AS matrix_row_id, m.signal_date, m.symbol, m.producer_run_id,
             m.strategy_id, m.strategy_version, m.strategy_status, m.alpha_bucket,
             m.affinity, m.affinity_version, m.affinity_evidence_count,
             CASE
               WHEN m.challenger_affinity_version='${FORMAL_CONTINUOUS_AFFINITY_VERSION}'
                AND m.affinity_evidence_count>0
               THEN m.challenger_affinity
               ELSE NULL
             END AS challenger_affinity,
             CASE
               WHEN m.challenger_affinity_version='${FORMAL_CONTINUOUS_AFFINITY_VERSION}'
                AND m.affinity_evidence_count>0
               THEN m.challenger_affinity_version
               ELSE NULL
             END AS challenger_affinity_version,
             m.position_weight, m.overlap,
             o.horizon_days, o.outcome_known_date, o.entry_date, o.exit_date,
             o.absolute_return_net, o.benchmark_return_net, o.residual_return_net, o.cross_section_rank
        FROM ${matrixSource}
        JOIN canonical_selection_outcomes_v1 o INDEXED BY idx_canonical_selection_outcomes_v1_strategy_join
          ON o.signal_date=m.signal_date AND o.symbol=m.symbol AND o.producer_run_id=m.producer_run_id
       WHERE m.strategy_hit=1 AND m.evaluable=1
         ${profilePredicate}
         AND o.outcome_known_date<=?
         AND EXISTS (
           SELECT 1
             FROM selection_reference_snapshots_v1 r
            WHERE r.signal_date=m.signal_date AND r.symbol=m.symbol AND r.producer_run_id=m.producer_run_id
              AND r.strategy_matrix_status='ready'
              AND EXISTS (
                SELECT 1 FROM strategy_label_matrix_runs_v4 mr
                 WHERE mr.producer_run_id=m.producer_run_id
                   AND ${FORMAL_MATRIX_COMPATIBILITY.sql}
                   AND mr.status='ready'
                   AND mr.expected_cell_count>0
                   AND mr.persisted_cell_count=mr.expected_cell_count
                   AND mr.labeler_version=r.strategy_labeler_version
                   AND mr.strategy_registry_checksum=r.strategy_registry_checksum
                   AND mr.reference_contract_version=r.feature_contract_version
              )
         )
         AND m.rowid>=? AND (m.rowid>? OR (m.rowid=? AND o.horizon_days>?))
       ORDER BY m.rowid, o.horizon_days
       LIMIT 5000
    `).bind(
      ...profileParams,
      outcomeAsOfDate,
      ...FORMAL_MATRIX_COMPATIBILITY.binds,
      matrixRowId,
      matrixRowId,
      matrixRowId,
      horizonDays,
    ).all<StrategyEvidenceObservation & { matrix_row_id: number }>()
    const rows = page.results ?? []
    output.push(...rows
      .filter((row) => isCanonicalRunRow(canonicalRunIds, row))
      .map((row) => {
        const alphaContext = projections.get(regimeProjectionKey(row.signal_date, row.symbol))
          ?? STRATEGY_EVIDENCE_EMPTY_REGIME_PROJECTION
        return { ...row, alpha_context: alphaContext, market_regime: recordedMarketRegime(alphaContext) }
      }))
    if (rows.length < 5000) break
    matrixRowId = Number(rows.at(-1)!.matrix_row_id)
    horizonDays = Number(rows.at(-1)!.horizon_days)
  }
  return output
}

export function metricWriteStatements(
  db: D1Database, rows: StrategyEvidenceMetricRow[], snapshotRunId: string, payloadChecksum: string,
): D1PreparedStatement[] {
  return rows.map((row) => db.prepare(`
    INSERT INTO strategy_evidence_metrics_v1 (
      strategy_id, strategy_version, strategy_status, alpha_bucket,
      primary_horizon_days, metric_name, metric_value, metric_status,
      sample_count, mature_dates, date_start, date_end, outcome_as_of_date,
      definition_version, evidence_json, updated_at
    ) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP
      WHERE EXISTS (SELECT 1 FROM strategy_evidence_metric_snapshot_runs_v1
        WHERE snapshot_run_id=? AND payload_checksum=?)
    ON CONFLICT(strategy_id, strategy_version, primary_horizon_days, metric_name, outcome_as_of_date) DO UPDATE SET
      strategy_status=excluded.strategy_status, alpha_bucket=excluded.alpha_bucket,
      metric_value=excluded.metric_value, metric_status=excluded.metric_status,
      sample_count=excluded.sample_count, mature_dates=excluded.mature_dates,
      date_start=excluded.date_start, date_end=excluded.date_end,
      outcome_as_of_date=excluded.outcome_as_of_date,
      definition_version=excluded.definition_version, evidence_json=excluded.evidence_json,
      updated_at=CURRENT_TIMESTAMP
  `).bind(
    row.strategy_id, row.strategy_version, row.strategy_status, row.alpha_bucket,
    row.primary_horizon_days, row.metric_name, row.metric_value, row.metric_status,
    row.sample_count, row.mature_dates, row.date_start, row.date_end,
    row.outcome_as_of_date, row.definition_version, row.evidence_json,
    snapshotRunId, payloadChecksum,
  ))
}

// The adjusted entry/low path is read from the canonical FinLab daily owner.
// The legacy market.stock_prices.adj_close mirror mixes adjusted values with
// raw-close copies (2026-06 and the 2026-08-24 / 2026-09-01 writes), so a
// per-row raw*adj_close/close rebase is not a valid adjustment along a path.
export const STRATEGY_EVIDENCE_PRICE_SOURCE = 'market.canonical_market_daily:finlab.price'

type StrategyEvidencePriceRow = {
  symbol: string
  date: string
  adj_open: number | string | null
  adj_low: number | string | null
}

function positivePrice(value: unknown): number | null {
  const parsed = finite(value)
  return parsed != null && parsed > 0 ? parsed : null
}

export function maximumAdverseExcursionFromPricePath(
  rows: StrategyEvidencePriceRow[],
  entryDate: string,
  exitDate: string,
): number | null {
  const entry = rows.find((row) => row.date === entryDate)
  if (!entry) return null
  const adjustedEntryOpen = positivePrice(entry.adj_open)
  if (adjustedEntryOpen == null) return null
  const adjustedLows = rows
    .filter((row) => row.date >= entryDate && row.date <= exitDate)
    .map((row) => positivePrice(row.adj_low))
    .filter((value): value is number => value != null)
  if (!adjustedLows.length) return null
  return round6(Math.min(0, Math.min(...adjustedLows) / adjustedEntryOpen - 1))
}

function chunks<T>(items: T[], width: number): T[][] {
  const output: T[][] = []
  for (let offset = 0; offset < items.length; offset += width) output.push(items.slice(offset, offset + width))
  return output
}

// Market rows already read in one materialization, shared by its profiles so
// a symbol's prices and revenue revisions are read once per task, not per profile.
export type StrategyEvidenceMarketCache = {
  prices: Map<string, { start: string; end: string; rows: StrategyEvidencePriceRow[] }>
  revisions: Map<string, RevenueRevisionObservation[]>
}

export function newStrategyEvidenceMarketCache(): StrategyEvidenceMarketCache {
  return { prices: new Map(), revisions: new Map() }
}

function shiftIsoDate(date: string, days: number): string {
  const parsed = new Date(`${date}T00:00:00.000Z`)
  parsed.setUTCDate(parsed.getUTCDate() + days)
  return parsed.toISOString().slice(0, 10)
}

export async function attachMaximumAdverseExcursions(
  observations: StrategyEvidenceObservation[],
  marketDb: D1Database,
  strategyKeys: Set<string>,
  marketCache: StrategyEvidenceMarketCache = newStrategyEvidenceMarketCache(),
): Promise<void> {
  const relevant = observations.filter((row) => (
    strategyKeys.has(`${row.strategy_id}|${row.strategy_version}`)
    && row.entry_date && row.exit_date
  ))
  if (!relevant.length) return
  // canonical_market_daily is keyed by symbol, so no Core identity lookup is needed.
  const symbols = [...new Set(relevant.map((row) => row.symbol))].sort()
  const dateStart = relevant.map((row) => row.entry_date!).sort()[0]
  const dateEnd = relevant.map((row) => row.exit_date!).sort().at(-1)!
  // Read only the dates outside each symbol's cached window; the cached
  // window stays one contiguous [start, end] range.
  const symbolsByRange = new Map<string, string[]>()
  for (const symbol of symbols) {
    const cached = marketCache.prices.get(symbol)
    const ranges = cached
      ? [[dateStart, shiftIsoDate(cached.start, -1)], [shiftIsoDate(cached.end, 1), dateEnd]]
      : [[dateStart, dateEnd]]
    for (const [start, end] of ranges) {
      if (start <= end) appendGroup(symbolsByRange, `${start}|${end}`, symbol)
    }
  }
  const fetched = new Map<string, StrategyEvidencePriceRow[]>()
  for (const [range, rangeSymbols] of symbolsByRange) {
    const [rangeStart, rangeEnd] = range.split('|')
    for (const symbolChunk of chunks(rangeSymbols, 50)) {
      const placeholders = symbolChunk.map(() => '?').join(',')
      const result = await marketDb.prepare(`
        SELECT stock_id AS symbol, date, adj_open, adj_low
          FROM canonical_market_daily
         WHERE stock_id IN (${placeholders}) AND source='finlab.price' AND date>=? AND date<=?
         ORDER BY stock_id, date
      `).bind(...symbolChunk, rangeStart, rangeEnd).all<StrategyEvidencePriceRow>()
      for (const row of result.results ?? []) appendGroup(fetched, String(row.symbol), row)
    }
  }
  for (const symbol of symbols) {
    const cached = marketCache.prices.get(symbol)
    const rows = [...(cached?.rows ?? []), ...(fetched.get(symbol) ?? [])]
      .sort((left, right) => left.date.localeCompare(right.date))
    marketCache.prices.set(symbol, {
      start: cached && cached.start < dateStart ? cached.start : dateStart,
      end: cached && cached.end > dateEnd ? cached.end : dateEnd,
      rows,
    })
  }
  for (const row of relevant) {
    row.maximum_adverse_excursion = maximumAdverseExcursionFromPricePath(
      marketCache.prices.get(row.symbol)?.rows ?? [],
      row.entry_date!,
      row.exit_date!,
    )
  }
}

type RevenueRevisionObservation = {
  stock_id: string
  revenue_month: string
  yoy: number | string | null
  previous_comparison_pct: number | string | null
  knowledge_time: string
  payload_checksum: string
}

export function fundamentalRevisionPersistenceAsOf(
  rows: RevenueRevisionObservation[],
  signalDate: string,
): number | null {
  return fundamentalRevisionPersistenceEvidenceAsOf(rows, signalDate).value
}

export function fundamentalRevisionPersistenceEvidenceAsOf(
  rows: RevenueRevisionObservation[],
  signalDate: string,
): { value: number | null; mode: 'same_month_revision' | 'consecutive_month_pit_trend' | null } {
  const cutoff = `${signalDate}T23:59:59.999Z`
  const byMonth = new Map<string, RevenueRevisionObservation[]>()
  for (const row of rows) {
    if (row.knowledge_time > cutoff) continue
    appendGroup(byMonth, row.revenue_month, row)
  }
  const revisions = [...byMonth.entries()].map(([revenueMonth, monthRows]) => {
    const ordered = [...monthRows].sort((left, right) => left.knowledge_time.localeCompare(right.knowledge_time))
    if (ordered.length < 2) return null
    const previous = ordered.at(-2)!
    const latest = ordered.at(-1)!
    const previousValue = finite(previous.yoy) ?? finite(previous.previous_comparison_pct)
    const latestValue = finite(latest.yoy) ?? finite(latest.previous_comparison_pct)
    return previousValue != null && latestValue != null
      ? { revenueMonth, delta: latestValue - previousValue }
      : null
  }).filter((item): item is { revenueMonth: string; delta: number } => item != null)
    .sort((left, right) => left.revenueMonth.localeCompare(right.revenueMonth))
  if (revisions.length >= 2) {
    const [previous, latest] = revisions.slice(-2)
    const previousSign = Math.abs(previous.delta) <= 1e-9 ? 0 : Math.sign(previous.delta)
    const latestSign = Math.abs(latest.delta) <= 1e-9 ? 0 : Math.sign(latest.delta)
    return {
      value: previousSign !== 0 && previousSign === latestSign ? latestSign : 0,
      mode: 'same_month_revision',
    }
  }

  const monthlyValues = [...byMonth.entries()].map(([revenueMonth, monthRows]) => {
    const latest = [...monthRows].sort((left, right) => left.knowledge_time.localeCompare(right.knowledge_time)).at(-1)!
    const value = finite(latest.yoy) ?? finite(latest.previous_comparison_pct)
    return value == null ? null : { revenueMonth, value }
  }).filter((item): item is { revenueMonth: string; value: number } => item != null)
    .sort((left, right) => left.revenueMonth.localeCompare(right.revenueMonth))
  if (monthlyValues.length < 3) return { value: null, mode: null }
  const [oldest, previous, latest] = monthlyValues.slice(-3)
  const previousDelta = previous.value - oldest.value
  const latestDelta = latest.value - previous.value
  const previousSign = Math.abs(previousDelta) <= 1e-9 ? 0 : Math.sign(previousDelta)
  const latestSign = Math.abs(latestDelta) <= 1e-9 ? 0 : Math.sign(latestDelta)
  return {
    value: previousSign !== 0 && previousSign === latestSign ? latestSign : 0,
    mode: 'consecutive_month_pit_trend',
  }
}

export async function attachFundamentalRevisionPersistence(
  observations: StrategyEvidenceObservation[],
  marketDb: D1Database,
  strategyKeys: Set<string>,
  outcomeAsOfDate: string,
  marketCache: StrategyEvidenceMarketCache = newStrategyEvidenceMarketCache(),
): Promise<void> {
  const relevant = observations.filter((row) => strategyKeys.has(`${row.strategy_id}|${row.strategy_version}`))
  if (!relevant.length) return
  // The knowledge cutoff is fixed for one materialization, so a symbol's
  // cached revisions are complete for every later profile.
  const symbols = [...new Set(relevant.map((row) => row.symbol))].sort()
    .filter((symbol) => !marketCache.revisions.has(symbol))
  const revisionsBySymbol = marketCache.revisions
  for (const symbol of symbols) revisionsBySymbol.set(symbol, [])
  for (const symbolChunk of chunks(symbols, 75)) {
    const placeholders = symbolChunk.map(() => '?').join(',')
    const result = await marketDb.prepare(`
      SELECT stock_id, revenue_month, yoy, previous_comparison_pct,
             knowledge_time, payload_checksum
        FROM canonical_revenue_observations_v2
       WHERE stock_id IN (${placeholders}) AND knowledge_time<=?
       ORDER BY stock_id, revenue_month, knowledge_time
    `).bind(...symbolChunk, `${outcomeAsOfDate}T23:59:59.999Z`).all<RevenueRevisionObservation>()
    for (const row of result.results ?? []) {
      appendGroup(revisionsBySymbol, row.stock_id, row)
    }
  }
  const cache = new Map<string, ReturnType<typeof fundamentalRevisionPersistenceEvidenceAsOf>>()
  for (const row of relevant) {
    const key = `${row.symbol}|${row.signal_date}`
    if (!cache.has(key)) {
      cache.set(key, fundamentalRevisionPersistenceEvidenceAsOf(revisionsBySymbol.get(row.symbol) ?? [], row.signal_date))
    }
    const evidence = cache.get(key)
    row.fundamental_revision_persistence = evidence?.value ?? null
    row.fundamental_revision_persistence_mode = evidence?.mode ?? null
  }
}

export async function materializeStrategyEvidenceMetrics(
  env: Bindings,
  options: { outcomeAsOfDate: string; sourceMode?: 'authority_bridge' | 'learning_target'; publicationScope?: string },
): Promise<{
  profiles: number
  observations: number
  metric_rows: number
  ready_rows: number
  source: string
  snapshot_run_id: string
  payload_checksum: string
  summary: string
}> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(options.outcomeAsOfDate)) throw new Error('invalid_strategy_metric_outcome_as_of_date')
  const authorityDb = databaseForDataDomain(env, 'learning')
  const learningTargetDb = shadowDatabaseForDataDomain(env, 'learning')
  const db = learningTargetDb ?? authorityDb
  const targetJoinRequested = options.sourceMode === 'learning_target'
  if (targetJoinRequested && !learningTargetDb) {
    throw new Error('strategy_evidence_metric_learning_target_missing')
  }
  const sourceMode = options.sourceMode ?? 'authority_bridge'
  // Append-only reader revision: never reuse a v3-only receipt or backdate its
  // corrected values. The snapshot publisher retains the real publication time.
  const publicationScope = strategyMetricPublicationScope(options.publicationScope ?? `daily:${options.outcomeAsOfDate}`)
  const existing = await readMetricSnapshot(db, options.outcomeAsOfDate, STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION, sourceMode, publicationScope)
  if (existing) return existing
  const observationDb = targetJoinRequested ? learningTargetDb! : authorityDb
  const source = observationDb === db ? 'learning_target_join' : 'authoritative_cross_d1_bridge'
  const { specs: registrySpecs } = await listStrategySpecsForLearning(observationDb, {
    asOfDate: options.outcomeAsOfDate,
  })
  // trading:config.regimePolicy.strategySupportedRegimes owns the regime scope (same as the screener's L1 veto).
  const specs = applyRegimePolicyToSpecs(registrySpecs, await readRegimePolicy(env.KV))
  const profiles = listStrategyEvidenceProfiles(specs.filter((spec) => spec.status !== 'retired'), {
    availableOutcomeHorizonDays: [3, 5, 10],
  })
  const marketDb = databaseForDataDomain(env, 'market')
  const revisionMarketDb = shadowDatabaseForDataDomain(env, 'market') ?? marketDb
  const canonicalRunIds = await loadCanonicalScreenerRunIds(
    databaseForDataDomain(env, 'ops'),
    options.outcomeAsOfDate,
  )
  let observationCount = 0
  let readyRows = 0
  const receiptRows: StrategyEvidenceMetricRow[] = []

  if (observationDb === db) {
    // Bound the in-memory observation graph by one runtime profile. The full
    // joined cohort can exceed a Worker isolate's resource limit as history grows.
    const regimeProjections = await loadStrategyEvidenceRegimeProjections(db, canonicalRunIds)
    const marketCache = newStrategyEvidenceMarketCache()
    for (const profile of profiles) {
      const observations = await loadObservations(db, options.outcomeAsOfDate, canonicalRunIds, profile, regimeProjections)
      const profileKey = new Set([`${profile.strategy_id}|${profile.strategy_version}`])
      await attachMaximumAdverseExcursions(
        observations,
        marketDb,
        profile.required_metrics.includes('maximum_adverse_excursion') ? profileKey : new Set(),
        marketCache,
      )
      await attachFundamentalRevisionPersistence(
        observations,
        revisionMarketDb,
        profile.required_metrics.includes('fundamental_revision_persistence') ? profileKey : new Set(),
        options.outcomeAsOfDate,
        marketCache,
      )
      const rows = computeStrategyEvidenceMetricRows(
        profile,
        observations,
        options.outcomeAsOfDate,
      ).map((row) => ({
        ...row,
        evidence_json: JSON.stringify({
          ...JSON.parse(row.evidence_json) as Record<string, unknown>,
          materialization_source: source,
        }),
      }))
      receiptRows.push(...rows)
      observationCount += observations.length
      readyRows += rows.filter((row) => row.metric_status === 'ready').length
    }
  } else {
    const observations = await loadObservationsAcrossDatabases(
      observationDb,
      db,
      options.outcomeAsOfDate,
      canonicalRunIds,
    )
    await attachMaximumAdverseExcursions(
      observations,
      marketDb,
      new Set(profiles.filter((profile) => profile.required_metrics.includes('maximum_adverse_excursion'))
        .map((profile) => `${profile.strategy_id}|${profile.strategy_version}`)),
    )
    await attachFundamentalRevisionPersistence(
      observations,
      revisionMarketDb,
      new Set(profiles.filter((profile) => profile.required_metrics.includes('fundamental_revision_persistence'))
        .map((profile) => `${profile.strategy_id}|${profile.strategy_version}`)),
      options.outcomeAsOfDate,
    )
    const byStrategy = new Map<string, StrategyEvidenceObservation[]>()
    for (const row of observations) {
      const key = `${row.strategy_id}|${row.strategy_version}`
      appendGroup(byStrategy, key, row)
    }
    const rows = profiles.flatMap((profile) => computeStrategyEvidenceMetricRows(
      profile,
      byStrategy.get(`${profile.strategy_id}|${profile.strategy_version}`) ?? [],
      options.outcomeAsOfDate,
    )).map((row) => ({
      ...row,
      evidence_json: JSON.stringify({
        ...JSON.parse(row.evidence_json) as Record<string, unknown>,
        materialization_source: source,
      }),
    }))
    receiptRows.push(...rows)
    observationCount = observations.length
    readyRows = rows.filter((row) => row.metric_status === 'ready').length
  }

  const canonicalReceiptRows = [...receiptRows].sort((left, right) => (
    left.strategy_id.localeCompare(right.strategy_id)
    || left.strategy_version.localeCompare(right.strategy_version)
    || left.primary_horizon_days - right.primary_horizon_days
    || left.metric_name.localeCompare(right.metric_name)
  ))
  return publishMetricSnapshot(db, {
    date: options.outcomeAsOfDate, definition: STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
    mode: sourceMode, scope: publicationScope, source, profiles: profiles.length,
    observations: observationCount, readyRows, rows: canonicalReceiptRows,
  })
}

export async function backfillMissingStrategyEvidenceMetricSnapshots(
  env: Bindings,
  options: {
    knowledgeCutoffDate: string
    maxDates?: number
    sourceMode?: 'authority_bridge' | 'learning_target'
  },
): Promise<{
  processedDates: string[]
  materializedRows: number
  readyRows: number
  summary: string
}> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(options.knowledgeCutoffDate)) {
    throw new Error('invalid_strategy_metric_backfill_cutoff')
  }
  const maxDates = Math.max(0, Math.min(8, Math.floor(options.maxDates ?? 2)))
  if (maxDates === 0) {
    return { processedDates: [], materializedRows: 0, readyRows: 0, summary: 'strategy_evidence_metric_backfill processed=0' }
  }
  const db = options.sourceMode === 'learning_target'
    ? (shadowDatabaseForDataDomain(env, 'learning') ?? databaseForDataDomain(env, 'learning'))
    : databaseForDataDomain(env, 'learning')
  const sourceMode = options.sourceMode ?? 'authority_bridge'
  // The dates strategy_evidence_observations_v1 would return, without its plan:
  // through the VIEW the planner scanned the whole matrix every night. A loose
  // index scan walks each horizon's distinct outcome dates on
  // idx_canonical_selection_outcomes_v1_known, and only dates without a
  // snapshot probe the matrix for an evaluable hit by primary-key prefix.
  const candidates = await db.prepare(`
    WITH RECURSIVE horizons(horizon_days) AS (
      VALUES ${STRATEGY_EVIDENCE_HORIZON_DAYS.map((horizon) => `(${horizon})`).join(',')}
    ), outcome_dates(horizon_days, outcome_known_date) AS (
      SELECT h.horizon_days, (
        SELECT MIN(o.outcome_known_date) FROM canonical_selection_outcomes_v1 o
         WHERE o.horizon_days=h.horizon_days
      ) FROM horizons h
      UNION ALL
      SELECT d.horizon_days, (
        SELECT MIN(o.outcome_known_date) FROM canonical_selection_outcomes_v1 o
         WHERE o.horizon_days=d.horizon_days AND o.outcome_known_date>d.outcome_known_date
      ) FROM outcome_dates d
       WHERE d.outcome_known_date < ?
    )
    SELECT DISTINCT d.outcome_known_date
      FROM outcome_dates d
     WHERE d.outcome_known_date < ?
       AND NOT EXISTS (
         SELECT 1 FROM strategy_evidence_metric_snapshot_runs_v2 r
          WHERE r.outcome_as_of_date=d.outcome_known_date
            AND r.status='ready'
            AND r.definition_version='strategy-evidence-metrics-v4'
            AND r.source_mode=?
            AND r.publication_scope LIKE ?
       )
       AND EXISTS (
         SELECT 1 FROM canonical_selection_outcomes_v1 o
           JOIN strategy_label_matrix_v4 m
             ON m.signal_date=o.signal_date AND m.symbol=o.symbol AND m.producer_run_id=o.producer_run_id
          WHERE o.horizon_days=d.horizon_days AND o.outcome_known_date=d.outcome_known_date
            AND m.strategy_hit=1 AND m.evaluable=1
       )
     ORDER BY d.outcome_known_date
     LIMIT ?
  `).bind(
    options.knowledgeCutoffDate,
    options.knowledgeCutoffDate,
    sourceMode,
    `%:reader:${STRATEGY_METRIC_READER_REVISION}`,
    maxDates,
  ).all<{ outcome_known_date: string }>()
  const processedDates: string[] = []
  let materializedRows = 0
  let readyRows = 0
  for (const row of candidates.results ?? []) {
    const result = await materializeStrategyEvidenceMetrics(env, {
      outcomeAsOfDate: row.outcome_known_date,
      sourceMode: options.sourceMode,
    })
    processedDates.push(row.outcome_known_date)
    materializedRows += result.metric_rows
    readyRows += result.ready_rows
  }
  return {
    processedDates,
    materializedRows,
    readyRows,
    summary: `strategy_evidence_metric_backfill processed=${processedDates.length} dates=${processedDates.join(',') || 'none'} rows=${materializedRows} ready=${readyRows}`,
  }
}

// ── Card #954 (P1 learning Batch 2): PG-native SQL & concurrency locks (additive; D1 unchanged) ──

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

// SPEC concurrency lock: serializes strategy_evidence_metrics_v1 cross-table EXISTS guard
// against concurrent snapshot run writes on the same snapshot_run_id.
export const STRATEGY_EVIDENCE_METRICS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const STRATEGY_EVIDENCE_METRICS_LOCK_SNAPSHOT_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_evidence_metric_snapshot:' || $1::text, 0))"

function numberPlaceholders(sqlFragment: string, startIndex: number): { sql: string; nextIndex: number } {
  let idx = startIndex
  const sql = sqlFragment.replace(/\?/g, () => `$${idx++}`)
  return { sql, nextIndex: idx }
}

export function strategyEvidenceRegimeProjectionPgSql(alphaContextExpression: string): string {
  const valid = `sv_compat.json_valid(${alphaContextExpression})`
  const jb = `(${alphaContextExpression})::jsonb`
  const pitExpr = `CASE WHEN NOT ${valid} THEN NULL WHEN jsonb_typeof(${jb} #> '{market_regime_context,point_in_time}') = 'boolean' THEN to_jsonb(CASE WHEN (${jb} #>> '{market_regime_context,point_in_time}')::boolean THEN 1 ELSE 0 END) ELSE (${jb} #> '{market_regime_context,point_in_time}') END`
  const bucketExpr = `CASE WHEN ${valid} THEN (${jb} #> '{market_regime_context,regime_bucket}') ELSE NULL END`
  const nestedSurfaceExpr = `CASE WHEN ${valid} THEN (${jb} #> '{market_regime_context,regime_surface}') ELSE NULL END`
  const regimeExpr = `CASE WHEN ${valid} THEN (${jb} #> '{regime}') ELSE NULL END`
  const topSurfaceExpr = `CASE WHEN ${valid} THEN (${jb} #> '{regime_surface}') ELSE NULL END`
  return `json_build_object(
    'market_regime_context', json_build_object(
      'point_in_time', ${pitExpr},
      'regime_bucket', ${bucketExpr},
      'regime_surface', ${nestedSurfaceExpr}
    ),
    'regime', ${regimeExpr},
    'regime_surface', ${topSurfaceExpr}
  )::text`
}

export const STRATEGY_EVIDENCE_CANONICAL_SCREENER_HEADS_PG_SQL = `
SELECT logical_run_key, run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key ~ sv_compat.glob_to_regex('screener:????-??-??:TW:production:market_screener')
   AND substr(logical_run_key, 10, 10) <= $1
 ORDER BY logical_run_key ASC
`.trim()

export const STRATEGY_EVIDENCE_REGIME_PROJECTIONS_PG_SQL = `
SELECT snapshot_date, symbol, ${strategyEvidenceRegimeProjectionPgSql('alpha_context')} AS alpha_context
  FROM (
    SELECT snapshot_date, symbol, alpha_context,
           ROW_NUMBER() OVER (
             PARTITION BY snapshot_date, symbol ORDER BY generated_at DESC, legacy_rowid ASC
           ) AS recency
      FROM learning.allocator_ev_feature_snapshots
     WHERE snapshot_date >= $1 AND snapshot_date <= $2
  ) ranked
 WHERE recency = 1
`.trim()

export const STRATEGY_EVIDENCE_OUTCOMES_PAGE_PG_SQL = `
SELECT legacy_rowid AS source_row_id, signal_date, symbol, producer_run_id,
       horizon_days, outcome_known_date, entry_date, exit_date,
       absolute_return_net, benchmark_return_net, residual_return_net, cross_section_rank
  FROM learning.canonical_selection_outcomes_v1
 WHERE outcome_known_date <= $1
   AND legacy_rowid > $2
 ORDER BY legacy_rowid ASC
 LIMIT 2000
`.trim()

export const STRATEGY_EVIDENCE_MATRIX_PAGE_PG_SQL = (() => {
  const compat = numberPlaceholders(FORMAL_MATRIX_COMPATIBILITY.sql, 2)
  return `
SELECT m.legacy_rowid AS source_row_id, m.signal_date, m.symbol, m.producer_run_id,
       m.strategy_id, m.strategy_version, m.strategy_status, m.alpha_bucket,
       m.affinity, m.affinity_version, m.affinity_evidence_count,
       m.challenger_affinity, m.challenger_affinity_version, m.position_weight, m.overlap
  FROM learning.strategy_label_matrix_v4 m
  JOIN learning.selection_reference_snapshots_v1 r
    ON r.signal_date = m.signal_date AND r.symbol = m.symbol AND r.producer_run_id = m.producer_run_id
  JOIN learning.strategy_label_matrix_runs_v4 mr
    ON mr.producer_run_id = m.producer_run_id
 WHERE m.strategy_hit = 1 AND m.evaluable = 1 AND m.legacy_rowid > $1
   AND ${compat.sql}
   AND r.feature_contract_version = m.reference_contract_version
   AND r.strategy_matrix_status = 'ready'
   AND r.strategy_labeler_version = m.labeler_version
   AND r.strategy_registry_checksum = m.strategy_registry_checksum
   AND mr.status = 'ready'
   AND mr.expected_cell_count > 0
   AND mr.persisted_cell_count = mr.expected_cell_count
   AND mr.labeler_version = m.labeler_version
   AND mr.strategy_registry_checksum = m.strategy_registry_checksum
   AND mr.reference_contract_version = m.reference_contract_version
 ORDER BY m.legacy_rowid ASC
 LIMIT 2000
`.trim()
})()

export function buildStrategyEvidenceObservationsPgSql(hasProfile = false): string {
  let idx = 1
  const profilePredicate = hasProfile
    ? `AND m.strategy_id = $${idx++} AND m.strategy_version = $${idx++}`
    : ''
  const pOutcomeAsOf = `$${idx++}`
  const compat = numberPlaceholders(FORMAL_MATRIX_COMPATIBILITY.sql, idx)
  idx = compat.nextIndex
  const pRowIdGe = `$${idx++}`
  const pRowIdGt = `$${idx++}`
  const pRowIdEq = `$${idx++}`
  const pHorizonGt = `$${idx++}`
  return `
SELECT m.legacy_rowid AS matrix_row_id, m.signal_date, m.symbol, m.producer_run_id,
       m.strategy_id, m.strategy_version, m.strategy_status, m.alpha_bucket,
       m.affinity, m.affinity_version, m.affinity_evidence_count,
       CASE
         WHEN m.challenger_affinity_version = '${FORMAL_CONTINUOUS_AFFINITY_VERSION}'
          AND m.affinity_evidence_count > 0
         THEN m.challenger_affinity
         ELSE NULL
       END AS challenger_affinity,
       CASE
         WHEN m.challenger_affinity_version = '${FORMAL_CONTINUOUS_AFFINITY_VERSION}'
          AND m.affinity_evidence_count > 0
         THEN m.challenger_affinity_version
         ELSE NULL
       END AS challenger_affinity_version,
       m.position_weight, m.overlap,
       o.horizon_days, o.outcome_known_date, o.entry_date, o.exit_date,
       o.absolute_return_net, o.benchmark_return_net, o.residual_return_net, o.cross_section_rank
  FROM learning.strategy_label_matrix_v4 m
  JOIN learning.canonical_selection_outcomes_v1 o
    ON o.signal_date = m.signal_date AND o.symbol = m.symbol AND o.producer_run_id = m.producer_run_id
 WHERE m.strategy_hit = 1 AND m.evaluable = 1
   ${profilePredicate}
   AND o.outcome_known_date <= ${pOutcomeAsOf}
   AND EXISTS (
     SELECT 1
       FROM learning.selection_reference_snapshots_v1 r
      WHERE r.signal_date = m.signal_date AND r.symbol = m.symbol AND r.producer_run_id = m.producer_run_id
        AND r.strategy_matrix_status = 'ready'
        AND EXISTS (
          SELECT 1 FROM learning.strategy_label_matrix_runs_v4 mr
           WHERE mr.producer_run_id = m.producer_run_id
             AND ${compat.sql}
             AND mr.status = 'ready'
             AND mr.expected_cell_count > 0
             AND mr.persisted_cell_count = mr.expected_cell_count
             AND mr.labeler_version = r.strategy_labeler_version
             AND mr.strategy_registry_checksum = r.strategy_registry_checksum
             AND mr.reference_contract_version = r.feature_contract_version
        )
   )
   AND m.legacy_rowid >= ${pRowIdGe}
   AND (m.legacy_rowid > ${pRowIdGt} OR (m.legacy_rowid = ${pRowIdEq} AND o.horizon_days > ${pHorizonGt}))
 ORDER BY m.legacy_rowid ASC, o.horizon_days ASC
 LIMIT 5000
`.trim()
}

export const STRATEGY_EVIDENCE_METRICS_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_evidence_metrics_v1 (
  strategy_id, strategy_version, strategy_status, alpha_bucket,
  primary_horizon_days, metric_name, metric_value, metric_status,
  sample_count, mature_dates, date_start, date_end, outcome_as_of_date,
  definition_version, evidence_json, updated_at
)
SELECT $1::text, $2::text, $3::text, $4::text, $5::bigint, $6::text,
       $7::double precision, $8::text, $9::bigint, $10::bigint, $11::text,
       $12::text, $13::text, $14::text, $15::text, ${PG_NOW_UTC_EXPR}
 WHERE EXISTS (
   SELECT 1 FROM learning.strategy_evidence_metric_snapshot_runs_v1
    WHERE snapshot_run_id = $16 AND payload_checksum = $17
 )
ON CONFLICT (strategy_id, strategy_version, primary_horizon_days, metric_name, outcome_as_of_date) DO UPDATE SET
  strategy_status = EXCLUDED.strategy_status,
  alpha_bucket = EXCLUDED.alpha_bucket,
  metric_value = EXCLUDED.metric_value,
  metric_status = EXCLUDED.metric_status,
  sample_count = EXCLUDED.sample_count,
  mature_dates = EXCLUDED.mature_dates,
  date_start = EXCLUDED.date_start,
  date_end = EXCLUDED.date_end,
  outcome_as_of_date = EXCLUDED.outcome_as_of_date,
  definition_version = EXCLUDED.definition_version,
  evidence_json = EXCLUDED.evidence_json,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()

export function buildStrategyEvidenceMaePricesPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_evidence_mae_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT stock_id AS symbol, date, adj_open, adj_low
  FROM market.canonical_market_daily
 WHERE stock_id IN (${placeholders})
   AND source = 'finlab.price'
   AND date >= $${symbolCount + 1}
   AND date <= $${symbolCount + 2}
 ORDER BY stock_id ASC, date ASC
`.trim()
}

export function buildStrategyEvidenceRevenueRevisionsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_evidence_revenue_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT stock_id, revenue_month, yoy, previous_comparison_pct,
       knowledge_time, payload_checksum
  FROM market.canonical_revenue_observations_v2
 WHERE stock_id IN (${placeholders})
   AND knowledge_time <= $${symbolCount + 1}
 ORDER BY stock_id ASC, revenue_month ASC, knowledge_time ASC
`.trim()
}

// Direct PG16 translation of the recursive loose-index-scan CTE so large outcome tables
// stay index-driven (avoiding Seq Scan on learning.canonical_selection_outcomes_v1).
export const STRATEGY_EVIDENCE_BACKFILL_CANDIDATE_DATES_PG_SQL = `
WITH RECURSIVE horizons(horizon_days) AS (
  VALUES ${STRATEGY_EVIDENCE_HORIZON_DAYS.map((d) => `(${d})`).join(', ')}
), outcome_dates(horizon_days, outcome_known_date) AS (
  SELECT h.horizon_days, (
    SELECT MIN(o.outcome_known_date)
      FROM learning.canonical_selection_outcomes_v1 o
     WHERE o.horizon_days = h.horizon_days
  )
    FROM horizons h
  UNION ALL
  SELECT d.horizon_days, (
    SELECT MIN(o.outcome_known_date)
      FROM learning.canonical_selection_outcomes_v1 o
     WHERE o.horizon_days = d.horizon_days
       AND o.outcome_known_date > d.outcome_known_date
  )
    FROM outcome_dates d
   WHERE d.outcome_known_date < $1
)
SELECT DISTINCT d.outcome_known_date
  FROM outcome_dates d
 WHERE d.outcome_known_date < $2
   AND NOT EXISTS (
     SELECT 1 FROM learning.strategy_evidence_metric_snapshot_runs_v2 r
      WHERE r.outcome_as_of_date = d.outcome_known_date
        AND r.status = 'ready'
        AND r.definition_version = 'strategy-evidence-metrics-v4'
        AND r.source_mode = $3
        AND r.publication_scope LIKE $4
   )
   AND EXISTS (
     SELECT 1 FROM learning.canonical_selection_outcomes_v1 o
       JOIN learning.strategy_label_matrix_v4 m
         ON m.signal_date = o.signal_date
        AND m.symbol = o.symbol
        AND m.producer_run_id = o.producer_run_id
      WHERE o.horizon_days = d.horizon_days
        AND o.outcome_known_date = d.outcome_known_date
        AND m.strategy_hit = 1
        AND m.evaluable = 1
   )
 ORDER BY d.outcome_known_date ASC
 LIMIT $5
`.trim()
