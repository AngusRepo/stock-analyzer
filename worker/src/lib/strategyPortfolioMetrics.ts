import type { StrategyPortfolioMetrics } from './multiStrategyPleRouter'
import type { StrategyEvidenceMode } from './strategySpec'
import {
  DomainRoutingConfigError,
  PgExecutionError,
  PgTransportUnavailableError,
  routedQueryAll,
  type DualSqlSpec,
  type FlowRoutingContext,
} from './pgNativeRouting'

export const STRATEGY_PORTFOLIO_BACKTEST_SQL: DualSqlSpec = {
  id: 'research.strategy_portfolio.backtest_overrides',
  d1Sql: `
        SELECT run_date, strategy, timerange, total_trades, win_rate,
               sharpe, sortino, calmar, max_drawdown, cagr,
               profit_factor, expectancy, raw_results, created_at
          FROM backtest_results
         WHERE total_trades > 0
           AND run_date <= ?
         ORDER BY run_date DESC, created_at DESC
         LIMIT ?
      `,
  pgSql:
    'SELECT run_date, strategy, timerange, total_trades, win_rate, ' +
    'sharpe, sortino, calmar, max_drawdown, cagr, ' +
    'profit_factor, expectancy, raw_results, created_at ' +
    'FROM research.backtest_results ' +
    'WHERE total_trades > 0 AND run_date <= $1 ' +
    'ORDER BY run_date DESC, created_at DESC NULLS LAST LIMIT $2',
}

export const STRATEGY_PORTFOLIO_METRICS_SOURCE_VERSION = 'strategy-portfolio-metrics-v2'

export type StrategyPortfolioMetricOverrides = Record<string, Partial<StrategyPortfolioMetrics>>

export interface StrategySimilarityGraphEvidence {
  version: 'strategy-similarity-graph-v1'
  evidence_only: true
  status?: string
  method:
    | 'connected_components_jaccard_overlap'
    | 'networkx_connected_components_jaccard_overlap'
    | 'networkx_connected_components_oof_residual_correlation'
    | 'not_computed'
  source?: 'modal_python' | 'missing'
  schema_version?: string
  algorithm_owner?: string
  graph_algorithm?: string
  medoid_algorithm?: string
  medoid_scope?: string
  kmedoids_pam_preflight_status?: string
  global_k_hardcoded?: boolean
  production_selector?: boolean
  blocked_reason?: string
  degraded_reason?: string
  strategy_count: number
  edge_count: number
  component_count: number
  effective_strategy_count: number
  edge_threshold: number
  edge_threshold_source: 'config_explicit' | 'adaptive_quantile' | 'adaptive_empty'
  eligible_oof_pair_count?: number
  paired_date_max?: number
  oof_max_date?: string | null
  strategy_cluster_id: Record<string, string>
  strategy_cluster_size: Record<string, number>
  strategy_cluster_crowding_score: Record<string, number>
  strategy_cluster_uniqueness_score: Record<string, number>
  medoid_strategy_by_cluster?: Record<string, string | null>
}

export interface StrategyRewardLedgerMetricRow {
  strategy_id: string
  strategy_version: string
  strategy_status: string
  alpha_bucket: string
  horizon_days: number
  samples: number
  hit_rate: number | null
  avg_return_pct: number | null
  reward_sum: number | null
  max_drawdown_pct: number | null
  coverage: number | null
  market_segment: string | null
  regime: string | null
  evidence_json: string | null
  updated_at: string | null
}

export interface StrategyDecisionLogMetricRow {
  date: string
  symbol: string
  strategy_id: string
  alpha_bucket: string
  match_score: number | null
}

export interface StrategyBacktestResultMetricRow {
  run_date: string
  strategy: string
  timerange: string | null
  total_trades: number | null
  win_rate: number | null
  sharpe: number | null
  sortino: number | null
  calmar: number | null
  max_drawdown: number | null
  cagr: number | null
  profit_factor: number | null
  expectancy: number | null
  raw_results: string | null
  created_at: string | null
}

export interface StrategyPortfolioMetricLoadResult {
  version: typeof STRATEGY_PORTFOLIO_METRICS_SOURCE_VERSION
  source: 'strategy_reward_ledger+strategy_decision_log+backtest_results'
  status: 'loaded' | 'empty' | 'unavailable'
  metrics: StrategyPortfolioMetricOverrides
  telemetry: {
    source: 'strategy_reward_ledger+strategy_decision_log+backtest_results'
    status: 'loaded' | 'empty' | 'unavailable'
    row_count: number
    reward_ledger_row_count: number
    decision_log_row_count: number
    backtest_result_row_count: number
    metric_count: number
    live_metric_count: number
    performance_metric_count: number
    structural_metric_count: number
    known_strategy_count: number
    missing_metric_count: number
    metric_status_counts: Record<string, number>
    decision_overlap_metric_count: number
    backtest_metric_count: number
    regime: string | null
    market_segment: string
    evidence_mode: StrategyEvidenceMode
    error?: string
  }
}

export interface LoadStrategyPortfolioMetricOptions {
  regime?: string | null
  marketSegment?: string | null
  minSamples?: number
  limit?: number
  decisionLookbackDays?: number
  decisionLimit?: number
  asOfDate?: string
  backtestLimit?: number
  knownStrategyIds?: string[]
  evidenceMode?: StrategyEvidenceMode
  routing?: FlowRoutingContext
}

function cleanText(value: unknown): string {
  return String(value ?? '').trim()
}

function finiteNumber(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value))
}

function round4(value: number): number {
  return Math.round(value * 10000) / 10000
}

function parseRecord(raw: unknown): Record<string, unknown> {
  if (!raw) return {}
  if (typeof raw === 'object' && !Array.isArray(raw)) return raw as Record<string, unknown>
  if (typeof raw !== 'string') return {}
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, unknown>
      : {}
  } catch {
    return {}
  }
}

function firstNumber(record: Record<string, unknown>, keys: string[]): number | null {
  for (const key of keys) {
    const value = finiteNumber(record[key])
    if (value != null) return value
  }
  return null
}

function immutableStrategyMetricLineage(record: Record<string, unknown>): Record<string, unknown> | null {
  const lineage = nestedRecord(record, 'strategy_performance_metric_lineage')
  const artifactId = cleanText(lineage.artifact_id)
  const asOfDate = cleanText(lineage.as_of_date)
  const checksum = cleanText(lineage.payload_checksum).toLowerCase()
  return lineage.metric_contract_version === 'strategy-performance-metrics-v2'
    && lineage.pit_fenced === true
    && Boolean(artifactId)
    && /^\d{4}-\d{2}-\d{2}$/.test(asOfDate)
    && /^[a-f0-9]{64}$/.test(checksum)
    ? lineage
    : null
}

function numberRecord(raw: unknown, defaultValue = 0): Record<string, number> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return Object.fromEntries(
    Object.entries(raw as Record<string, unknown>)
      .map(([key, value]) => [cleanText(key), finiteNumber(value) ?? defaultValue] as const)
      .filter(([key]) => Boolean(key)),
  )
}

function stringRecord(raw: unknown): Record<string, string> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return Object.fromEntries(
    Object.entries(raw as Record<string, unknown>)
      .map(([key, value]) => [cleanText(key), cleanText(value)] as const)
      .filter(([key, value]) => Boolean(key) && Boolean(value)),
  )
}

function nullableStringRecord(raw: unknown): Record<string, string | null> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return Object.fromEntries(
    Object.entries(raw as Record<string, unknown>)
      .map(([key, value]) => [cleanText(key), value == null ? null : cleanText(value)] as const)
      .filter(([key]) => Boolean(key)),
  )
}

function clusterSizesFromComponents(raw: unknown, strategyClusterId: Record<string, string>): Record<string, number> {
  const clusterSizes: Record<string, number> = {}
  if (Array.isArray(raw)) {
    for (const item of raw) {
      if (!item || typeof item !== 'object' || Array.isArray(item)) continue
      const record = item as Record<string, unknown>
      const clusterId = cleanText(record.cluster_id)
      const size = Math.max(0, Math.round(finiteNumber(record.cluster_size) ?? 0))
      if (clusterId && size > 0) clusterSizes[clusterId] = size
    }
  }
  return Object.fromEntries(
    Object.entries(strategyClusterId)
      .map(([strategyId, clusterId]) => [strategyId, clusterSizes[clusterId] ?? 1] as const),
  )
}

export function modalStrategySimilarityBlockedReason(raw: unknown): string | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
  const record = raw as Record<string, unknown>
  const reason = cleanText(record.blocked_reason)
  if (cleanText(record.source) !== 'modal_python') return null
  if (cleanText(record.algorithm_owner) !== 'ml-service-modal-python') return null
  if (cleanText(record.status) !== 'blocked') return null
  if (cleanText(record.method) !== 'networkx_connected_components_oof_residual_correlation') return null
  if (cleanText(record.input_scope) !== 'mature_oof_residual_returns_with_same_day_overlap_diagnostic') return null
  if (cleanText(record.medoid_algorithm) !== "sklearn_extra.cluster.KMedoids(method='pam')") return null
  if (record.global_k_hardcoded !== false) return null
  if (record.production_selector !== false) return null
  if (record.self_implemented_algorithm !== false) return null
  if (!reason) return null
  if ((finiteNumber(record.eligible_oof_pair_count) ?? -1) !== 0) return null
  const strategyClusterId = stringRecord(record.strategy_cluster_id)
  const strategyCount = Math.max(0, Math.round(finiteNumber(record.strategy_count) ?? 0))
  if (!strategyCount || Object.keys(strategyClusterId).length !== strategyCount) return null
  return reason
}

export function coerceModalStrategySimilarityGraphEvidence(raw: unknown): StrategySimilarityGraphEvidence | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
  const record = raw as Record<string, unknown>
  const preflight = record.kmedoids_pam_preflight && typeof record.kmedoids_pam_preflight === 'object' && !Array.isArray(record.kmedoids_pam_preflight)
    ? record.kmedoids_pam_preflight as Record<string, unknown>
    : {}
  if (cleanText(record.source) !== 'modal_python') return null
  if (cleanText(record.algorithm_owner) !== 'ml-service-modal-python') return null
  if (cleanText(record.status) !== 'computed') return null
  if (cleanText(record.method) !== 'networkx_connected_components_oof_residual_correlation') return null
  if (cleanText(record.input_scope) !== 'mature_oof_residual_returns_with_same_day_overlap_diagnostic') return null
  if ((finiteNumber(record.eligible_oof_pair_count) ?? 0) <= 0) return null
  if (cleanText(record.medoid_algorithm) !== "sklearn_extra.cluster.KMedoids(method='pam')") return null
  if (cleanText(record.kmedoids_pam_preflight_status) !== 'pass') return null
  if (cleanText(preflight.status) !== 'pass') return null
  if (record.global_k_hardcoded !== false) return null
  if (record.production_selector !== false) return null
  if (record.self_implemented_algorithm !== false) return null
  const strategyClusterId = stringRecord(record.strategy_cluster_id)
  const strategyCount = Math.max(0, Math.round(finiteNumber(record.strategy_count) ?? Object.keys(strategyClusterId).length))
  if (!strategyCount || !Object.keys(strategyClusterId).length) return null

  const rawSize = numberRecord(record.strategy_cluster_size, 1)
  const strategyClusterSize = Object.keys(rawSize).length
    ? rawSize
    : clusterSizesFromComponents(record.components, strategyClusterId)
  const source = 'modal_python'
  const methodText = cleanText(record.method)
  const method: StrategySimilarityGraphEvidence['method'] =
    methodText === 'networkx_connected_components_oof_residual_correlation'
      ? 'networkx_connected_components_oof_residual_correlation'
      : methodText === 'networkx_connected_components_jaccard_overlap'
        ? 'networkx_connected_components_jaccard_overlap'
        : 'connected_components_jaccard_overlap'
  const edgeThresholdSource = cleanText(record.edge_threshold_source)
  return {
    version: 'strategy-similarity-graph-v1',
    evidence_only: true,
    status: cleanText(record.status) || undefined,
    method,
    source,
    schema_version: cleanText(record.schema_version) || undefined,
    algorithm_owner: cleanText(record.algorithm_owner) || undefined,
    graph_algorithm: cleanText(record.graph_algorithm) || undefined,
    medoid_algorithm: cleanText(record.medoid_algorithm) || undefined,
    medoid_scope: cleanText(record.medoid_scope) || undefined,
    kmedoids_pam_preflight_status: cleanText(record.kmedoids_pam_preflight_status) || undefined,
    global_k_hardcoded: false,
    production_selector: false,
    strategy_count: strategyCount,
    edge_count: Math.max(0, Math.round(finiteNumber(record.edge_count) ?? 0)),
    component_count: Math.max(0, Math.round(finiteNumber(record.component_count) ?? 0)),
    effective_strategy_count: round4(finiteNumber(record.effective_strategy_count) ?? strategyCount),
    edge_threshold: round4(finiteNumber(record.edge_threshold) ?? 1),
    edge_threshold_source: edgeThresholdSource === 'config_explicit' || edgeThresholdSource === 'adaptive_quantile'
      ? edgeThresholdSource
      : 'adaptive_empty',
    eligible_oof_pair_count: Math.max(0, Math.round(finiteNumber(record.eligible_oof_pair_count) ?? 0)),
    paired_date_max: Math.max(0, Math.round(finiteNumber(record.paired_date_max) ?? 0)),
    oof_max_date: cleanText(record.oof_max_date) || null,
    strategy_cluster_id: strategyClusterId,
    strategy_cluster_size: strategyClusterSize,
    strategy_cluster_crowding_score: numberRecord(record.strategy_cluster_crowding_score, 0),
    strategy_cluster_uniqueness_score: numberRecord(record.strategy_cluster_uniqueness_score, 1),
    medoid_strategy_by_cluster: nullableStringRecord(record.medoid_strategy_by_cluster),
  }
}

function collectStringValues(raw: unknown): string[] {
  if (raw == null) return []
  if (Array.isArray(raw)) return raw.flatMap(collectStringValues)
  const text = cleanText(raw)
  return text ? [text] : []
}

function nestedRecord(record: Record<string, unknown>, key: string): Record<string, unknown> {
  const raw = record[key]
  return raw && typeof raw === 'object' && !Array.isArray(raw)
    ? raw as Record<string, unknown>
    : {}
}

function standardDeviation(values: number[]): number {
  if (values.length < 2) return 0
  const mean = values.reduce((sum, value) => sum + value, 0) / values.length
  const variance = values.reduce((sum, value) => sum + (value - mean) ** 2, 0) / (values.length - 1)
  return Math.sqrt(Math.max(0, variance))
}

function pearsonCorrelation(a: number[], b: number[]): number | null {
  const n = Math.min(a.length, b.length)
  if (n < 3) return null
  const left = a.slice(0, n)
  const right = b.slice(0, n)
  const leftStd = standardDeviation(left)
  const rightStd = standardDeviation(right)
  if (leftStd <= 0 || rightStd <= 0) return null
  const leftMean = left.reduce((sum, value) => sum + value, 0) / n
  const rightMean = right.reduce((sum, value) => sum + value, 0) / n
  const covariance = left.reduce((sum, value, index) => sum + (value - leftMean) * (right[index] - rightMean), 0) / (n - 1)
  return covariance / (leftStd * rightStd)
}

function parseNumberArray(raw: unknown): number[] {
  if (!Array.isArray(raw)) return []
  return raw.map(finiteNumber).filter((value): value is number => value != null)
}

function extractStrategyPartitionReturns(raw: Record<string, unknown>): Record<string, number[]> {
  const candidates = raw.strategy_returns_by_partition ?? raw.candidate_partition_returns
  if (candidates && typeof candidates === 'object' && !Array.isArray(candidates)) {
    return Object.fromEntries(
      Object.entries(candidates as Record<string, unknown>)
        .map(([name, values]) => [cleanText(name), parseNumberArray(values)] as const)
        .filter(([name, values]) => Boolean(name) && values.length > 0),
    )
  }
  if (Array.isArray(candidates)) {
    const out: Record<string, number[]> = {}
    for (const item of candidates) {
      if (!item || typeof item !== 'object' || Array.isArray(item)) continue
      const record = item as Record<string, unknown>
      const name = cleanText(record.name ?? record.strategy ?? record.strategy_id ?? record.trial_id)
      const values = parseNumberArray(record.partition_returns ?? record.returns)
      if (name && values.length) out[name] = values
    }
    return out
  }
  return {}
}

function globalBacktestStrategyName(value: string): boolean {
  const normalized = value.toLowerCase()
  return !normalized
    || normalized === 'backtest'
    || normalized === 'paper'
    || normalized === 'weekly'
    || normalized === 'weekly_backtest'
    || normalized.startsWith('replay_mode_')
    || normalized.startsWith('freqtrade')
}

function emptyResult(
  status: 'empty' | 'unavailable',
  options: LoadStrategyPortfolioMetricOptions,
  error?: string,
): StrategyPortfolioMetricLoadResult {
  const marketSegment = cleanText(options.marketSegment) || 'all'
  const regime = cleanText(options.regime) || null
  return {
    version: STRATEGY_PORTFOLIO_METRICS_SOURCE_VERSION,
    source: 'strategy_reward_ledger+strategy_decision_log+backtest_results',
    status,
    metrics: {},
    telemetry: {
      source: 'strategy_reward_ledger+strategy_decision_log+backtest_results',
      status,
      row_count: 0,
      reward_ledger_row_count: 0,
      decision_log_row_count: 0,
      backtest_result_row_count: 0,
      metric_count: 0,
      live_metric_count: 0,
      performance_metric_count: 0,
      structural_metric_count: 0,
      known_strategy_count: options.knownStrategyIds?.length ?? 0,
      missing_metric_count: options.knownStrategyIds?.length ?? 0,
      metric_status_counts: options.knownStrategyIds?.length ? { no_evidence: options.knownStrategyIds.length } : {},
      decision_overlap_metric_count: 0,
      backtest_metric_count: 0,
      regime,
      market_segment: marketSegment,
      evidence_mode: options.evidenceMode ?? 'historical_replay',
      ...(error ? { error: error.slice(0, 180) } : {}),
    },
  }
}

function scoreRowForPreference(row: StrategyRewardLedgerMetricRow, options: LoadStrategyPortfolioMetricOptions): number {
  const regime = cleanText(options.regime).toLowerCase()
  const marketSegment = cleanText(options.marketSegment).toLowerCase() || 'all'
  const rowRegime = cleanText(row.regime).toLowerCase() || 'all'
  const rowSegment = cleanText(row.market_segment).toLowerCase() || 'all'
  const regimeScore = !regime || rowRegime === regime ? 40 : rowRegime === 'all' ? 20 : 0
  const segmentScore = rowSegment === marketSegment ? 20 : rowSegment === 'all' ? 10 : 0
  const sampleScore = Math.min(20, Math.log10(Math.max(1, Number(row.samples ?? 0))) * 10)
  const horizonScore = Math.max(0, 10 - Math.abs(Number(row.horizon_days ?? 5) - 5))
  return regimeScore + segmentScore + sampleScore + horizonScore
}

function latestTimestamp(row: StrategyRewardLedgerMetricRow): number {
  const parsed = Date.parse(cleanText(row.updated_at))
  return Number.isFinite(parsed) ? parsed : 0
}

function bestRewardRow(
  rows: StrategyRewardLedgerMetricRow[],
  options: LoadStrategyPortfolioMetricOptions,
): StrategyRewardLedgerMetricRow | null {
  return [...rows].sort((left, right) => {
    const recency = latestTimestamp(right) - latestTimestamp(left)
    if (recency !== 0) return recency
    const preference = scoreRowForPreference(right, options) - scoreRowForPreference(left, options)
    if (preference !== 0) return preference
    return Number(right.samples ?? 0) - Number(left.samples ?? 0)
  })[0] ?? null
}

function aggregateMarketSegmentRows(
  rows: StrategyRewardLedgerMetricRow[],
  options: LoadStrategyPortfolioMetricOptions,
): StrategyRewardLedgerMetricRow | null {
  if (!rows.length) return null
  const bestBySegment = new Map<string, StrategyRewardLedgerMetricRow>()
  for (const row of rows) {
    const segment = cleanText(row.market_segment).toLowerCase() || 'unknown'
    const existing = bestBySegment.get(segment)
    const preferred = bestRewardRow(existing ? [existing, row] : [row], options)
    if (preferred) bestBySegment.set(segment, preferred)
  }
  const selected = [...bestBySegment.values()]
  const totalSamples = selected.reduce((sum, row) => sum + Math.max(0, Number(row.samples ?? 0)), 0)
  if (totalSamples <= 0) return null
  const weighted = (read: (row: StrategyRewardLedgerMetricRow) => number | null, fallback: number): number => {
    let numerator = 0
    let denominator = 0
    for (const row of selected) {
      const value = read(row)
      const samples = Math.max(0, Number(row.samples ?? 0))
      if (value == null || samples <= 0) continue
      numerator += value * samples
      denominator += samples
    }
    return denominator > 0 ? numerator / denominator : fallback
  }
  const rewardSum = selected.reduce((sum, row) => {
    const samples = Math.max(0, Number(row.samples ?? 0))
    return sum + (finiteNumber(row.reward_sum) ?? (finiteNumber(row.avg_return_pct) ?? 0) * samples)
  }, 0)
  const newest = [...selected].sort((left, right) => latestTimestamp(right) - latestTimestamp(left))[0]
  return {
    ...newest,
    samples: totalSamples,
    hit_rate: round4(weighted((row) => finiteNumber(row.hit_rate), 0.5)),
    avg_return_pct: round4(rewardSum / totalSamples),
    reward_sum: round4(rewardSum),
    max_drawdown_pct: -round4(Math.max(...selected.map((row) => Math.abs(finiteNumber(row.max_drawdown_pct) ?? 0)))),
    coverage: round4(weighted((row) => finiteNumber(row.coverage), 1)),
    market_segment: 'all',
    evidence_json: JSON.stringify({
      aggregation_contract: 'sample_weighted_market_segments_v1',
      source_segments: selected.map((row) => cleanText(row.market_segment) || 'unknown').sort(),
      source_row_count: selected.length,
      source_samples: totalSamples,
    }),
    updated_at: newest.updated_at,
  }
}

function preferredRewardRowForStrategy(
  rows: StrategyRewardLedgerMetricRow[],
  options: LoadStrategyPortfolioMetricOptions,
): StrategyRewardLedgerMetricRow | null {
  if (!rows.length) return null
  const requestedRegime = cleanText(options.regime).toLowerCase()
  const requestedSegment = cleanText(options.marketSegment).toLowerCase() || 'all'
  const exactRegimeRows = requestedRegime
    ? rows.filter((row) => (cleanText(row.regime).toLowerCase() || 'all') === requestedRegime)
    : []
  const genericRegimeRows = rows.filter((row) => (cleanText(row.regime).toLowerCase() || 'all') === 'all')
  const regimeRows = exactRegimeRows.length ? exactRegimeRows : genericRegimeRows.length ? genericRegimeRows : rows
  const nearestHorizonDistance = Math.min(...regimeRows.map((row) => Math.abs(Number(row.horizon_days ?? 5) - 5)))
  const horizonRows = regimeRows.filter((row) => Math.abs(Number(row.horizon_days ?? 5) - 5) === nearestHorizonDistance)

  if (requestedSegment !== 'all') {
    const exactSegmentRows = horizonRows.filter((row) => cleanText(row.market_segment).toLowerCase() === requestedSegment)
    if (exactSegmentRows.length) return bestRewardRow(exactSegmentRows, options)
    const genericRows = horizonRows.filter((row) => (cleanText(row.market_segment).toLowerCase() || 'all') === 'all')
    return bestRewardRow(genericRows, options)
  }

  const canonicalAllRows = horizonRows.filter((row) => (cleanText(row.market_segment).toLowerCase() || 'all') === 'all')
  if (canonicalAllRows.length) return bestRewardRow(canonicalAllRows, options)
  return aggregateMarketSegmentRows(horizonRows, options)
}

function jaccard(a: Set<string>, b: Set<string>): number {
  if (!a.size && !b.size) return 0
  let intersection = 0
  for (const value of a) if (b.has(value)) intersection += 1
  return intersection / Math.max(1, a.size + b.size - intersection)
}

function setDistance(a: Set<string>, b: Set<string>): number {
  if (!a.size && !b.size) return 0
  return 1 - jaccard(a, b)
}

export function buildMissingStrategySimilarityGraphEvidence(
  strategyIds: string[],
  reason = 'modal_python_strategy_similarity_evidence_missing',
): StrategySimilarityGraphEvidence {
  const ids = [...new Set(strategyIds.map(cleanText).filter(Boolean))]
  return {
    version: 'strategy-similarity-graph-v1',
    evidence_only: true,
    status: 'missing',
    method: 'not_computed',
    source: 'missing',
    algorithm_owner: 'not_computed',
    graph_algorithm: 'not_computed',
    medoid_algorithm: 'not_computed',
    medoid_scope: 'not_computed',
    kmedoids_pam_preflight_status: 'not_run',
    global_k_hardcoded: false,
    production_selector: false,
    blocked_reason: reason,
    strategy_count: ids.length,
    edge_count: 0,
    component_count: 0,
    effective_strategy_count: 0,
    edge_threshold: 1,
    edge_threshold_source: 'adaptive_empty',
    strategy_cluster_id: {},
    strategy_cluster_size: {},
    strategy_cluster_crowding_score: {},
    strategy_cluster_uniqueness_score: {},
    medoid_strategy_by_cluster: {},
  }
}

export function rewardLedgerRowToStrategyPortfolioMetrics(
  row: StrategyRewardLedgerMetricRow,
): Partial<StrategyPortfolioMetrics> {
  const evidence = parseRecord(row.evidence_json)
  const samples = Math.max(0, Math.floor(Number(row.samples ?? 0)))
  const lineage = immutableStrategyMetricLineage(evidence)
  const drawdown = lineage ? Math.abs(finiteNumber(row.max_drawdown_pct) ?? 0) : null
  const exactEvidence = lineage ? evidence : {}
  const rollingSharpe = firstNumber(exactEvidence, ['rolling_sharpe', 'sharpe', 'strategy_sharpe'])
  const recentAlpha = firstNumber(exactEvidence, ['recent_alpha', 'alpha', 'avg_alpha'])
  const ic = firstNumber(exactEvidence, ['ic', 'information_coefficient'])
  const rankIc = firstNumber(exactEvidence, ['rank_ic', 'rankIC'])
  const factorReturn = firstNumber(exactEvidence, ['factor_return', 'factorReturn', 'factor_alpha', 'factor_return_pct'])
  const centrality = firstNumber(evidence, ['centrality', 'factor_centrality', 'graph_centrality'])
  const regimePerformance = firstNumber(exactEvidence, ['regime_performance', 'regime_alpha'])
  const shapley = firstNumber(exactEvidence, ['shapley_contribution', 'shapley'])
  const reliability = firstNumber(exactEvidence, ['reliability', 'metric_reliability'])
  const exactPerformanceReady = [rollingSharpe, recentAlpha, ic, rankIc, factorReturn, regimePerformance, shapley]
    .some((value) => value != null)

  return {
    strategy_metric_status: exactPerformanceReady ? 'reward_only' : 'no_evidence',
    metric_reason: exactPerformanceReady
      ? 'immutable_reward_evidence_exact_metrics_only'
      : lineage
        ? 'immutable_metric_packet_contains_no_formal_performance_statistics'
        : 'immutable_strategy_performance_metric_lineage_missing',
    metric_sample_count: samples,
    metric_sources: exactPerformanceReady
      ? [`strategy_reward_ledger.evidence_json:${cleanText(lineage?.artifact_id)}`]
      : [],
    rolling_sharpe: rollingSharpe == null ? undefined : round4(rollingSharpe),
    max_drawdown: drawdown == null ? undefined : round4(drawdown),
    recent_alpha: recentAlpha == null ? undefined : round4(recentAlpha),
    return_correlation: firstNumber(evidence, ['return_correlation', 'correlation']) ?? undefined,
    holding_overlap: firstNumber(evidence, ['holding_overlap', 'overlap']) ?? undefined,
    turnover: firstNumber(evidence, ['turnover', 'strategy_turnover']) ?? undefined,
    factor_return: factorReturn == null ? undefined : round4(factorReturn),
    factor_crowding: firstNumber(evidence, ['factor_crowding', 'crowding']) ?? undefined,
    centrality: centrality == null ? undefined : round4(clamp(centrality, 0, 1)),
    ic: ic == null ? undefined : round4(ic),
    rank_ic: rankIc == null ? undefined : round4(rankIc),
    shapley_contribution: shapley == null ? undefined : round4(shapley),
    regime_performance: regimePerformance == null ? undefined : round4(regimePerformance),
    live_backtest_divergence: firstNumber(evidence, ['live_backtest_divergence', 'live_vs_backtest_divergence']) ?? undefined,
    reliability: reliability == null ? undefined : round4(clamp(reliability, 0, 1)),
  }
}

export function buildStrategyPortfolioMetricOverridesFromLedgerRows(
  rows: StrategyRewardLedgerMetricRow[],
  options: LoadStrategyPortfolioMetricOptions = {},
): StrategyPortfolioMetricOverrides {
  const minSamples = Math.max(0, Math.floor(options.minSamples ?? 5))
  const byStrategy = new Map<string, StrategyRewardLedgerMetricRow[]>()
  for (const row of rows) {
    const strategyId = cleanText(row.strategy_id)
    if (!strategyId) continue
    const strategyRows = byStrategy.get(strategyId) ?? []
    strategyRows.push(row)
    byStrategy.set(strategyId, strategyRows)
  }
  const out: StrategyPortfolioMetricOverrides = {}
  for (const [strategyId, strategyRows] of byStrategy.entries()) {
    const preferred = preferredRewardRowForStrategy(strategyRows, options)
    if (!preferred || Number(preferred.samples ?? 0) < minSamples) continue
    out[strategyId] = rewardLedgerRowToStrategyPortfolioMetrics(preferred)
  }
  return out
}

export function buildStrategyPortfolioDecisionLogMetricOverrides(
  rows: StrategyDecisionLogMetricRow[],
): StrategyPortfolioMetricOverrides {
  const symbolsByStrategy = new Map<string, Set<string>>()
  const symbolsByStrategyDate = new Map<string, Map<string, Set<string>>>()
  const bucketByStrategy = new Map<string, string>()
  const symbolsByBucket = new Map<string, Set<string>>()

  for (const row of rows) {
    const strategyId = cleanText(row.strategy_id)
    const symbol = cleanText(row.symbol).toUpperCase()
    const date = cleanText(row.date)
    if (!strategyId || !symbol || !date) continue
    const bucket = cleanText(row.alpha_bucket) || 'unknown'
    bucketByStrategy.set(strategyId, bucket)

    if (!symbolsByStrategy.has(strategyId)) symbolsByStrategy.set(strategyId, new Set())
    symbolsByStrategy.get(strategyId)!.add(symbol)

    if (!symbolsByBucket.has(bucket)) symbolsByBucket.set(bucket, new Set())
    symbolsByBucket.get(bucket)!.add(symbol)

    if (!symbolsByStrategyDate.has(strategyId)) symbolsByStrategyDate.set(strategyId, new Map())
    const byDate = symbolsByStrategyDate.get(strategyId)!
    if (!byDate.has(date)) byDate.set(date, new Set())
    byDate.get(date)!.add(symbol)
  }

  const out: StrategyPortfolioMetricOverrides = {}
  const strategyEntries = [...symbolsByStrategy.entries()]
  for (const [strategyId, symbols] of strategyEntries) {
    let maxOverlap = 0
    let sameBucketOverlapSum = 0
    let sameBucketCount = 0
    const bucket = bucketByStrategy.get(strategyId) ?? 'unknown'

    for (const [otherId, otherSymbols] of strategyEntries) {
      if (otherId === strategyId) continue
      const overlap = jaccard(symbols, otherSymbols)
      maxOverlap = Math.max(maxOverlap, overlap)
      if ((bucketByStrategy.get(otherId) ?? 'unknown') === bucket) {
        sameBucketOverlapSum += overlap
        sameBucketCount += 1
      }
    }

    const byDate = symbolsByStrategyDate.get(strategyId) ?? new Map()
    const dates = [...byDate.keys()].sort()
    const turnoverValues: number[] = []
    for (let index = 1; index < dates.length; index += 1) {
      turnoverValues.push(setDistance(byDate.get(dates[index - 1]) ?? new Set(), byDate.get(dates[index]) ?? new Set()))
    }
    const turnover = turnoverValues.length
      ? turnoverValues.reduce((sum, value) => sum + value, 0) / turnoverValues.length
      : 0
    const bucketSymbols = symbolsByBucket.get(bucket) ?? symbols
    const bucketShare = symbols.size / Math.max(1, bucketSymbols.size)
    const sameBucketOverlap = sameBucketCount ? sameBucketOverlapSum / sameBucketCount : 0
    const factorCrowding = clamp(bucketShare * 0.45 + sameBucketOverlap * 0.55, 0, 1)
    const centrality = clamp(maxOverlap * 0.6 + sameBucketOverlap * 0.4, 0, 1)

    out[strategyId] = {
      holding_overlap: round4(maxOverlap),
      turnover: round4(turnover),
      factor_crowding: round4(factorCrowding),
      centrality: round4(centrality),
    }
  }
  return out
}

function resolveBacktestStrategyIds(
  row: StrategyBacktestResultMetricRow,
  raw: Record<string, unknown>,
  knownStrategyIds: Set<string>,
): string[] {
  const labRecord = nestedRecord(raw, 'strategy_lab_record')
  const ids = new Set<string>()
  for (const value of [
    ...collectStringValues(raw.strategy_id),
    ...collectStringValues(raw.strategy_ids),
    ...collectStringValues(raw.strategy_spec_id),
    ...collectStringValues(raw.strategy_spec_ids),
    ...collectStringValues(labRecord.strategy_id),
    ...collectStringValues(labRecord.strategy_ids),
    ...collectStringValues(labRecord.strategy_spec_id),
    ...collectStringValues(labRecord.strategy_spec_ids),
  ]) {
    const id = cleanText(value)
    if (id) ids.add(id)
  }
  const rowStrategy = cleanText(row.strategy)
  if (rowStrategy && !globalBacktestStrategyName(rowStrategy)) ids.add(rowStrategy)

  for (const key of Object.keys(extractStrategyPartitionReturns(raw))) {
    if (key && !globalBacktestStrategyName(key)) ids.add(key)
  }

  const resolved = [...ids]
    .map(cleanText)
    .filter(Boolean)
    .filter((id) => !knownStrategyIds.size || knownStrategyIds.has(id))
  return [...new Set(resolved)]
}

function regimePerformanceFromRaw(raw: Record<string, unknown>, regime?: string | null): number | null {
  const perRegime = nestedRecord(raw, 'per_regime')
  const regimeKey = cleanText(regime).toLowerCase()
  const entries = Object.entries(perRegime)
  if (!entries.length) return null
  const candidate = entries.find(([key]) => key.toLowerCase() === regimeKey)?.[1]
    ?? entries.find(([key]) => key.toLowerCase() === 'all')?.[1]
    ?? entries[0]?.[1]
  if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate)) return null
  const record = candidate as Record<string, unknown>
  const ret = firstNumber(record, ['return', 'total_return', 'avg_return', 'mean_return'])
  return ret == null ? null : clamp(ret, -0.35, 0.45)
}

function walkForwardScore(raw: Record<string, unknown>): number {
  const walkForward = nestedRecord(raw, 'walk_forward')
  if (!Object.keys(walkForward).length) return 0.5
  const passed = Boolean(walkForward.passed || walkForward.gate_pass || cleanText(walkForward.decision).toUpperCase() === 'PASS')
  const windows = Math.max(0, Math.floor(finiteNumber(walkForward.windows) ?? 0))
  const oosSharpe = finiteNumber(walkForward.oos_sharpe)
  return clamp((passed ? 0.58 : 0.36) + Math.min(0.18, windows * 0.025) + clamp(oosSharpe ?? 0, -1, 2) * 0.08, 0, 1)
}

export function buildStrategyPortfolioBacktestMetricOverrides(
  rows: StrategyBacktestResultMetricRow[],
  options: LoadStrategyPortfolioMetricOptions = {},
): StrategyPortfolioMetricOverrides {
  const knownStrategyIds = new Set((options.knownStrategyIds ?? []).map(cleanText).filter(Boolean))
  const best = new Map<string, { metrics: Partial<StrategyPortfolioMetrics>; score: number }>()

  for (const row of rows) {
    const raw = parseRecord(row.raw_results)
    const lineage = immutableStrategyMetricLineage(raw)
    if (!lineage) continue
    const strategyIds = resolveBacktestStrategyIds(row, raw, knownStrategyIds)
    if (!strategyIds.length) continue

    const totalTrades = Math.max(0, Math.floor(finiteNumber(row.total_trades) ?? 0))
    const sharpe = finiteNumber(row.sharpe) ?? firstNumber(nestedRecord(raw, 'summary'), ['sharpe'])
    const maxDrawdown = Math.abs(finiteNumber(row.max_drawdown) ?? firstNumber(nestedRecord(raw, 'summary'), ['max_drawdown']) ?? 0)
    const partitionReturns = extractStrategyPartitionReturns(raw)
    const explicitShapley = firstNumber(raw, ['shapley_contribution', 'shapley'])
    const explicitReliability = firstNumber(raw, ['reliability', 'metric_reliability'])
    const score = totalTrades + (row.run_date ? Date.parse(row.run_date) / 8.64e7 / 100000 : 0)

    for (const strategyId of strategyIds) {
      const ownReturns = partitionReturns[strategyId] ?? []
      const otherCorrelations = Object.entries(partitionReturns)
        .filter(([otherId]) => otherId !== strategyId)
        .map(([, returns]) => pearsonCorrelation(ownReturns, returns))
        .filter((value): value is number => value != null)
      const returnCorrelation = otherCorrelations.length
        ? round4(clamp(Math.max(...otherCorrelations), 0, 1))
        : undefined
      const exactRegimePerformance = regimePerformanceFromRaw(raw, options.regime)
      const metrics: Partial<StrategyPortfolioMetrics> = {
        strategy_metric_status: 'backtest_only',
        metric_reason: 'immutable_backtest_exact_metrics_only',
        metric_sample_count: totalTrades,
        metric_sources: [`backtest_results:${cleanText(lineage.artifact_id)}`],
        rolling_sharpe: sharpe == null ? undefined : round4(sharpe),
        max_drawdown: round4(maxDrawdown),
        return_correlation: returnCorrelation,
        shapley_contribution: explicitShapley == null ? undefined : round4(explicitShapley),
        regime_performance: exactRegimePerformance == null ? undefined : round4(exactRegimePerformance),
        reliability: explicitReliability == null ? undefined : round4(clamp(explicitReliability, 0, 1)),
      }
      const existing = best.get(strategyId)
      if (!existing || score > existing.score) best.set(strategyId, { metrics, score })
    }
  }

  return Object.fromEntries([...best.entries()].map(([strategyId, item]) => [strategyId, item.metrics]))
}

function mergeDefinedMetrics(
  base: StrategyPortfolioMetricOverrides,
  supplement: StrategyPortfolioMetricOverrides,
): StrategyPortfolioMetricOverrides {
  const out: StrategyPortfolioMetricOverrides = {}
  for (const strategyId of new Set([...Object.keys(base), ...Object.keys(supplement)])) {
    const merged: Partial<StrategyPortfolioMetrics> = { ...(base[strategyId] ?? {}) }
    for (const [key, value] of Object.entries(supplement[strategyId] ?? {}) as Array<[keyof StrategyPortfolioMetrics, unknown]>) {
      if (merged[key] == null && value != null) {
        ;(merged as Record<string, unknown>)[key] = value
      }
    }
    out[strategyId] = merged
  }
  return out
}

function annotateStrategyMetricStatuses(
  liveMetrics: StrategyPortfolioMetricOverrides,
  sources: {
    ledger: StrategyPortfolioMetricOverrides
    decision: StrategyPortfolioMetricOverrides
    backtest: StrategyPortfolioMetricOverrides
  },
  knownStrategyIds: string[],
): {
  metrics: StrategyPortfolioMetricOverrides
  statusCounts: Record<string, number>
  liveMetricCount: number
  performanceMetricCount: number
  structuralMetricCount: number
  knownStrategyCount: number
  missingMetricCount: number
} {
  const strategyIds = [...new Set([
    ...knownStrategyIds.map(cleanText).filter(Boolean),
    ...Object.keys(liveMetrics),
  ])]
  const metrics: StrategyPortfolioMetricOverrides = {}
  const statusCounts: Record<string, number> = {}
  let missingMetricCount = 0
  let performanceMetricCount = 0
  let structuralMetricCount = 0

  for (const strategyId of strategyIds) {
    const ledgerMetric = sources.ledger[strategyId]
    const backtestMetric = sources.backtest[strategyId]
    const formalFields: Array<keyof StrategyPortfolioMetrics> = [
      'rolling_sharpe', 'recent_alpha', 'factor_return', 'ic', 'rank_ic',
      'shapley_contribution', 'regime_performance',
    ]
    const hasLedger = Boolean(
      ledgerMetric
      && ledgerMetric.strategy_metric_status !== 'no_evidence'
      && formalFields.some((key) => finiteNumber(ledgerMetric[key]) != null),
    )
    const hasDecision = Boolean(sources.decision[strategyId])
    const hasBacktest = Boolean(
      backtestMetric
      && formalFields.some((key) => finiteNumber(backtestMetric[key]) != null),
    )
    const sourceList = [
      ...(hasLedger ? ['strategy_reward_ledger'] : []),
      ...(hasDecision ? ['strategy_decision_log'] : []),
      ...(hasBacktest ? ['backtest_results'] : []),
    ]
    let status: string
    if (hasLedger && hasBacktest) status = 'ready'
    else if (hasLedger) status = 'reward_only'
    else if (hasBacktest) status = 'backtest_only'
    else if (hasDecision) status = 'decision_log_only'
    else status = 'no_evidence'

    const hasPerformanceEvidence = hasLedger || hasBacktest
    if (hasPerformanceEvidence) performanceMetricCount += 1
    else missingMetricCount += 1
    if (hasDecision) structuralMetricCount += 1
    statusCounts[status] = (statusCounts[status] ?? 0) + 1
    const base = liveMetrics[strategyId] ?? {}
    metrics[strategyId] = hasPerformanceEvidence
      ? {
          ...base,
          strategy_metric_status: status as any,
          metric_reason: sourceList.join('+'),
          metric_sample_count: Math.max(0, Math.round(Number((base as any).metric_sample_count ?? 0) || 0)),
          metric_sources: sourceList,
        }
      : {
          ...base,
          strategy_metric_status: status as any,
          metric_reason: hasDecision
            ? 'structural_decision_evidence_only_no_performance_edge'
            : 'known_strategy_without_reward_or_backtest_evidence',
          metric_sample_count: 0,
          metric_sources: sourceList,
          reliability: 0,
          prior_weight: 0,
        }
  }

  return {
    metrics,
    statusCounts,
    liveMetricCount: performanceMetricCount,
    performanceMetricCount,
    structuralMetricCount,
    knownStrategyCount: knownStrategyIds.length,
    missingMetricCount,
  }
}

export async function loadStrategyPortfolioMetricOverrides(
  db: D1Database,
  options: LoadStrategyPortfolioMetricOptions = {},
): Promise<StrategyPortfolioMetricLoadResult> {
  const marketSegment = cleanText(options.marketSegment) || 'all'
  const regime = cleanText(options.regime) || null
  const limit = Math.max(1, Math.min(Math.floor(options.limit ?? 500), 2000))
  const decisionLookbackDays = Math.max(1, Math.min(Math.floor(options.decisionLookbackDays ?? 20), 120))
  const decisionRowsPerStrategy = Math.max(1, Math.min(Math.floor(options.decisionLimit ?? 500), 1000))
  const asOfDate = cleanText(options.asOfDate) || new Date().toISOString().slice(0, 10)
  const backtestLimit = Math.max(1, Math.min(Math.floor(options.backtestLimit ?? 200), 1000))
  const evidenceMode = options.evidenceMode ?? 'historical_replay'
  let ledgerRows: StrategyRewardLedgerMetricRow[] = []
  let decisionRows: StrategyDecisionLogMetricRow[] = []
  let backtestRows: StrategyBacktestResultMetricRow[] = []
  const errors: string[] = []

  try {
    const { results } = await db.prepare(`
      SELECT strategy_id, strategy_version, strategy_status, alpha_bucket,
             horizon_days, samples, hit_rate, avg_return_pct, reward_sum,
             max_drawdown_pct, coverage, market_segment, regime, evidence_json,
             updated_at
        FROM strategy_reward_ledger
       WHERE samples > 0
         AND selection_contract_version = 'selection-reference-snapshot-v3'
         AND date_end < ?
         AND (? = 'all' OR market_segment = ? OR market_segment = 'all' OR market_segment IS NULL)
         AND (? IS NULL OR regime = ? OR regime = 'all' OR regime IS NULL)
       ORDER BY updated_at DESC, samples DESC
       LIMIT ?
    `).bind(asOfDate, marketSegment, marketSegment, regime, regime, limit).all<StrategyRewardLedgerMetricRow>()
    ledgerRows = results ?? []
  } catch (error) {
    errors.push(error instanceof Error ? error.message : String(error))
  }

  try {
    const { results } = await db.prepare(`
      WITH ranked AS (
        SELECT date, symbol, strategy_id, alpha_bucket, match_score,
               ROW_NUMBER() OVER (
                 PARTITION BY strategy_id
                 ORDER BY date DESC, symbol ASC
               ) AS strategy_row_number
          FROM strategy_decision_log
         WHERE matched = 1
           AND evaluable = 1
           AND evaluation_contract_version = 'strategy-evaluation-v2'
           AND date <= ?
           AND date >= date(?, '-' || ? || ' days')
      )
      SELECT date, symbol, strategy_id, alpha_bucket, match_score
        FROM ranked
       WHERE strategy_row_number <= ?
       ORDER BY date DESC, strategy_id ASC, symbol ASC
    `).bind(asOfDate, asOfDate, decisionLookbackDays, decisionRowsPerStrategy).all<StrategyDecisionLogMetricRow>()
    decisionRows = results ?? []
  } catch (error) {
    errors.push(error instanceof Error ? error.message : String(error))
  }

  if (evidenceMode === 'live_current') {
    if (!options.routing) {
      throw new DomainRoutingConfigError('routing_not_frozen', 'research')
    }
    try {
      backtestRows = await routedQueryAll<StrategyBacktestResultMetricRow>({
        domain: 'research',
        db,
        routing: options.routing,
        sql: STRATEGY_PORTFOLIO_BACKTEST_SQL,
        params: [asOfDate, backtestLimit],
      })
    } catch (error) {
      if (
        error instanceof DomainRoutingConfigError ||
        error instanceof PgTransportUnavailableError ||
        error instanceof PgExecutionError
      ) {
        throw error
      }
      errors.push(error instanceof Error ? error.message : String(error))
    }
  }
  if (!ledgerRows.length && !decisionRows.length && !backtestRows.length && errors.length) {
    return emptyResult('unavailable', options, errors.join(' | '))
  }

  const ledgerMetrics = buildStrategyPortfolioMetricOverridesFromLedgerRows(ledgerRows, options)
  const decisionMetrics = buildStrategyPortfolioDecisionLogMetricOverrides(decisionRows)
  const backtestMetrics = buildStrategyPortfolioBacktestMetricOverrides(backtestRows, options)
  const liveMetrics = mergeDefinedMetrics(mergeDefinedMetrics(ledgerMetrics, decisionMetrics), backtestMetrics)
  const annotated = annotateStrategyMetricStatuses(
    liveMetrics,
    { ledger: ledgerMetrics, decision: decisionMetrics, backtest: backtestMetrics },
    (options.knownStrategyIds ?? []).map(cleanText).filter(Boolean),
  )
  const metrics = annotated.metrics
  const metricCount = Object.keys(metrics).length
  const status = annotated.performanceMetricCount > 0 ? 'loaded' : 'empty'
  return {
    version: STRATEGY_PORTFOLIO_METRICS_SOURCE_VERSION,
    source: 'strategy_reward_ledger+strategy_decision_log+backtest_results',
    status,
    metrics,
    telemetry: {
      source: 'strategy_reward_ledger+strategy_decision_log+backtest_results',
      status,
      row_count: ledgerRows.length + decisionRows.length + backtestRows.length,
      reward_ledger_row_count: ledgerRows.length,
      decision_log_row_count: decisionRows.length,
      backtest_result_row_count: backtestRows.length,
      metric_count: metricCount,
      live_metric_count: annotated.liveMetricCount,
      performance_metric_count: annotated.performanceMetricCount,
      structural_metric_count: annotated.structuralMetricCount,
      known_strategy_count: annotated.knownStrategyCount,
      missing_metric_count: annotated.missingMetricCount,
      metric_status_counts: annotated.statusCounts,
      decision_overlap_metric_count: Object.keys(decisionMetrics).length,
      backtest_metric_count: Object.keys(backtestMetrics).length,
      regime,
      market_segment: marketSegment,
      evidence_mode: options.evidenceMode ?? 'historical_replay',
      ...(errors.length ? { error: errors.join(' | ').slice(0, 180) } : {}),
    },
  }
}

// ── Card #954 (P1 learning Batch 3): PG-native SQL (additive; D1 unchanged) ──
// Read-only `learning` statements (2 pending SELECTs; `research:read:397ebbadc5809ba2`
// was already migrated & verified in P0). Unwired in Phase 1 (do NOT route `learning`).

export const STRATEGY_PORTFOLIO_REWARD_LEDGER_PG_SQL = `
SELECT strategy_id, strategy_version, strategy_status, alpha_bucket,
       horizon_days, samples, hit_rate, avg_return_pct, reward_sum,
       max_drawdown_pct, coverage, market_segment, regime, evidence_json,
       updated_at
  FROM learning.strategy_reward_ledger
 WHERE samples > 0
   AND selection_contract_version = 'selection-reference-snapshot-v3'
   AND date_end < $1
   AND ($2::text = 'all' OR market_segment = $3 OR market_segment = 'all' OR market_segment IS NULL)
   AND ($4::text IS NULL OR regime = $5 OR regime = 'all' OR regime IS NULL)
 ORDER BY updated_at DESC, samples DESC, strategy_id ASC, legacy_rowid ASC
 LIMIT $6
`.trim()

export const STRATEGY_PORTFOLIO_DECISION_LOG_PG_SQL = `
WITH ranked AS (
  SELECT date, symbol, strategy_id, alpha_bucket, match_score,
         ROW_NUMBER() OVER (
           PARTITION BY strategy_id
           ORDER BY date DESC, symbol ASC, legacy_rowid ASC
         ) AS strategy_row_number
    FROM learning.strategy_decision_log
   WHERE matched = 1
     AND evaluable = 1
     AND evaluation_contract_version = 'strategy-evaluation-v2'
     AND date <= $1
     AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($2::text, '-' || $3::text || ' days'))
)
SELECT date, symbol, strategy_id, alpha_bucket, match_score
  FROM ranked
 WHERE strategy_row_number <= $4
 ORDER BY date DESC, strategy_id ASC, symbol ASC, strategy_row_number ASC
`.trim()
