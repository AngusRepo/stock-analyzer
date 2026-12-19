import { predictionModelOrder, R33_CHALLENGER_ALPHA_MODELS, R33_FAMILY_ADDITION_ALPHA_MODELS } from './alphaModelRoster'
export interface MlVoteSummary {
  bullish: number
  bearish: number
  flat: number
  reported: number
  missing: number
  total: number
  forecastPct: number | null
  activeWeightCount: number
  zeroWeightModels?: string[]
  contributingModels?: string[]
  allocatorLearningLedger?: Record<string, unknown> | null
  reason: string | null
  thresholds?: {
    bullish: number
    bearish: number
    regime: string
    adjustment: number
  }
}

export interface MlDiagnosticsSummary {
  totalAlphaModels: number
  activeWeightCount: number
  zeroWeightModels: string[]
  contributingModels: string[]
  validationBlockedModels: string[]
  icWeightScope: string | null
  scoreSignalThresholds: Record<string, unknown> | null
  rankSignalThresholds: Record<string, unknown> | null
  forecastCalibration: {
    method: string | null
    source: string | null
    sampleCount: number | null
    binSamples: number | null
    bin: string | number | null
  }
  dispersion: {
    rawModelCount: number | null
    rawRankStd: number | null
    mergeCompression: number | null
    weightHhi: number | null
  }
  timesfmSidecar: {
    schemaVersion: string | null
    layer: string | null
    role: string | null
    directAlphaBlocked: boolean
    eligibleForL2FeatureEnrichment: boolean
    l2FeatureInputActive: boolean
    l2FeatureInputBlockedReason: string | null
    currentAllowedUse: string[]
    featureKeys: string[]
    populatedFeatureCount: number
    features: Record<string, unknown>
  } | null
  allocatorLearningLedger: Record<string, unknown> | null
}

export interface SparseAllocationSummary {
  schema_version: 'l4_sparse_allocation_summary_v1'
  source: 'alpha_allocation'
  allocation_method: 'sparse_tangent_inverse_risk_final_allocation'
  input_scope: 'post_l3_5_evidence_fusion_candidates'
  selection_policy: 'positive_expected_edge_sparse_weights_no_forced_fill'
  decision_policy: 'final_owner_no_topk_fallback'
  capacity_policy: 'maximum_capacity_not_minimum_fill'
  upstream_conflict_policy: 'l3_5_flags_conflict_l4_decides_weight_not_drop'
  final_decision_scope: 'buy_hold_weight_zero_to_capacity'
  max_capacity_not_target: true
  hard_minimum_fill: false
  allows_empty_portfolio: true
  zero_selection_allowed: true
  legacy_topk_fallback_allowed: false
  legacy_rank_topk_fallback_allowed: false
  is_final_allocation_owner: true
  engine: 'sparse_tangent_inverse_risk'
  controller: string | null
  selected: boolean
  allocation_weight: number | null
  buy_signal_count: number | null
  allocation_capacity: number | null
  sector_concentration_cap: number | null
  strategy_concentration_cap: number | null
  family_concentration_cap: number | null
  return_history_coverage: number | null
  return_history_symbol_count: number | null
  eligible_for_sparse: boolean | null
  allocation_rank: number | null
  expected_return: number | null
  expected_return_source: string | null
  positive_expected_edge: boolean | null
  risk_estimate: number | null
  risk_estimate_source: string | null
  selection_reason: string | null
  sparse_diagnostics: Record<string, unknown> | null
  opb_controller: Record<string, unknown> | null
}

export interface HardGateSummary {
  schema_version: 'l05_hard_gate_summary_v2'
  source: 'board_tradability+persisted_recommendation_governance+screener_funnel_liquidity_capacity'
  decision_policy: 'exclude_untradable_untrusted_or_execution_infeasible_only_not_alpha_ranker'
  gate_scope: 'tradeability_data_trust_liquidity_capacity_pending_buy'
  board_type: string | null
  tradability_tier: string | null
  recommendation_lane: string | null
  market_segment: string | null
  board_reason: string | null
  persisted_recommendation_lane: string | null
  eligible_for_ml: boolean
  eligible_for_pending_buy: boolean
  ml_slate_allowed: boolean
  pending_buy_blocked: boolean
  hard_blocked: boolean
  liquidity_policy_version: string | null
  liquidity_policy_checksum: string | null
  liquidity_metric: string | null
  liquidity_observed_sessions: number | null
  median_daily_traded_value_twd: number | null
  min_median_daily_traded_value_twd: number | null
  liquidity_capacity_passed: boolean | null
  universe_passed: boolean | null
  maturity_impact: string | null
  notes: string[]
}

export interface HardGateSummaryInput {
  boardType?: string | null
  tradabilityTier?: string | null
  recommendationLane?: string | null
  marketSegment?: string | null
  boardReason?: string | null
  persistedRecommendationLane?: string | null
  eligibleForMl?: unknown
  eligibleForPendingBuy?: unknown
  liquidityPolicyVersion?: unknown
  liquidityPolicyChecksum?: unknown
  liquidityMetric?: unknown
  liquidityObservedSessions?: unknown
  medianDailyTradedValueTwd?: unknown
  minMedianDailyTradedValueTwd?: unknown
  liquidityCapacityPassed?: unknown
  universePassed?: unknown
  maturityImpact?: unknown
}

export interface PerModelPredictionRow {
  model_name?: string | null
  signal_raw?: string | null
  forecast_data?: unknown
  direction_accuracy?: number | null
}

export function compactRecommendationForCard(rec: Record<string, any>) {
  const {
    prediction_forecast_data: _predictionForecastData,
    screener_funnel_timeline: _screenerFunnelTimeline,
    latest_open: _latestOpen,
    latest_avg_price: _latestAvgPrice,
    ...cardRec
  } = rec
  return cardRec
}

export interface MlVoteThresholdPolicy {
  modelVoteBullishThreshold?: number
  modelVoteBearishThreshold?: number
  modelVoteRegimeAdjustments?: Record<string, number>
}

export const DIRECT_ALPHA_VOTE_MODEL_NAMES = [
  'LightGBM',
  'XGBoost',
  'ExtraTrees',
  'TabM',
  'GNN',
  'DLinear',
  'PatchTST',
  'iTransformer',
] as const

export const TIMESFM_SIDECAR_MODEL_NAMES = [
  'TimesFM',
] as const

// Retrieval allowlist spans both published roster generations; voting uses exact packet identity.
export const ALPHA_PREDICTION_MODEL_NAMES = [
  ...DIRECT_ALPHA_VOTE_MODEL_NAMES,
  'TimeXer',
  ...TIMESFM_SIDECAR_MODEL_NAMES,
] as const

// A published R33 roster may also hold ALSTM and the servable market-conditioner challengers (N13).
const TRACKED_MODEL_NAMES = [...DIRECT_ALPHA_VOTE_MODEL_NAMES, ...R33_FAMILY_ADDITION_ALPHA_MODELS, ...R33_CHALLENGER_ALPHA_MODELS]
const TRACKED_MODEL_NAME_SET = new Set<string>(TRACKED_MODEL_NAMES)
const DEFAULT_SPARSE_ALLOCATION_CONTROLLER = 'OnlinePortfolioBandit'

function normalizeModelName(raw: unknown): string {
  const value = String(raw ?? '').trim()
  const compact = value.toLowerCase().replace(/[\s_-]+/g, '')
  const aliases: Record<string, string> = {
    lightgbm: 'LightGBM',
    lgbm: 'LightGBM',
    xgboost: 'XGBoost',
    xgb: 'XGBoost',
    extratrees: 'ExtraTrees',
    extratreesregressor: 'ExtraTrees',
    tabm: 'TabM',
    gnn: 'GNN',
    graphnn: 'GNN',
    dlinear: 'DLinear',
    timexer: 'TimeXer',
    patchtst: 'PatchTST',
    itransformer: 'iTransformer',
    alstm: 'ALSTM',
    modernnca: 'ModernNCA',
    master: 'MASTER',
    timesfm: 'TimesFM',
  }
  return aliases[compact] ?? value
}

function isTrackedAlphaModelName(raw: unknown): boolean {
  return TRACKED_MODEL_NAME_SET.has(normalizeModelName(raw))
}

const DEFAULT_VOTE_POLICY: Required<MlVoteThresholdPolicy> = {
  modelVoteBullishThreshold: 0.55,
  modelVoteBearishThreshold: 0.45,
  modelVoteRegimeAdjustments: {
    bull: -0.02,
    bear: 0.03,
    volatile: 0.03,
    sideways: 0.02,
  },
}

export function parsePredictionForecastData(raw: unknown): Record<string, any> | null {
  if (!raw) return null
  if (typeof raw === 'object') return raw as Record<string, any>
  if (typeof raw !== 'string' || !raw.trim()) return null
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' ? parsed : null
  } catch {
    return null
  }
}

function normalizeForecastPct(raw: unknown): number | null {
  if (typeof raw !== 'number' || !Number.isFinite(raw)) return null
  const pct = Math.abs(raw) <= 1 ? raw * 100 : raw
  return Math.round(pct * 10) / 10
}

function rowRankScore(row: PerModelPredictionRow): number | null {
  const parsed = parsePredictionForecastData(row.forecast_data)
  const raw = row.direction_accuracy ?? parsed?.rank_score
  const score = Number(raw)
  return Number.isFinite(score) ? score : null
}

function normalizeRegime(raw: unknown): string {
  const regime = String(raw ?? '').toLowerCase()
  if (regime.includes('bull')) return 'bull'
  if (regime.includes('bear')) return 'bear'
  if (regime.includes('vol')) return 'volatile'
  if (regime.includes('side') || regime.includes('range') || regime.includes('chop')) return 'sideways'
  return 'unknown'
}

function finiteOrDefault(value: unknown, fallback: number): number {
  const n = Number(value)
  return Number.isFinite(n) ? n : fallback
}

function finiteOrNull(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function boolFromUnknown(value: unknown): boolean {
  if (value === true || value === 1) return true
  if (typeof value === 'string') return value.trim().toLowerCase() === 'true' || value.trim() === '1'
  return false
}

function boolOrNull(value: unknown): boolean | null {
  if (value === undefined || value === null) return null
  return boolFromUnknown(value)
}

function cleanTextOrNull(value: unknown): string | null {
  const text = String(value ?? '').trim()
  return text ? text : null
}

function clamp01(value: number): number {
  return Math.max(0, Math.min(1, value))
}

function buildTimesFmSidecarDiagnostics(data: Record<string, any> | null): MlDiagnosticsSummary['timesfmSidecar'] {
  const sidecar = data?.timesfm_sidecar && typeof data.timesfm_sidecar === 'object'
    ? data.timesfm_sidecar as Record<string, any>
    : null
  if (!sidecar) return null
  const features = sidecar.features && typeof sidecar.features === 'object'
    ? sidecar.features as Record<string, unknown>
    : {}
  const currentAllowedUse = Array.isArray(sidecar.current_allowed_use)
    ? sidecar.current_allowed_use.map(String).filter(Boolean)
    : []
  const featureKeys = Object.keys(features).sort()

  return {
    schemaVersion: typeof sidecar.schema_version === 'string' ? sidecar.schema_version : null,
    layer: typeof sidecar.layer === 'string' ? sidecar.layer : null,
    role: typeof sidecar.role === 'string' ? sidecar.role : null,
    directAlphaBlocked: boolFromUnknown(sidecar.direct_alpha_blocked),
    eligibleForL2FeatureEnrichment: boolFromUnknown(sidecar.eligible_for_l2_feature_enrichment),
    l2FeatureInputActive: boolFromUnknown(sidecar.l2_feature_input_active),
    l2FeatureInputBlockedReason: cleanTextOrNull(sidecar.l2_feature_input_blocked_reason),
    currentAllowedUse,
    featureKeys,
    populatedFeatureCount: featureKeys.filter((key) => features[key] !== null && features[key] !== undefined && features[key] !== '').length,
    features,
  }
}

function resolveVoteThresholds(
  forecastData: Record<string, any> | null,
  policy?: MlVoteThresholdPolicy,
): { bullish: number; bearish: number; regime: string; adjustment: number } {
  const regime = normalizeRegime(forecastData?.alpha_context?.regime)
  const mergedPolicy = {
    ...DEFAULT_VOTE_POLICY,
    ...(policy ?? {}),
    modelVoteRegimeAdjustments: {
      ...DEFAULT_VOTE_POLICY.modelVoteRegimeAdjustments,
      ...(policy?.modelVoteRegimeAdjustments ?? {}),
    },
  }
  const adjustment = finiteOrDefault(mergedPolicy.modelVoteRegimeAdjustments[regime], 0)
  const bullish = clamp01(finiteOrDefault(mergedPolicy.modelVoteBullishThreshold, DEFAULT_VOTE_POLICY.modelVoteBullishThreshold) + adjustment)
  const bearish = clamp01(finiteOrDefault(mergedPolicy.modelVoteBearishThreshold, DEFAULT_VOTE_POLICY.modelVoteBearishThreshold) - adjustment)
  return {
    bullish: Math.max(bullish, bearish),
    bearish: Math.min(bullish, bearish),
    regime,
    adjustment,
  }
}

function voteFromSignal(
  signal: string,
  score: number | null | undefined,
  thresholds: { bullish: number; bearish: number },
): 'bullish' | 'bearish' | 'flat' {
  if (signal.includes('BUY') || signal.includes('UP') || signal.includes('BULL')) return 'bullish'
  if (signal.includes('SELL') || signal.includes('DOWN') || signal.includes('BEAR')) return 'bearish'
  if (typeof score === 'number' && Number.isFinite(score)) {
    if (score >= thresholds.bullish) return 'bullish'
    if (score <= thresholds.bearish) return 'bearish'
  }
  return 'flat'
}

export function buildMlVoteSummary(
  forecastData: unknown,
  perModelRows: PerModelPredictionRow[] = [],
  policy?: MlVoteThresholdPolicy,
): MlVoteSummary | null {
  const data = parsePredictionForecastData(forecastData)
  const trackedModels = predictionModelOrder(data)
  const isTrackedModel = (name: unknown) => trackedModels.includes(normalizeModelName(name))
  const thresholds = resolveVoteThresholds(data, policy)
  const cleanRowsByModel = new Map<string, PerModelPredictionRow>()
  for (const row of perModelRows) {
    const name = String(row.model_name ?? '')
    if (!isTrackedModel(name)) continue
    if (!cleanRowsByModel.has(name)) cleanRowsByModel.set(name, row)
  }
  const cleanRows = [...cleanRowsByModel.values()]
  if (!data && cleanRows.length === 0) return null

  const models = Array.isArray(data?.models)
    ? data.models.filter((model: any) => isTrackedModel(model?.name ?? model?.model_name ?? model))
    : []
  const weights = data?.ensemble_v2?.weights && typeof data.ensemble_v2.weights === 'object'
    ? data.ensemble_v2.weights as Record<string, unknown>
    : {}
  const trackedWeightKeys = Object.keys(weights).filter(isTrackedModel)
  const total = Math.max(trackedModels.length, trackedWeightKeys.length, models.length, cleanRows.length)
  if (total <= 0) return null

  let bullish = 0
  let bearish = 0
  let flat = 0
  if (cleanRows.length > 0) {
    for (const row of cleanRows) {
      // Per-model rows inherit the ensemble trade signal for execution audit.
      // Model voting must use each model's own rank score, not that shared signal.
      const vote = voteFromSignal('', rowRankScore(row), thresholds)
      if (vote === 'bullish') bullish += 1
      else if (vote === 'bearish') bearish += 1
      else flat += 1
    }
  } else {
    for (const model of models) {
      const direction = typeof model === 'string'
        ? ''
        : String(model?.direction ?? model?.signal ?? '').toLowerCase()
      const score = typeof model === 'string' ? null : finiteOrDefault(model?.rank_score ?? model?.confidence, NaN)
      const vote = voteFromSignal(direction, score, thresholds)
      if (vote === 'bullish') bullish += 1
      else if (vote === 'bearish') bearish += 1
      else flat += 1
    }
  }

  const forecastPct = normalizeForecastPct(data?.ensemble_v2?.forecast_pct ?? data?.forecast_pct ?? null)
  const activeWeightCount = trackedWeightKeys.filter((name) => Number(weights[name] ?? 0) > 0).length
  const zeroWeightModels = trackedModels.filter((name) => Object.prototype.hasOwnProperty.call(weights, name) && Number(weights[name] ?? 0) <= 0)

  return {
    bullish,
    bearish,
    flat,
    reported: cleanRows.length || models.length,
    missing: Math.max(0, total - (cleanRows.length || models.length)),
    total,
    forecastPct,
    activeWeightCount,
    zeroWeightModels,
    contributingModels: Array.isArray(data?.ensemble_v2?.contributing_models) ? data.ensemble_v2.contributing_models.filter(isTrackedModel) : [],
    allocatorLearningLedger: data?.ensemble_v2?.allocator_learning_ledger && typeof data.ensemble_v2.allocator_learning_ledger === 'object'
      ? data.ensemble_v2.allocator_learning_ledger as Record<string, unknown>
      : null,
    reason: typeof data?.ensemble_v2?.reason === 'string' ? data.ensemble_v2.reason : null,
    thresholds,
  }
}

function mlVoteReportedCount(summary: Record<string, unknown>): number {
  const reported = Number(summary.reported)
  if (Number.isFinite(reported) && reported >= 0) return Math.floor(reported)
  return ['bullish', 'bearish', 'flat']
    .map((key) => Number(summary[key]))
    .filter((value) => Number.isFinite(value) && value > 0)
    .reduce((sum, value) => sum + Math.floor(value), 0)
}

export function resolveMlVoteSummary(
  persisted: unknown,
  computed: MlVoteSummary | null,
): MlVoteSummary | null {
  const raw = parsePredictionForecastData(persisted)
  if (!raw) return computed

  const total = Number(raw.total)
  const reported = mlVoteReportedCount(raw)
  const validPersisted = Number.isFinite(total)
    && total > 0
    && total <= TRACKED_MODEL_NAMES.length
    && reported >= 0
    && reported <= total
  if (!validPersisted) return computed

  const persistedSummary = raw as unknown as MlVoteSummary
  if (!computed) return persistedSummary

  const computedReported = mlVoteReportedCount(computed as unknown as Record<string, unknown>)
  if (computedReported > reported) return computed
  if (computedReported < reported) return persistedSummary

  // Equal evidence counts prefer the current-date reconstruction because it
  // preserves the canonical Active-8 denominator and explicit missing count.
  const computedTotal = Number(computed.total)
  if (Number.isFinite(computedTotal) && computedTotal >= total) return computed
  return persistedSummary
}

export function buildMlDiagnostics(forecastData: unknown): MlDiagnosticsSummary | null {
  const data = parsePredictionForecastData(forecastData)
  const trackedModels = predictionModelOrder(data)
  const isTrackedModel = (name: unknown) => trackedModels.includes(normalizeModelName(name))
  if (!data) return null

  const ev2 = data.ensemble_v2 && typeof data.ensemble_v2 === 'object'
    ? data.ensemble_v2 as Record<string, any>
    : {}
  const weights = ev2.weights && typeof ev2.weights === 'object'
    ? ev2.weights as Record<string, unknown>
    : {}
  const diagnostics = ev2.ic_weight_diagnostics && typeof ev2.ic_weight_diagnostics === 'object'
    ? ev2.ic_weight_diagnostics as Record<string, any>
    : {}
  const dispersion = data.dispersion_diagnostics && typeof data.dispersion_diagnostics === 'object'
    ? data.dispersion_diagnostics as Record<string, any>
    : {}

  const trackedWeightKeys = Object.keys(weights).filter(isTrackedModel)
  const zeroWeightModels = Array.isArray(dispersion.zero_weight_models)
    ? dispersion.zero_weight_models.filter(isTrackedModel)
    : trackedModels.filter((name) => Object.prototype.hasOwnProperty.call(weights, name) && Number(weights[name] ?? 0) <= 0)
  const contributingModels = Array.isArray(ev2.contributing_models)
    ? ev2.contributing_models.filter(isTrackedModel)
    : []
  const validationBlockedModels = Object.entries(diagnostics)
    .filter(([, detail]) => String((detail as any)?.validation_status ?? '').toUpperCase() === 'FAIL')
    .map(([name]) => name)
    .filter(isTrackedModel)
  const scoreSignalThresholds = ev2.score_signal_thresholds && typeof ev2.score_signal_thresholds === 'object'
    ? ev2.score_signal_thresholds
    : ev2.rank_signal_thresholds && typeof ev2.rank_signal_thresholds === 'object'
      ? ev2.rank_signal_thresholds
      : null

  return {
    totalAlphaModels: trackedModels.length,
    activeWeightCount: trackedWeightKeys.filter((name) => Number(weights[name] ?? 0) > 0).length,
    zeroWeightModels,
    contributingModels,
    validationBlockedModels,
    icWeightScope: typeof ev2.ic_weight_scope === 'string' ? ev2.ic_weight_scope : null,
    scoreSignalThresholds,
    rankSignalThresholds: scoreSignalThresholds,
    forecastCalibration: {
      method: typeof ev2.forecast_calibration_method === 'string' ? ev2.forecast_calibration_method : null,
      source: typeof ev2.forecast_pct_source === 'string' ? ev2.forecast_pct_source : null,
      sampleCount: finiteOrNull(ev2.forecast_calibration_sample_count),
      binSamples: finiteOrNull(ev2.forecast_calibration_bin_samples),
      bin: typeof ev2.forecast_calibration_bin === 'string' || typeof ev2.forecast_calibration_bin === 'number'
        ? ev2.forecast_calibration_bin
        : null,
    },
    dispersion: {
      rawModelCount: finiteOrNull(dispersion.raw_model_count),
      rawRankStd: finiteOrNull(dispersion.raw_rank_std),
      mergeCompression: finiteOrNull(dispersion.merge_compression),
      weightHhi: finiteOrNull(dispersion.weight_hhi),
    },
    timesfmSidecar: buildTimesFmSidecarDiagnostics(data),
    allocatorLearningLedger: ev2.allocator_learning_ledger && typeof ev2.allocator_learning_ledger === 'object'
      ? ev2.allocator_learning_ledger as Record<string, unknown>
      : null,
  }
}

export function buildSparseAllocationSummary(alphaAllocation: unknown): SparseAllocationSummary | null {
  const allocation = parsePredictionForecastData(alphaAllocation)
  if (!allocation) return null
  if (String(allocation.engine ?? '').trim() !== 'sparse_tangent_inverse_risk') return null

  const returnHistorySymbols = Array.isArray(allocation.return_history_symbols)
    ? allocation.return_history_symbols.map(String).filter(Boolean)
    : []
  const opbController = allocation.opb_controller && typeof allocation.opb_controller === 'object'
    ? allocation.opb_controller as Record<string, unknown>
    : null
  const sparseDiagnostics = allocation.sparse_diagnostics && typeof allocation.sparse_diagnostics === 'object'
    ? allocation.sparse_diagnostics as Record<string, unknown>
    : null
  const controller = cleanTextOrNull(allocation.controller)
    ?? cleanTextOrNull(opbController?.controller)
    ?? cleanTextOrNull(opbController?.policy_id)
    ?? DEFAULT_SPARSE_ALLOCATION_CONTROLLER

  return {
    schema_version: 'l4_sparse_allocation_summary_v1',
    source: 'alpha_allocation',
    allocation_method: 'sparse_tangent_inverse_risk_final_allocation',
    input_scope: 'post_l3_5_evidence_fusion_candidates',
    selection_policy: 'positive_expected_edge_sparse_weights_no_forced_fill',
    decision_policy: 'final_owner_no_topk_fallback',
    capacity_policy: 'maximum_capacity_not_minimum_fill',
    upstream_conflict_policy: 'l3_5_flags_conflict_l4_decides_weight_not_drop',
    final_decision_scope: 'buy_hold_weight_zero_to_capacity',
    max_capacity_not_target: true,
    hard_minimum_fill: false,
    allows_empty_portfolio: true,
    zero_selection_allowed: true,
    legacy_topk_fallback_allowed: false,
    legacy_rank_topk_fallback_allowed: false,
    is_final_allocation_owner: true,
    engine: 'sparse_tangent_inverse_risk',
    controller,
    selected: boolFromUnknown(allocation.selected),
    allocation_weight: finiteOrNull(allocation.allocation_weight ?? allocation.single_name_weight),
    buy_signal_count: finiteOrNull(allocation.buy_signal_count),
    allocation_capacity: finiteOrNull(allocation.allocation_capacity),
    sector_concentration_cap: finiteOrNull(allocation.sector_concentration_cap),
    strategy_concentration_cap: finiteOrNull(allocation.strategy_concentration_cap),
    family_concentration_cap: finiteOrNull(allocation.family_concentration_cap),
    return_history_coverage: finiteOrNull(allocation.return_history_coverage),
    return_history_symbol_count: returnHistorySymbols.length || null,
    eligible_for_sparse: boolOrNull(allocation.eligible_for_sparse),
    allocation_rank: finiteOrNull(allocation.allocation_rank),
    expected_return: finiteOrNull(allocation.expected_return),
    expected_return_source: cleanTextOrNull(allocation.expected_return_source),
    positive_expected_edge: boolOrNull(allocation.positive_expected_edge),
    risk_estimate: finiteOrNull(allocation.risk_estimate),
    risk_estimate_source: cleanTextOrNull(allocation.risk_estimate_source),
    selection_reason: cleanTextOrNull(allocation.selection_reason),
    sparse_diagnostics: sparseDiagnostics,
    opb_controller: opbController,
  }
}

export function buildHardGateSummary(input: HardGateSummaryInput): HardGateSummary {
  const boardType = cleanTextOrNull(input.boardType)
  const tradabilityTier = cleanTextOrNull(input.tradabilityTier)
  const recommendationLane = cleanTextOrNull(input.recommendationLane)
  const marketSegment = cleanTextOrNull(input.marketSegment)
  const boardReason = cleanTextOrNull(input.boardReason)
  const persistedRecommendationLane = cleanTextOrNull(input.persistedRecommendationLane)
  const eligibleForMl = boolFromUnknown(input.eligibleForMl)
  const eligibleForPendingBuy = boolFromUnknown(input.eligibleForPendingBuy)
  const liquidityCapacityPassed = input.liquidityCapacityPassed == null
    ? null
    : boolFromUnknown(input.liquidityCapacityPassed)
  // A persisted L0 universe drop (restriction, zero volume, price range) blocks even though
  // L0.5 never ran; a missing universe row (null) is unknown and blocks nothing.
  const universePassed = input.universePassed == null ? null : boolFromUnknown(input.universePassed)
  const hardBlocked = tradabilityTier === 'blocked'
    || boardType === 'ETF'
    || boardType === 'UNKNOWN'
    || liquidityCapacityPassed === false
    || universePassed === false
    || (recommendationLane === 'research_only' && !eligibleForMl && !eligibleForPendingBuy)
  const notes = [
    eligibleForMl ? 'ml_evaluation_allowed' : 'ml_evaluation_blocked',
    eligibleForPendingBuy ? 'pending_buy_allowed' : 'pending_buy_blocked',
    hardBlocked ? 'hard_gate_blocked_from_trade_lane' : 'hard_gate_passed_for_lane',
    liquidityCapacityPassed == null
      ? 'liquidity_capacity_evidence_unavailable'
      : liquidityCapacityPassed
        ? 'liquidity_capacity_passed'
        : 'liquidity_capacity_blocked',
    ...(universePassed === false ? ['universe_dropped_at_l0'] : []),
  ]

  return {
    schema_version: 'l05_hard_gate_summary_v2',
    source: 'board_tradability+persisted_recommendation_governance+screener_funnel_liquidity_capacity',
    decision_policy: 'exclude_untradable_untrusted_or_execution_infeasible_only_not_alpha_ranker',
    gate_scope: 'tradeability_data_trust_liquidity_capacity_pending_buy',
    board_type: boardType,
    tradability_tier: tradabilityTier,
    recommendation_lane: recommendationLane,
    market_segment: marketSegment,
    board_reason: boardReason,
    persisted_recommendation_lane: persistedRecommendationLane,
    eligible_for_ml: eligibleForMl,
    eligible_for_pending_buy: eligibleForPendingBuy,
    ml_slate_allowed: eligibleForMl && !hardBlocked,
    pending_buy_blocked: !eligibleForPendingBuy || hardBlocked,
    hard_blocked: hardBlocked,
    liquidity_policy_version: cleanTextOrNull(input.liquidityPolicyVersion),
    liquidity_policy_checksum: cleanTextOrNull(input.liquidityPolicyChecksum),
    liquidity_metric: cleanTextOrNull(input.liquidityMetric),
    liquidity_observed_sessions: finiteOrNull(input.liquidityObservedSessions),
    median_daily_traded_value_twd: finiteOrNull(input.medianDailyTradedValueTwd),
    min_median_daily_traded_value_twd: finiteOrNull(input.minMedianDailyTradedValueTwd),
    liquidity_capacity_passed: liquidityCapacityPassed,
    universe_passed: universePassed,
    maturity_impact: cleanTextOrNull(input.maturityImpact),
    notes,
  }
}

export function buildMlVoteWatchPoint(summary: MlVoteSummary | null): string | null {
  if (!summary) return null
  const forecast = summary.forecastPct == null ? 'n/a' : summary.forecastPct.toFixed(1)
  const thresholds = summary.thresholds
    ? `, bullish_threshold=${summary.thresholds.bullish.toFixed(3)}, bearish_threshold=${summary.thresholds.bearish.toFixed(3)}, regime=${summary.thresholds.regime}`
    : ''
  return `ML ensemble: bullish=${summary.bullish}/${summary.total}, bearish=${summary.bearish}/${summary.total}, flat=${summary.flat}/${summary.total}, missing=${summary.missing}/${summary.total}, 5bar_forecast=${forecast}%${thresholds}`
}

export function buildMarketStructureWatchPoint(alphaContext: any): string | null {
  const structure = alphaContext?.risk_overlay?.structure_detail
  if (!structure || typeof structure !== 'object') return null
  const poc = structure.poc_price
  const low = structure.fair_value_low
  const high = structure.fair_value_high
  const optimisticLow = structure.optimistic_value_low
  const optimisticHigh = structure.optimistic_value_high
  const optimisticStatus = structure.optimistic_value_status
  const upsideToOptimisticHighPct = structure.upside_to_optimistic_high_pct
  const location = structure.price_location ?? 'unknown'
  if (poc == null && low == null && high == null && location === 'unknown') return null
  const windowStart = structure.window_start_date
  const windowEnd = structure.window_end_date
  const latestClose = structure.latest_close
  const windowText = windowStart && windowEnd ? `, window=${windowStart}~${windowEnd}` : ''
  const latestText = latestClose != null ? `, latest_close=${latestClose}` : ''
  const optimisticText = optimisticLow != null || optimisticHigh != null
    ? `, optimistic_value=${optimisticLow ?? 'n/a'}~${optimisticHigh ?? 'n/a'}`
    : ''
  const optimisticStatusText = optimisticStatus ? `, optimistic_status=${optimisticStatus}` : ''
  const upsideText = upsideToOptimisticHighPct != null
    ? `, upside_to_optimistic_high_pct=${upsideToOptimisticHighPct}`
    : ''
  return `Market structure: POC=${poc ?? 'n/a'}, fair_value=${low ?? 'n/a'}~${high ?? 'n/a'}${optimisticText}${optimisticStatusText}${upsideText}, location=${location}${windowText}${latestText}`
}

export function appendUniqueWatchPoint(points: string[], next: string | null): string[] {
  if (!next) return points
  const key = next.split(':', 1)[0]
  if (points.some((point) => point.startsWith(`${key}:`))) return points
  return [...points, next]
}
