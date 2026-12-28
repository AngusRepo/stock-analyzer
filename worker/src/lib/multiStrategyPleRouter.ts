import {
  STRATEGY_FORMAL_LABELER_VERSION,
  assessCandidateAgainstStrategySpecs,
  deriveStrategyRawSignals,
  deriveStrategyThresholdScores,
  assessStrategySpecEvaluability,
  normalizeStrategySpecGovernance,
  strategySpecForSemanticV2Challenger,
  validateStrategySpec,
  type StrategyCandidateInput,
  type StrategyEvidenceMode,
  type StrategyFamilyId,
  type StrategyOwnerType,
  type StrategySpec,
} from './strategySpec'
import type { AlphaFrameworkBucket, AlphaFrameworkRegime } from './tradingConfig'
import { SELECTION_ROUTE_SEMANTIC_VERSION } from './evidenceContracts'
import type { StrategyCandidatePoolCandidate, StrategyQueueDecision } from './strategyCandidatePool'
import {
  buildMissingStrategySimilarityGraphEvidence,
  type StrategySimilarityGraphEvidence,
} from './strategyPortfolioMetrics'

export const STRATEGY_LABELER_VERSION = STRATEGY_FORMAL_LABELER_VERSION
export const STRATEGY_AFFINITY_VERSION = 'strategy-raw-quality-affinity-v1'
export const STRATEGY_AFFINITY_CHALLENGER_VERSION = 'strategy-threshold-margin-affinity-v2'
export const STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION = SELECTION_ROUTE_SEMANTIC_VERSION
export const FINLAB_PORTFOLIO_INTELLIGENCE_VERSION = 'strategy-portfolio-evidence-v2'
export const MULTI_STRATEGY_PLE_ROUTER_VERSION = 'multi-strategy-policy-router-v2'
export const L15_MARGINAL_SLATE_BUILDER_VERSION = 'l15-continuous-full-universe-priority-v4'
export const ACTIVE_8_ML_TEACHERS = [
  'LightGBM',
  'XGBoost',
  'ExtraTrees',
  'TabM',
  'GNN',
  'DLinear',
  'PatchTST',
  'iTransformer',
] as const

export type StrategyRouterDecision = 'ml_slate' | 'observe_only' | 'research_only' | 'capacity_overflow'

export interface L15RouteContrastEvidence {
  schema_version: 'l15-route-contrast-v1'
  slate_builder_version: string
  incumbent: { version: string; score: number }
  challenger: { version: string; score: number }
  serving_arm: 'incumbent' | 'challenger'
  effect_scope: 'dispatch_priority_only'
  allocation_weight_applied: false
}

export interface StrategyPortfolioMetrics {
  strategy_metric_status?: 'ready' | 'reward_only' | 'backtest_only' | 'decision_log_only' | 'insufficient_samples' | 'research_only' | 'no_evidence'
  metric_reason?: string
  metric_sample_count?: number
  metric_sources?: string[]
  rolling_sharpe: number
  max_drawdown: number
  recent_alpha: number
  return_correlation: number
  holding_overlap: number
  turnover: number
  factor_return: number
  factor_crowding: number
  centrality: number
  ic: number
  rank_ic: number
  shapley_contribution: number
  regime_performance: number
  live_backtest_divergence: number
  reliability: number
  crowding_score: number
  diversification_value: number
  prior_weight: number
}

export interface StrategyPortfolioPriorSnapshot {
  version: typeof FINLAB_PORTFOLIO_INTELLIGENCE_VERSION
  strategy_similarity_graph: StrategySimilarityGraphEvidence
  strategy_metric_status: Record<string, string>
  strategy_metric_reason: Record<string, string>
  strategy_metric_sample_count: Record<string, number>
  strategy_prior_weight: Record<string, number>
  family_prior_weight: Partial<Record<StrategyFamilyId, number>>
  strategy_reliability: Record<string, number>
  strategy_crowding_score: Record<string, number>
  strategy_diversification_value: Record<string, number>
  strategy_metrics: Record<string, StrategyPortfolioMetrics>
  strategy_weights: Record<string, number>
  family_weights: Partial<Record<StrategyFamilyId, number>>
  strategy_crowding: Record<string, number>
  family_crowding: Partial<Record<StrategyFamilyId, number>>
  strategy_cluster_id: Record<string, string>
  strategy_cluster_crowding_score: Record<string, number>
  strategy_cluster_uniqueness_score: Record<string, number>
  effective_strategy_count: number
}

export interface MultiStrategyPleRouterComponents {
  [key: string]: number
  active_strategy_support: number
  challenger_raw_active_strategy_support: number
  challenger_residualized_active_strategy_support: number
  challenger_duplicate_support_discount: number
  challenger_effective_strategy_support_count: number
  challenger_route_score: number
  challenger_risk_adjusted_affinity: number
  challenger_uncertainty: number
  strategy_affinity_evidence_count: number
  raw_signal_quality: number
  cross_family_bonus: number
  same_family_crowding_penalty: number
  strategy_prior_weight: number
  family_prior_weight: number
  strategy_reliability: number
  strategy_crowding_score: number
  strategy_diversification_value: number
  diversity_contribution: number
  risk_adjusted_affinity: number
  uncertainty: number
  teacher_alignment: number
  teacher_alignment_contribution: number
  teacher_label_count: number
  teacher_alignment_missing: number
  runtime_teacher_evidence_count: number
  runtime_teacher_evidence_missing: number
  research_signal_count: number
  market_heat_score: number
  market_heat_contribution: number
  market_heat_alpha: number
  route_veto_authoritative: number
  route_below_diagnostic_floor: number
  evidence_alignment: number
  evidence_coverage: number
  continuous_weight_multiplier: number
}

export interface MultiStrategyPleAnnotatedCandidate extends StrategyCandidatePoolCandidate {
  strategy_challenger_affinity_version?: typeof STRATEGY_AFFINITY_CHALLENGER_VERSION
  strategy_labeler_version?: typeof STRATEGY_LABELER_VERSION
  strategy_challenger_affinity_vector?: Record<string, number>
  strategy_incumbent_threshold_affinity_vector?: Record<string, number>
  strategy_challenger_hit_vector?: Record<string, number>
  strategy_challenger_evaluable_vector?: Record<string, number>
  strategy_affinity_version?: typeof STRATEGY_AFFINITY_VERSION
  strategy_affinity_vector?: Record<string, number>
  strategy_match_strength_vector?: Record<string, number>
  strategy_threshold_margin_vector?: Record<string, number>
  strategy_affinity_evidence_count_vector?: Record<string, number>
  strategy_weak_label_vector?: Record<string, number>
  strategy_hit_vector?: Record<string, number>
  strategy_pre_regime_setup_hit_vector?: Record<string, number>
  strategy_regime_eligible_vector?: Record<string, number>
  strategy_formal_veto_reason_vector?: Record<string, string | null>
  strategy_counterfactual_affinity_vector?: Record<string, number>
  strategy_counterfactual_production_effect_vector?: Record<string, number>
  strategy_production_weight_vector?: Record<string, number>
  strategy_position_weight_vector?: Record<string, number>
  strategy_challenger_position_weight_vector?: Record<string, number>
  strategy_raw_position_weight_vector?: Record<string, number>
  strategy_overlap_vector?: Record<string, number>
  strategy_evaluable_vector?: Record<string, number>
  strategy_unavailable_reason_vector?: Record<string, string | null>
  strategy_family_affinity?: Partial<Record<StrategyFamilyId, number>>
  strategy_portfolio_prior?: StrategyPortfolioPriorSnapshot
  strategy_router_version?: typeof MULTI_STRATEGY_PLE_ROUTER_VERSION
  strategy_router_score?: number
  strategy_incumbent_route_score?: number
  l15_route_contrast?: L15RouteContrastEvidence
  candidate_route_score?: number
  ml_slate_eligibility?: number
  family_exposure?: Partial<Record<StrategyFamilyId, number>>
  diversity_contribution?: number
  risk_adjusted_affinity?: number
  uncertainty?: number
  runtime_teacher_evidence?: Record<string, number>
  strategy_challenger_route_score?: number
  strategy_challenger_route_version?: string
  runtime_teacher_evidence_source?: 'historical_verified_cache' | 'candidate_supplied_runtime_evidence' | 'missing_runtime_teacher_cache'
  ml_teacher_labels?: Record<string, number>
  market_heat_score?: number
  market_heat_contribution?: number
  strategy_router_decision?: StrategyRouterDecision
  strategy_router_reason?: string
  strategy_router_components?: MultiStrategyPleRouterComponents
  marginal_utility_score?: number
  marginal_utility_rank?: number
  marginal_utility_components?: Record<string, number>
}

interface StrategyLabel {
  strategy_id: string
  family_id: StrategyFamilyId
  variant_id: string
  alpha_bucket: AlphaFrameworkBucket
  owner_type: StrategyOwnerType
  status: StrategySpec['status']
  production_owner: boolean
  production_weight_multiplier: number
  affinity: number
  match_strength: number
  threshold_margin: number
  affinity_evidence_count: number
  challenger_affinity: number
  weak_label: number
  strategy_hit: number
  pre_regime_setup_hit: number
  regime_eligible: number
  formal_veto_reason: string | null
  counterfactual_affinity: number
  counterfactual_production_effect: 0
  position_weight: number
  overlap: number
  evaluable: boolean
  unavailable_reason: string | null
}

interface CandidateLabelState<T extends StrategyCandidatePoolCandidate> {
  candidate: T
  symbol: string
  raw_quality: number
  labels: StrategyLabel[]
}

export interface StrategyThresholdMarginAffinityAssessment {
  evaluable: boolean
  unavailableReasons: string[]
  matched: boolean
  match: ReturnType<typeof assessCandidateAgainstStrategySpecs>['matches'][number] | null
  preRegimeMatched: boolean
  regimeEligible: boolean
  formalVetoReason: string | null
  counterfactualAffinity: number
  configuredWeight: number
  productionWeight: number
  regimeWeight: number
  productionOwner: boolean
  statusMultiplier: number
  challengerAffinity: number
}

export interface StrategyThresholdMarginAffinityPolicy {
  configuredWeight: number
  productionWeight: number
  regimeWeight: number
  productionOwner: boolean
  statusMultiplier: number
}

export interface MultiStrategyPleRoutingPlan<T extends StrategyCandidatePoolCandidate = StrategyCandidatePoolCandidate> {
  version: typeof MULTI_STRATEGY_PLE_ROUTER_VERSION
  labeler_version: typeof STRATEGY_LABELER_VERSION
  portfolio_intelligence_version: typeof FINLAB_PORTFOLIO_INTELLIGENCE_VERSION
  selection_order: 'l1_full_universe_labeler_l125_finlab_portfolio_l15_ple_router'
  source_universe_count: number
  max_slate_size: number
  l0Annotated: Array<T & MultiStrategyPleAnnotatedCandidate>
  mlSlate: Array<T & MultiStrategyPleAnnotatedCandidate>
  observeOnly: Array<T & MultiStrategyPleAnnotatedCandidate>
  telemetry: {
    strategy_count: number
    labeled_candidates: number
    matched_candidates: number
    active_labeled_candidates: number
    strategy_matrix_candidate_count: number
    strategy_matrix_strategy_count: number
    strategy_matrix_cell_count: number
    strategy_matrix_expected_cell_count: number
    strategy_matrix_coverage_ratio: number
    strategy_similarity_component_count: number
    strategy_similarity_effective_strategy_count: number
    strategy_similarity_edge_count: number
    strategy_similarity_evidence_source?: string
    strategy_similarity_algorithm_owner?: string
    strategy_similarity_medoid_algorithm?: string
    strategy_similarity_blocked_reason?: string
    /** @deprecated Read historical funnel rows only. New runtime writes blocked_reason. */
    strategy_similarity_degraded_reason?: string
    strategy_metric_status_counts: Record<string, number>
    strategy_metric_ready_count: number
    strategy_metric_no_evidence_count: number
    ml_slate_count: number
    observe_only_count: number
    capacity_overflow_count: number
    capacity_policy: 'continuous_weight_full_active_strategy_universe'
    slate_selection_policy: typeof L15_MARGINAL_SLATE_BUILDER_VERSION
    min_route_score: number
    min_route_score_source: 'config_explicit' | 'promoted_route_calibration_artifact' | 'adaptive_route_score_distribution' | 'adaptive_no_active_scores'
    route_score_distribution: Record<'p10' | 'p25' | 'p50' | 'p75' | 'p90', number | null>
    route_score_above_floor_count: number
    route_score_below_floor_count: number
    route_gate_authority: 'continuous_weight_promoted' | 'continuous_weight_unvalidated'
    route_veto_applied: boolean
    route_veto_candidate_count: number
    route_priority_only_candidate_count: number
    teacher_label_available_count: number
    teacher_label_missing_count: number
    teacher_label_contract: 'training_teacher_labels_offline_runtime_teacher_evidence_optional'
    runtime_teacher_evidence_policy: 'previous_trading_day_or_latest_verified_cache_no_same_day_l2_l3_dependency'
    runtime_teacher_evidence_available_count: number
    runtime_teacher_evidence_missing_count: number
    performance_weight_owner: 'ple_portfolio_metrics' | 'formal_evidence_owner'
    strategy_usage: Record<string, number>
    family_usage: Partial<Record<StrategyFamilyId, number>>
    previous_slate_count: number
    temporal_intersection_count: number
    temporal_jaccard: number | null
    previous_list_recall: number | null
    fresh_share: number | null
  }
}

export interface MultiStrategyPleRoutingOptions {
  maxSlateSize: number
  evidenceMode?: StrategyEvidenceMode
  regime?: AlphaFrameworkRegime | string | null
  strategyWeights?: Record<string, number>
  productionStrategyWeights?: Record<string, number>
  performanceWeightOwner?: 'ple_portfolio_metrics' | 'formal_evidence_owner'
  strategyPortfolioMetrics?: Record<string, Partial<StrategyPortfolioMetrics>>
  strategySimilarityGraphEvidence?: StrategySimilarityGraphEvidence | null
  runtimeTeacherEvidence?: Record<string, Record<string, number>>
  /** @deprecated Daily routing should pass runtimeTeacherEvidence; this alias is kept for backcompat/tests. */
  mlTeacherLabels?: Record<string, Record<string, number>>
  minRouteScore?: number
  strategySimilarityEdgeThreshold?: number | null
  strategySimilarityThresholdQuantile?: number | null
  previousSlateSymbols?: string[]
  promotedRouteCalibration?: { runId: string; routeVersion: string; routeFloor: number | null } | null
}

export interface StrategySimilarityEvidencePayload {
  input_scope: 'mature_oof_residual_returns_with_same_day_overlap_diagnostic'
  strategies: Array<{
    strategy_id: string
    family_id?: string | null
    symbols: string[]
    oof_returns: Array<{
      signal_date: string
      residual_return: number
      sample_count: number
    }>
  }>
  edge_threshold?: number | null
  threshold_quantile?: number | null
  random_state: number
}

function finiteNumber(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function cleanText(value: unknown): string {
  return String(value ?? '').trim()
}

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value))
}

function round3(value: number): number {
  return Math.round(value * 1000) / 1000
}

function uniqueTexts(values: unknown[]): string[] {
  return [...new Set(values.map(cleanText).filter(Boolean))]
}

function eligibleForMl(candidate: StrategyCandidatePoolCandidate): boolean {
  if (candidate.restricted === true) return false
  if (candidate.eligible_for_ml === false || candidate.eligible_for_ml === 0) return false
  const segment = cleanText(candidate.market_segment).toUpperCase()
  if (segment === 'EMERGING') return false
  return true
}

function specRegimeWeight(spec: StrategySpec, regime?: string | null): number {
  const current = cleanText(regime).toLowerCase()
  if (!current || current === 'unknown' || current === 'all') return 1
  return spec.supportedRegimes.map(String).map((item) => item.toLowerCase()).includes(current) ? 1 : 0
}

function specCanEnterMlSlate(spec: StrategySpec): boolean {
  return spec.status === 'active' && spec.ownerType === 'strategy' && spec.promotionStatus === 'production'
}

function resolveNormalizedStrategyThresholdMarginAffinityPolicy(
  spec: StrategySpec,
  options: Pick<MultiStrategyPleRoutingOptions, 'regime' | 'strategyWeights' | 'productionStrategyWeights'>,
): StrategyThresholdMarginAffinityPolicy {
  const regimeWeight = specRegimeWeight(spec, options.regime)
  const configuredWeight = options.strategyWeights == null
    ? 1
    : finiteNumber(options.strategyWeights[spec.id]) ?? 0
  const productionWeight = options.productionStrategyWeights == null
    ? 1
    : finiteNumber(options.productionStrategyWeights[spec.id]) ?? 0
  const productionOwner = specCanEnterMlSlate(spec) && configuredWeight > 0 && productionWeight > 0
  const statusMultiplier = productionOwner
    ? 1
    : spec.status === 'candidate'
      ? 0.75
      : spec.status === 'shadow'
        ? 0.55
        : 0.3
  return { configuredWeight, productionWeight, regimeWeight, productionOwner, statusMultiplier }
}

export function resolveStrategyThresholdMarginAffinityPolicy(
  specInput: StrategySpec,
  options: Pick<MultiStrategyPleRoutingOptions, 'regime' | 'strategyWeights' | 'productionStrategyWeights'> = {},
): StrategyThresholdMarginAffinityPolicy {
  return resolveNormalizedStrategyThresholdMarginAffinityPolicy(
    normalizeStrategySpecGovernance(specInput),
    options,
  )
}

export function assessStrategyThresholdMarginAffinity(
  candidate: StrategyCandidateInput,
  specInput: StrategySpec,
  options: Pick<MultiStrategyPleRoutingOptions, 'regime' | 'strategyWeights' | 'productionStrategyWeights' | 'evidenceMode'> = {},
): StrategyThresholdMarginAffinityAssessment {
  const spec = normalizeStrategySpecGovernance(specInput)
  const policy = resolveNormalizedStrategyThresholdMarginAffinityPolicy(spec, options)
  const evaluationOptions = { evidenceMode: options.evidenceMode }
  const evaluability = assessStrategySpecEvaluability(candidate, spec, evaluationOptions)
  const assessment = evaluability.evaluable
    ? assessCandidateAgainstStrategySpecs(candidate, [spec], evaluationOptions)
    : { matches: [] }
  const match = assessment.matches[0] ?? null
  const preRegimeMatched = match != null
  const regimeEligible = policy.regimeWeight > 0
  const matched = preRegimeMatched && regimeEligible
  const counterfactualAffinity = match
    ? round3(clamp(match.matchStrength * 100 * policy.configuredWeight * policy.statusMultiplier, 0, 100))
    : 0
  return {
    evaluable: evaluability.evaluable,
    unavailableReasons: evaluability.unavailableReasons,
    matched,
    match,
    preRegimeMatched,
    regimeEligible,
    formalVetoReason: preRegimeMatched && !regimeEligible
      ? `unsupported_regime:${cleanText(options.regime).toLowerCase() || 'unknown'}`
      : null,
    counterfactualAffinity,
    ...policy,
    challengerAffinity: matched && match
      ? round3(clamp(
        match.matchStrength
          * 100
          * policy.configuredWeight
          * policy.regimeWeight
          * policy.statusMultiplier
          * (policy.productionOwner ? policy.productionWeight : 1),
        0,
        100,
      ))
      : 0,
  }
}

function strategyInputFromCandidate(candidate: StrategyCandidatePoolCandidate): StrategyCandidateInput {
  return {
    ...candidate,
    score_v2: candidate.score_v2 ?? candidate.score_components,
  }
}

function rawSignalQuality(candidate: StrategyCandidatePoolCandidate, evidenceMode?: StrategyEvidenceMode): number {
  const raw = deriveStrategyRawSignals(strategyInputFromCandidate(candidate), { evidenceMode })
  const trendScore =
    clamp((finiteNumber(raw.closeAboveMa20Pct) ?? 0) * 180, -12, 18)
    + clamp((finiteNumber(raw.closeAboveMa60Pct) ?? 0) * 120, -10, 14)
    + clamp(((finiteNumber(raw.volumeExpansion20) ?? 1) - 0.8) * 18, -6, 16)
    + clamp((finiteNumber(raw.return20d) ?? 0) * 80, -8, 12)
  const flowScore =
    clamp(Math.sign(finiteNumber(raw.brokerNetAmount5d) ?? 0) * Math.log10(Math.abs(finiteNumber(raw.brokerNetAmount5d) ?? 0) + 1), -10, 14)
    + clamp(Math.sign(finiteNumber(raw.foreignTrustNet5d) ?? 0) * Math.log10(Math.abs(finiteNumber(raw.foreignTrustNet5d) ?? 0) + 1), -8, 12)
    + clamp((finiteNumber(raw.brokerCount) ?? 0) / 3, 0, 8)
    - clamp((finiteNumber(raw.brokerConcentration) ?? 0) * 8, 0, 8)
  const qualityScore =
    clamp((finiteNumber(raw.revenueGrowthYoY) ?? 0) / 4, -8, 12)
    + clamp((finiteNumber(raw.monthlyRevenueYoY) ?? 0) / 4, -8, 12)
    + clamp((finiteNumber(raw.roe) ?? 0) / 2, -4, 12)
    + clamp((finiteNumber(raw.eps) ?? 0) * 2, -6, 12)
  return round3(clamp(45 + trendScore * 0.32 + flowScore * 0.32 + qualityScore * 0.24, 0, 100))
}

/**
 * Single-source-of-truth nested signal keys read directly by `marketHeatScore`
 * in this module (used by streaming relabel pruning so runtime-read signals
 * outside strategy specs are never stripped).
 */
export const PLE_ROUTER_REQUIRED_SIGNAL_KEYS = {
  technicalIndicators: ['rsi14', 'adx14', 'macdHist'] as const,
  factorSignals: ['rsi14'] as const,
}

function marketHeatScore(candidate: StrategyCandidatePoolCandidate, evidenceMode?: StrategyEvidenceMode): number {
  const input = strategyInputFromCandidate(candidate)
  const raw = deriveStrategyRawSignals(input, { evidenceMode })
  const scores = deriveStrategyThresholdScores(input)
  const return5d = finiteNumber(raw.return5d)
  const return20d = finiteNumber(raw.return20d)
  const return60d = finiteNumber(raw.return60d)
  const closeAboveMa20Pct = finiteNumber(raw.closeAboveMa20Pct)
  const closeAboveMa60Pct = finiteNumber(raw.closeAboveMa60Pct)
  const volumeExpansion20 = finiteNumber(raw.volumeExpansion20)
  const rsi14 = finiteNumber(raw.technicalIndicators?.rsi14) ?? finiteNumber(raw.factorSignals?.rsi14)
  const adx14 = finiteNumber(raw.technicalIndicators?.adx14)
  const macdHist = finiteNumber(raw.technicalIndicators?.macdHist)
  const flowAmount = finiteNumber(raw.brokerNetAmount5d) ?? 0
  const flowShares = finiteNumber(raw.foreignTrustNet5d) ?? 0

  const trendHeat =
    clamp((closeAboveMa20Pct ?? 0) * 260, -10, 22)
    + clamp((closeAboveMa60Pct ?? 0) * 150, -8, 16)
    + clamp((adx14 ?? 0) / 2.5, 0, 12)
    + (macdHist != null && macdHist > 0 ? 4 : 0)
  const momentumHeat =
    clamp((return5d ?? 0) * 140, -8, 15)
    + clamp((return20d ?? 0) * 100, -10, 24)
    + clamp((return60d ?? 0) * 45, -8, 16)
    + clamp(scores.momentumScore * 1.6, 0, 24)
  const volumeHeat = clamp(((volumeExpansion20 ?? 1) - 1.0) * 24, -6, 24)
  const flowHeat =
    clamp(Math.sign(flowAmount) * Math.log10(Math.abs(flowAmount) + 1), -6, 12)
    + clamp(Math.sign(flowShares) * Math.log10(Math.abs(flowShares) + 1), -5, 10)
    + clamp((finiteNumber(raw.brokerCount) ?? 0) / 2, 0, 7)
  const exhaustionPenalty =
    (rsi14 != null && rsi14 >= 82 ? 10 : 0)
    + (rsi14 != null && rsi14 >= 74 ? 4 : 0)
    + (volumeExpansion20 != null && volumeExpansion20 > 3.5 ? 4 : 0)

  return round3(clamp(
    16
    + trendHeat * 0.28
    + momentumHeat * 0.34
    + volumeHeat * 0.24
    + flowHeat * 0.14
    - exhaustionPenalty,
    0,
    100,
  ))
}

function buildCandidateLabelStates<T extends StrategyCandidatePoolCandidate>(
  candidates: T[],
  specs: StrategySpec[],
  options: MultiStrategyPleRoutingOptions,
): CandidateLabelState<T>[] {
  const normalizedSpecs = specs
    .filter((spec) => spec.status !== 'retired')
    .map(normalizeStrategySpecGovernance)
    .filter((spec) => validateStrategySpec(spec).ok)

  return candidates.map((candidate) => {
    const labels: StrategyLabel[] = []
    const rawQuality = rawSignalQuality(candidate, options.evidenceMode)
    for (const spec of normalizedSpecs) {
      const thresholdAssessment = assessStrategyThresholdMarginAffinity(candidate, spec, options)
      const {
        evaluable,
        match,
        matched,
        configuredWeight,
        productionWeight,
        regimeWeight,
        productionOwner,
        statusMultiplier,
      } = thresholdAssessment
      labels.push({
        strategy_id: spec.id,
        family_id: spec.familyId!,
        variant_id: spec.variantId!,
        alpha_bucket: spec.alphaBucket,
        owner_type: spec.ownerType!,
        status: spec.status,
        production_owner: productionOwner,
        production_weight_multiplier: productionWeight,
        affinity: matched
          ? round3(clamp(
            rawQuality
              * configuredWeight
              * regimeWeight
              * statusMultiplier
              * (productionOwner ? productionWeight : 1),
            0,
            100,
          ))
          : 0,
        challenger_affinity: thresholdAssessment.challengerAffinity,
        match_strength: match?.matchStrength ?? 0,
        threshold_margin: match?.thresholdMargin ?? 0,
        affinity_evidence_count: match?.evidenceCount ?? 0,
        weak_label: 0,
        strategy_hit: matched ? 1 : 0,
        pre_regime_setup_hit: thresholdAssessment.preRegimeMatched ? 1 : 0,
        regime_eligible: thresholdAssessment.regimeEligible ? 1 : 0,
        formal_veto_reason: thresholdAssessment.formalVetoReason,
        counterfactual_affinity: thresholdAssessment.counterfactualAffinity,
        counterfactual_production_effect: 0,
        position_weight: 0,
        overlap: 0,
        evaluable,
        unavailable_reason: evaluable ? null : thresholdAssessment.unavailableReasons.join('|'),
      })
    }
    const matchedAffinityTotal = labels.reduce((sum, item) => sum + (item.strategy_hit > 0 ? item.affinity : 0), 0)
    for (const label of labels) {
      label.weak_label = round3(label.affinity / 100)
      label.position_weight = label.strategy_hit > 0
        ? round3(label.affinity / Math.max(1, matchedAffinityTotal))
        : 0
    }
    return {
      candidate,
      symbol: cleanText(candidate.symbol).toUpperCase(),
      raw_quality: rawQuality,
      labels,
    }
  })
}

function countBy<T extends string>(values: T[]): Record<T, number> {
  const out = {} as Record<T, number>
  for (const value of values) out[value] = (out[value] ?? 0) + 1
  return out
}

function average(values: number[], fallback = 0): number {
  const clean = values.filter((value) => Number.isFinite(value))
  if (!clean.length) return fallback
  return clean.reduce((sum, value) => sum + value, 0) / clean.length
}

function percentile(values: number[], q: number): number | null {
  const clean = values.filter((value) => Number.isFinite(value)).sort((a, b) => a - b)
  if (!clean.length) return null
  const idx = Math.min(clean.length - 1, Math.max(0, Math.round((clean.length - 1) * clamp(q, 0, 1))))
  return round3(clean[idx])
}

function routeScoreDistribution(values: number[]): Record<'p10' | 'p25' | 'p50' | 'p75' | 'p90', number | null> {
  return {
    p10: percentile(values, 0.10),
    p25: percentile(values, 0.25),
    p50: percentile(values, 0.50),
    p75: percentile(values, 0.75),
    p90: percentile(values, 0.90),
  }
}

function resolveAdaptiveRouteFloor<T extends StrategyCandidatePoolCandidate>(
  annotated: Array<T & MultiStrategyPleAnnotatedCandidate>,
  options: MultiStrategyPleRoutingOptions,
): { value: number; source: MultiStrategyPleRoutingPlan['telemetry']['min_route_score_source']; distribution: Record<'p10' | 'p25' | 'p50' | 'p75' | 'p90', number | null> } {
  const explicit = finiteNumber(options.minRouteScore)
  const scores = annotated
    .filter((candidate) => (candidate.strategy_pool_ids ?? []).length > 0 && eligibleForMl(candidate))
    .map((candidate) => finiteNumber(candidate.strategy_router_score))
    .filter((score): score is number => score != null)
  const distribution = routeScoreDistribution(scores)
  if (explicit != null) {
    return { value: round3(clamp(explicit, 0, 100)), source: 'config_explicit', distribution }
  }
  if (options.promotedRouteCalibration?.routeVersion === STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION
    && options.promotedRouteCalibration.routeFloor != null) {
    return {
      value: round3(clamp(options.promotedRouteCalibration.routeFloor, 0, 100)),
      source: 'promoted_route_calibration_artifact',
      distribution,
    }
  }
  if (!scores.length) {
    return { value: 20, source: 'adaptive_no_active_scores', distribution }
  }
  const p75 = distribution.p75 ?? 20
  const p50 = distribution.p50 ?? p75
  const adaptive = clamp((p75 * 0.65) + (p50 * 0.35), 10, 24)
  return { value: round3(adaptive), source: 'adaptive_route_score_distribution', distribution }
}

function jaccard(a: Set<string>, b: Set<string>): number {
  if (!a.size && !b.size) return 0
  let intersection = 0
  for (const value of a) if (b.has(value)) intersection += 1
  return intersection / Math.max(1, a.size + b.size - intersection)
}

function overrideNumber<T extends keyof StrategyPortfolioMetrics>(
  overrides: Partial<StrategyPortfolioMetrics> | undefined,
  key: T,
  fallback: number,
): number {
  const value = finiteNumber(overrides?.[key])
  return value == null ? fallback : value
}

function computeReliability(metrics: Pick<StrategyPortfolioMetrics,
  'rolling_sharpe' | 'max_drawdown' | 'recent_alpha' | 'factor_return' | 'ic' | 'rank_ic' | 'regime_performance' | 'live_backtest_divergence'
>): number {
  const sharpeScore = clamp((metrics.rolling_sharpe + 1) / 3, 0, 1)
  const drawdownScore = 1 - clamp(metrics.max_drawdown, 0, 1)
  const alphaScore = clamp(0.5 + metrics.recent_alpha * 5, 0, 1)
  const factorReturnScore = clamp(0.5 + metrics.factor_return * 5, 0, 1)
  const icScore = clamp(0.5 + average([metrics.ic, metrics.rank_ic]) * 3, 0, 1)
  const regimeScore = clamp(0.5 + metrics.regime_performance * 2, 0, 1)
  const divergenceScore = 1 - clamp(metrics.live_backtest_divergence, 0, 1)
  return round3(
    sharpeScore * 0.22
    + drawdownScore * 0.18
    + alphaScore * 0.14
    + factorReturnScore * 0.04
    + icScore * 0.18
    + regimeScore * 0.12
    + divergenceScore * 0.12,
  )
}

function computeCrowdingScore(metrics: Pick<StrategyPortfolioMetrics,
  'return_correlation' | 'holding_overlap' | 'turnover' | 'factor_crowding' | 'centrality'
>): number {
  return round3(clamp(
    metrics.holding_overlap * 0.35
    + metrics.return_correlation * 0.25
    + metrics.turnover * 0.12
    + metrics.factor_crowding * 0.2
    + metrics.centrality * 0.08,
    0,
    1,
  ))
}

function computeDiversificationValue(metrics: Pick<StrategyPortfolioMetrics,
  'return_correlation' | 'holding_overlap' | 'factor_crowding'
>): number {
  return round3(clamp(
    1 - (metrics.holding_overlap * 0.4 + metrics.return_correlation * 0.35 + metrics.factor_crowding * 0.25),
    0,
    1,
  ))
}

function computePriorWeight(metrics: Pick<StrategyPortfolioMetrics,
  'reliability' | 'crowding_score' | 'diversification_value' | 'shapley_contribution'
>): number {
  return round3(clamp(
    0.2
    + metrics.reliability * 0.85
    + metrics.diversification_value * 0.5
    - metrics.crowding_score * 0.35
    + Math.max(0, metrics.shapley_contribution) * 0.25,
    0.15,
    1.8,
  ))
}

function parseNumberRecord(value: unknown): Record<string, number> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return {}
  const out: Record<string, number> = {}
  for (const [key, rawValue] of Object.entries(value as Record<string, unknown>)) {
    const cleanKey = cleanText(key)
    const n = finiteNumber(rawValue)
    if (cleanKey && n != null) out[cleanKey] = round3(n)
  }
  return out
}

function runtimeTeacherEvidenceForCandidate(
  candidate: StrategyCandidatePoolCandidate,
  options: MultiStrategyPleRoutingOptions,
): { labels: Record<string, number>; source: MultiStrategyPleAnnotatedCandidate['runtime_teacher_evidence_source'] } {
  const symbol = cleanText(candidate.symbol).toUpperCase()
  const runtime = options.runtimeTeacherEvidence?.[symbol]
    ?? (candidate as unknown as { runtime_teacher_evidence?: unknown }).runtime_teacher_evidence
  const direct = runtime
    ?? options.mlTeacherLabels?.[symbol]
    ?? (candidate as unknown as { ml_teacher_labels?: unknown }).ml_teacher_labels
    ?? (candidate as unknown as { model_teacher_labels?: unknown }).model_teacher_labels
  const parsed = parseNumberRecord(direct)
  if (Object.keys(parsed).length) {
    return {
      labels: parsed,
      source: runtime ? 'historical_verified_cache' : 'candidate_supplied_runtime_evidence',
    }
  }
  return { labels: {}, source: 'missing_runtime_teacher_cache' }
}

function portfolioPriorForLabels(
  states: CandidateLabelState<StrategyCandidatePoolCandidate>[],
  specs: StrategySpec[],
  options: MultiStrategyPleRoutingOptions,
): StrategyPortfolioPriorSnapshot {
  const overrides = options.strategyPortfolioMetrics ?? {}
  const validSpecs = specs
    .filter((spec) => spec.status !== 'retired')
    .map(normalizeStrategySpecGovernance)
    .filter((spec) => validateStrategySpec(spec).ok)
  const hitLabels = states.flatMap((state) => state.labels.filter((label) => label.strategy_hit > 0 && label.affinity > 0))
  const strategyCounts = countBy(hitLabels.map((label) => label.strategy_id))
  const familyCounts = countBy(hitLabels.map((label) => label.family_id))
  const strategySymbols = new Map<string, Set<string>>()
  const labelsByStrategy = new Map<string, StrategyLabel[]>()
  const specById = new Map(validSpecs.map((spec) => [spec.id, spec]))
  for (const state of states) {
    for (const label of state.labels) {
      if (label.strategy_hit > 0 && label.affinity > 0) {
        if (!strategySymbols.has(label.strategy_id)) strategySymbols.set(label.strategy_id, new Set())
        strategySymbols.get(label.strategy_id)!.add(state.symbol)
      }
      const labels = labelsByStrategy.get(label.strategy_id) ?? []
      labels.push(label)
      labelsByStrategy.set(label.strategy_id, labels)
    }
  }
  const strategySimilarityGraph = options.strategySimilarityGraphEvidence
    ?? buildMissingStrategySimilarityGraphEvidence(
      validSpecs.map((spec) => spec.id),
      'modal_python_strategy_similarity_evidence_missing',
    )

  const strategy_prior_weight: Record<string, number> = {}
  const strategy_metric_status: Record<string, string> = {}
  const strategy_metric_reason: Record<string, string> = {}
  const strategy_metric_sample_count: Record<string, number> = {}
  const family_prior_weight: Partial<Record<StrategyFamilyId, number>> = {}
  const strategy_reliability: Record<string, number> = {}
  const strategy_crowding_score: Record<string, number> = {}
  const strategy_diversification_value: Record<string, number> = {}
  const strategy_metrics: Record<string, StrategyPortfolioMetrics> = {}
  const strategy_weights: Record<string, number> = {}
  const family_weights: Partial<Record<StrategyFamilyId, number>> = {}
  const strategy_crowding: Record<string, number> = {}
  const family_crowding: Partial<Record<StrategyFamilyId, number>> = {}

  for (const spec of validSpecs) {
    const strategyId = spec.id
    const count = strategyCounts[strategyId] ?? 0
    const labels = labelsByStrategy.get(strategyId) ?? []
    const positiveLabels = labels.filter((label) => label.strategy_hit > 0 && label.affinity > 0)
    const ownSymbols = strategySymbols.get(strategyId) ?? new Set()
    let maxOverlap = 0
    for (const [otherId, otherSymbols] of strategySymbols.entries()) {
      if (otherId === strategyId) continue
      maxOverlap = Math.max(maxOverlap, jaccard(ownSymbols, otherSymbols))
    }
    const familyId = labels[0]?.family_id ?? spec?.familyId
    const familyCount = familyId ? (familyCounts[familyId] ?? count) : count
    const universeCount = Math.max(1, states.length)
    const supportRatio = count / universeCount
    const familySupportRatio = familyCount / universeCount
    const graphCrowding = strategySimilarityGraph.strategy_cluster_crowding_score[strategyId] ?? 0
    const graphUniqueness = strategySimilarityGraph.strategy_cluster_uniqueness_score[strategyId] ?? 1
    // Daily affinity/support is candidate-fit evidence, not a Sharpe/IC/Shapley
    // estimator.  Missing immutable performance evidence stays neutral.
    const derived = {
      rolling_sharpe: 0,
      max_drawdown: 0,
      recent_alpha: 0,
      return_correlation: 0,
      holding_overlap: round3(clamp(maxOverlap, 0, 1)),
      turnover: 0,
      factor_return: 0,
      factor_crowding: round3(clamp(familySupportRatio * 0.52 + supportRatio * 0.18 + graphCrowding * 0.3, 0, 1)),
      centrality: round3(clamp(graphCrowding * 0.65 + maxOverlap * 0.35, 0, 1)),
      ic: 0,
      rank_ic: 0,
      shapley_contribution: 0,
      regime_performance: 0,
      live_backtest_divergence: 0,
    }
    const rawOverride = overrides[strategyId]
    const declaredStatus = cleanText((rawOverride as Record<string, unknown> | undefined)?.strategy_metric_status)
    const exactMetricPresent = [
      'rolling_sharpe',
      'recent_alpha',
      'factor_return',
      'ic',
      'rank_ic',
      'shapley_contribution',
      'regime_performance',
    ].some((key) => finiteNumber((rawOverride as Record<string, unknown> | undefined)?.[key]) != null)
    const metricSources = Array.isArray((rawOverride as Record<string, unknown> | undefined)?.metric_sources)
      ? ((rawOverride as Record<string, unknown>).metric_sources as unknown[]).map(cleanText).filter(Boolean)
      : []
    const performanceEvidenceReady = Boolean(
      rawOverride
      && exactMetricPresent
      && ['ready', 'reward_only', 'backtest_only'].includes(declaredStatus)
      && metricSources.length > 0,
    )
    const formalPerformanceOwner = options.performanceWeightOwner === 'formal_evidence_owner'
    const structuralOverride = performanceEvidenceReady ? rawOverride : undefined
    const performanceOverride = performanceEvidenceReady && !formalPerformanceOwner ? rawOverride : undefined
    const metricStatus = performanceEvidenceReady ? (declaredStatus || 'ready') : 'no_evidence'
    const metricReason = performanceEvidenceReady
      ? formalPerformanceOwner
        ? 'formal_evidence_owner_controls_performance_weight_structural_ple_metrics_only'
        : (cleanText((rawOverride as Record<string, unknown>).metric_reason) || 'immutable_strategy_performance_metrics_loaded')
      : 'candidate_affinity_is_not_strategy_performance_evidence'
    const metricSampleCount = performanceEvidenceReady
      ? finiteNumber((rawOverride as Record<string, unknown> | undefined)?.metric_sample_count) ?? 0
      : 0
    const baseMetrics = {
      rolling_sharpe: overrideNumber(performanceOverride, 'rolling_sharpe', derived.rolling_sharpe),
      max_drawdown: overrideNumber(performanceOverride, 'max_drawdown', derived.max_drawdown),
      recent_alpha: overrideNumber(performanceOverride, 'recent_alpha', derived.recent_alpha),
      return_correlation: overrideNumber(structuralOverride, 'return_correlation', derived.return_correlation),
      holding_overlap: overrideNumber(structuralOverride, 'holding_overlap', derived.holding_overlap),
      turnover: overrideNumber(structuralOverride, 'turnover', derived.turnover),
      factor_return: overrideNumber(performanceOverride, 'factor_return', derived.factor_return),
      factor_crowding: overrideNumber(structuralOverride, 'factor_crowding', derived.factor_crowding),
      centrality: overrideNumber(structuralOverride, 'centrality', derived.centrality),
      ic: overrideNumber(performanceOverride, 'ic', derived.ic),
      rank_ic: overrideNumber(performanceOverride, 'rank_ic', derived.rank_ic),
      shapley_contribution: overrideNumber(performanceOverride, 'shapley_contribution', derived.shapley_contribution),
      regime_performance: overrideNumber(performanceOverride, 'regime_performance', derived.regime_performance),
      live_backtest_divergence: overrideNumber(performanceOverride, 'live_backtest_divergence', derived.live_backtest_divergence),
    }
    const reliability = formalPerformanceOwner
      ? 0.5
      : performanceEvidenceReady
      ? overrideNumber(rawOverride, 'reliability', computeReliability(baseMetrics))
      : 0.5
    const structuralCrowding = round3(clamp(
      baseMetrics.holding_overlap * 0.45 + baseMetrics.factor_crowding * 0.35 + graphCrowding * 0.2,
      0,
      1,
    ))
    const crowdingScore = performanceEvidenceReady
      ? overrideNumber(rawOverride, 'crowding_score', structuralCrowding)
      : structuralCrowding
    const structuralDiversification = round3(clamp(
      1 - (baseMetrics.holding_overlap * 0.55 + baseMetrics.factor_crowding * 0.25 + graphCrowding * 0.2),
      0,
      1,
    ))
    const diversificationValue = performanceEvidenceReady
      ? overrideNumber(rawOverride, 'diversification_value', structuralDiversification)
      : structuralDiversification
    const priorWeight = formalPerformanceOwner
      ? 1
      : performanceEvidenceReady
      ? overrideNumber(rawOverride, 'prior_weight', computePriorWeight({
        ...baseMetrics,
        reliability,
        crowding_score: crowdingScore,
        diversification_value: diversificationValue,
      }))
      : 1
    const metrics: StrategyPortfolioMetrics = {
      strategy_metric_status: metricStatus as StrategyPortfolioMetrics['strategy_metric_status'],
      metric_reason: metricReason,
      metric_sample_count: Math.max(0, Math.round(metricSampleCount)),
      metric_sources: performanceEvidenceReady ? metricSources : [],
      ...baseMetrics,
      reliability: round3(clamp(reliability, 0, 1)),
      crowding_score: round3(clamp(crowdingScore, 0, 1)),
      diversification_value: round3(clamp(diversificationValue, 0, 1)),
      prior_weight: round3(clamp(priorWeight, 0.15, 1.8)),
    }
    strategy_metrics[strategyId] = metrics
    strategy_metric_status[strategyId] = metricStatus
    strategy_metric_reason[strategyId] = metricReason
    strategy_metric_sample_count[strategyId] = metrics.metric_sample_count ?? 0
    strategy_prior_weight[strategyId] = metrics.prior_weight
    strategy_reliability[strategyId] = metrics.reliability
    strategy_crowding_score[strategyId] = metrics.crowding_score
    strategy_diversification_value[strategyId] = metrics.diversification_value
    strategy_weights[strategyId] = metrics.prior_weight
    strategy_crowding[strategyId] = metrics.crowding_score
  }
  const familyIds = uniqueTexts(validSpecs.map((spec) => spec.familyId)) as StrategyFamilyId[]
  for (const familyId of familyIds) {
    const count = familyCounts[familyId] ?? 0
    const familyStrategyMetrics = Object.entries(strategy_metrics)
      .filter(([strategyId]) => specById.get(strategyId)?.familyId === familyId)
      .map(([, metrics]) => metrics)
    const crowding = round3(clamp(average(familyStrategyMetrics.map((metrics) => metrics.crowding_score), count / Math.max(1, states.length)), 0, 1))
    const prior = round3(clamp(average(familyStrategyMetrics.map((metrics) => metrics.prior_weight), 1) - crowding * 0.18, 0.15, 1.8))
    family_crowding[familyId] = crowding
    family_prior_weight[familyId] = prior
    family_weights[familyId] = prior
  }

  return {
    version: FINLAB_PORTFOLIO_INTELLIGENCE_VERSION,
    strategy_similarity_graph: strategySimilarityGraph,
    strategy_metric_status,
    strategy_metric_reason,
    strategy_metric_sample_count,
    strategy_prior_weight,
    family_prior_weight,
    strategy_reliability,
    strategy_crowding_score,
    strategy_diversification_value,
    strategy_metrics,
    strategy_weights,
    family_weights,
    strategy_crowding,
    family_crowding,
    strategy_cluster_id: strategySimilarityGraph.strategy_cluster_id,
    strategy_cluster_crowding_score: strategySimilarityGraph.strategy_cluster_crowding_score,
    strategy_cluster_uniqueness_score: strategySimilarityGraph.strategy_cluster_uniqueness_score,
    effective_strategy_count: strategySimilarityGraph.effective_strategy_count,
  }
}

export function buildStrategySimilarityEvidencePayload<T extends StrategyCandidatePoolCandidate>(
  candidates: T[],
  specs: StrategySpec[],
  options: Pick<
    MultiStrategyPleRoutingOptions,
    'regime' | 'strategyWeights' | 'evidenceMode' | 'strategySimilarityEdgeThreshold' | 'strategySimilarityThresholdQuantile'
  > = {},
  oofReturnsByStrategy: Record<string, Array<{ signal_date: string; residual_return: number; sample_count: number }>> = {},
): StrategySimilarityEvidencePayload {
  const states = buildCandidateLabelStates(candidates, specs, { maxSlateSize: 0, ...options })
  const validSpecs = specs
    .filter((spec) => spec.status !== 'retired')
    .map(normalizeStrategySpecGovernance)
    .filter((spec) => validateStrategySpec(spec).ok)
  const strategySymbols = new Map<string, Set<string>>()
  for (const state of states) {
    for (const label of state.labels) {
      if (label.strategy_hit > 0 && label.affinity > 0) {
        if (!strategySymbols.has(label.strategy_id)) strategySymbols.set(label.strategy_id, new Set())
        strategySymbols.get(label.strategy_id)!.add(state.symbol)
      }
    }
  }
  return {
    input_scope: 'mature_oof_residual_returns_with_same_day_overlap_diagnostic',
    edge_threshold: options.strategySimilarityEdgeThreshold ?? null,
    threshold_quantile: options.strategySimilarityThresholdQuantile ?? null,
    random_state: 0,
    strategies: validSpecs.map((spec) => ({
      strategy_id: spec.id,
      family_id: spec.familyId,
      symbols: [...(strategySymbols.get(spec.id) ?? new Set<string>())].sort(),
      oof_returns: oofReturnsByStrategy[spec.id] ?? [],
    })),
  }
}

interface ResidualizedStrategySupport {
  rawSupport: number
  residualizedSupport: number
  duplicateSupportDiscount: number
  effectiveCount: number
  representativeStrategyIds: string[]
  contributionByStrategy: Record<string, number>
  residualContributionByStrategy: Record<string, number>
}

function buildResidualizedStrategySupport(
  activeLabels: StrategyLabel[],
  prior: StrategyPortfolioPriorSnapshot,
): ResidualizedStrategySupport {
  const contributionByStrategy: Record<string, number> = {}
  const grouped = new Map<string, Array<{ strategyId: string; weighted: number; novelty: number }>>()
  const graphUsable = prior.strategy_similarity_graph.status === 'computed'
    && prior.strategy_similarity_graph.source === 'modal_python'
  for (const label of activeLabels) {
    const metrics = prior.strategy_metrics[label.strategy_id]
    const strategyPrior = metrics?.prior_weight ?? prior.strategy_prior_weight[label.strategy_id] ?? 1
    const familyPrior = prior.family_prior_weight[label.family_id] ?? 1
    const reliability = metrics?.reliability ?? 0.5
    const diversification = metrics?.diversification_value ?? 0.5
    const crowding = metrics?.crowding_score ?? 0
    const weighted = Math.max(0, label.challenger_affinity
      * strategyPrior
      * familyPrior
      * reliability
      * (0.65 + diversification * 0.35)
      * (1 - crowding * 0.3))
    contributionByStrategy[label.strategy_id] = round3(weighted)
    const clusterId = graphUsable ? cleanText(prior.strategy_cluster_id[label.strategy_id]) : ''
    const groupId = clusterId ? 'cluster:' + clusterId : 'strategy:' + label.strategy_id
    const graphUniqueness = graphUsable
      ? clamp(prior.strategy_cluster_uniqueness_score[label.strategy_id] ?? 1, 0, 1)
      : 1
    // No OOF graph means unknown redundancy, not evidence of duplication.
    const novelty = graphUsable ? graphUniqueness : 1
    const rows = grouped.get(groupId) ?? []
    rows.push({ strategyId: label.strategy_id, weighted, novelty: clamp(novelty, 0, 1) })
    grouped.set(groupId, rows)
  }

  const rawSupport = Object.values(contributionByStrategy).reduce((sum, value) => sum + value, 0)
  const representatives = [...grouped.values()]
    .map((rows) => [...rows].sort((left, right) => right.weighted - left.weighted)[0])
    .filter((row) => row && row.weighted > 0)
    .sort((left, right) => right.weighted - left.weighted)
  if (!representatives.length) {
    return {
      rawSupport: 0,
      residualizedSupport: 0,
      duplicateSupportDiscount: 0,
      effectiveCount: 0,
      representativeStrategyIds: [],
      contributionByStrategy,
      residualContributionByStrategy: Object.fromEntries(Object.keys(contributionByStrategy).map((strategyId) => [strategyId, 0])),
    }
  }
  const base = representatives[0].weighted
  let squaredSupport = base * base
  for (const representative of representatives.slice(1)) {
    squaredSupport += representative.weighted * representative.weighted * representative.novelty
  }
  const residualizedSupport = clamp(Math.sqrt(squaredSupport), 0, 100)
  const effectiveCount = base > 0 ? clamp(squaredSupport / (base * base), 1, representatives.length) : 0
  const residualContributionByStrategy = Object.fromEntries(
    Object.keys(contributionByStrategy).map((strategyId) => [strategyId, 0]),
  )
  representatives.forEach((representative, index) => {
    residualContributionByStrategy[representative.strategyId] = round3(
      representative.weighted * Math.sqrt(index === 0 ? 1 : representative.novelty),
    )
  })
  return {
    rawSupport: round3(rawSupport),
    residualizedSupport: round3(residualizedSupport),
    duplicateSupportDiscount: round3(rawSupport > 0 ? clamp(1 - residualizedSupport / rawSupport, 0, 1) : 0),
    effectiveCount: round3(effectiveCount),
    representativeStrategyIds: representatives.map((row) => row.strategyId),
    contributionByStrategy,
    residualContributionByStrategy,
  }
}

function annotateCandidate<T extends StrategyCandidatePoolCandidate>(
  state: CandidateLabelState<T>,
  challengerState: CandidateLabelState<T>,
  prior: StrategyPortfolioPriorSnapshot,
  maxSlateSize: number,
  minRouteScore: number,
  options: MultiStrategyPleRoutingOptions,
  contextBaselines: { rawQuality: number; marketHeat: number },
): T & MultiStrategyPleAnnotatedCandidate {
  const activeLabels = state.labels.filter((label) => label.production_owner && label.strategy_hit > 0 && label.affinity > 0)
  const challengerActiveLabels = challengerState.labels.filter((label) => label.production_owner && label.strategy_hit > 0 && label.affinity > 0)
  const challengerServing = options.promotedRouteCalibration?.routeVersion === STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION
  // Route calibration owns priority, not Strategy Spec promotion. The semantic
  // challenger labels remain counterfactual evidence until the registry itself
  // promotes those specs; selecting them here silently changed the L1 universe.
  const servingLabels = activeLabels
  const researchLabels = state.labels.filter((label) => !label.production_owner && label.strategy_hit > 0 && label.affinity > 0)
  const familyIds = uniqueTexts(servingLabels.map((label) => label.family_id)) as StrategyFamilyId[]
  const activeStrategyIds = uniqueTexts(servingLabels.map((label) => label.strategy_id))
  const strategyAffinity = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.affinity]))
  const strategyChallengerAffinity = Object.fromEntries(
    challengerState.labels.map((label) => [label.strategy_id, label.challenger_affinity]),
  )
  const strategyIncumbentThresholdAffinity = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.challenger_affinity]),
  )
  const strategyChallengerHits = Object.fromEntries(
    challengerState.labels.map((label) => [label.strategy_id, label.strategy_hit]),
  )
  const strategyChallengerEvaluable = Object.fromEntries(
    challengerState.labels.map((label) => [label.strategy_id, label.evaluable ? 1 : 0]),
  )
  const strategyMatchStrength = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.match_strength]),
  )
  const strategyThresholdMargin = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.threshold_margin]),
  )
  const strategyAffinityEvidenceCount = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.affinity_evidence_count]),
  )
  const strategyWeakLabels = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.weak_label]))
  const strategyHitVector = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.strategy_hit]))
  const strategyPreRegimeSetupHitVector = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.pre_regime_setup_hit]))
  const strategyRegimeEligibleVector = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.regime_eligible]))
  const strategyFormalVetoReasonVector = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.formal_veto_reason]))
  const strategyCounterfactualAffinityVector = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.counterfactual_affinity]))
  const strategyCounterfactualProductionEffectVector = Object.fromEntries(state.labels.map((label) => [label.strategy_id, label.counterfactual_production_effect]))
  const strategyProductionWeightVector = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.production_weight_multiplier]),
  )
  const strategyOverlapVector = Object.fromEntries(state.labels.map((label) => [
    label.strategy_id,
    prior.strategy_metrics[label.strategy_id]?.holding_overlap ?? label.overlap,
  ]))
  const strategyEvaluableVector = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.evaluable ? 1 : 0]),
  )
  const strategyUnavailableReasonVector = Object.fromEntries(
    state.labels.map((label) => [label.strategy_id, label.unavailable_reason]),
  )
  const rawPositionWeights = Object.fromEntries(state.labels.map((label) => {
    if (!label.production_owner) return [label.strategy_id, 0]
    const metrics = prior.strategy_metrics[label.strategy_id]
    const weight = label.affinity
      * (metrics?.prior_weight ?? 1)
      * (metrics?.reliability ?? 0.5)
      * (0.6 + (metrics?.diversification_value ?? 0.5) * 0.4)
      * (1 - (metrics?.crowding_score ?? 0) * 0.35)
    return [label.strategy_id, Math.max(0, weight)]
  }))
  const positionTotal = Math.max(1e-9, Object.values(rawPositionWeights).reduce((sum, value) => sum + value, 0))
  const strategyPositionWeights = Object.fromEntries(
    Object.entries(rawPositionWeights).map(([strategyId, value]) => [strategyId, round3(value / positionTotal)]),
  )
  const challengerResidualizedSupport = buildResidualizedStrategySupport(challengerActiveLabels, prior)
  const challengerPositionTotal = Math.max(
    1e-9,
    Object.values(challengerResidualizedSupport.residualContributionByStrategy).reduce((sum, value) => sum + value, 0),
  )
  const strategyChallengerPositionWeights = Object.fromEntries(
    Object.entries(challengerResidualizedSupport.residualContributionByStrategy)
      .map(([strategyId, value]) => [strategyId, round3(value / challengerPositionTotal)]),
  )
  const weightedSupportByFamily = activeLabels.reduce<Partial<Record<StrategyFamilyId, number>>>((out, label) => {
    const metrics = prior.strategy_metrics[label.strategy_id]
    const strategyPrior = metrics?.prior_weight ?? prior.strategy_prior_weight[label.strategy_id] ?? 1
    const familyPrior = prior.family_prior_weight[label.family_id] ?? 1
    const reliability = metrics?.reliability ?? 0.5
    const diversification = metrics?.diversification_value ?? 0.5
    const crowding = metrics?.crowding_score ?? 0
    const weighted = label.affinity
      * strategyPrior
      * familyPrior
      * reliability
      * (0.65 + diversification * 0.35)
      * (1 - crowding * 0.3)
    out[label.family_id] = round3(Math.max(out[label.family_id] ?? 0, weighted))
    return out
  }, {})
  const activeStrategySupport = Object.values(weightedSupportByFamily).reduce((sum, value) => sum + (value ?? 0), 0)
  const scaledActiveSupport = familyIds.length
    ? activeStrategySupport / Math.sqrt(familyIds.length)
    : 0
  const familyExposureTotal = Math.max(1e-9, Object.values(weightedSupportByFamily).reduce((sum, value) => sum + (value ?? 0), 0))
  const familyExposure = Object.fromEntries(
    Object.entries(weightedSupportByFamily).map(([familyId, value]) => [familyId, round3((value ?? 0) / familyExposureTotal)]),
  ) as Partial<Record<StrategyFamilyId, number>>
  const familyAffinity = Object.fromEntries(
    Object.entries(weightedSupportByFamily).map(([familyId, value]) => [familyId, round3(value ?? 0)]),
  ) as Partial<Record<StrategyFamilyId, number>>
  const activeMetrics = activeLabels
    .map((label) => prior.strategy_metrics[label.strategy_id])
    .filter((metrics): metrics is StrategyPortfolioMetrics => Boolean(metrics))
  const avgPrior = average(activeMetrics.map((metrics) => metrics.prior_weight), activeLabels.length ? 1 : 0)
  const avgFamilyPrior = average(activeLabels.map((label) => prior.family_prior_weight[label.family_id] ?? 1), activeLabels.length ? 1 : 0)
  const avgReliability = average(activeMetrics.map((metrics) => metrics.reliability), activeLabels.length ? 0.5 : 0)
  const avgCrowding = average(activeMetrics.map((metrics) => metrics.crowding_score), activeLabels.length ? 0 : 0)
  const avgDiversification = average(activeMetrics.map((metrics) => metrics.diversification_value), activeLabels.length ? 0.5 : 0)
  const crossFamilyBonus = Math.max(0, familyIds.length - 1) * 3
  const sameFamilyCrowdingPenalty = Math.max(0, activeLabels.length - familyIds.length) * 2
  const teacherEvidence = runtimeTeacherEvidenceForCandidate(state.candidate, options)
  const teacherLabels = teacherEvidence.labels
  const teacherValues = Object.values(teacherLabels).filter((value) => Number.isFinite(value))
  const teacherAlignment = teacherValues.length
    ? round3(clamp(average(teacherValues.map((value) => clamp(value, 0, 1))), 0, 1))
    : 0
  const teacherAlignmentContribution = teacherValues.length ? round3(teacherAlignment * 5) : 0
  const heatScore = marketHeatScore(state.candidate, options.evidenceMode)
  const marketHeatContribution = round3(heatScore * 0.08)
  const diversityContribution = round3(clamp(avgDiversification + Math.min(0.18, crossFamilyBonus / 40), 0, 1))
  const riskAdjustedAffinity = round3(clamp(
    scaledActiveSupport * (0.72 + avgReliability * 0.28) * (1 - avgCrowding * 0.22),
    0,
    100,
  ))
  const uncertainty = round3(clamp(
    0.58
    - Math.min(0.28, activeLabels.length * 0.07)
    - avgReliability * 0.18
    + avgCrowding * 0.22
    + (teacherValues.length ? -0.05 : 0.08),
    0,
    1,
  ))
  const routeScore = round3(clamp(
    riskAdjustedAffinity * 0.62
    + state.raw_quality * 0.2
    + diversityContribution * 8
    + teacherAlignmentContribution
    + marketHeatContribution
    - uncertainty * 5
    - sameFamilyCrowdingPenalty,
    0,
    100,
  ))
  const challengerRepresentativeIds = new Set(challengerResidualizedSupport.representativeStrategyIds)
  const challengerMetrics = challengerActiveLabels
    .filter((label) => challengerRepresentativeIds.has(label.strategy_id))
    .map((label) => prior.strategy_metrics[label.strategy_id])
    .filter((metrics): metrics is StrategyPortfolioMetrics => Boolean(metrics))
  const challengerReliability = average(challengerMetrics.map((metrics) => metrics.reliability), challengerActiveLabels.length ? 0.5 : 0)
  const challengerCrowding = average(challengerMetrics.map((metrics) => metrics.crowding_score), challengerActiveLabels.length ? 0 : 0)
  const challengerDiversification = average(challengerMetrics.map((metrics) => metrics.diversification_value), challengerActiveLabels.length ? 0.5 : 0)
  const challengerDiversityContribution = round3(clamp(
    challengerDiversification + Math.min(0.18, Math.max(0, challengerResidualizedSupport.effectiveCount - 1) * 0.075),
    0,
    1,
  ))
  const challengerRiskAdjustedAffinity = round3(clamp(
    challengerResidualizedSupport.residualizedSupport
      * (0.72 + challengerReliability * 0.28)
      * (1 - challengerCrowding * 0.22),
    0,
    100,
  ))
  const challengerUncertainty = round3(clamp(
    0.58
    - Math.min(0.28, challengerResidualizedSupport.effectiveCount * 0.07)
    - challengerReliability * 0.18
    + challengerCrowding * 0.22
    + (teacherValues.length ? -0.05 : 0.08),
    0,
    1,
  ))
  const evidenceRows = challengerActiveLabels.flatMap((label) => {
    const metrics = prior.strategy_metrics[label.strategy_id]
    const samples = Math.max(0, finiteNumber(metrics?.metric_sample_count) ?? 0)
    if (!metrics || samples <= 0 || metrics.strategy_metric_status === 'no_evidence') return []
    const signedEdge = Math.tanh(
      clamp(metrics.recent_alpha, -0.2, 0.2) * 30
      + clamp(metrics.factor_return, -0.2, 0.2) * 20
      + clamp(metrics.rank_ic, -1, 1) * 1.5,
    )
    const confidence = Math.sqrt(samples / (samples + 30)) * clamp(metrics.reliability, 0, 1)
    const contributionWeight = Math.max(1e-6, label.challenger_affinity)
      * (0.65 + clamp(metrics.diversification_value, 0, 1) * 0.35)
      * (1 - clamp(metrics.crowding_score, 0, 1) * 0.3)
    return [{ signedEdge, confidence, contributionWeight }]
  })
  const evidenceWeight = evidenceRows.reduce((sum, row) => sum + row.contributionWeight, 0)
  const evidenceAlignment = round3(evidenceWeight > 0
    ? evidenceRows.reduce((sum, row) => sum + row.signedEdge * row.confidence * row.contributionWeight, 0) / evidenceWeight
    : 0)
  const evidenceCoverage = round3(challengerActiveLabels.length > 0
    ? evidenceRows.reduce((sum, row) => sum + row.confidence, 0) / challengerActiveLabels.length
    : 0)
  // L1 price/volume/flow context is a diagnostics and risk owner, not an
  // expected-return rank owner. Preserve its cohort mean to keep score scale
  // stable, while removing cross-sectional deviations that were double-counted
  // by Score V2, raw quality, and market heat.
  const challengerContextBaselineContribution = round3(
    contextBaselines.rawQuality * 0.2 + contextBaselines.marketHeat * 0.08,
  )
  const challengerRouteScore = round3(clamp(
    challengerRiskAdjustedAffinity * 0.62
    + challengerContextBaselineContribution
    + challengerDiversityContribution * 8
    + teacherAlignmentContribution
    - challengerUncertainty * 5
    + evidenceAlignment * 12,
    0,
    100,
  ))
  // L1.5 is a continuous priority/weight owner, never an admission owner.
  // The diagnostic floor remains useful for calibration monitoring but cannot
  // censor the full active-strategy universe, even after formal promotion.
  const routeVetoAuthoritative = false
  const servingRouteScore = challengerServing ? challengerRouteScore : routeScore
  const mlSlateEligibility = round3(clamp(0.5 + servingRouteScore / 200, 0.5, 1))
  const continuousWeightMultiplier = round3(clamp(0.75 + servingRouteScore / 200, 0.75, 1.25))
  let routerDecision: StrategyRouterDecision = 'observe_only'
  let routerReason = 'no_active_strategy_label'
  let queueDecision: StrategyQueueDecision = 'research_only_queue'
  if (!eligibleForMl(state.candidate)) {
    routerDecision = 'research_only'
    routerReason = state.candidate.restricted === true ? 'restricted_or_attention' : 'not_ml_eligible_segment'
  } else if (
    servingLabels.length > 0
    && maxSlateSize > 0
  ) {
    routerDecision = 'ml_slate'
    routerReason = challengerServing
      ? 'l15_promoted_continuous_weight_no_candidate_veto'
      : 'l15_unvalidated_continuous_priority_no_candidate_veto'
    queueDecision = 'ml_queue'
  } else if (servingLabels.length > 0) {
    routerReason = 'l15_route_score_below_quality_floor'
  }

  const out: T & MultiStrategyPleAnnotatedCandidate = {
    ...state.candidate,
    strategy_labeler_version: STRATEGY_LABELER_VERSION,
    strategy_affinity_version: STRATEGY_AFFINITY_VERSION,
    strategy_affinity_vector: strategyAffinity,
    strategy_challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    strategy_challenger_affinity_vector: strategyChallengerAffinity,
    strategy_incumbent_threshold_affinity_vector: strategyIncumbentThresholdAffinity,
    strategy_challenger_hit_vector: strategyChallengerHits,
    strategy_challenger_evaluable_vector: strategyChallengerEvaluable,
    strategy_match_strength_vector: strategyMatchStrength,
    strategy_threshold_margin_vector: strategyThresholdMargin,
    strategy_affinity_evidence_count_vector: strategyAffinityEvidenceCount,
    strategy_weak_label_vector: strategyWeakLabels,
    strategy_hit_vector: strategyHitVector,
    strategy_pre_regime_setup_hit_vector: strategyPreRegimeSetupHitVector,
    strategy_regime_eligible_vector: strategyRegimeEligibleVector,
    strategy_formal_veto_reason_vector: strategyFormalVetoReasonVector,
    strategy_counterfactual_affinity_vector: strategyCounterfactualAffinityVector,
    strategy_counterfactual_production_effect_vector: strategyCounterfactualProductionEffectVector,
    strategy_production_weight_vector: strategyProductionWeightVector,
    strategy_position_weight_vector: strategyPositionWeights,
    strategy_raw_position_weight_vector: strategyPositionWeights,
    strategy_challenger_position_weight_vector: strategyChallengerPositionWeights,
    strategy_overlap_vector: strategyOverlapVector,
    strategy_evaluable_vector: strategyEvaluableVector,
    strategy_unavailable_reason_vector: strategyUnavailableReasonVector,
    strategy_family_affinity: familyAffinity,
    strategy_portfolio_prior: prior,
    strategy_router_version: MULTI_STRATEGY_PLE_ROUTER_VERSION,
    strategy_router_score: servingRouteScore,
    strategy_incumbent_route_score: routeScore,
    l15_route_contrast: {
      schema_version: 'l15-route-contrast-v1',
      slate_builder_version: L15_MARGINAL_SLATE_BUILDER_VERSION,
      incumbent: { version: MULTI_STRATEGY_PLE_ROUTER_VERSION, score: routeScore },
      challenger: { version: STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION, score: challengerRouteScore },
      serving_arm: challengerServing ? 'challenger' : 'incumbent',
      effect_scope: 'dispatch_priority_only',
      allocation_weight_applied: false,
    },
    strategy_challenger_route_score: challengerRouteScore,
    strategy_challenger_route_version: STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION,
    candidate_route_score: servingRouteScore,
    ml_slate_eligibility: mlSlateEligibility,
    family_exposure: familyExposure,
    diversity_contribution: diversityContribution,
    risk_adjusted_affinity: riskAdjustedAffinity,
    uncertainty,
    runtime_teacher_evidence: teacherLabels,
    runtime_teacher_evidence_source: teacherEvidence.source,
    // Legacy funnel alias. Daily L1.5 treats this as runtime teacher evidence;
    // offline learned-router research owns true training_teacher_labels; this runtime router is deterministic.
    ml_teacher_labels: teacherLabels,
    market_heat_score: heatScore,
    market_heat_contribution: marketHeatContribution,
    strategy_router_decision: routerDecision,
    strategy_router_reason: routerReason,
    strategy_router_components: {
      active_strategy_support: round3(scaledActiveSupport),
      challenger_raw_active_strategy_support: challengerResidualizedSupport.rawSupport,
      challenger_residualized_active_strategy_support: challengerResidualizedSupport.residualizedSupport,
      challenger_duplicate_support_discount: challengerResidualizedSupport.duplicateSupportDiscount,
      challenger_effective_strategy_support_count: challengerResidualizedSupport.effectiveCount,
      challenger_route_score: challengerRouteScore,
      challenger_risk_adjusted_affinity: challengerRiskAdjustedAffinity,
      challenger_uncertainty: challengerUncertainty,
      strategy_affinity_evidence_count: activeLabels.reduce((sum, label) => sum + label.affinity_evidence_count, 0),
      raw_signal_quality: state.raw_quality,
      context_quality_baseline: round3(contextBaselines.rawQuality),
      context_heat_baseline: round3(contextBaselines.marketHeat),
      context_baseline_contribution: challengerContextBaselineContribution,
      context_rank_neutralized: 1,
      cross_family_bonus: round3(crossFamilyBonus),
      same_family_crowding_penalty: round3(sameFamilyCrowdingPenalty),
      strategy_prior_weight: round3(avgPrior),
      family_prior_weight: round3(avgFamilyPrior),
      strategy_reliability: round3(avgReliability),
      strategy_crowding_score: round3(avgCrowding),
      strategy_diversification_value: round3(avgDiversification),
      diversity_contribution: diversityContribution,
      risk_adjusted_affinity: riskAdjustedAffinity,
      uncertainty,
      teacher_alignment: teacherAlignment,
      teacher_alignment_contribution: teacherAlignmentContribution,
      teacher_label_count: teacherValues.length,
      teacher_alignment_missing: teacherValues.length ? 0 : 1,
      runtime_teacher_evidence_count: teacherValues.length,
      runtime_teacher_evidence_missing: teacherValues.length ? 0 : 1,
      research_signal_count: researchLabels.length,
      market_heat_score: heatScore,
      market_heat_contribution: marketHeatContribution,
      market_heat_alpha: 0,
      route_veto_authoritative: 0,
      route_below_diagnostic_floor: servingRouteScore < minRouteScore ? 1 : 0,
      evidence_alignment: evidenceAlignment,
      evidence_coverage: evidenceCoverage,
      continuous_weight_multiplier: continuousWeightMultiplier,
    },
    strategy_pool_score: servingRouteScore,
    strategy_pool_ids: activeStrategyIds,
    strategy_family_ids: familyIds,
    strategy_variant_ids: uniqueTexts(servingLabels.map((label) => label.variant_id)),
    strategy_owner_types: uniqueTexts(activeLabels.map((label) => label.owner_type)) as StrategyOwnerType[],
    research_strategy_ids: uniqueTexts(researchLabels.map((label) => label.strategy_id)),
    strategy_pool_decision: queueDecision,
    strategy_pool_reason: routerReason,
    strategy_tags: uniqueTexts([
      ...(state.candidate.strategy_tags ?? []),
      `strategy_labeler:${STRATEGY_LABELER_VERSION}`,
      `strategy_router:${MULTI_STRATEGY_PLE_ROUTER_VERSION}`,
      ...activeStrategyIds.map((id) => `strategy:${id}`),
      ...familyIds.map((id) => `strategy_family:${id}`),
    ]),
    strategy_watch_points: uniqueTexts([
      ...(state.candidate.strategy_watch_points ?? []),
      `strategy_router_decision:${routerDecision}`,
      `strategy_router_score:${servingRouteScore.toFixed(2)}`,
      `strategy_router_reason:${routerReason}`,
      `market_heat_score:${heatScore.toFixed(3)}`,
    ]),
  }
  return out
}

export function buildMultiStrategyPleRoutingPlan<T extends StrategyCandidatePoolCandidate>(
  candidates: T[],
  specs: StrategySpec[],
  options: MultiStrategyPleRoutingOptions,
): MultiStrategyPleRoutingPlan<T> {
  const maxSlateSize = Math.max(0, Math.round(options.maxSlateSize))
  const states = buildCandidateLabelStates(candidates, specs, options)
  const semanticV2ChallengerSpecs = specs.map(strategySpecForSemanticV2Challenger)
  const challengerStates = buildCandidateLabelStates(candidates, semanticV2ChallengerSpecs, options)
  if (challengerStates.length !== states.length || states.some((state, index) => state.symbol !== challengerStates[index]?.symbol)) {
    throw new Error('strategy_semantic_v2_challenger_alignment_failed')
  }
  const strategyMatrixStrategyCount = states[0]?.labels.length
    ?? specs
      .filter((spec) => spec.status !== 'retired')
      .map(normalizeStrategySpecGovernance)
      .filter((spec) => validateStrategySpec(spec).ok).length
  const strategyMatrixCandidateCount = states.length
  const strategyMatrixExpectedCellCount = strategyMatrixCandidateCount * strategyMatrixStrategyCount
  const strategyMatrixCellCount = states.reduce((sum, state) => sum + state.labels.length, 0)
  const prior = portfolioPriorForLabels(states, specs, options)
  const contextBaselines = {
    rawQuality: average(states.map((state) => state.raw_quality)),
    marketHeat: average(states.map((state) => marketHeatScore(state.candidate, options.evidenceMode))),
  }
  let provisional: Array<T & MultiStrategyPleAnnotatedCandidate> | null = states.map((state, index) => annotateCandidate(
    state, challengerStates[index], prior, maxSlateSize, 101, options, contextBaselines,
  ))
  const routeFloor = resolveAdaptiveRouteFloor(provisional, options)
  provisional = null
  const minRouteScore = routeFloor.value
  const routeVetoAuthoritative = false
  const challengerServing = options.promotedRouteCalibration?.routeVersion === STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION
  const annotated = states.map((state, index) => annotateCandidate(
    state, challengerStates[index], prior, maxSlateSize, minRouteScore, options, contextBaselines,
  ))
  const routed = annotated
    .filter((candidate) => candidate.strategy_router_decision === 'ml_slate')
  // Full-universe priority only: no Top-K admission and no path-dependent
  // greedy slate optimizer. Portfolio selection/diversity constraints belong
  // to allocator/OPB; L1.5 only provides a continuous positive weight.
  const prioritized = [...routed]
    .sort((left, right) => {
      const scoreDelta = (finiteNumber(right.strategy_router_score) ?? 0)
        - (finiteNumber(left.strategy_router_score) ?? 0)
      if (scoreDelta !== 0) return scoreDelta
      return cleanText(left.symbol).localeCompare(cleanText(right.symbol))
    })
    .map((candidate, index) => ({
      ...candidate,
      marginal_utility_score: finiteNumber(candidate.strategy_router_score) ?? 0,
      marginal_utility_rank: index + 1,
    }))
  const prioritizedBySymbol = new Map(
    prioritized.map((candidate) => [cleanText(candidate.symbol).toUpperCase(), candidate]),
  )
  const selectedSymbols = new Set(prioritizedBySymbol.keys())
  const annotatedWithMarginalEvidence = annotated.map((candidate) =>
    prioritizedBySymbol.get(cleanText(candidate.symbol).toUpperCase()) ?? candidate,
  )
  const mlSlate = prioritized.map((candidate, index) => ({
    ...candidate,
    strategy_pool_rank: index + 1,
    strategy_router_decision: 'ml_slate' as const,
    strategy_router_reason: challengerServing
      ? 'l15_promoted_continuous_weight_dispatch_priority'
      : 'l15_unvalidated_continuous_weight_dispatch_priority',
    strategy_pool_decision: 'ml_queue' as const,
    strategy_pool_reason: challengerServing
      ? 'l15_promoted_continuous_weight_dispatch_priority'
      : 'l15_unvalidated_continuous_weight_dispatch_priority',
    strategy_router_components: {
      ...(candidate.strategy_router_components ?? {}),
      marginal_utility_score: finiteNumber(candidate.strategy_router_score) ?? 0,
    } as MultiStrategyPleRouterComponents,
    strategy_watch_points: uniqueTexts([
      ...(candidate.strategy_watch_points ?? []),
      'l15_continuous_priority_score:' + (finiteNumber(candidate.strategy_router_score) ?? 0).toFixed(3),
      'l15_full_universe_rank_diagnostic:' + (index + 1),
    ]),
  }))
  const observeOnly = annotatedWithMarginalEvidence.filter((candidate) =>
    !selectedSymbols.has(cleanText(candidate.symbol).toUpperCase()),
  )
  const strategyUsage = countBy(mlSlate.flatMap((candidate) => candidate.strategy_pool_ids ?? []))
  const familyUsage = countBy(mlSlate.flatMap((candidate) => candidate.strategy_family_ids ?? []) as StrategyFamilyId[])
  const metricStatusCounts = countBy(Object.values(prior.strategy_metric_status))
  const routeScores = annotatedWithMarginalEvidence
    .filter((candidate) => (candidate.strategy_pool_ids ?? []).length > 0 && eligibleForMl(candidate))
    .map((candidate) => finiteNumber(candidate.strategy_router_score))
    .filter((score): score is number => score != null)
  const routeScoreAboveFloorCount = routeScores.filter((score) => score >= minRouteScore).length
  const teacherAvailableCount = annotatedWithMarginalEvidence.filter((candidate) => (candidate.strategy_router_components?.teacher_label_count ?? 0) > 0).length
  const runtimeTeacherAvailableCount = annotatedWithMarginalEvidence.filter((candidate) => (candidate.strategy_router_components?.runtime_teacher_evidence_count ?? 0) > 0).length
  const previousSlate = new Set(uniqueTexts(options.previousSlateSymbols ?? []).map((symbol) => symbol.toUpperCase()))
  const currentSlate = new Set(mlSlate.map((candidate) => cleanText(candidate.symbol).toUpperCase()).filter(Boolean))
  let temporalIntersectionCount = 0
  for (const symbol of currentSlate) if (previousSlate.has(symbol)) temporalIntersectionCount += 1
  const temporalUnionCount = currentSlate.size + previousSlate.size - temporalIntersectionCount

  return {
    version: MULTI_STRATEGY_PLE_ROUTER_VERSION,
    labeler_version: STRATEGY_LABELER_VERSION,
    portfolio_intelligence_version: FINLAB_PORTFOLIO_INTELLIGENCE_VERSION,
    selection_order: 'l1_full_universe_labeler_l125_finlab_portfolio_l15_ple_router',
    source_universe_count: candidates.length,
    max_slate_size: mlSlate.length,
    l0Annotated: annotatedWithMarginalEvidence,
    mlSlate,
    observeOnly,
    telemetry: {
      strategy_count: strategyMatrixStrategyCount,
      labeled_candidates: states.length,
      matched_candidates: states.filter((state) => state.labels.some((label) => label.strategy_hit > 0 && label.affinity > 0)).length,
      active_labeled_candidates: states.filter((state) => state.labels.some((label) => label.production_owner && label.strategy_hit > 0 && label.affinity > 0)).length,
      strategy_matrix_candidate_count: strategyMatrixCandidateCount,
      strategy_matrix_strategy_count: strategyMatrixStrategyCount,
      strategy_matrix_cell_count: strategyMatrixCellCount,
      strategy_matrix_expected_cell_count: strategyMatrixExpectedCellCount,
      strategy_matrix_coverage_ratio: strategyMatrixExpectedCellCount > 0 ? round3(strategyMatrixCellCount / strategyMatrixExpectedCellCount) : 1,
      strategy_similarity_component_count: prior.strategy_similarity_graph.component_count,
      strategy_similarity_effective_strategy_count: prior.strategy_similarity_graph.effective_strategy_count,
      strategy_similarity_edge_count: prior.strategy_similarity_graph.edge_count,
      strategy_similarity_evidence_source: prior.strategy_similarity_graph.source ?? 'unknown',
      strategy_similarity_algorithm_owner: prior.strategy_similarity_graph.algorithm_owner ?? 'unknown',
      strategy_similarity_medoid_algorithm: prior.strategy_similarity_graph.medoid_algorithm ?? 'none',
      strategy_similarity_blocked_reason: prior.strategy_similarity_graph.blocked_reason,
      strategy_metric_status_counts: Object.fromEntries(Object.entries(metricStatusCounts).sort()),
      strategy_metric_ready_count: Object.entries(prior.strategy_metric_status)
        .filter(([, status]) => status === 'ready' || status === 'reward_only' || status === 'backtest_only' || status === 'decision_log_only')
        .length,
      strategy_metric_no_evidence_count: Object.entries(prior.strategy_metric_status)
        .filter(([, status]) => status === 'no_evidence')
        .length,
      ml_slate_count: mlSlate.length,
      observe_only_count: observeOnly.length,
      capacity_overflow_count: observeOnly.filter((candidate) => candidate.strategy_router_decision === 'capacity_overflow').length,
      capacity_policy: 'continuous_weight_full_active_strategy_universe',
      slate_selection_policy: L15_MARGINAL_SLATE_BUILDER_VERSION,
      min_route_score: minRouteScore,
      min_route_score_source: routeFloor.source,
      route_score_distribution: routeFloor.distribution,
      route_score_above_floor_count: routeScoreAboveFloorCount,
      route_score_below_floor_count: Math.max(0, routeScores.length - routeScoreAboveFloorCount),
      route_gate_authority: challengerServing ? 'continuous_weight_promoted' : 'continuous_weight_unvalidated',
      route_veto_applied: false,
      route_veto_candidate_count: 0,
      route_priority_only_candidate_count: Math.max(0, routeScores.length - routeScoreAboveFloorCount),
      teacher_label_available_count: teacherAvailableCount,
      teacher_label_missing_count: Math.max(0, annotated.length - teacherAvailableCount),
      teacher_label_contract: 'training_teacher_labels_offline_runtime_teacher_evidence_optional',
      runtime_teacher_evidence_policy: 'previous_trading_day_or_latest_verified_cache_no_same_day_l2_l3_dependency',
      runtime_teacher_evidence_available_count: runtimeTeacherAvailableCount,
      runtime_teacher_evidence_missing_count: Math.max(0, annotated.length - runtimeTeacherAvailableCount),
      performance_weight_owner: options.performanceWeightOwner ?? 'ple_portfolio_metrics',
      strategy_usage: Object.fromEntries(Object.entries(strategyUsage).sort()),
      family_usage: Object.fromEntries(Object.entries(familyUsage).sort()) as Partial<Record<StrategyFamilyId, number>>,
      previous_slate_count: previousSlate.size,
      temporal_intersection_count: temporalIntersectionCount,
      temporal_jaccard: previousSlate.size ? round3(temporalIntersectionCount / Math.max(1, temporalUnionCount)) : null,
      previous_list_recall: previousSlate.size ? round3(temporalIntersectionCount / previousSlate.size) : null,
      fresh_share: previousSlate.size && currentSlate.size ? round3((currentSlate.size - temporalIntersectionCount) / currentSlate.size) : null,
    },
  }
}
