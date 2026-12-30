import { R33_MONTHLY_PROMOTION_DESIGN_DISABLED } from './designDisabledSteps'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import navReviewPolicy from '../../../ml-controller/services/paired_nav_review_policy.json'
import { buildStrategyReadinessWeights, strategyWeightEvidenceReady,
  STRATEGY_WEIGHT_MIN_SAMPLES, STRATEGY_WEIGHT_MIN_MATURE_DATES } from './strategyWeightReadiness'
import {
  DEFAULT_STRATEGY_SPECS,
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_LABELER_VERSIONS,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
  assessCandidateAgainstStrategySpecs,
  assessStrategySpecEvaluability,
  canonicalStrategyLifecycleStatus,
  deriveStrategyRawSignals,
  deriveStrategyThresholdScores,
  explainFeatureRefDsl,
  normalizeStrategySpecGovernance,
  validateStrategySpec,
  type StrategyCandidateInput,
  type StrategyEvidenceMode,
  type StrategyFamilyId,
  type StrategyOwnerType,
  type StrategyPromotionStatus,
  type StrategyRawSignals,
  type StrategySpec,
  type StrategySpecCandidatePolicy,
  type StrategySpecStatus,
} from './strategySpec'
import { assertOwnerCanOwn } from './strategyOwnerFreeze'
import { materializeFormal137FeatureAliases } from './formal137FeatureMaterialization'
import { buildPriceActionStructure } from './priceActionStructure'
import type { OhlcvRow } from './ohlcvTradePlanLevels'
import type { Bindings } from '../types'
import { writeEvidenceArtifact } from './artifactLifecycle'
import { sha256Text } from './datasetSnapshots'
import type { HistoricalScreenerArtifactEvidence } from './historicalScreenerArtifactEvidence'
import {
  CANONICAL_SELECTION_HORIZON_DAYS,
  CANONICAL_SELECTION_LABEL_SCHEMA_VERSION,
  CANONICAL_SELECTION_ROUNDTRIP_COST_BPS,
} from './canonicalSelectionLabels'
import {
  createLearningReadPacer,
  createLearningReadPacingSharedState,
  createPacedLearningD1,
  isLearningReadRetryableError,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'
import { STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION, STRATEGY_REPLACEMENT_POLICY_V7 } from './strategyMarginalEdgeV4'
import {
  classifyStrategyEvaluability,
  isNotApplicableStrategyEvaluability,
  type StrategyEvaluabilityStatus,
} from './strategyEvaluability'
import { STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE } from './strategyEvidenceV5Contract'
import {
  DECISION_LOG_DATE_HOT_SQL, DECISION_LOG_FLOOR_DATASET, decisionLogDateReleased, loadReleasedDateFloor, loadReleasedDateFloorState,
} from './learningReleasedDateFloor'
import { SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS } from './selectionReferenceEvidence'
import {
  MATRIX_RUN_SUMMARY_CLEAR_SQL,
  MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC,
  MATRIX_RUN_SUMMARY_SELECT,
  MATRIX_RUN_SUMMARY_VERSION,
  matrixRunSummaryCounts,
  readMatrixRunSummary,
  matrixRunSummaryRefreshBinds,
  matrixRunSummaryRefreshSql,
  matrixRunSummaryUsable,
  matrixRunSummaryUsableInline,
} from './strategyLabelMatrixRunSummary'
import { markRowImageStatement } from './learningMirrorRecorder'

export const STRATEGY_LEARNING_VERSION = 'strategy-learning-v5'
export const STRATEGY_EVIDENCE_RECONSTRUCTION_LABELER_VERSION =
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION
export const STRATEGY_REWARD_MAX_DRAWDOWN_SEMANTIC_V2 =
  'date_clustered_equal_weight_h_tranche_compounded_residual_return_v2'

export interface StrategySpecRegistryRow {
  strategy_id: string
  version: string
  name: string
  status: StrategySpecStatus
  owner: 'strategy'
  alpha_bucket: string
  family_id: StrategyFamilyId
  variant_id: string
  owner_type: StrategyOwnerType
  promotion_status: StrategyPromotionStatus
  supported_regimes_json: string
  thesis: string
  thresholds_json: string
  candidate_policy_json?: string
  risk_notes_json: string
  source_refs_json: string
  created_by: string
  created_at?: string
  updated_at?: string
}

export interface StrategySpecRegistryRowOptions {
  sourceRefs?: string[]
  createdBy?: string
}

export interface StrategyDecisionLogRow {
  decision_id: string
  date: string
  symbol: string
  name: string | null
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  alpha_bucket: string
  evaluable: 0 | 1
  evaluability_status: StrategyEvaluabilityStatus
  unavailable_reason: string | null
  evaluation_contract_version: 'strategy-evaluation-v2'
  matched: 0 | 1
  match_score: number | null
  reason_code: string
  context_json: string
  evidence_json: string
  created_at: string
}

export interface StrategyRewardSourceRow {
  date: string
  symbol: string
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  alpha_bucket: string
  market_segment?: string | null
  alpha_context?: string | null
  absolute_return_net?: number | string | null
  residual_return_net?: number | string | null
  cross_section_rank?: number | string | null
  benchmark_scope?: string | null
}

export interface StrategyRewardLedgerRow {
  reward_id: string
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  alpha_bucket: string
  date_start: string | null
  date_end: string | null
  horizon_days: number
  samples: number
  hit_rate: number | null
  avg_return_pct: number | null
  reward_sum: number | null
  max_drawdown_pct: number | null
  coverage: number | null
  market_segment: string
  regime: string
  evidence_json: string
  updated_at: string
}

export interface StrategyLearningDailyStatsRow {
  date: string
  strategy_id: string
  strategy_version: string
  decisions: number
  evaluable_decisions: number
  unavailable_decisions: number
  matched: number
  decision_contract_version: string | null
  reward_samples: number
  reward_hits: number
  reward_sum: number
  date_portfolio_return: number | null
  reward_refresh_run_id: string | null
  reward_contract_version: string | null
  updated_at: string
}

interface StrategyLearningHeadRow {
  strategy_id: string
  strategy_version: string
  lifetime_decisions: number
  lifetime_evaluable_decisions: number
  lifetime_unavailable_decisions: number
  lifetime_matched: number
  decision_dates: number
  lifetime_reward_samples: number
  lifetime_reward_hits: number
  lifetime_reward_sum: number
  reward_dates: number
  latest_decision_date: string | null
  latest_reward_date: string | null
}

export type StrategyPromotionDecision = 'not_ready' | 'candidate_ready' | 'active_monitor' | 'active_cooldown'
export type StrategyLearningStage =
  | 'candidate_evidence'
  | 'active'
  | 'retired'

export interface StrategyPromotionThresholds {
  min_evaluable_decisions: number
  min_reward_samples: number
  min_mature_dates: number
}

export interface StrategyReplacementDecisionSummary {
  decision_id: string
  run_id: string
  as_of_date: string
  candidate_strategy_id: string
  candidate_strategy_version: string
  replaced_strategy_id: string
  replaced_strategy_version: string
  candidate_family_id: string
  incumbent_family_id: string | null
  replacement_scope: 'same_family' | 'cross_family' | null
  status: 'proposed' | 'accepted' | 'rejected'
  paired_dates: number
  paired_delta_mean: number | null
  paired_delta_lcb90: number | null
  statistical_policy_version: string | null
  hac_lag: number | null
  effective_paired_dates: number | null
  paired_delta_hac_standard_error: number | null
  paired_delta_lcb95_hac: number | null
  paired_delta_one_sided_p_value: number | null
  paired_delta_power_at_minimum_economic_delta: number | null
  minimum_economic_delta: number | null
  candidate_absolute_cost_net_mean: number | null
  candidate_absolute_effective_dates: number | null
  candidate_absolute_hac_standard_error: number | null
  candidate_absolute_cost_net_lcb95_hac: number | null
  holm_family_size: number | null
  holm_rank: number | null
  holm_local_alpha: number | null
  holm_adjusted_p_value: number | null
  holm_rejected: boolean | null
  candidate_max_drawdown: number | null
  incumbent_max_drawdown: number | null
  candidate_turnover: number | null
  incumbent_turnover: number | null
  return_correlation: number | null
  rejection_reasons: string[]
  promotion_allowed: boolean
}

export interface StrategyReplacementCandidatePrefilterSummary {
  strategy_id: string
  strategy_version: string
  evidence_status: 'ready' | 'missing' | 'not_applicable'
  applicability_reason: string | null
  observation_dates: number | null
  candidate_observations: number | null
  marginal_edge_mean: number | null
  marginal_edge_lcb90: number | null
  absolute_hit_return_mean: number | null
  production_eligible: boolean | null
  production_weight_raw: number | null
}

export interface StrategyReplacementGateSummary {
  replacement_owner?: 'original_paired_daily_nav' | 'legacy_atomic_v7' | 'unavailable'
  policy: typeof STRATEGY_REPLACEMENT_POLICY_V7
  evidence_status: 'ready' | 'pending' | 'unavailable'
  status_reason: string
  latest_run: {
    run_id: string
    as_of_date: string
    status: 'shadow' | 'promoted' | 'failed'
    strategy_count: number
    eligible_strategy_count: number
    sample_dates: number
    created_at: string
    production_owner_count_before: number | null
    production_owner_count_after: number | null
    serving_owner_coverage_complete: boolean | null
    candidate_portfolio: {
      dates: number | null
      residual_mean: number | null
      residual_lcb90: number | null
      absolute_mean: number | null
      absolute_effective_dates: number | null
      absolute_hac_standard_error: number | null
      absolute_lcb95_hac: number | null
    }
    champion_comparison: {
      champion_run_id: string | null
      paired_dates: number | null
      hac_lag: number | null
      effective_paired_dates: number | null
      paired_residual_delta_mean: number | null
      paired_residual_delta_lcb90_iid_diagnostic_only: number | null
      paired_residual_delta_hac_standard_error: number | null
      paired_residual_delta_lcb95_hac: number | null
      paired_residual_delta_one_sided_p_value: number | null
      power_at_minimum_economic_delta: number | null
      minimum_economic_delta: number | null
    }
    portfolio_risk: {
      baseline_max_drawdown: number | null
      final_max_drawdown: number | null
      baseline_turnover: number | null
      final_turnover: number | null
      return_correlation: number | null
      correlation_pass: boolean | null
      turnover_pass: boolean | null
    }
    promotion_gates: Record<string, boolean | number | string | string[] | null>
  } | null
  candidate_prefilters: StrategyReplacementCandidatePrefilterSummary[]
  decisions: StrategyReplacementDecisionSummary[]
}

export interface StrategyPromotionGateRow {
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  alpha_bucket: string
  current_stage: StrategyLearningStage
  recommended_stage: StrategyLearningStage
  decision: StrategyPromotionDecision
  recommended_next_status: 'candidate' | 'active'
  requires_wei_approval: boolean
  l3_requires_wei_approval: boolean
  production_effect: false
  allocation_eligible: boolean
  gate_policy: 'candidate_evidence_then_atomic_replacement_v7' | 'original_paired_daily_nav'
  gate_role: 'atomic_replacement_to_active' | 'incumbent_monitoring' | 'non_selection_owner_monitoring'
  hard_gate_metrics: string[]
  diagnostic_only_metrics: string[]
  activation_gate: {
    policy_version: string
    required: boolean
    status: 'not_applicable' | 'evidence_pending' | 'prefilter_failed' | 'not_evaluated' | 'proposed' | 'rejected' | 'accepted' | 'nav_review'
    decision_id: string | null
    run_id: string | null
    applicability_reason: string | null
  }
  missing_evidence: string[]
  thresholds: StrategyPromotionThresholds
  evidence: {
    decisions: number
    total_decisions: number
    evaluable_decisions: number
    unavailable_decisions: number
    matched: number
    match_rate: number | null
    samples: number
    hit_rate: number | null
    avg_return_pct: number | null
    max_drawdown_pct: number | null
    mature_dates: number
    date_return_lcb90: number | null
    lifetime_decisions: number
  }
}

export interface StrategyAdaptiveThresholdDelta {
  minCloseAboveMa20Pct?: number
  minVolumeExpansion20?: number
  minBrokerCount?: number
  minRevenueGrowthYoY?: number
  maxReturn20d?: number
  maxPe?: number
  maxPb?: number
  weightedScoreMin?: number
}

export interface StrategyAdaptiveLifecycleRecommendation {
  current_status: StrategySpecStatus
  recommended_status: 'candidate' | 'active'
  decision: StrategyPromotionDecision
  production_weight: number
  automatic_effect: 'weight_only' | 'weight_and_threshold_only'
  reasons: string[]
}

export interface StrategyAdaptivePolicyState {
  policy_id: string
  version: string
  status: 'shadow' | 'candidate' | 'active' | 'retired'
  strategy_weights: Record<string, number>
  threshold_deltas: Record<string, StrategyAdaptiveThresholdDelta>
  lifecycle_recommendations: Record<string, StrategyAdaptiveLifecycleRecommendation>
  evidence: {
    version: string
    date: string
    source: 'strategy_reward_ledger'
    production_effect: boolean
    requires_approval_to_activate: boolean
    threshold_owner: 'versioned_strategy_spec' | 'adaptive_strategy_policy'
    pit_rule: 'knowledge_cutoff_lt_signal_date'
    weight_semantics: 'relative_pending_buy_gate_share_not_capital_allocation'
    selection_participation_semantics: 'all_non_retired_strategies_single_evaluation_stream'
    eligible_strategy_count: number
    missing_evidence: Record<string, string[]>
  }
  updated_at: string
}

export interface StrategyLearningSummary {
  version: string
  date: string
  spec_source: 'registry'
  specs: Array<StrategySpec & {
    learning: {
      evidence_available: boolean
      reward_owner: 'selection_edge_v4'
      reward_unit: 'return_fraction'
      reward_cost_basis: 'net_after_roundtrip_cost'
      decisions: number
      evaluable_decisions: number
      unavailable_decisions: number
      matched: number
      match_rate: number | null
      today_decisions: number
      today_evaluable_decisions: number
      today_unavailable_decisions: number
      latest_unavailable_reason_date: string | null
      latest_unavailable_reasons: Array<{ reason: string; count: number }>
      today_matched: number
      rolling_decisions: number
      rolling_evaluable_decisions: number
      rolling_unavailable_decisions: number
      rolling_matched: number
      rolling_match_rate: number | null
      rolling_sessions: number
      samples: number
      hit_rate: number | null
      avg_return_pct: number | null
      max_drawdown_pct: number | null
      rolling_samples: number
      rolling_hit_rate: number | null
      rolling_avg_return_pct: number | null
      rolling_max_drawdown_pct: number | null
      rolling_reward_dates: number
      rolling_date_return_mean: number | null
      rolling_date_return_lcb90: number | null
      /** Holding horizon (trading days) of the reward series; drives H-tranche MDD/curve and HAC lag (H - 1). */
      horizon_days?: number
      /** Per-date series behind rolling_* (same window, same rows); read-only display input. */
      rolling_daily_series?: StrategyRollingDailyPoint[]
      latest_decision_date: string | null
      latest_reward_date: string | null
      first_decision_date: string | null
      first_matched_date: string | null
      mature_label_max_date: string | null
      reward_state: 'ready' | 'pending_maturity' | 'no_matches' | 'reward_join_missing' | 'unavailable'
      reward_status_reason: string
      status: 'learning' | 'pending_maturity' | 'no_matches' | 'reward_join_missing' | 'no_decisions' | 'unavailable'
    }
  }>
  rolling_window?: { sessions: number; start_date: string | null; end_date: string }
  promotion_gate: StrategyPromotionGateRow[]
  replacement_gate: StrategyReplacementGateSummary
  policy_state_preview: StrategyAdaptivePolicyState
  decision_evidence_health?: StrategyDecisionEvidenceHealth
}

/** One mature reward date of a strategy: cost-net date-portfolio return and its sample counts. */
export interface StrategyRollingDailyPoint {
  date: string
  date_return: number
  samples: number
  hits: number
}

/** Same rows and order the rolling_* metrics use; H-tranche compounding date_return with learning.horizon_days reproduces rolling MDD. */
export function buildStrategyRollingDailySeries(rows: Array<{
  date: string
  date_return: unknown
  samples: unknown
  hits: unknown
}>): StrategyRollingDailyPoint[] {
  return rows
    .map((row) => ({
      date: String(row.date ?? ''),
      date_return: finiteNumber(row.date_return),
      samples: Number(row.samples ?? 0),
      hits: Number(row.hits ?? 0),
    }))
    .filter((row): row is StrategyRollingDailyPoint => /^\d{4}-\d{2}-\d{2}$/.test(row.date)
      && row.date_return != null && Number.isFinite(row.samples) && row.samples > 0)
    .sort((left, right) => left.date.localeCompare(right.date))
    .map((row) => ({ ...row, date_return: round6(row.date_return) as number }))
}

export interface StrategyDecisionEvidenceHealth {
  requested_date: string
  requested_date_status: 'ready' | 'pending'
  latest_record_date: string | null
  latest_valid_date: string | null
  latest_record_status: 'valid' | 'invalid' | 'missing'
  canonical_producer_run_id: string | null
  expected_rows: number
  matrix_rows: number
  decision_rows: number
  matrix_evaluable_rows: number
  decision_evaluable_rows: number
  mismatch_rows: number
  reason: string
}

export const STRATEGY_POLICY_ID = 'strategy-adaptive-lifecycle-v3'
export const STRATEGY_ADAPTIVE_POLICY_VERSION = 'strategy-adaptive-lifecycle-v3'
const LEGACY_RETIRED_STRATEGY_SPEC_IDS = [
  'finlab_ai_skill_shadow_v1',
  'finlab_ai_skill_discovery_v1',
]

const PROMOTION_MIN_DECISIONS = 30
const PROMOTION_MIN_SAMPLES = STRATEGY_WEIGHT_MIN_SAMPLES
const PROMOTION_MIN_MATURE_DATES = STRATEGY_WEIGHT_MIN_MATURE_DATES
export const STRATEGY_PROMOTION_THRESHOLDS = Object.freeze({
  min_evaluable_decisions: PROMOTION_MIN_DECISIONS,
  min_reward_samples: PROMOTION_MIN_SAMPLES,
  min_mature_dates: PROMOTION_MIN_MATURE_DATES,
}) satisfies StrategyPromotionThresholds
const STRATEGY_LEARNING_ROLLING_SESSIONS = 60
const STRATEGY_DAILY_RECONCILIATION_CALENDAR_DAYS = 21
const STRATEGY_LEARNING_DEFAULT_CANDIDATE_LIMIT = 2000
const STRATEGY_LEARNING_D1_BATCH_SIZE = 250

function stageForStrategyStatus(status: StrategySpecStatus): StrategyLearningStage {
  const canonicalStatus = canonicalStrategyLifecycleStatus(status)
  if (canonicalStatus === 'active' || canonicalStatus === 'retired') return canonicalStatus
  return 'candidate_evidence'
}

const SCHEMA_DDL = [
  `CREATE TABLE IF NOT EXISTS strategy_spec_registry (
    strategy_id TEXT NOT NULL,
    version TEXT NOT NULL,
    name TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('research','shadow','candidate','active','retired')),
    owner TEXT NOT NULL DEFAULT 'strategy',
    alpha_bucket TEXT NOT NULL,
    family_id TEXT NOT NULL DEFAULT 'TREND_RECLAIM_CONTINUATION',
    variant_id TEXT NOT NULL DEFAULT '',
    owner_type TEXT NOT NULL DEFAULT 'strategy',
    promotion_status TEXT NOT NULL DEFAULT 'production',
    supported_regimes_json TEXT NOT NULL DEFAULT '[]',
    thesis TEXT NOT NULL,
    thresholds_json TEXT NOT NULL DEFAULT '{}',
    candidate_policy_json TEXT NOT NULL DEFAULT '{}',
    risk_notes_json TEXT NOT NULL DEFAULT '[]',
    source_refs_json TEXT NOT NULL DEFAULT '[]',
    created_by TEXT NOT NULL DEFAULT 'p5_strategy_governance',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(strategy_id, version)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_spec_registry_status
    ON strategy_spec_registry(status, updated_at DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_spec_registry_bucket
    ON strategy_spec_registry(alpha_bucket, status)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_spec_registry_family
    ON strategy_spec_registry(family_id, status)`,
  `CREATE TABLE IF NOT EXISTS strategy_decision_log (
    decision_id TEXT PRIMARY KEY,
    date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT,
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    strategy_status TEXT NOT NULL,
    alpha_bucket TEXT NOT NULL,
    evaluable INTEGER NOT NULL DEFAULT 0 CHECK(evaluable IN (0,1)),
    evaluability_status TEXT NOT NULL DEFAULT 'UNKNOWN_LEGACY'
      CHECK(evaluability_status IN (
        'EVALUABLE','NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER','PENDING_AVAILABILITY',
        'MISSING_SOURCE','STALE_SOURCE','SOURCE_ERROR','INVALID_SPEC','PIT_VIOLATION','UNKNOWN_LEGACY'
      )),
    unavailable_reason TEXT,
    evaluation_contract_version TEXT NOT NULL DEFAULT 'strategy-evaluation-legacy-unverified',
    matched INTEGER NOT NULL DEFAULT 0,
    match_score REAL,
    reason_code TEXT NOT NULL,
    context_json TEXT NOT NULL DEFAULT '{}',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date, symbol, strategy_id, strategy_version)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_date
    ON strategy_decision_log(date DESC, strategy_id, matched)`,
  `CREATE TABLE IF NOT EXISTS strategy_learning_daily_stats (
    date TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    decisions INTEGER NOT NULL DEFAULT 0,
    evaluable_decisions INTEGER NOT NULL DEFAULT 0,
    unavailable_decisions INTEGER NOT NULL DEFAULT 0,
    matched INTEGER NOT NULL DEFAULT 0,
    reward_samples INTEGER NOT NULL DEFAULT 0,
    reward_hits INTEGER NOT NULL DEFAULT 0,
    reward_sum REAL NOT NULL DEFAULT 0,
    date_portfolio_return REAL,
    reward_refresh_run_id TEXT,
    decision_contract_version TEXT,
    reward_contract_version TEXT,
    projection_version TEXT NOT NULL DEFAULT 'strategy-learning-daily-v1',
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(date, strategy_id, strategy_version)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_strategy_date
    ON strategy_learning_daily_stats(strategy_id, strategy_version, date DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_date
    ON strategy_learning_daily_stats(date DESC, strategy_id)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_decision_contract
    ON strategy_learning_daily_stats(decision_contract_version, date DESC, strategy_id)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_reward_contract
    ON strategy_learning_daily_stats(reward_contract_version, date DESC, strategy_id)`,
  `CREATE TABLE IF NOT EXISTS strategy_learning_head (
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    lifetime_decisions INTEGER NOT NULL DEFAULT 0,
    lifetime_evaluable_decisions INTEGER NOT NULL DEFAULT 0,
    lifetime_unavailable_decisions INTEGER NOT NULL DEFAULT 0,
    lifetime_matched INTEGER NOT NULL DEFAULT 0,
    decision_dates INTEGER NOT NULL DEFAULT 0,
    lifetime_reward_samples INTEGER NOT NULL DEFAULT 0,
    lifetime_reward_hits INTEGER NOT NULL DEFAULT 0,
    lifetime_reward_sum REAL NOT NULL DEFAULT 0,
    reward_dates INTEGER NOT NULL DEFAULT 0,
    latest_decision_date TEXT,
    latest_reward_date TEXT,
    projection_version TEXT NOT NULL DEFAULT 'strategy-learning-head-v1',
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(strategy_id, strategy_version)
  )`,
  `CREATE TABLE IF NOT EXISTS strategy_reward_ledger (
    reward_id TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    strategy_status TEXT NOT NULL,
    alpha_bucket TEXT NOT NULL,
    date_start TEXT,
    date_end TEXT,
    horizon_days INTEGER NOT NULL DEFAULT 5,
    samples INTEGER NOT NULL DEFAULT 0,
    hit_rate REAL,
    avg_return_pct REAL,
    reward_sum REAL,
    max_drawdown_pct REAL,
    coverage REAL,
    market_segment TEXT DEFAULT 'all',
    regime TEXT DEFAULT 'all',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    refresh_run_id TEXT,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(strategy_id, strategy_version, horizon_days, market_segment, regime)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_strategy
    ON strategy_reward_ledger(strategy_id, updated_at DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_status
    ON strategy_reward_ledger(strategy_status, samples DESC)`,
  `CREATE TABLE IF NOT EXISTS strategy_policy_state (
    policy_id TEXT PRIMARY KEY,
    version TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('shadow','candidate','active','retired')),
    strategy_weights_json TEXT NOT NULL DEFAULT '{}',
    threshold_deltas_json TEXT NOT NULL DEFAULT '{}',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`,
  `CREATE TABLE IF NOT EXISTS strategy_adaptive_policy_history_v2 (
    policy_id TEXT NOT NULL,
    version TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('shadow','candidate','active','retired')),
    knowledge_cutoff_date TEXT NOT NULL,
    strategy_weights_json TEXT NOT NULL DEFAULT '{}',
    threshold_deltas_json TEXT NOT NULL DEFAULT '{}',
    lifecycle_recommendations_json TEXT NOT NULL DEFAULT '{}',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    state_hash TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (policy_id, knowledge_cutoff_date, state_hash)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_adaptive_policy_history_v2_pit
    ON strategy_adaptive_policy_history_v2(policy_id, status, knowledge_cutoff_date DESC, created_at DESC)`,
  `CREATE TABLE IF NOT EXISTS strategy_evidence_rebuild_runs_v5 (
    signal_date TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK(status IN ('pending','success','blocked','failed')),
    candidate_count INTEGER NOT NULL DEFAULT 0,
    strategy_count INTEGER NOT NULL DEFAULT 0,
    decision_rows INTEGER NOT NULL DEFAULT 0,
    evaluable_rows INTEGER NOT NULL DEFAULT 0,
    unavailable_rows INTEGER NOT NULL DEFAULT 0,
    matrix_rows INTEGER NOT NULL DEFAULT 0,
    labeler_version TEXT NOT NULL DEFAULT 'strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1',
    evaluation_contract_version TEXT,
    producer_run_id TEXT,
    source_reference_contract_version TEXT,
    production_policy_id TEXT,
    production_policy_knowledge_cutoff_date TEXT,
    production_policy_checksum TEXT,
    production_policy_source_contract TEXT,
    source_checksum TEXT,
    blocker_reason TEXT,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_evidence_rebuild_v5_status
    ON strategy_evidence_rebuild_runs_v5(status, signal_date)`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_evidence_rebuild_v5_producer
    ON strategy_evidence_rebuild_runs_v5(signal_date, producer_run_id, status)`,
  `CREATE TABLE IF NOT EXISTS strategy_replacement_cutover_guards_v5 (
    guard_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('pre','post','portfolio_post')),
    precondition_ok INTEGER NOT NULL CHECK(precondition_ok=1),
    evidence_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`,
  `CREATE INDEX IF NOT EXISTS idx_strategy_replacement_cutover_guards_v5_run
    ON strategy_replacement_cutover_guards_v5(run_id, phase)`,
  `CREATE TABLE IF NOT EXISTS strategy_replacement_decisions_v5 (
    decision_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    family_id TEXT NOT NULL,
    candidate_strategy_id TEXT NOT NULL,
    candidate_strategy_version TEXT NOT NULL,
    replaced_strategy_id TEXT NOT NULL,
    replaced_strategy_version TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('proposed','accepted','rejected')),
    paired_dates INTEGER NOT NULL DEFAULT 0,
    paired_delta_mean REAL,
    paired_delta_lcb90 REAL,
    candidate_absolute_mean REAL,
    candidate_max_drawdown REAL,
    replaced_max_drawdown REAL,
    candidate_turnover REAL,
    replaced_turnover REAL,
    return_correlation REAL,
    evidence_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(run_id, candidate_strategy_id, candidate_strategy_version, replaced_strategy_id, replaced_strategy_version)
  )`,
] as const

function safeJson(value: unknown): string {
  return JSON.stringify(value ?? null)
}

function parseJson<T>(raw: string | null | undefined, fallback: T): T {
  if (!raw) return fallback
  try {
    return JSON.parse(raw) as T
  } catch {
    return fallback
  }
}

function cleanToken(value: unknown): string {
  return String(value ?? '').trim()
}

function firstCleanToken(...values: unknown[]): string | null {
  for (const value of values) {
    const text = cleanToken(value)
    if (text) return text
  }
  return null
}

function finiteNumber(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function round6(value: number | null): number | null {
  return value == null ? null : Math.round(value * 1_000_000) / 1_000_000
}

function round4(value: number): number {
  return Math.round(value * 10_000) / 10_000
}

function pctChange(current: number | null, base: number | null): number | null {
  if (current == null || base == null || Math.abs(base) < 1e-9) return null
  return current / base - 1
}

function firstFinite(...values: unknown[]): number | null {
  for (const value of values) {
    const number = finiteNumber(value)
    if (number != null) return number
  }
  return null
}

function percentileRank(value: number, sortedAsc: number[]): number | null {
  if (!Number.isFinite(value) || sortedAsc.length < 2) return null
  let lower = 0
  while (lower < sortedAsc.length && sortedAsc[lower] < value) lower++
  let upper = lower
  while (upper < sortedAsc.length && sortedAsc[upper] <= value) upper++
  const midpointIndex = (lower + Math.max(lower, upper - 1)) / 2
  return Math.min(1, Math.max(0, midpointIndex / (sortedAsc.length - 1)))
}

function ensureRawSignalObjects(candidate: StrategyCandidateInput): StrategyRawSignals {
  const raw = (
    candidate.raw_signals && typeof candidate.raw_signals === 'object' && !Array.isArray(candidate.raw_signals)
      ? candidate.raw_signals
      : {}
  ) as StrategyRawSignals
  raw.technicalIndicators = { ...(raw.technicalIndicators ?? {}) }
  raw.factorSignals = { ...(raw.factorSignals ?? {}) }
  candidate.raw_signals = raw
  return raw
}

function setIfFinite(target: Record<string, number | null | undefined>, key: string, value: number | null): boolean {
  if (value == null || !Number.isFinite(value)) return false
  if (finiteNumber(target[key]) != null) return false
  target[key] = round6(value)
  return true
}

function sortedDailyBars(rows: Array<{
  date: string
  open: number | string | null
  high: number | string | null
  low: number | string | null
  close: number | string | null
  volume: number | string | null
}>): OhlcvRow[] {
  return rows
    .map((row) => ({
      date: String(row.date ?? ''),
      open: finiteNumber(row.open),
      high: finiteNumber(row.high),
      low: finiteNumber(row.low),
      close: finiteNumber(row.close),
      volume: finiteNumber(row.volume) ?? 0,
    }))
    .filter((row): row is OhlcvRow => (
      Boolean(row.date)
      && row.open != null
      && row.high != null
      && row.low != null
      && row.close != null
      && row.high >= row.low
    ))
    .sort((left, right) => left.date.localeCompare(right.date))
}

interface StrategyCandidatePriceRow {
  symbol: string
  date: string
  open: number | string | null
  high: number | string | null
  low: number | string | null
  close: number | string | null
  volume: number | string | null
}

function materializeDailyVwapAndSmc(raw: StrategyRawSignals, bars: OhlcvRow[]): boolean {
  if (bars.length < 2) return false
  raw.technicalIndicators = { ...(raw.technicalIndicators ?? {}) }
  raw.factorSignals = { ...(raw.factorSignals ?? {}) }
  let touched = false
  const latest = bars[bars.length - 1]
  const close = finiteNumber(raw.close) ?? latest.close
  const latestTypical = (latest.high + latest.low + latest.close) / 3
  const vwapBias = pctChange(close, latestTypical)
  const vwapBars = bars.slice(-5)
  const volumeSum = vwapBars.reduce((sum, row) => sum + Math.max(0, row.volume ?? 0), 0)
  const vwap5d = vwapBars.length >= 5 && volumeSum > 0
    ? vwapBars.reduce((sum, row) => sum + (((row.high + row.low + row.close) / 3) * Math.max(0, row.volume ?? 0)), 0) / volumeSum
    : null
  const vwapBias5d = pctChange(close, vwap5d)
  raw.close = firstFinite(raw.close, close)
  raw.vwapBias = firstFinite(raw.vwapBias, raw.factorSignals.vwap_bias, raw.technicalIndicators.vwap_bias, vwapBias)
  raw.vwap5d = firstFinite(raw.vwap5d, raw.factorSignals.vwap_5d, raw.technicalIndicators.vwap_5d, vwap5d)
  raw.vwapBias5d = firstFinite(raw.vwapBias5d, raw.factorSignals.vwap_bias_5d, raw.technicalIndicators.vwap_bias_5d, vwapBias5d)
  for (const [key, value] of [
    ['vwapBias', raw.vwapBias],
    ['vwap5d', raw.vwap5d],
    ['vwapBias5d', raw.vwapBias5d],
  ] as const) {
    touched = setIfFinite(raw.technicalIndicators, key, value) || touched
    if (key === 'vwap5d') touched = setIfFinite(raw.technicalIndicators, 'vwap_5d', value) || touched
  }
  touched = setIfFinite(raw.technicalIndicators, 'vwap_bias', raw.vwapBias ?? null) || touched
  touched = setIfFinite(raw.technicalIndicators, 'vwap_bias_5d', raw.vwapBias5d ?? null) || touched
  touched = setIfFinite(raw.factorSignals, 'vwap_bias', raw.vwapBias ?? null) || touched
  touched = setIfFinite(raw.factorSignals, 'vwap_5d', raw.vwap5d ?? null) || touched
  touched = setIfFinite(raw.factorSignals, 'vwap_bias_5d', raw.vwapBias5d ?? null) || touched
  touched = setIfFinite(raw.factorSignals, 'vwapBias', raw.vwapBias ?? null) || touched
  touched = setIfFinite(raw.factorSignals, 'vwap5d', raw.vwap5d ?? null) || touched
  touched = setIfFinite(raw.factorSignals, 'vwapBias5d', raw.vwapBias5d ?? null) || touched

  if (bars.length >= 5) {
    const structure = buildPriceActionStructure(bars, { latestPrice: close })
    const smc = structure.smc
    raw.bestOrderBlockStrength = firstFinite(
      raw.bestOrderBlockStrength,
      raw.technicalIndicators.bestOrderBlockStrength,
      structure.bestOrderBlock?.strength,
      0,
    )
    touched = setIfFinite(raw.technicalIndicators, 'priceActionStructureAvailable', 1) || touched
    touched = setIfFinite(raw.technicalIndicators, 'orderBlockDetected', structure.bestOrderBlock ? 1 : 0) || touched
    touched = setIfFinite(raw.technicalIndicators, 'bestOrderBlockStrength', raw.bestOrderBlockStrength ?? null) || touched
    touched = setIfFinite(raw.technicalIndicators, 'smcBullishScore', firstFinite(raw.technicalIndicators.smcBullishScore, smc.bullishScore)) || touched
    touched = setIfFinite(raw.technicalIndicators, 'smcBearishScore', firstFinite(raw.technicalIndicators.smcBearishScore, smc.bearishScore)) || touched
    touched = setIfFinite(raw.technicalIndicators, 'smcNetScore', firstFinite(raw.technicalIndicators.smcNetScore, smc.score)) || touched
    touched = setIfFinite(raw.technicalIndicators, 'smcBiasBullish', firstFinite(raw.technicalIndicators.smcBiasBullish, smc.bias === 'bullish' ? 1 : 0)) || touched
    touched = setIfFinite(raw.technicalIndicators, 'smcBiasBearish', firstFinite(raw.technicalIndicators.smcBiasBearish, smc.bias === 'bearish' ? 1 : 0)) || touched
  }
  return touched
}

function materializeSmrcVwapCrossSectionalRanks(candidates: StrategyCandidateInput[]): void {
  const rankFields = [
    { rawKey: 'vwapBias' as const, factorKey: 'finlabCsVwapBiasRank' },
    { rawKey: 'vwapBias5d' as const, factorKey: 'finlabCsVwapBias5dRank' },
    { rawKey: 'bestOrderBlockStrength' as const, factorKey: 'finlabCsBestOrderBlockStrengthRank' },
    { rawKey: 'volumeExpansion20' as const, factorKey: 'finlabCsVolumeExpansion20Rank' },
  ]
  const valuesByField = new Map<string, number[]>()
  for (const field of rankFields) {
    valuesByField.set(field.factorKey, candidates
      .map((candidate) => {
        const raw = ensureRawSignalObjects(candidate)
        return firstFinite(raw[field.rawKey], raw.factorSignals?.[field.rawKey], raw.technicalIndicators?.[field.rawKey])
      })
      .filter((value): value is number => value != null)
      .sort((a, b) => a - b))
  }
  for (const candidate of candidates) {
    const raw = ensureRawSignalObjects(candidate)
    for (const field of rankFields) {
      if (finiteNumber(raw.factorSignals?.[field.factorKey]) != null) continue
      const value = firstFinite(raw[field.rawKey], raw.factorSignals?.[field.rawKey], raw.technicalIndicators?.[field.rawKey])
      if (value == null) continue
      const rank = percentileRank(value, valuesByField.get(field.factorKey) ?? [])
      if (rank == null) continue
      raw.factorSignals![field.factorKey] = round4(rank)
    }
  }
}

function stableIdPart(value: string): string {
  return value.replace(/[^A-Za-z0-9_.-]+/g, '_').slice(0, 96)
}

function isoDateMinusCalendarDays(date: string, days: number): string {
  const parsed = new Date(date + 'T00:00:00.000Z')
  if (!Number.isFinite(parsed.getTime())) throw new Error('invalid_strategy_learning_date:' + date)
  parsed.setUTCDate(parsed.getUTCDate() - Math.max(0, Math.floor(days)))
  return parsed.toISOString().slice(0, 10)
}

// The DDL is idempotent, so one successful pass per database binding is
// enough for the isolate. A failed pass is forgotten and retried by the next caller.
const ensuredStrategyLearningTables = new WeakMap<D1Database, Promise<void>>()

export function ensureStrategyLearningTables(db: D1Database): Promise<void> {
  const ensured = ensuredStrategyLearningTables.get(db)
  if (ensured) return ensured
  const pending = createStrategyLearningTables(db)
  ensuredStrategyLearningTables.set(db, pending)
  pending.catch(() => {
    if (ensuredStrategyLearningTables.get(db) === pending) ensuredStrategyLearningTables.delete(db)
  })
  return pending
}

const STRATEGY_REWARD_LEDGER_REFRESH_INDEX = `CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_refresh
    ON strategy_reward_ledger(refresh_run_id, date_end)`
const STRATEGY_LEARNING_ADDED_COLUMNS = [
  { table: 'strategy_reward_ledger', column: 'refresh_run_id', sql: 'ALTER TABLE strategy_reward_ledger ADD COLUMN refresh_run_id TEXT' },
  { table: 'strategy_spec_registry', column: 'family_id', sql: `ALTER TABLE strategy_spec_registry ADD COLUMN family_id TEXT NOT NULL DEFAULT 'TREND_RECLAIM_CONTINUATION'` },
  { table: 'strategy_spec_registry', column: 'variant_id', sql: `ALTER TABLE strategy_spec_registry ADD COLUMN variant_id TEXT NOT NULL DEFAULT ''` },
  { table: 'strategy_spec_registry', column: 'owner_type', sql: `ALTER TABLE strategy_spec_registry ADD COLUMN owner_type TEXT NOT NULL DEFAULT 'strategy'` },
  { table: 'strategy_spec_registry', column: 'promotion_status', sql: `ALTER TABLE strategy_spec_registry ADD COLUMN promotion_status TEXT NOT NULL DEFAULT 'production'` },
  { table: 'strategy_spec_registry', column: 'candidate_policy_json', sql: `ALTER TABLE strategy_spec_registry ADD COLUMN candidate_policy_json TEXT NOT NULL DEFAULT '{}'` },
] as const

function ddlObjectName(sql: string): string | null {
  return /^\s*CREATE\s+(?:UNIQUE\s+)?(?:TABLE|INDEX)\s+IF\s+NOT\s+EXISTS\s+([A-Za-z0-9_]+)/i.exec(sql)?.[1] ?? null
}

function isDuplicateSchemaError(error: unknown): boolean {
  const message = String(error instanceof Error ? error.message : error).toLowerCase()
  return message.includes('duplicate column') || message.includes('already exists')
}

// Read the schema once and issue only the DDL it is missing. On a current schema
// this is two reads instead of 34 statements, six of them ALTERs that always failed.
async function createStrategyLearningTables(db: D1Database): Promise<void> {
  const creates = [...SCHEMA_DDL, STRATEGY_REWARD_LEDGER_REFRESH_INDEX]
  const names = [...new Set(creates.map(ddlObjectName).filter((name): name is string => name != null))]
  const { results: present } = await db.prepare(
    `SELECT name FROM sqlite_master WHERE type IN ('table','index') AND name IN (${names.map(() => '?').join(',')})`,
  ).bind(...names).all<{ name: string }>()
  const existing = new Set((present ?? []).map((row) => String(row.name)))
  const createMissing = async (sql: string) => {
    const name = ddlObjectName(sql)
    if (name && existing.has(name)) return
    await db.prepare(sql).run()
    if (name) existing.add(name)
  }
  for (const sql of SCHEMA_DDL) await createMissing(sql)
  const tables = [...new Set(STRATEGY_LEARNING_ADDED_COLUMNS.map((entry) => entry.table))]
  const { results: columnRows } = await db.prepare(
    tables.map(() => 'SELECT ? AS table_name, name FROM pragma_table_info(?)').join(' UNION ALL '),
  ).bind(...tables.flatMap((table) => [table, table])).all<{ table_name: string; name: string }>()
  const columns = new Set((columnRows ?? []).map((row) => `${row.table_name}.${row.name}`))
  for (const entry of STRATEGY_LEARNING_ADDED_COLUMNS) {
    if (columns.has(`${entry.table}.${entry.column}`)) continue
    try {
      await db.prepare(entry.sql).run()
    } catch (error) {
      // A concurrent isolate may add the column between the read and the ALTER.
      if (!isDuplicateSchemaError(error)) throw error
    }
  }
  await createMissing(STRATEGY_REWARD_LEDGER_REFRESH_INDEX)
}

export function strategySpecToRegistryRow(
  spec: StrategySpec,
  nowIso = new Date().toISOString(),
  options: StrategySpecRegistryRowOptions = {},
): StrategySpecRegistryRow {
  const normalized = normalizeStrategySpecGovernance(spec)
  const lifecycleStatus = canonicalStrategyLifecycleStatus(normalized.status)
  return {
    strategy_id: normalized.id,
    version: normalized.version,
    name: normalized.name,
    status: lifecycleStatus,
    owner: 'strategy',
    alpha_bucket: normalized.alphaBucket,
    family_id: normalized.familyId!,
    variant_id: normalized.variantId!,
    owner_type: normalized.ownerType!,
    promotion_status: lifecycleStatus === 'active'
      ? 'production'
      : lifecycleStatus === 'retired'
        ? 'retired'
        : 'candidate',
    supported_regimes_json: safeJson(normalized.supportedRegimes),
    thesis: normalized.thesis,
    thresholds_json: safeJson(normalized.thresholds),
    candidate_policy_json: safeJson(normalized.candidatePolicy ?? {}),
    risk_notes_json: safeJson(normalized.riskNotes),
    source_refs_json: safeJson(options.sourceRefs ?? ['default_strategy_specs', normalized.createdBy]),
    created_by: options.createdBy ?? 'p5_strategy_governance',
    created_at: nowIso,
    updated_at: nowIso,
  }
}

function candidatePolicyForRegistryRow(row: StrategySpecRegistryRow): StrategySpecCandidatePolicy | undefined {
  const policy = parseJson<StrategySpecCandidatePolicy | null>(row.candidate_policy_json, null)
  if (policy && typeof policy === 'object' && Object.keys(policy).length > 0) return policy
  return undefined
}

function hasLegacyScoreThresholds(thresholds: StrategySpec['thresholds']): boolean {
  return thresholds.minSeedScore != null
    || thresholds.minChipScore != null
    || thresholds.minTechScore != null
    || thresholds.minMomentumScore != null
}

function registryRowSourceRefs(row: StrategySpecRegistryRow): string[] {
  return parseJson(row.source_refs_json, []) as string[]
}

function isGeneratedDiscoveryRegistryRow(row: StrategySpecRegistryRow): boolean {
  const sourceRefs = registryRowSourceRefs(row)
  return row.strategy_id.startsWith('finlab_ai_skill_')
    || row.created_by === 'finlab_ai_skill_discovery_v1'
    || sourceRefs.includes('finlab_ai_skill_discovery_v1')
    || sourceRefs.some((ref) => String(ref).includes('finlab_ai_skill'))
}

function hasRuntimeCandidatePolicy(row: StrategySpecRegistryRow): boolean {
  const policy = parseJson<Record<string, unknown>>(row.candidate_policy_json, {})
  return Boolean(policy && typeof policy === 'object' && Object.keys(policy).length > 0)
}

export function registryRowToStrategySpec(row: StrategySpecRegistryRow): StrategySpec {
  const lifecycleStatus = canonicalStrategyLifecycleStatus(row.status)
  return normalizeStrategySpecGovernance({
    id: row.strategy_id,
    version: row.version,
    name: row.name,
    status: lifecycleStatus,
    owner: 'strategy',
    alphaBucket: row.alpha_bucket as StrategySpec['alphaBucket'],
    familyId: row.family_id,
    variantId: row.variant_id || row.strategy_id,
    ownerType: row.owner_type,
    promotionStatus: lifecycleStatus === 'active'
      ? 'production'
      : lifecycleStatus === 'retired'
        ? 'retired'
        : 'candidate',
    supportedRegimes: parseJson(row.supported_regimes_json, []) as StrategySpec['supportedRegimes'],
    thesis: row.thesis,
    thresholds: parseJson(row.thresholds_json, {}),
    candidatePolicy: candidatePolicyForRegistryRow(row),
    riskNotes: parseJson(row.risk_notes_json, []),
    createdBy: 'p5_strategy_governance',
  })
}

export async function seedDefaultStrategySpecRegistry(
  db: D1Database,
  options: { nowIso?: string } = {},
): Promise<{ seeded: number; skipped_invalid: string[]; demoted_stale_active: number }> {
  assertOwnerCanOwn('strategy', 'strategy_spec')
  await ensureStrategyLearningTables(db)
  const nowIso = options.nowIso ?? new Date().toISOString()
  let seeded = 0
  const skippedInvalid: string[] = []
  for (const spec of DEFAULT_STRATEGY_SPECS) {
    const validation = validateStrategySpec(spec)
    if (!validation.ok) {
      skippedInvalid.push(`${spec.id}:${validation.errors.join('|')}`)
      continue
    }
    const row = strategySpecToRegistryRow(spec, nowIso)
    // H6: re-seeding an unchanged row is a no-op, so updated_at keeps the last real change.
    await db.prepare(`
      INSERT INTO strategy_spec_registry (
        strategy_id, version, name, status, owner, alpha_bucket,
        family_id, variant_id, owner_type, promotion_status,
        supported_regimes_json, thesis, thresholds_json, candidate_policy_json, risk_notes_json,
        source_refs_json, created_by, created_at, updated_at
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(strategy_id, version) DO UPDATE SET
        name=excluded.name,
        status=CASE
          WHEN strategy_spec_registry.status='active' THEN 'active'
          WHEN strategy_spec_registry.status='retired' THEN 'retired'
          ELSE 'candidate'
        END,
        alpha_bucket=excluded.alpha_bucket,
        family_id=excluded.family_id,
        variant_id=excluded.variant_id,
        owner_type=CASE
          WHEN strategy_spec_registry.owner_type IN ('strategy','feature','observe','retired')
          THEN strategy_spec_registry.owner_type
          ELSE excluded.owner_type
        END,
        promotion_status=CASE
          WHEN strategy_spec_registry.status='active' THEN 'production'
          WHEN strategy_spec_registry.status='retired' THEN 'retired'
          ELSE 'candidate'
        END,
        supported_regimes_json=excluded.supported_regimes_json,
        thesis=excluded.thesis,
        thresholds_json=excluded.thresholds_json,
        candidate_policy_json=excluded.candidate_policy_json,
        risk_notes_json=excluded.risk_notes_json,
        source_refs_json=excluded.source_refs_json,
        updated_at=excluded.updated_at
      WHERE strategy_spec_registry.name IS NOT excluded.name
        OR strategy_spec_registry.status IS NOT (CASE
          WHEN strategy_spec_registry.status='active' THEN 'active'
          WHEN strategy_spec_registry.status='retired' THEN 'retired'
          ELSE 'candidate'
        END)
        OR strategy_spec_registry.alpha_bucket IS NOT excluded.alpha_bucket
        OR strategy_spec_registry.family_id IS NOT excluded.family_id
        OR strategy_spec_registry.variant_id IS NOT excluded.variant_id
        OR strategy_spec_registry.owner_type IS NOT (CASE
          WHEN strategy_spec_registry.owner_type IN ('strategy','feature','observe','retired')
          THEN strategy_spec_registry.owner_type
          ELSE excluded.owner_type
        END)
        OR strategy_spec_registry.promotion_status IS NOT (CASE
          WHEN strategy_spec_registry.status='active' THEN 'production'
          WHEN strategy_spec_registry.status='retired' THEN 'retired'
          ELSE 'candidate'
        END)
        OR strategy_spec_registry.supported_regimes_json IS NOT excluded.supported_regimes_json
        OR strategy_spec_registry.thesis IS NOT excluded.thesis
        OR strategy_spec_registry.thresholds_json IS NOT excluded.thresholds_json
        OR strategy_spec_registry.candidate_policy_json IS NOT excluded.candidate_policy_json
        OR strategy_spec_registry.risk_notes_json IS NOT excluded.risk_notes_json
        OR strategy_spec_registry.source_refs_json IS NOT excluded.source_refs_json
    `).bind(
      row.strategy_id,
      row.version,
      row.name,
      row.status,
      row.owner,
      row.alpha_bucket,
      row.family_id,
      row.variant_id,
      row.owner_type,
      row.promotion_status,
      row.supported_regimes_json,
      row.thesis,
      row.thresholds_json,
      row.candidate_policy_json ?? '{}',
      row.risk_notes_json,
      row.source_refs_json,
      row.created_by,
      row.created_at,
      row.updated_at,
    ).run()
    seeded += 1
  }
  for (const legacyId of LEGACY_RETIRED_STRATEGY_SPEC_IDS) {
    await db.prepare(`
      UPDATE strategy_spec_registry
         SET status='retired',
             owner_type='retired',
             promotion_status='retired',
             updated_at=?
       WHERE strategy_id=?
         AND status != 'retired'
    `).bind(nowIso, legacyId).run()
  }
  const demotedStaleActive = await retireGeneratedDiscoveryStrategySpecs(db, nowIso)
  return { seeded, skipped_invalid: skippedInvalid, demoted_stale_active: demotedStaleActive }
}

export async function retireGeneratedDiscoveryStrategySpecs(
  db: D1Database,
  nowIso = new Date().toISOString(),
): Promise<number> {
  const approvedRuntimeIds = DEFAULT_STRATEGY_SPECS
    .filter((spec) => spec.status !== 'retired')
    .map((spec) => spec.id)
  const placeholders = approvedRuntimeIds.length ? approvedRuntimeIds.map(() => '?').join(', ') : "''"
  const result = await db.prepare(`
    UPDATE strategy_spec_registry
       SET status='retired',
           owner_type='retired',
           promotion_status='retired',
           updated_at=?
     WHERE status != 'retired'
       AND strategy_id NOT IN (${placeholders})
       AND (
         strategy_id LIKE 'finlab_ai_skill_%'
         OR created_by='finlab_ai_skill_discovery_v1'
         OR source_refs_json LIKE '%finlab_ai_skill_discovery_v1%'
         OR source_refs_json LIKE '%finlab_ai_skill%'
       )
  `).bind(nowIso, ...approvedRuntimeIds).run()
  return Number((result as { meta?: { changes?: number } })?.meta?.changes ?? 0)
}

export const demoteStaleActiveDiscoveryStrategySpecs = retireGeneratedDiscoveryStrategySpecs

export function validateAndMapStrategySpecRegistryRows(
  registryRows: StrategySpecRegistryRow[],
  options: { includeRetired?: boolean } = {},
): { specs: StrategySpec[]; source: 'registry'; registryRowCount: number; activeCount: number } {
  const staleTechnicalAdmissionRows = registryRows.filter((row) =>
    row.status !== 'retired'
    && row.version === 'strategy-spec-v1'
    && /^stock_tech_s(01|02|04|06|11)_/.test(row.strategy_id)
    && (parseJson(row.thresholds_json, {}) as StrategySpec['thresholds']).dsl?.all
      ?.some((condition) => /^technicalIndicators\.stockTechS(01|02|04|06|11)Admission$/.test(condition.signal))
  )
  if (staleTechnicalAdmissionRows.length) {
    throw new Error('stock_technical_hard_signal_migration_required:' +
      staleTechnicalAdmissionRows.map((row) => row.strategy_id).join(','))
  }
  const approvedRuntimeIds = new Set(DEFAULT_STRATEGY_SPECS.filter((spec) => spec.status !== 'retired').map((spec) => spec.id))
  const staleGeneratedRows = registryRows.filter((row) =>
    row.status !== 'retired'
    && !approvedRuntimeIds.has(row.strategy_id)
    && isGeneratedDiscoveryRegistryRow(row)
  )
  if (staleGeneratedRows.length > 0) {
    throw new Error(`strategy_spec_registry_contains_stale_generated_rows_seed_required:${staleGeneratedRows.slice(0, 5).map((row) => row.strategy_id).join(',')}`)
  }
  const staleRuntimeRows = registryRows.filter((row) =>
    row.status !== 'retired'
    && (
      hasLegacyScoreThresholds(parseJson(row.thresholds_json, {}) as StrategySpec['thresholds'])
      || !hasRuntimeCandidatePolicy(row)
    )
  )
  if (staleRuntimeRows.length > 0) {
    throw new Error(`strategy_spec_registry_contains_stale_runtime_rows_seed_required:${staleRuntimeRows.slice(0, 5).map((row) => row.strategy_id).join(',')}`)
  }
  const registrySpecs = registryRows.map(registryRowToStrategySpec)
  if (registrySpecs.length === 0) {
    throw new Error('strategy_spec_registry_empty_seed_required')
  }
  // Strategy label semantics are immutable: reads never rewrite a versioned spec.
  const specs = options.includeRetired
    ? registrySpecs
    : registrySpecs.filter((spec) => spec.status !== 'retired')
  if (specs.length === 0) {
    throw new Error('strategy_spec_registry_no_runtime_specs_seed_required')
  }
  return {
    specs,
    source: 'registry',
    registryRowCount: registrySpecs.length,
    activeCount: specs.filter((spec) => spec.status === 'active').length,
  }
}

export async function listStrategySpecsForLearning(
  db: D1Database,
  options: { asOfDate?: string; includeRetired?: boolean } = {},
): Promise<{ specs: StrategySpec[]; source: 'registry'; registryRowCount: number; activeCount: number }> {
  assertOwnerCanOwn('strategy', 'strategy_spec')
  await ensureStrategyLearningTables(db)
  const { results } = await db.prepare(`
    SELECT strategy_id, version, name, status, owner, alpha_bucket,
           family_id, variant_id, owner_type, promotion_status,
           supported_regimes_json, thesis, thresholds_json, candidate_policy_json, risk_notes_json,
           source_refs_json, created_by, created_at, updated_at
      FROM strategy_spec_registry
     WHERE status IN ('research','shadow','candidate','active','retired')
     ORDER BY CASE status
        WHEN 'active' THEN 0
        WHEN 'candidate' THEN 1
        WHEN 'shadow' THEN 2
        WHEN 'research' THEN 3
        ELSE 4
      END, strategy_id ASC
  `).all<StrategySpecRegistryRow>()
  return validateAndMapStrategySpecRegistryRows(results ?? [], options)
}

function matchScore(candidate: StrategyCandidateInput, matched: boolean, evidenceMode: StrategyEvidenceMode): number | null {
  if (!matched) return null
  const raw = deriveStrategyRawSignals(candidate, { evidenceMode })
  const trend = Math.max(-0.2, Math.min(0.2, finiteNumber(raw.closeAboveMa20Pct) ?? 0)) * 2
  const volume = Math.max(0, Math.min(2, finiteNumber(raw.volumeExpansion20) ?? 0)) / 2
  const flow = Math.max(-1, Math.min(1, Math.sign(finiteNumber(raw.foreignTrustNet5d) ?? 0)))
  const broker = Math.max(0, Math.min(1, (finiteNumber(raw.brokerCount) ?? 0) / 10))
  const quality = Math.max(-1, Math.min(1, ((finiteNumber(raw.revenueGrowthYoY) ?? 0) + (finiteNumber(raw.roe) ?? 0)) / 30))
  return round6(Math.max(0, Math.min(1, 0.35 + trend * 0.2 + volume * 0.2 + flow * 0.08 + broker * 0.08 + quality * 0.09)))
}

export function buildStrategyDecisionRows(
  date: string,
  candidates: StrategyCandidateInput[],
  specs: StrategySpec[],
  options: { nowIso?: string; evidenceMode?: StrategyEvidenceMode } = {},
): StrategyDecisionLogRow[] {
  assertOwnerCanOwn('screener', 'candidate_discovery')
  assertOwnerCanOwn('strategy', 'strategy_spec')
  const nowIso = options.nowIso ?? new Date().toISOString()
  const rows: StrategyDecisionLogRow[] = []
  for (const candidate of candidates) {
    const symbol = cleanToken(candidate.symbol)
    if (!symbol) continue
    const evaluationOptions = {
      evidenceMode: options.evidenceMode ?? 'historical_replay',
    }
    for (const spec of specs) {
      const validation = validateStrategySpec(spec)
      const evaluability = assessStrategySpecEvaluability(candidate, spec, evaluationOptions)
      const classification = classifyStrategyEvaluability({
        spec,
        specValid: validation.ok,
        evaluable: evaluability.evaluable,
        unavailableReasons: evaluability.unavailableReasons,
        invalidReasons: validation.errors,
      })
      const assessment = classification.evaluable === 1
        ? assessCandidateAgainstStrategySpecs(candidate, [spec], evaluationOptions)
        : { matches: [], tags: [], watchPoints: [] }
      const matched = classification.evaluable === 1 && assessment.matches.length > 0
      const unavailableReason = classification.reason
      const reasonCode = !validation.ok
        ? `strategy_spec_invalid:${validation.errors.join('|')}`
        : isNotApplicableStrategyEvaluability(classification.status)
          ? `strategy_spec_not_applicable:${unavailableReason}`
          : classification.evaluable === 0
          ? `strategy_spec_unavailable:${unavailableReason}`
          : matched
            ? 'strategy_spec_matched'
            : 'strategy_spec_no_match'
      const rawSignals = deriveStrategyRawSignals(candidate, evaluationOptions)
      const featureRefDiagnostics = explainFeatureRefDsl(rawSignals, spec.thresholds.featureRefs)
      const currentPrice = finiteNumber(candidate.current_price) ?? finiteNumber(rawSignals.close)
      const volumeExpansion20 = finiteNumber(rawSignals.volumeExpansion20)
      const evidence = {
        validation,
        matches: assessment.matches,
        tags: assessment.tags,
        evaluability_status: classification.status,
        watch_points: assessment.watchPoints,
        evaluation_contract_version: 'strategy-evaluation-v2',
        evaluability,
        signal_dsl_diagnostics: evaluability.signalDiagnostics,
        feature_ref_diagnostics: featureRefDiagnostics,
        base_gate_diagnostics: {
          price: {
            value: currentPrice,
            min: spec.thresholds.minPrice ?? null,
            max: spec.thresholds.maxPrice ?? null,
            passed: spec.thresholds.minPrice == null && spec.thresholds.maxPrice == null
              ? true
              : currentPrice != null
                && (spec.thresholds.minPrice == null || currentPrice >= spec.thresholds.minPrice)
                && (spec.thresholds.maxPrice == null || currentPrice <= spec.thresholds.maxPrice),
          },
          volume_expansion_20: {
            value: volumeExpansion20,
            min: spec.thresholds.minVolumeExpansion20 ?? null,
            passed: spec.thresholds.minVolumeExpansion20 == null
              || (volumeExpansion20 != null && volumeExpansion20 >= spec.thresholds.minVolumeExpansion20),
          },
          missing_required_feature_refs: Array.isArray(featureRefDiagnostics?.missing_required_feature_refs)
            ? featureRefDiagnostics.missing_required_feature_refs
            : [],
        },
      }
      const thresholdScores = deriveStrategyThresholdScores(candidate)
      const context = {
        candidate: {
          raw_signals: rawSignals,
          current_price: finiteNumber(candidate.current_price),
          industry: candidate.industry ?? candidate.sector ?? null,
        },
        score_v2: {
          finalScore: thresholdScores.seedScore,
          components: {
            chipFlow: thresholdScores.chipFlow,
            technicalStructure: thresholdScores.technicalStructure,
            momentumProxy: thresholdScores.momentumScore,
          },
          source: thresholdScores.source,
        },
        learning_version: STRATEGY_LEARNING_VERSION,
      }
      rows.push({
        decision_id: `strategy-${stableIdPart(date)}-${stableIdPart(symbol)}-${stableIdPart(spec.id)}-${stableIdPart(spec.version)}`,
        date,
        symbol,
        name: cleanToken(candidate.name) || null,
        strategy_id: spec.id,
        strategy_version: spec.version,
        strategy_status: spec.status,
        alpha_bucket: spec.alphaBucket,
        evaluable: classification.evaluable,
        evaluability_status: classification.status,
        unavailable_reason: unavailableReason,
        evaluation_contract_version: 'strategy-evaluation-v2',
        matched: matched ? 1 : 0,
        match_score: matchScore(candidate, matched, evaluationOptions.evidenceMode),
        reason_code: reasonCode,
        context_json: safeJson(context),
        evidence_json: safeJson(evidence),
        created_at: nowIso,
      })
    }
  }
  return rows
}

export async function listStrategyLearningCandidates(
  db: D1Database,
  date: string,
  limit = STRATEGY_LEARNING_DEFAULT_CANDIDATE_LIMIT,
  afterSymbol = '',
): Promise<StrategyCandidateInput[]> {
  const safeLimit = Math.max(1, Math.min(Math.floor(limit), 2000))
  const safeAfterSymbol = cleanToken(afterSymbol)
  const { results } = await db.prepare(`
    WITH canonical_reference AS (
      SELECT r.signal_date, r.symbol, r.producer_run_id, r.name, r.sector,
             r.market_segment, r.score_components
        FROM selection_reference_snapshots_v1 r
       WHERE r.signal_date=?
         AND r.hard_gate_passed=1
         AND r.strategy_labeled=1
         AND r.strategy_matrix_status='ready'
         AND r.symbol>?
         AND EXISTS (
           SELECT 1
             FROM canonical_run_heads h
            WHERE h.logical_run_key='screener:' || r.signal_date || ':TW:production:market_screener'
              AND h.run_id=r.producer_run_id
         )
    ),
    funnel_candidates AS (
      SELECT i.symbol, i.name, i.stage, i.evidence, i.score_after, i.rank,
             ROW_NUMBER() OVER (
               PARTITION BY i.symbol
               ORDER BY
                 CASE i.stage
                   WHEN 'scoring' THEN 1
                   WHEN 'layer1_strategy_breadth_gate' THEN 2
                   WHEN 'l1_candidate_seed_after_overlay' THEN 3
                   WHEN 'final_selection' THEN 4
                   ELSE 4
                 END,
                 COALESCE(i.rank, 999999) ASC
             ) AS row_rank
        FROM screener_funnel_items i
        JOIN canonical_reference r
          ON r.producer_run_id=i.run_id AND r.symbol=i.symbol
    )
    SELECT r.symbol,
           COALESCE(dr.name, r.name, fc.name) AS name,
           COALESCE(dr.sector, r.sector) AS sector,
           r.market_segment,
           dr.industry,
           COALESCE(dr.score_components, r.score_components) AS score_components,
           dr.current_price,
           fc.evidence AS funnel_evidence,
           fc.score_after AS funnel_score,
           fc.rank AS funnel_rank
      FROM canonical_reference r
      LEFT JOIN funnel_candidates fc
        ON fc.symbol=r.symbol AND fc.row_rank=1
      LEFT JOIN daily_recommendations dr
        ON dr.date = ?
       AND dr.symbol = r.symbol
     ORDER BY r.symbol ASC
     LIMIT ?
  `).bind(date, safeAfterSymbol, date, safeLimit).all<StrategyCandidateInput & {
    score_components?: unknown
    funnel_evidence?: string | null
    funnel_score?: number | null
    funnel_rank?: number | null
  }>()
  const candidates = (results ?? []).map(({ score_components, funnel_evidence, funnel_score: _funnelScore, funnel_rank: _funnelRank, ...row }) => {
    const evidence = parseJson<Record<string, any>>(funnel_evidence, {})
    const rawSignals = evidence && typeof evidence.raw_signals === 'object'
      ? evidence.raw_signals
      : row.raw_signals
    const currentPrice = row.current_price ?? finiteNumber((rawSignals as any)?.close)
    const taxonomy = evidence && typeof evidence.taxonomy === 'object' && !Array.isArray(evidence.taxonomy)
      ? evidence.taxonomy as Record<string, unknown>
      : {}
    return {
      ...row,
      sector: firstCleanToken(row.sector, taxonomy.industryTheme, taxonomy.industry),
      industry: firstCleanToken(row.industry, taxonomy.industry, taxonomy.subindustry),
      current_price: currentPrice,
      raw_signals: rawSignals ?? null,
      score_v2: row.score_v2 ?? score_components ?? evidence.score_components,
    }
  })
  await hydrateStrategyCandidateDailyFeatures(db, date, candidates)
  return candidates
}

type CrossDomainStrategyReferenceRow = {
  symbol: string
  name?: string | null
  sector?: string | null
  market_segment?: string | null
  score_components?: unknown
}

type CrossDomainStrategyEnrichmentRow = {
  symbol: string
  name?: string | null
  sector?: string | null
  industry?: string | null
  score_components?: unknown
  current_price?: number | null
  evidence?: string | null
  score_after?: number | null
  rank?: number | null
}

export async function listStrategyLearningCandidatesAcrossDomains(
  referenceDb: D1Database,
  funnelDb: D1Database,
  recommendationDb: D1Database,
  marketDb: D1Database,
  date: string,
  canonicalProducerRunId: string,
  limit = STRATEGY_LEARNING_DEFAULT_CANDIDATE_LIMIT,
  afterSymbol = '',
): Promise<StrategyCandidateInput[]> {
  const safeLimit = Math.max(1, Math.min(Math.floor(limit), 2000))
  const safeAfterSymbol = cleanToken(afterSymbol)
  const referencePage = await referenceDb.prepare(`
    SELECT symbol, name, sector, market_segment, score_components
      FROM selection_reference_snapshots_v1
     WHERE signal_date=?
       AND producer_run_id=?
       AND hard_gate_passed=1
       AND strategy_labeled=1
       AND strategy_matrix_status='ready'
       AND symbol>?
     ORDER BY symbol ASC
     LIMIT ?
  `).bind(date, canonicalProducerRunId, safeAfterSymbol, safeLimit).all<CrossDomainStrategyReferenceRow>()
  const references = referencePage.results ?? []
  if (!references.length) return []

  const symbols = references.map((row) => cleanToken(row.symbol)).filter(Boolean)
  const funnelBySymbol = new Map<string, CrossDomainStrategyEnrichmentRow>()
  const recommendationBySymbol = new Map<string, CrossDomainStrategyEnrichmentRow>()
  for (let offset = 0; offset < symbols.length; offset += 80) {
    const chunk = symbols.slice(offset, offset + 80)
    const placeholders = chunk.map(() => '?').join(', ')
    const funnelPage = await funnelDb.prepare(`
      WITH ranked AS (
        SELECT i.symbol, i.name, i.evidence, i.score_after, i.rank,
               ROW_NUMBER() OVER (
                 PARTITION BY i.symbol
                 ORDER BY
                   CASE i.stage
                     WHEN 'scoring' THEN 1
                     WHEN 'layer1_strategy_breadth_gate' THEN 2
                     WHEN 'l1_candidate_seed_after_overlay' THEN 3
                     WHEN 'final_selection' THEN 4
                     ELSE 4
                   END,
                   COALESCE(i.rank, 999999) ASC
               ) AS row_rank
          FROM screener_funnel_items i
         WHERE i.run_id=?
           AND i.symbol IN (${placeholders})
      )
      SELECT symbol, name, evidence, score_after, rank
        FROM ranked
       WHERE row_rank=1
    `).bind(canonicalProducerRunId, ...chunk).all<CrossDomainStrategyEnrichmentRow>()
    for (const row of funnelPage.results ?? []) funnelBySymbol.set(cleanToken(row.symbol), row)

    const recommendationPage = await recommendationDb.prepare(`
      SELECT symbol, name, sector, industry, score_components, current_price
        FROM daily_recommendations
       WHERE date=?
         AND symbol IN (${placeholders})
    `).bind(date, ...chunk).all<CrossDomainStrategyEnrichmentRow>()
    for (const row of recommendationPage.results ?? []) {
      recommendationBySymbol.set(cleanToken(row.symbol), row)
    }
  }

  const candidates = references.map((reference) => {
    const symbol = cleanToken(reference.symbol)
    const funnel = funnelBySymbol.get(symbol)
    const recommendation = recommendationBySymbol.get(symbol)
    const evidence = parseJson<Record<string, any>>(funnel?.evidence, {})
    const rawSignals = evidence && typeof evidence.raw_signals === 'object'
      ? evidence.raw_signals
      : null
    const taxonomy = evidence && typeof evidence.taxonomy === 'object' && !Array.isArray(evidence.taxonomy)
      ? evidence.taxonomy as Record<string, unknown>
      : {}
    return {
      symbol,
      name: firstCleanToken(recommendation?.name, reference.name, funnel?.name),
      sector: firstCleanToken(recommendation?.sector, reference.sector, taxonomy.industryTheme, taxonomy.industry),
      industry: firstCleanToken(recommendation?.industry, taxonomy.industry, taxonomy.subindustry),
      market_segment: reference.market_segment ?? null,
      score_v2: recommendation?.score_components ?? reference.score_components ?? evidence.score_components,
      current_price: recommendation?.current_price ?? finiteNumber((rawSignals as any)?.close),
      raw_signals: rawSignals,
    } satisfies StrategyCandidateInput
  })
  await hydrateStrategyCandidateDailyFeatures(marketDb, date, candidates, recommendationDb)
  return candidates
}

async function listCanonicalStrategyReferencePage(
  db: D1Database,
  date: string,
  canonicalProducerRunId: string,
  limit: number,
  afterSymbol: string,
): Promise<StrategyCandidateInput[]> {
  const page = await db.prepare(`
    SELECT symbol, name, sector, market_segment, score_components
      FROM selection_reference_snapshots_v1
     WHERE signal_date=?
       AND producer_run_id=?
       AND hard_gate_passed=1
       AND strategy_labeled=1
       AND strategy_matrix_status='ready'
       AND symbol>?
     ORDER BY symbol ASC
     LIMIT ?
  `).bind(date, canonicalProducerRunId, cleanToken(afterSymbol), limit)
    .all<CrossDomainStrategyReferenceRow>()
  return (page.results ?? []).map((row) => ({
    symbol: cleanToken(row.symbol),
    name: cleanToken(row.name) || null,
    sector: cleanToken(row.sector) || null,
    market_segment: cleanToken(row.market_segment) || null,
    score_v2: row.score_components ?? null,
    raw_signals: null,
  }))
}
export async function hydrateStrategyCandidateDailyFeatures(
  db: D1Database,
  date: string,
  candidates: StrategyCandidateInput[],
  identityDb: D1Database = db,
): Promise<{
  hydratedSymbols: number
  materializedAliases: number
}> {
  if (!candidates.length) return { hydratedSymbols: 0, materializedAliases: 0 }
  for (const candidate of candidates) ensureRawSignalObjects(candidate)
  const symbols = [...new Set(candidates.map((candidate) => cleanToken(candidate.symbol)).filter(Boolean))]
  const symbolsNeedingOhlcv = symbols.filter((symbol) => {
    const candidate = candidates.find((row) => cleanToken(row.symbol) === symbol)
    const raw = candidate ? ensureRawSignalObjects(candidate) : {}
    return (
      firstFinite(
        raw.vwapBias,
        raw.factorSignals?.vwap_bias,
        raw.technicalIndicators?.vwap_bias,
      ) == null
      || firstFinite(
        raw.vwapBias5d,
        raw.factorSignals?.vwap_bias_5d,
        raw.technicalIndicators?.vwap_bias_5d,
      ) == null
      || firstFinite(
        raw.technicalIndicators?.smcNetScore,
      ) == null
      || firstFinite(
        raw.bestOrderBlockStrength,
        raw.technicalIndicators?.bestOrderBlockStrength,
      ) == null
    )
  })
  let hydratedSymbols = 0
  if (symbolsNeedingOhlcv.length > 0) {
    try {
      const bySymbol = new Map<string, StrategyCandidatePriceRow[]>()
      if (identityDb === db) {
      for (let offset = 0; offset < symbolsNeedingOhlcv.length; offset += 40) {
        const symbolChunk = symbolsNeedingOhlcv.slice(offset, offset + 40)
        const placeholders = symbolChunk.map(() => '?').join(', ')
        const { results } = await db.prepare(`
          WITH ranked_prices AS (
            SELECT s.symbol, sp.date, sp.open, sp.high, sp.low, sp.close, sp.volume,
                   ROW_NUMBER() OVER (PARTITION BY s.symbol ORDER BY sp.date DESC) AS price_rank
              FROM stock_prices sp
              JOIN stocks s ON s.id = sp.stock_id
             WHERE s.symbol IN (${placeholders})
               AND sp.date <= ?
          )
          SELECT symbol, date, open, high, low, close, volume
            FROM ranked_prices
           WHERE price_rank <= 70
           ORDER BY symbol ASC, date DESC
        `).bind(...symbolChunk, date).all<StrategyCandidatePriceRow>()
        for (const row of results ?? []) {
          const symbol = cleanToken(row.symbol)
          if (!symbol) continue
          const rows = bySymbol.get(symbol) ?? []
          rows.push(row)
          bySymbol.set(symbol, rows)
        }
      }
      } else {
        const symbolById = new Map<number, string>()
        for (let offset = 0; offset < symbolsNeedingOhlcv.length; offset += 40) {
          const symbolChunk = symbolsNeedingOhlcv.slice(offset, offset + 40)
          const placeholders = symbolChunk.map(() => '?').join(', ')
          const { results } = await identityDb.prepare(`
            SELECT id, symbol
              FROM stocks
             WHERE symbol IN (${placeholders})
          `).bind(...symbolChunk).all<{ id: number; symbol: string }>()
          for (const row of results ?? []) symbolById.set(Number(row.id), cleanToken(row.symbol))
        }
        const stockIds = [...symbolById.keys()]
        for (let offset = 0; offset < stockIds.length; offset += 40) {
          const idChunk = stockIds.slice(offset, offset + 40)
          const placeholders = idChunk.map(() => '?').join(', ')
          const { results } = await db.prepare(`
            WITH ranked_prices AS (
              SELECT stock_id, date, open, high, low, close, volume,
                     ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date DESC) AS price_rank
                FROM stock_prices
               WHERE stock_id IN (${placeholders})
                 AND date <= ?
            )
            SELECT stock_id, date, open, high, low, close, volume
              FROM ranked_prices
             WHERE price_rank <= 70
             ORDER BY stock_id ASC, date DESC
          `).bind(...idChunk, date).all<StrategyCandidatePriceRow & { stock_id: number }>()
          for (const row of results ?? []) {
            const symbol = symbolById.get(Number(row.stock_id))
            if (!symbol) continue
            const rows = bySymbol.get(symbol) ?? []
            rows.push({ ...row, symbol })
            bySymbol.set(symbol, rows)
          }
        }
      }
      for (const candidate of candidates) {
        const symbol = cleanToken(candidate.symbol)
        if (!symbol) continue
        const bars = sortedDailyBars((bySymbol.get(symbol) ?? []).slice(0, 70))
        if (!bars.length) continue
        const touched = materializeDailyVwapAndSmc(ensureRawSignalObjects(candidate), bars)
        if (touched) hydratedSymbols += 1
      }
    } catch {
      // Strategy learning must still run when historical D1 shards lack stock_prices;
      // missing feature refs remain visible in decision evidence.
    }
  }
  const aliasTelemetry = materializeFormal137FeatureAliases(candidates.map((candidate) => ({
    raw_signals: ensureRawSignalObjects(candidate),
  })))
  materializeSmrcVwapCrossSectionalRanks(candidates)
  return {
    hydratedSymbols,
    materializedAliases: aliasTelemetry.materializedCount,
  }
}

export async function persistStrategyDecisionRows(
  db: D1Database,
  rows: StrategyDecisionLogRow[],
  artifactEnv?: Pick<Bindings, 'DB' | 'ARTIFACTS'>,
  producerRunId = `strategy-learning-${rows[0]?.date ?? 'unknown'}`,
): Promise<number> {
  await ensureStrategyLearningTables(db)
  if (rows.length === 0) return 0
  // L-3a writer guard: dates below the released floor were drained to R2 (45-day hot window).
  // Refuse before the evidence artifact and context rows; learning 0079 aborts the insert anyway.
  const releasedFloor = await loadReleasedDateFloor(db, DECISION_LOG_FLOOR_DATASET)
  const released = rows.find((row) => decisionLogDateReleased(row.date, releasedFloor))
  if (released) throw new Error(`strategy_decision_log_date_released:${released.date}:${releasedFloor}`)
  let persistedRows = rows
  let contextStatements: D1PreparedStatement[] = []
  if (artifactEnv?.ARTIFACTS) {
    const artifact = await writeEvidenceArtifact(artifactEnv, {
      domain: 'strategy_decision_evidence',
      businessDate: rows[0].date,
      producerRunId,
      retentionClass: 'canonical_model_evidence',
      schemaVersion: 'strategy-decision-evidence-v2',
      payload: {
        contexts: [...new Map(rows.map((row) => [`${row.date}:${row.symbol}`, {
          date: row.date,
          symbol: row.symbol,
          context: JSON.parse(row.context_json),
        }])).values()],
        decisions: rows.map((row) => ({
          decision_id: row.decision_id,
          strategy_id: row.strategy_id,
          strategy_version: row.strategy_version,
          evidence: JSON.parse(row.evidence_json),
        })),
      },
      rowCount: rows.length,
      metadata: { symbols: [...new Set(rows.map((row) => row.symbol))].length },
    })
    const contextBySymbol = new Map<string, { contextId: string; compactContext: string }>()
    for (const row of rows) {
      const key = `${row.date}:${row.symbol}`
      if (contextBySymbol.has(key)) continue
      const parsed = JSON.parse(row.context_json) as any
      const contextHash = await sha256Text(row.context_json)
      const contextId = `strategy-context:${row.date}:${row.symbol}:${contextHash.replace(/^sha256:/, '').slice(0, 16)}`
      const rawSignals = {
        ...(parsed?.candidate?.raw_signals ?? {}),
        score_v2: parsed?.score_v2 ?? null,
      }
      contextBySymbol.set(key, {
        contextId,
        compactContext: JSON.stringify({
          schema_version: 'strategy-context-pointer-v1',
          context_id: contextId,
          artifact_id: artifact.artifact_id,
          r2_key: artifact.r2_key,
          checksum: artifact.checksum,
        }),
      })
      contextStatements.push(db.prepare(`
        INSERT OR IGNORE INTO strategy_candidate_contexts (
          context_id, date, symbol, context_hash, raw_signals_json,
          current_price, industry, artifact_id, r2_key, checksum, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).bind(
        contextId,
        row.date,
        row.symbol,
        contextHash,
        JSON.stringify(rawSignals),
        parsed?.candidate?.current_price ?? null,
        parsed?.candidate?.industry ?? null,
        artifact.artifact_id,
        artifact.r2_key,
        artifact.checksum,
        row.created_at,
      ))
    }
    persistedRows = rows.map((row) => {
      const context = contextBySymbol.get(`${row.date}:${row.symbol}`)!
      const evidence = JSON.parse(row.evidence_json) as any
      return {
        ...row,
        context_json: context.compactContext,
        evidence_json: JSON.stringify({
          schema_version: 'strategy-evidence-pointer-v1',
          artifact_id: artifact.artifact_id,
          r2_key: artifact.r2_key,
          checksum: artifact.checksum,
          feature_ref_diagnostics: {
            weighted_score: evidence?.feature_ref_diagnostics?.weighted_score ?? null,
            effective_min: evidence?.feature_ref_diagnostics?.effective_min ?? null,
            passes_weighted_score: evidence?.feature_ref_diagnostics?.passes_weighted_score ?? null,
            missing_required_feature_refs: evidence?.feature_ref_diagnostics?.missing_required_feature_refs ?? [],
          },
          evaluability: evidence?.evaluability ?? null,
          signal_dsl_diagnostics: evidence?.signal_dsl_diagnostics ?? [],
          base_gate_diagnostics: evidence?.base_gate_diagnostics ?? null,
          rejection_diagnostics: Array.isArray(evidence?.watch_points) ? evidence.watch_points : [],
        }),
        context_id: context.contextId,
        evidence_artifact_id: artifact.artifact_id,
      } as StrategyDecisionLogRow & { context_id: string; evidence_artifact_id: string }
    })
  }
  const floorLock = advisoryLock('learning', 'learning:decision_log_released_floor')
  for (let i = 0; i < contextStatements.length; i += STRATEGY_LEARNING_D1_BATCH_SIZE) {
    const chunk = contextStatements.slice(i, i + STRATEGY_LEARNING_D1_BATCH_SIZE)
    await withDomainTransaction(db, 'learning', [floorLock], () => db.batch(chunk))
  }
  const statements = persistedRows.map((row) => db.prepare(`
    INSERT INTO strategy_decision_log (
      decision_id, date, symbol, name, strategy_id, strategy_version,
      strategy_status, alpha_bucket, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version,
      matched, match_score, reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(date, symbol, strategy_id, strategy_version) DO UPDATE SET
      name=excluded.name,
      strategy_status=excluded.strategy_status,
      alpha_bucket=excluded.alpha_bucket,
      evaluability_status=excluded.evaluability_status,
      evaluable=excluded.evaluable,
      unavailable_reason=excluded.unavailable_reason,
      evaluation_contract_version=excluded.evaluation_contract_version,
      matched=excluded.matched,
      match_score=excluded.match_score,
      reason_code=excluded.reason_code,
      context_json=excluded.context_json,
      evidence_json=excluded.evidence_json,
      context_id=excluded.context_id,
      evidence_artifact_id=excluded.evidence_artifact_id
  `).bind(
    row.decision_id,
    row.date,
    row.symbol,
    row.name,
    row.strategy_id,
    row.strategy_version,
    row.strategy_status,
    row.alpha_bucket,
    row.evaluable,
    row.evaluability_status,
    row.unavailable_reason,
    row.evaluation_contract_version,
    row.matched,
    row.match_score,
    row.reason_code,
    row.context_json,
    row.evidence_json,
    row.created_at,
    (row as any).context_id ?? null,
    (row as any).evidence_artifact_id ?? null,
  ))
  let persisted = 0
  for (let i = 0; i < statements.length; i += STRATEGY_LEARNING_D1_BATCH_SIZE) {
    const chunk = statements.slice(i, i + STRATEGY_LEARNING_D1_BATCH_SIZE)
    await withDomainTransaction(db, 'learning', [floorLock], () => db.batch(chunk))
    persisted += chunk.length
  }
  return persisted
}

export async function materializeStrategyDecisionLog(
  db: D1Database,
  options: {
    date: string
    limit?: number
    dryRun?: boolean
    candidateDb?: D1Database
    candidateReferenceDb?: D1Database
    recommendationDb?: D1Database
    marketDb?: D1Database
    canonicalProducerRunId?: string | null
    artifactEnv?: Pick<Bindings, 'DB' | 'ARTIFACTS'>
    producerRunId?: string
  },
): Promise<{
  success: boolean
  mode: 'dry_run' | 'persisted'
  date: string
  spec_source: 'registry'
  candidate_count: number
  decision_rows: number
  persisted_rows: number
  preview: StrategyDecisionLogRow[]
}> {
  const { specs, source } = await listStrategySpecsForLearning(db, { asOfDate: options.date })
  const candidates = options.candidateReferenceDb && options.canonicalProducerRunId
    ? await listCanonicalStrategyReferencePage(
        options.candidateReferenceDb,
        options.date,
        options.canonicalProducerRunId,
        Math.max(1, Math.min(options.limit ?? STRATEGY_LEARNING_DEFAULT_CANDIDATE_LIMIT, 2000)),
        '',
      )
    : await listStrategyLearningCandidates(options.candidateDb ?? db, options.date, options.limit, '')
  const rows = options.candidateReferenceDb && options.canonicalProducerRunId
    ? await loadCanonicalStrategyDecisionRows(
        options.candidateReferenceDb,
        options.date,
        options.canonicalProducerRunId,
        candidates,
        specs,
      )
    : buildStrategyDecisionRows(options.date, candidates, specs)
  const dryRun = options.dryRun !== false
  const persisted = dryRun ? 0 : await persistStrategyDecisionRows(db, rows, options.artifactEnv, options.producerRunId)
  return {
    success: true,
    mode: dryRun ? 'dry_run' : 'persisted',
    date: options.date,
    spec_source: source,
    candidate_count: candidates.length,
    decision_rows: rows.length,
    persisted_rows: persisted,
    preview: rows.slice(0, 20),
  }
}

function rewardForRow(row: StrategyRewardSourceRow): number | null {
  return finiteNumber(row.residual_return_net)
}

/**
 * Compute exact H-tranche equal-weight overlapping portfolio max drawdown.
 * Each tranche k = i % H starts at 1 (equal 1/H capital allocation) and compounds
 * tranches[k] *= Math.max(0, 1 + r_i); daily portfolio NAV = mean(tranches).
 * When horizonDays = 1, reduces identically to standard daily compounding.
 */
export function maxDrawdownFromDateReturns(values: number[], horizonDays: number): number | null {
  const finite = values.filter((value) => Number.isFinite(value))
  if (!finite.length) return null
  const trancheCount = Number.isFinite(horizonDays) ? Math.max(1, Math.round(horizonDays)) : 1
  const tranches = new Array<number>(trancheCount).fill(1)
  let peak = 1
  let mdd = 0
  for (let index = 0; index < finite.length; index += 1) {
    const trancheIndex = index % trancheCount
    tranches[trancheIndex] *= Math.max(0, 1 + finite[index])
    let trancheSum = 0
    for (let tranche = 0; tranche < trancheCount; tranche += 1) trancheSum += tranches[tranche]
    const nav = trancheSum / trancheCount
    peak = Math.max(peak, nav)
    mdd = Math.min(mdd, peak > 0 ? nav / peak - 1 : -1)
  }
  return round6(mdd)
}

/**
 * Summarize chronological date-clustered returns with Newey-West Bartlett HAC90 LCB:
 *   lcb90 = mean - 1.281551565545 * se_hac,  se_hac = sqrt(lrv / n)
 *   maxLag = max(0, round(horizonDays) - 1)
 *   gamma_l = (1 / (n - 1)) * sum_{t=l}^{n-1} (x_t - mean)(x_{t-l} - mean)
 *   rawLrv  = gamma_0 + 2 * sum_{l=1}^{min(maxLag, n-1)} (1 - l / (maxLag + 1)) * gamma_l
 *   lrv     = max(0, gamma_0, rawLrv)
 *
 * Uses finite-sample (n - 1) normalization so horizonDays = 1 (maxLag = 0) reduces
 * identically to standard i.i.d. sample variance s^2 / n. The conservative floor at
 * max(0, gamma_0) guarantees finite, non-negative se_hac and prevents negative sample
 * autocovariance in small samples from inflating confidence beyond i.i.d.
 */
export function summarizeDateClusteredReturns(
  values: number[],
  horizonDays: number,
): {
  mean: number | null
  lcb90: number | null
} {
  const finite = values.filter((value) => Number.isFinite(value))
  const count = finite.length
  if (!count) return { mean: null, lcb90: null }
  const mean = finite.reduce((sum, value) => sum + value, 0) / count
  if (count < 2) return { mean: round6(mean), lcb90: null }
  const trancheCount = Number.isFinite(horizonDays) ? Math.max(1, Math.round(horizonDays)) : 1
  const maxLag = Math.max(0, trancheCount - 1)
  const effectiveLag = Math.min(maxLag, count - 1)
  const denom = count - 1
  const centered = finite.map((value) => value - mean)
  let gamma0 = 0
  for (let index = 0; index < count; index += 1) {
    gamma0 += centered[index] * centered[index]
  }
  gamma0 /= denom
  let rawLongRunVariance = gamma0
  for (let lag = 1; lag <= effectiveLag; lag += 1) {
    let covariance = 0
    for (let index = lag; index < count; index += 1) {
      covariance += centered[index] * centered[index - lag]
    }
    covariance /= denom
    const bartlettWeight = 1 - lag / (maxLag + 1)
    rawLongRunVariance += 2 * bartlettWeight * covariance
  }
  const longRunVariance = Math.max(0, gamma0, rawLongRunVariance)
  const standardError = Math.sqrt(longRunVariance / count)
  return {
    mean: round6(mean),
    lcb90: round6(mean - 1.281551565545 * standardError),
  }
}

function regimeFromAlphaContext(raw: string | null | undefined): string {
  const parsed = parseJson<Record<string, unknown>>(raw, {})
  const regime = cleanToken(parsed.regime ?? parsed.market_regime ?? parsed.regime_label)
  return regime || 'all'
}

export function buildStrategyRewardLedgerRows(
  rows: StrategyRewardSourceRow[],
  options: { nowIso?: string; horizonDays?: number; marketSegment?: string; regime?: string; matchedTotal?: number } = {},
): StrategyRewardLedgerRow[] {
  const nowIso = options.nowIso ?? new Date().toISOString()
  const horizonDays = options.horizonDays ?? CANONICAL_SELECTION_HORIZON_DAYS
  const trancheCount = Number.isFinite(horizonDays) ? Math.max(1, Math.round(horizonDays)) : 1
  const buckets = new Map<string, {
    row: StrategyRewardSourceRow
    rewards: number[]
    rewardsByDate: Map<string, number[]>
    dates: string[]
    symbols: Set<string>
    matchedTotal: number
  }>()
  for (const row of rows) {
    const reward = rewardForRow(row)
    if (reward == null) continue
    const marketSegment = options.marketSegment ?? (cleanToken(row.market_segment) || 'all')
    const regime = options.regime ?? regimeFromAlphaContext(row.alpha_context)
    const key = `${row.strategy_id}|${row.strategy_version}|${marketSegment}|${regime}`
    const bucket = buckets.get(key) ?? {
      row,
      rewards: [],
      rewardsByDate: new Map<string, number[]>(),
      dates: [],
      symbols: new Set<string>(),
      matchedTotal: options.matchedTotal ?? rows.length,
    }
    bucket.rewards.push(reward)
    bucket.dates.push(row.date)
    bucket.rewardsByDate.set(row.date, [...(bucket.rewardsByDate.get(row.date) ?? []), reward])
    bucket.symbols.add(row.symbol)
    buckets.set(key, bucket)
  }
  return [...buckets.entries()].map(([key, bucket]) => {
    const [strategyId, strategyVersion, marketSegment, regime] = key.split('|')
    const rewards = bucket.rewards
    const rewardSum = rewards.reduce((sum, reward) => sum + reward, 0)
    const dates = [...new Set(bucket.dates)].sort()
    const datePortfolioReturns = dates.map((date) => {
      const dateRewards = bucket.rewardsByDate.get(date) ?? []
      return dateRewards.reduce((sum, reward) => sum + reward, 0) / dateRewards.length
    })
    const hitRate = rewards.length ? rewards.filter((reward) => reward > 0).length / rewards.length : null
    const avgReturn = rewards.length ? rewardSum / rewards.length : null
    const evidence = {
      version: STRATEGY_LEARNING_VERSION,
      reward_source: 'canonical_selection_labels_v4.residual_return_net',
      max_drawdown_semantic: STRATEGY_REWARD_MAX_DRAWDOWN_SEMANTIC_V2,
      max_drawdown_tranche_count: trancheCount,
      max_drawdown_observation_dates: datePortfolioReturns.length,
      sample_symbols_preview: [...bucket.symbols].sort().slice(0, 20),
      date_start: dates[0] ?? null,
      date_end: dates.at(-1) ?? null,
    }
    return {
      reward_id: `strategy-reward-${stableIdPart(strategyId)}-${stableIdPart(strategyVersion)}-${horizonDays}-${stableIdPart(marketSegment)}-${stableIdPart(regime)}`,
      strategy_id: strategyId,
      strategy_version: strategyVersion,
      strategy_status: bucket.row.strategy_status,
      alpha_bucket: bucket.row.alpha_bucket,
      date_start: dates[0] ?? null,
      date_end: dates.at(-1) ?? null,
      horizon_days: horizonDays,
      samples: rewards.length,
      hit_rate: round6(hitRate),
      avg_return_pct: round6(avgReturn),
      reward_sum: round6(rewardSum),
      max_drawdown_pct: maxDrawdownFromDateReturns(datePortfolioReturns, horizonDays),
      coverage: bucket.matchedTotal > 0 ? round6(rewards.length / bucket.matchedTotal) : null,
      market_segment: marketSegment,
      regime,
      evidence_json: safeJson(evidence),
      updated_at: nowIso,
    }
  }).sort((a, b) => a.strategy_id.localeCompare(b.strategy_id))
}

export function buildStrategyRewardDailyStatsRows(
  rows: StrategyRewardSourceRow[],
  options: { nowIso?: string; refreshRunId?: string | null } = {},
): StrategyLearningDailyStatsRow[] {
  const nowIso = options.nowIso ?? new Date().toISOString()
  const refreshRunId = options.refreshRunId ?? null
  const buckets = new Map<string, {
    date: string
    strategyId: string
    strategyVersion: string
    rewards: number[]
  }>()
  for (const row of rows) {
    const reward = rewardForRow(row)
    if (reward == null) continue
    const key = `${row.date}|${row.strategy_id}|${row.strategy_version}`
    const bucket = buckets.get(key) ?? {
      date: row.date,
      strategyId: row.strategy_id,
      strategyVersion: row.strategy_version,
      rewards: [],
    }
    bucket.rewards.push(reward)
    buckets.set(key, bucket)
  }
  return [...buckets.values()]
    .map((bucket) => {
      const rewardSum = bucket.rewards.reduce((sum, reward) => sum + reward, 0)
      return {
        date: bucket.date,
        strategy_id: bucket.strategyId,
        strategy_version: bucket.strategyVersion,
        decisions: 0,
        evaluable_decisions: 0,
        unavailable_decisions: 0,
        matched: 0,
        decision_contract_version: null,
        reward_samples: bucket.rewards.length,
        reward_hits: bucket.rewards.filter((reward) => reward > 0).length,
        reward_sum: round6(rewardSum) ?? 0,
        date_portfolio_return: round6(rewardSum / bucket.rewards.length),
        reward_refresh_run_id: refreshRunId,
        reward_contract_version: 'selection-reference-snapshot-v3',
        updated_at: nowIso,
      }
    })
    .sort((a, b) => a.date.localeCompare(b.date)
      || a.strategy_id.localeCompare(b.strategy_id)
      || a.strategy_version.localeCompare(b.strategy_version))
}

export async function materializeStrategyDecisionDailyStats(
  db: D1Database,
  date: string,
  options: { canonicalProducerRunId?: string; skipEnsure?: boolean } = {},
): Promise<number> {
  if (!options.skipEnsure) await ensureStrategyLearningTables(db)
  // L-3a: a released date has no hot decision rows; recounting it would reset its daily stats
  // (the lifetime source for refreshStrategyLearningHeads) to zero. Keep the stats as they are.
  const floorState = await loadReleasedDateFloorState(db)
  if (decisionLogDateReleased(date, floorState.floor)) return 0
  // A drain chunk can commit between this check and the write below (it deletes part of the day
  // and raises the floor in one transaction), so the writes repeat the floor test atomically:
  // after such a chunk the count may be partial, but the reset and upserts then change nothing.
  // Without the receipts table (learning 0050) no drain can run and the guard is skipped.
  const hotGuard = floorState.receiptsTable ? ` AND ${DECISION_LOG_DATE_HOT_SQL}` : ''
  const hotDate = String(date).slice(0, 10)
  const { results } = await db.prepare(`
    SELECT strategy_id,
           strategy_version,
           SUM(CASE
             WHEN evaluability_status NOT IN ('NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER') THEN 1 ELSE 0
           END) AS decisions,
           SUM(CASE WHEN evaluability_status = 'EVALUABLE' AND evaluable = 1 THEN 1 ELSE 0 END)
             AS evaluable_decisions,
           SUM(CASE
             WHEN evaluability_status NOT IN ('EVALUABLE','NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER')
             THEN 1 ELSE 0
           END) AS unavailable_decisions,
           SUM(CASE WHEN d.evaluable=1 AND (
             (?='' AND d.matched=1)
             OR (?<>'' AND EXISTS (
               SELECT 1 FROM strategy_label_matrix_v4 mm
                JOIN strategy_label_matrix_runs_v4 mmr
                  ON mmr.producer_run_id=mm.producer_run_id AND mmr.status='ready'
               WHERE mm.signal_date=d.date AND mm.symbol=d.symbol
                 AND mm.strategy_id=d.strategy_id AND mm.strategy_version=d.strategy_version
                 AND mm.producer_run_id=? AND mm.evaluable=1 AND mm.strategy_hit=1
             ))
           ) THEN 1 ELSE 0 END) AS matched
      FROM strategy_decision_log d
     WHERE d.date = ?
       AND d.evaluation_contract_version = 'strategy-evaluation-v2'
       AND (
         ? = ''
         OR EXISTS (
           SELECT 1 FROM strategy_label_matrix_v4 m
            JOIN strategy_label_matrix_runs_v4 mr
              ON mr.producer_run_id=m.producer_run_id AND mr.status='ready'
           WHERE m.signal_date=d.date AND m.symbol=d.symbol
             AND m.strategy_id=d.strategy_id AND m.strategy_version=d.strategy_version
             AND m.producer_run_id=?
         )
       )
     GROUP BY d.strategy_id, d.strategy_version
  `).bind(
    options.canonicalProducerRunId ?? '',
    options.canonicalProducerRunId ?? '',
    options.canonicalProducerRunId ?? '',
    date,
    options.canonicalProducerRunId ?? '',
    options.canonicalProducerRunId ?? '',
  ).all<{
    strategy_id: string
    strategy_version: string
    decisions: number
    evaluable_decisions: number
    unavailable_decisions: number
    matched: number
  }>()
  const rows = results ?? []
  const nowIso = new Date().toISOString()
  const reset = db.prepare(`
    UPDATE strategy_learning_daily_stats
       SET decisions=0, evaluable_decisions=0, unavailable_decisions=0, matched=0,
           decision_contract_version='strategy-evaluation-v2',
           projection_version='strategy-learning-daily-v2', updated_at=?
     WHERE date=? AND decision_contract_version='strategy-evaluation-v2'${hotGuard}
  `).bind(nowIso, date, ...(hotGuard ? [hotDate] : []))
  const statements = rows.map((row) => db.prepare(`
    INSERT INTO strategy_learning_daily_stats (
      date, strategy_id, strategy_version, decisions, evaluable_decisions, unavailable_decisions,
      matched, decision_contract_version, projection_version, updated_at
    )
    SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE 1=1${hotGuard}
    ON CONFLICT(date, strategy_id, strategy_version) DO UPDATE SET
      decisions=excluded.decisions,
      evaluable_decisions=excluded.evaluable_decisions,
      unavailable_decisions=excluded.unavailable_decisions,
      matched=excluded.matched,
      decision_contract_version=excluded.decision_contract_version,
      projection_version=excluded.projection_version,
      updated_at=excluded.updated_at
  `).bind(
    date,
    row.strategy_id,
    row.strategy_version,
    Number(row.decisions ?? 0),
    Number(row.evaluable_decisions ?? 0),
    Number(row.unavailable_decisions ?? 0),
    Number(row.matched ?? 0),
    'strategy-evaluation-v2',
    'strategy-learning-daily-v2',
    nowIso,
    ...(hotGuard ? [hotDate] : []),
  ))
  await db.batch([reset, ...statements])
  return rows.length
}

async function persistStrategyRewardDailyStatsRows(
  db: D1Database,
  rows: StrategyLearningDailyStatsRow[],
): Promise<number> {
  if (!rows.length) return 0
  const statements = rows.map((row) => db.prepare(`
    INSERT INTO strategy_learning_daily_stats (
      date, strategy_id, strategy_version,
      reward_samples, reward_hits, reward_sum, date_portfolio_return,
      reward_refresh_run_id, reward_contract_version, updated_at
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(date, strategy_id, strategy_version) DO UPDATE SET
      reward_samples=excluded.reward_samples,
      reward_hits=excluded.reward_hits,
      reward_sum=excluded.reward_sum,
      date_portfolio_return=excluded.date_portfolio_return,
      reward_refresh_run_id=excluded.reward_refresh_run_id,
      reward_contract_version=excluded.reward_contract_version,
      updated_at=excluded.updated_at
  `).bind(
    row.date,
    row.strategy_id,
    row.strategy_version,
    row.reward_samples,
    row.reward_hits,
    row.reward_sum,
    row.date_portfolio_return,
    row.reward_refresh_run_id,
    row.reward_contract_version,
    row.updated_at,
  ))
  for (let i = 0; i < statements.length; i += STRATEGY_LEARNING_D1_BATCH_SIZE) {
    await db.batch(statements.slice(i, i + STRATEGY_LEARNING_D1_BATCH_SIZE))
  }
  return rows.length
}

export async function refreshStrategyLearningHeads(
  db: D1Database,
  options: { skipEnsure?: boolean } = {},
): Promise<number> {
  if (!options.skipEnsure) await ensureStrategyLearningTables(db)
  const { results } = await db.prepare(`
    SELECT strategy_id,
           strategy_version,
           SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN decisions ELSE 0 END) AS lifetime_decisions,
           SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN evaluable_decisions ELSE 0 END) AS lifetime_evaluable_decisions,
           SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN unavailable_decisions ELSE 0 END) AS lifetime_unavailable_decisions,
           SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN matched ELSE 0 END) AS lifetime_matched,
           COUNT(DISTINCT CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END) AS decision_dates,
           SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_samples ELSE 0 END) AS lifetime_reward_samples,
           SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_hits ELSE 0 END) AS lifetime_reward_hits,
           SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_sum ELSE 0 END) AS lifetime_reward_sum,
           COUNT(DISTINCT CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END) AS reward_dates,
           MAX(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END) AS latest_decision_date,
           MAX(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END) AS latest_reward_date
      FROM strategy_learning_daily_stats
     GROUP BY strategy_id, strategy_version
  `).all<StrategyLearningHeadRow>()
  const rows = results ?? []
  if (!rows.length) return 0
  const nowIso = new Date().toISOString()
  const statements = rows.map((row) => db.prepare(`
    INSERT INTO strategy_learning_head (
      strategy_id, strategy_version,
      lifetime_decisions, lifetime_evaluable_decisions, lifetime_unavailable_decisions, lifetime_matched, decision_dates,
      lifetime_reward_samples, lifetime_reward_hits, lifetime_reward_sum,
      reward_dates, latest_decision_date, latest_reward_date, projection_version, updated_at
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(strategy_id, strategy_version) DO UPDATE SET
      lifetime_decisions=excluded.lifetime_decisions,
      lifetime_evaluable_decisions=excluded.lifetime_evaluable_decisions,
      lifetime_unavailable_decisions=excluded.lifetime_unavailable_decisions,
      lifetime_matched=excluded.lifetime_matched,
      decision_dates=excluded.decision_dates,
      lifetime_reward_samples=excluded.lifetime_reward_samples,
      lifetime_reward_hits=excluded.lifetime_reward_hits,
      lifetime_reward_sum=excluded.lifetime_reward_sum,
      reward_dates=excluded.reward_dates,
      latest_decision_date=excluded.latest_decision_date,
      latest_reward_date=excluded.latest_reward_date,
      projection_version=excluded.projection_version,
      updated_at=excluded.updated_at
  `).bind(
    row.strategy_id,
    row.strategy_version,
    Number(row.lifetime_decisions ?? 0),
    Number(row.lifetime_evaluable_decisions ?? 0),
    Number(row.lifetime_unavailable_decisions ?? 0),
    Number(row.lifetime_matched ?? 0),
    Number(row.decision_dates ?? 0),
    Number(row.lifetime_reward_samples ?? 0),
    Number(row.lifetime_reward_hits ?? 0),
    Number(row.lifetime_reward_sum ?? 0),
    Number(row.reward_dates ?? 0),
    row.latest_decision_date ?? null,
    row.latest_reward_date ?? null,
    'strategy-learning-head-v2',
    nowIso,
  ))
  for (let i = 0; i < statements.length; i += STRATEGY_LEARNING_D1_BATCH_SIZE) {
    await db.batch(statements.slice(i, i + STRATEGY_LEARNING_D1_BATCH_SIZE))
  }
  return rows.length
}

// Upper bound on head-date passes per call (D1 caps queries per invocation at
// ~1000; each pass costs at least one query). Past it, consecutive dates share
// a pass bounded by their date range, so every head date is still read.
export const STRATEGY_REWARD_SOURCE_MAX_DATE_PASSES = 200
// The finalizer reads with the largest page listStrategyRewardSourceRows allows.
// The row-value cursor cannot seek inside a date (only signal_date=? is
// indexed), so every page re-reads its whole date: 1000-row pages cost 190 pages
// and 3.26M rows read on 2026-12-04. The keyset order is unique, so the rows and
// their order do not depend on the page size.
export const STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE = 5000

export async function listStrategyRewardSourceRows(
  db: D1Database,
  options: {
    startDate?: string
    endDate?: string
    limit?: number
    canonicalRunIds?: Record<string, string>
    maxDatePasses?: number
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
  } = {},
): Promise<StrategyRewardSourceRow[]> {
  const pageSize = Math.max(1, Math.min(options.limit ?? 1000, 5000))
  const pacer = createLearningReadPacer({
    ...options.pacing,
    stage: 'reward_ledger',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  const formalLabelerPlaceholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')
  const rows: StrategyRewardSourceRow[] = []
  let cursorDate = ''
  let cursorStrategyId = ''
  let cursorSymbol = ''
  let cursorStrategyVersion = ''
  // Each page sorts every remaining match before LIMIT, so one unbounded pass
  // re-read the whole history once per page (~4.5M rows each). Known canonical
  // heads are walked one signal date at a time instead, binding only that
  // date's head: a row can only match the head keyed by its own date, and a
  // date whose head is not a ready matrix run has no rows, so the
  // concatenated pages are unchanged.
  let completed = false
  try {
    const canonicalRunIds = options.canonicalRunIds
    let signalDates: string[] | null = null
    if (canonicalRunIds) {
      const candidates = Object.keys(canonicalRunIds)
        .filter((date) => (!options.startDate || date >= options.startDate) && (!options.endDate || date <= options.endDate))
      const candidateRunIds = [...new Set(candidates.map((date) => canonicalRunIds[date]))]
      const readyRunIds = new Set<string>()
      // Chunked IN (...) keeps binds <= 90 (below D1's 100-bind limit) and uses
      // idx_strategy_label_matrix_runs_v4_payload without json_each VIRTUAL TABLE.
      const readyChunkSize = 90
      for (let offset = 0; offset < candidateRunIds.length; offset += readyChunkSize) {
        const chunk = candidateRunIds.slice(offset, offset + readyChunkSize)
        const placeholders = chunk.map(() => '?').join(',')
        const ready = await pacer.runAuxQuery(() => db.prepare(`
          SELECT DISTINCT producer_run_id FROM strategy_label_matrix_runs_v4
           WHERE status='ready' AND producer_run_id IN (${placeholders})
        `).bind(...chunk).all<{ producer_run_id: string }>())
        for (const row of ready.results ?? []) readyRunIds.add(row.producer_run_id)
      }
      signalDates = candidates.filter((date) => readyRunIds.has(canonicalRunIds[date])).sort()
    }
    const maxPasses = Math.max(1, options.maxDatePasses ?? STRATEGY_REWARD_SOURCE_MAX_DATE_PASSES)
    const passSize = signalDates ? Math.max(1, Math.ceil(signalDates.length / maxPasses)) : 0
    const passes: Array<string[] | null> = signalDates
      ? Array.from({ length: Math.ceil(signalDates.length / passSize) }, (_, i) => signalDates!.slice(i * passSize, (i + 1) * passSize))
      : [null]
    for (const passDates of passes) for (;;) {
      const clauses = [
        'm.strategy_hit = 1',
        'm.evaluable = 1',
        `m.reference_contract_version IN (${SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS.map(() => '?').join(',')})`,
        'm.reference_contract_version = r.feature_contract_version',
        "l.label_schema_version = 'canonical-strategy-selection-label-v4'",
        `m.labeler_version IN (${formalLabelerPlaceholders})`,
        'r.strategy_labeler_version = m.labeler_version',
        "NOT EXISTS (SELECT 1 FROM strategy_evidence_gap_dispositions_v1 d WHERE d.signal_date=m.signal_date AND d.status='excluded_missing_source')",
        `EXISTS (
          SELECT 1 FROM strategy_label_matrix_runs_v4 mr
           WHERE mr.producer_run_id=m.producer_run_id AND mr.status='ready'
             AND mr.labeler_version=m.labeler_version
        )`,
        '(m.signal_date, m.strategy_id, m.symbol, m.strategy_version) > (?, ?, ?, ?)',
      ]
      const binds: unknown[] = [
        ...SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS, ...STRATEGY_FORMAL_LABELER_VERSIONS,
        cursorDate, cursorStrategyId, cursorSymbol, cursorStrategyVersion,
      ]
      if (options.canonicalRunIds) {
        if (passDates?.length === 1) {
          // F1 Option A: single-date pass binds m.producer_run_id=? and r.producer_run_id=?
          // directly, eliminating per-row json_each(?) VIRTUAL TABLE scans.
          const canonicalRunId = options.canonicalRunIds[passDates[0]]
          clauses.push('m.producer_run_id = ?', 'r.producer_run_id = ?')
          binds.push(canonicalRunId, canonicalRunId)
        } else {
          // Multi-date fallback (> maxDatePasses dates in one pass): retains json_each(?)
          // so binds stay bounded and (signal_date, strategy_id, symbol, strategy_version)
          // stays unique across same-day stale runs for the keyset cursor.
          clauses.push("EXISTS (SELECT 1 FROM json_each(?) h WHERE h.key=m.signal_date AND h.value=m.producer_run_id)")
          binds.push(JSON.stringify(passDates
            ? Object.fromEntries(passDates.map((date) => [date, options.canonicalRunIds![date]]))
            : options.canonicalRunIds))
        }
      } else {
        clauses.push("EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.logical_run_key = 'screener:' || m.signal_date || ':TW:production:market_screener' AND h.run_id = m.producer_run_id)")
      }
      if (options.startDate) { clauses.push('m.signal_date >= ?'); binds.push(options.startDate) }
      if (options.endDate) {
        clauses.push('m.signal_date <= ?', 'l.outcome_known_date IS NOT NULL', 'l.outcome_known_date <= ?')
        binds.push(options.endDate, options.endDate)
      }
      if (passDates?.length === 1) {
        // Bound both join sides: the planner drives from r and does not carry m's equality over.
        clauses.push('m.signal_date = ?', 'r.signal_date = ?')
        binds.push(passDates[0], passDates[0])
      } else if (passDates) {
        clauses.push('m.signal_date BETWEEN ? AND ?', 'r.signal_date BETWEEN ? AND ?')
        binds.push(passDates[0], passDates.at(-1), passDates[0], passDates.at(-1))
      }
      binds.push(pageSize)
      const page = await pacer.runPage(() => db.prepare(`
        SELECT m.signal_date date,
               m.symbol,
               m.strategy_id,
               m.strategy_version,
               m.strategy_status,
               m.alpha_bucket,
               r.market_segment,
               NULL alpha_context,
               l.absolute_return_net,
               l.residual_return_net,
               l.cross_section_rank,
               l.benchmark_scope
          FROM strategy_label_matrix_v4 m
          JOIN selection_reference_snapshots_v1 r
            ON r.signal_date = m.signal_date
           AND r.symbol = m.symbol
           AND r.producer_run_id = m.producer_run_id
          JOIN canonical_selection_labels_v4 l
            ON l.signal_date = m.signal_date
           AND l.symbol = m.symbol
           AND l.producer_run_id = m.producer_run_id
         WHERE ${clauses.join(' AND ')}
         ORDER BY m.signal_date, m.strategy_id, m.symbol, m.strategy_version
         LIMIT ?
      `).bind(...binds).all<StrategyRewardSourceRow>())
      const pageRows = page.results ?? []
      rows.push(...pageRows)
      if (pageRows.length < pageSize) break
      const last = pageRows.at(-1)!
      cursorDate = last.date
      cursorStrategyId = last.strategy_id
      cursorSymbol = last.symbol
      cursorStrategyVersion = last.strategy_version
    }
    completed = true
  } finally {
    pacer.finish(completed ? 'ok' : 'error')
  }
  return rows
}

export function hasUnjoinedMatureSelectionMatches(
  decisionRows: Array<Pick<StrategyLearningDailyStatsRow, 'date' | 'matched' | 'decision_contract_version'>>,
  latestRewardDate: string | null,
  matureLabelMaxDate: string | null,
): boolean {
  if (!matureLabelMaxDate) return false
  return decisionRows.some((row) => (
    row.decision_contract_version === 'strategy-evaluation-v2'
    && Number(row.matched ?? 0) > 0
    && row.date <= matureLabelMaxDate
    && (latestRewardDate == null || row.date > latestRewardDate)
  ))
}

export async function persistStrategyRewardLedgerRows(
  db: D1Database,
  rows: StrategyRewardLedgerRow[],
  refreshRunId: string | null = null,
  options: { skipEnsure?: boolean } = {},
): Promise<number> {
  if (!options.skipEnsure) await ensureStrategyLearningTables(db)
  if (rows.length === 0) return 0
  const statements = rows.map((row) => db.prepare(`
    INSERT INTO strategy_reward_ledger (
      reward_id, strategy_id, strategy_version, strategy_status, alpha_bucket,
      date_start, date_end, horizon_days, samples, hit_rate, avg_return_pct,
      reward_sum, max_drawdown_pct, coverage, market_segment, regime,
      selection_contract_version, evidence_json, refresh_run_id, updated_at
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(strategy_id, strategy_version, horizon_days, market_segment, regime) DO UPDATE SET
      strategy_status=excluded.strategy_status,
      alpha_bucket=excluded.alpha_bucket,
      date_start=excluded.date_start,
      date_end=excluded.date_end,
      samples=excluded.samples,
      hit_rate=excluded.hit_rate,
      avg_return_pct=excluded.avg_return_pct,
      reward_sum=excluded.reward_sum,
      max_drawdown_pct=excluded.max_drawdown_pct,
      coverage=excluded.coverage,
      selection_contract_version=excluded.selection_contract_version,
      evidence_json=excluded.evidence_json,
      refresh_run_id=excluded.refresh_run_id,
      updated_at=excluded.updated_at
  `).bind(
    row.reward_id, row.strategy_id, row.strategy_version, row.strategy_status, row.alpha_bucket,
    row.date_start, row.date_end, row.horizon_days, row.samples, row.hit_rate,
    row.avg_return_pct, row.reward_sum, row.max_drawdown_pct, row.coverage,
    row.market_segment, row.regime, 'selection-reference-snapshot-v3', row.evidence_json, refreshRunId, row.updated_at,
  ))
  let persisted = 0
  for (let i = 0; i < statements.length; i += STRATEGY_LEARNING_D1_BATCH_SIZE) {
    const chunk = statements.slice(i, i + STRATEGY_LEARNING_D1_BATCH_SIZE)
    await db.batch(chunk)
    persisted += chunk.length
  }
  return persisted
}

interface CanonicalStrategyDecisionSourceRow {
  symbol: string
  strategy_id: string
  strategy_version: string
  strategy_status: string
  alpha_bucket: string
  evaluable: number | string
  evaluability_status: StrategyEvaluabilityStatus
  unavailable_reason: string | null
  strategy_hit: number | string
  match_strength: number | string | null
  labeler_version: string
  strategy_registry_checksum: string
  reference_contract_version: string
}

export function projectCanonicalStrategyDecisionRows(
  date: string,
  canonicalProducerRunId: string,
  candidates: StrategyCandidateInput[],
  specs: StrategySpec[],
  sourceRows: CanonicalStrategyDecisionSourceRow[],
  nowIso = new Date().toISOString(),
): StrategyDecisionLogRow[] {
  const expectedRows = candidates.length * specs.length
  const specKeys = new Set(specs.map((spec) => `${spec.id}|${spec.version}`))
  const candidateNames = new Map(candidates.map((candidate) => [cleanToken(candidate.symbol), candidate.name ?? null]))
  const seen = new Set<string>()
  const rows = sourceRows.map((source) => {
    const symbol = cleanToken(source.symbol)
    const specKey = `${cleanToken(source.strategy_id)}|${cleanToken(source.strategy_version)}`
    const cellKey = `${symbol}|${specKey}`
    if (!candidateNames.has(symbol)) throw new Error(`canonical_strategy_decision_unknown_symbol:${date}:${symbol}`)
    if (!specKeys.has(specKey)) throw new Error(`canonical_strategy_decision_unknown_spec:${date}:${specKey}`)
    if (seen.has(cellKey)) throw new Error(`canonical_strategy_decision_duplicate_cell:${date}:${cellKey}`)
    seen.add(cellKey)
    const strategyStatus = cleanToken(source.strategy_status)
    if (!['candidate', 'active', 'retired'].includes(strategyStatus)) {
      throw new Error(`canonical_strategy_decision_invalid_status:${date}:${specKey}:${strategyStatus}`)
    }
    const evaluable: 0 | 1 = Number(source.evaluable) === 1 ? 1 : 0
    const matched: 0 | 1 = evaluable === 1 && Number(source.strategy_hit) === 1 ? 1 : 0
    const strength = finiteNumber(source.match_strength)
    const matchScore = matched === 1 ? Math.min(1, Math.max(0, strength ?? 0)) : null
    const unavailableReason = cleanToken(source.unavailable_reason) || null
    const reasonCode = evaluable !== 1
      ? `strategy_spec_unavailable:${unavailableReason ?? source.evaluability_status}`
      : matched === 1 ? 'strategy_spec_matched' : 'strategy_spec_no_match'
    const lineage = {
      producer_run_id: canonicalProducerRunId,
      labeler_version: source.labeler_version,
      strategy_registry_checksum: source.strategy_registry_checksum,
      reference_contract_version: source.reference_contract_version,
    }
    return {
      decision_id: `canonical-matrix-projection:${canonicalProducerRunId}:${symbol}:${source.strategy_id}:${source.strategy_version}`,
      date,
      symbol,
      name: candidateNames.get(symbol) ?? null,
      strategy_id: source.strategy_id,
      strategy_version: source.strategy_version,
      strategy_status: strategyStatus as StrategySpecStatus,
      alpha_bucket: source.alpha_bucket,
      evaluable,
      evaluability_status: source.evaluability_status,
      unavailable_reason: unavailableReason,
      evaluation_contract_version: 'strategy-evaluation-v2' as const,
      matched,
      match_score: matchScore,
      reason_code: reasonCode,
      context_json: JSON.stringify({
        schema_version: 'strategy-context-canonical-matrix-projection-v2',
        signal_date: date,
        symbol,
        candidate: { name: candidateNames.get(symbol) ?? null },
        ...lineage,
      }),
      evidence_json: JSON.stringify({
        schema_version: 'strategy-decision-canonical-matrix-projection-v2',
        source: 'canonical_strategy_label_matrix_v4',
        no_lookahead: true,
        evaluability: {
          evaluable: evaluable === 1,
          status: source.evaluability_status,
          unavailable_reasons: unavailableReason ? [unavailableReason] : [],
        },
        ...lineage,
      }),
      created_at: nowIso,
    }
  })
  if (rows.length !== expectedRows || seen.size !== expectedRows) {
    throw new Error(`canonical_strategy_decision_grid_incomplete:${date}:${rows.length}/${expectedRows}`)
  }
  return rows.sort((left, right) => left.symbol.localeCompare(right.symbol)
    || left.strategy_id.localeCompare(right.strategy_id)
    || left.strategy_version.localeCompare(right.strategy_version))
}

async function loadCanonicalStrategyDecisionRows(
  db: D1Database,
  date: string,
  canonicalProducerRunId: string,
  candidates: StrategyCandidateInput[],
  specs: StrategySpec[],
): Promise<StrategyDecisionLogRow[]> {
  if (!candidates.length) return []
  const symbols = candidates.map((candidate) => cleanToken(candidate.symbol))
  const placeholders = symbols.map(() => '?').join(', ')
  const page = await db.prepare(`
    SELECT symbol, strategy_id, strategy_version, strategy_status, alpha_bucket,
           evaluable, evaluability_status, unavailable_reason,
           strategy_hit, match_strength, labeler_version,
           strategy_registry_checksum, reference_contract_version
      FROM strategy_label_matrix_v4
     WHERE signal_date=? AND producer_run_id=?
       AND symbol IN (${placeholders})
     ORDER BY symbol, strategy_id, strategy_version
  `).bind(date, canonicalProducerRunId, ...symbols).all<CanonicalStrategyDecisionSourceRow>()
  return projectCanonicalStrategyDecisionRows(
    date,
    canonicalProducerRunId,
    candidates,
    specs,
    page.results ?? [],
  )
}

export async function materializeStrategyDecisionLogChunk(
  db: D1Database,
  options: {
    date: string
    afterSymbol?: string
    limit?: number
    dryRun?: boolean
    artifactEnv?: Pick<Bindings, 'DB' | 'ARTIFACTS'>
    producerRunId?: string
    candidateDb?: D1Database
    candidateReferenceDb?: D1Database
    recommendationDb?: D1Database
    marketDb?: D1Database
    canonicalProducerRunId?: string | null
  },
): Promise<{
  success: boolean
  mode: 'dry_run' | 'persisted'
  date: string
  spec_source: 'registry'
  cursor_symbol: string
  limit: number
  strategy_count: number
  candidate_count: number
  decision_rows: number
  persisted_rows: number
  has_more: boolean
  next_cursor_symbol: string
  preview: StrategyDecisionLogRow[]
}> {
  const afterSymbol = cleanToken(options.afterSymbol)
  const limit = Math.max(1, Math.min(Math.floor(options.limit ?? 80), 250))
  const { specs, source } = await listStrategySpecsForLearning(db, { asOfDate: options.date })
  const candidatePage = options.candidateReferenceDb && options.canonicalProducerRunId
    ? await listCanonicalStrategyReferencePage(
        options.candidateReferenceDb, options.date, options.canonicalProducerRunId,
        limit + 1, afterSymbol,
      )
    : await listStrategyLearningCandidates(options.candidateDb ?? db, options.date, limit + 1, afterSymbol)
  const hasMore = candidatePage.length > limit
  const candidates = candidatePage.slice(0, limit)
  const nextCursorSymbol = cleanToken(candidates[candidates.length - 1]?.symbol) || afterSymbol
  const rows = options.candidateReferenceDb && options.canonicalProducerRunId
    ? await loadCanonicalStrategyDecisionRows(
        options.candidateReferenceDb,
        options.date,
        options.canonicalProducerRunId,
        candidates,
        specs,
      )
    : buildStrategyDecisionRows(options.date, candidates, specs)
  const dryRun = options.dryRun !== false
  const persisted = dryRun ? 0 : await persistStrategyDecisionRows(db, rows, options.artifactEnv, options.producerRunId)
  return {
    success: true,
    mode: dryRun ? 'dry_run' : 'persisted',
    date: options.date,
    spec_source: source,
    cursor_symbol: afterSymbol,
    limit,
    strategy_count: specs.length,
    candidate_count: candidates.length,
    decision_rows: rows.length,
    persisted_rows: persisted,
    has_more: hasMore,
    next_cursor_symbol: nextCursorSymbol,
    preview: rows.slice(0, 20),
  }
}

export const STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT = 50

export type StrategyDecisionGridRepairScope = 'full_grid' | 'mismatched_symbols'

export type StrategyDecisionGridRepairSymbolFilter =
  | { kind: 'between' }
  | { kind: 'in'; count: number }

export const STRATEGY_DECISION_GRID_REPAIR_PLAN_SQL = `
  SELECT COUNT(*) AS matrix_rows,
         json_group_array(DISTINCT CASE WHEN
           pd.decision_id IS NULL
           OR pd.strategy_status IS NOT pm.strategy_status
           OR pd.alpha_bucket IS NOT pm.alpha_bucket
           OR pd.evaluable IS NOT pm.evaluable
           OR COALESCE(pd.evaluability_status, '') IS NOT COALESCE(pm.evaluability_status, '')
           OR COALESCE(pd.unavailable_reason, '') IS NOT COALESCE(pm.unavailable_reason, '')
           OR pd.matched IS NOT CASE WHEN pm.evaluable=1 AND pm.strategy_hit=1 THEN 1 ELSE 0 END
           OR CASE
             WHEN pm.evaluable=1 AND pm.strategy_hit=1
               THEN pd.match_score IS NULL
                 OR ABS(pd.match_score - MIN(1.0, MAX(0.0, COALESCE(pm.match_strength, 0)))) > 0.000000001
             ELSE pd.match_score IS NOT NULL
           END
           OR pd.reason_code IS NOT CASE
             WHEN pm.evaluable<>1 THEN 'strategy_spec_unavailable:' || COALESCE(pm.unavailable_reason, pm.evaluability_status)
             WHEN pm.strategy_hit=1 THEN 'strategy_spec_matched'
             ELSE 'strategy_spec_no_match'
           END
           OR pd.evaluation_contract_version IS NOT 'strategy-evaluation-v2'
         THEN pm.symbol END) AS mismatched_symbols_json
    FROM strategy_label_matrix_v4 pm
    LEFT JOIN strategy_decision_log pd
      ON pd.date=pm.signal_date AND pd.symbol=pm.symbol
     AND pd.strategy_id=pm.strategy_id AND pd.strategy_version=pm.strategy_version
   WHERE pm.signal_date=? AND pm.producer_run_id=?
`

function strategyDecisionGridRepairSymbolPredicate(
  symbolFilter: StrategyDecisionGridRepairSymbolFilter,
): string {
  if (symbolFilter.kind === 'between') {
    return 'm.symbol BETWEEN ? AND ?'
  }
  if (
    !Number.isInteger(symbolFilter.count)
    || symbolFilter.count <= 0
    || symbolFilter.count > STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT
  ) {
    throw new Error(`strategy_decision_grid_repair_invalid_symbol_count:${symbolFilter.count}`)
  }
  return `m.symbol IN (${Array.from({ length: symbolFilter.count }, () => '?').join(', ')})`
}

export function strategyDecisionGridRepairUpsertSelectSql(
  symbolFilter: StrategyDecisionGridRepairSymbolFilter,
): string {
  const symbolPredicate = strategyDecisionGridRepairSymbolPredicate(symbolFilter)
  return `
      SELECT
        'historical-matrix-projection:' || m.producer_run_id || ':' || m.symbol || ':' || m.strategy_id || ':' || m.strategy_version,
        m.signal_date, m.symbol, r.name, m.strategy_id, m.strategy_version,
        m.strategy_status, m.alpha_bucket, m.evaluable, m.evaluability_status,
        m.unavailable_reason, 'strategy-evaluation-v2',
        CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END,
        CASE WHEN m.evaluable=1 AND m.strategy_hit=1
          THEN MIN(1.0, MAX(0.0, COALESCE(m.match_strength, 0)))
          ELSE NULL END,
        CASE
          WHEN m.evaluable<>1 THEN 'strategy_spec_unavailable:' || COALESCE(m.unavailable_reason, m.evaluability_status)
          WHEN m.strategy_hit=1 THEN 'strategy_spec_matched'
          ELSE 'strategy_spec_no_match'
        END,
        json_object(
          'schema_version', 'strategy-context-historical-matrix-projection-v1',
          'signal_date', m.signal_date,
          'symbol', m.symbol,
          'producer_run_id', m.producer_run_id,
          'reference_contract_version', m.reference_contract_version
        ),
        json_object(
          'schema_version', 'strategy-decision-historical-matrix-projection-v1',
          'source', 'canonical_strategy_label_matrix_v4',
          'producer_run_id', m.producer_run_id,
          'labeler_version', m.labeler_version,
          'strategy_registry_checksum', m.strategy_registry_checksum,
          'reference_contract_version', m.reference_contract_version,
          'no_lookahead', json('true')
        ),
        CURRENT_TIMESTAMP, NULL, NULL
        FROM strategy_label_matrix_v4 m
        JOIN selection_reference_snapshots_v1 r
          ON r.signal_date=m.signal_date AND r.symbol=m.symbol
         AND r.producer_run_id=m.producer_run_id AND r.hard_gate_passed=1
       WHERE m.signal_date=? AND m.producer_run_id=?
         AND ${symbolPredicate}`
}

export function strategyDecisionGridRepairUpsertSql(
  symbolFilter: StrategyDecisionGridRepairSymbolFilter,
): string {
  return `
      INSERT INTO strategy_decision_log (
        decision_id, date, symbol, name, strategy_id, strategy_version,
        strategy_status, alpha_bucket, evaluable, evaluability_status,
        unavailable_reason, evaluation_contract_version,
        matched, match_score, reason_code, context_json, evidence_json, created_at,
        context_id, evidence_artifact_id
      )
      ${strategyDecisionGridRepairUpsertSelectSql(symbolFilter)}
      ON CONFLICT(date, symbol, strategy_id, strategy_version) DO UPDATE SET
        decision_id=excluded.decision_id,
        name=excluded.name,
        strategy_status=excluded.strategy_status,
        alpha_bucket=excluded.alpha_bucket,
        evaluable=excluded.evaluable,
        evaluability_status=excluded.evaluability_status,
        unavailable_reason=excluded.unavailable_reason,
        evaluation_contract_version=excluded.evaluation_contract_version,
        matched=excluded.matched,
        match_score=excluded.match_score,
        reason_code=excluded.reason_code,
        context_json=excluded.context_json,
        evidence_json=excluded.evidence_json,
        created_at=excluded.created_at,
        context_id=NULL,
        evidence_artifact_id=NULL
      WHERE NOT (
        strategy_decision_log.decision_id IS excluded.decision_id
        AND strategy_decision_log.name IS excluded.name
        AND strategy_decision_log.strategy_status IS excluded.strategy_status
        AND strategy_decision_log.alpha_bucket IS excluded.alpha_bucket
        AND strategy_decision_log.evaluable IS excluded.evaluable
        AND strategy_decision_log.evaluability_status IS excluded.evaluability_status
        AND strategy_decision_log.unavailable_reason IS excluded.unavailable_reason
        AND strategy_decision_log.evaluation_contract_version IS excluded.evaluation_contract_version
        AND strategy_decision_log.matched IS excluded.matched
        AND strategy_decision_log.match_score IS excluded.match_score
        AND strategy_decision_log.reason_code IS excluded.reason_code
        AND strategy_decision_log.context_json IS excluded.context_json
        AND strategy_decision_log.evidence_json IS excluded.evidence_json
        AND strategy_decision_log.context_id IS excluded.context_id
        AND strategy_decision_log.evidence_artifact_id IS excluded.evidence_artifact_id
      )
    `
}

export type CanonicalStrategyDecisionGridParity = {
  expectedRows: number
  matrixRows: number
  decisionRows: number
  matrixEvaluableRows: number
  decisionEvaluableRows: number
  mismatchRows: number
  releasedBeforeHotFloor?: true
}

async function countCanonicalHardGateDecisionRows(
  db: D1Database,
  options: {
    date: string
    canonicalProducerRunId: string
  },
): Promise<number> {
  const row = await db.prepare(`
    SELECT COUNT(*) count
      FROM strategy_decision_log d
     WHERE d.date=?
       AND EXISTS (
         SELECT 1 FROM selection_reference_snapshots_v1 r
          WHERE r.signal_date=d.date AND r.symbol=d.symbol
            AND r.producer_run_id=? AND r.hard_gate_passed=1
       )
  `).bind(options.date, options.canonicalProducerRunId).first<{ count: number | string }>()
  return Number(row?.count ?? 0)
}

export async function repairHistoricalStrategyDecisionGrid(
  db: D1Database,
  options: {
    date: string
    canonicalProducerRunId: string
    scope?: StrategyDecisionGridRepairScope
  },
): Promise<{
  date: string
  candidateRows: number
  strategyRows: number
  expectedRows: number
  decisionRowsBefore: number
  decisionRowsAfter: number
  persistedRows: number
  repairScope: StrategyDecisionGridRepairScope
  repairedSymbols: number
  parity: CanonicalStrategyDecisionGridParity
  releasedBeforeHotFloor?: true
}> {
  const requestedScope: StrategyDecisionGridRepairScope = options.scope ?? 'full_grid'
  // L-3a: a released date (below the 45-day floor) is not rebuilt; its rows live only in R2.
  if (decisionLogDateReleased(options.date, await loadReleasedDateFloor(db, DECISION_LOG_FLOOR_DATASET))) {
    return { date: options.date, candidateRows: 0, strategyRows: 0, expectedRows: 0,
      decisionRowsBefore: 0, decisionRowsAfter: 0, persistedRows: 0,
      repairScope: requestedScope, repairedSymbols: 0,
      parity: { expectedRows: 0, matrixRows: 0, decisionRows: 0, matrixEvaluableRows: 0,
        decisionEvaluableRows: 0, mismatchRows: 0, releasedBeforeHotFloor: true },
      releasedBeforeHotFloor: true }
  }
  const source = await db.prepare(`
    SELECT reference_candidate_count, strategy_count, expected_cell_count
      FROM strategy_label_matrix_runs_v4
     WHERE signal_date=? AND producer_run_id=? AND status='ready'
     LIMIT 1
  `).bind(options.date, options.canonicalProducerRunId).first<{
    reference_candidate_count: number | string
    strategy_count: number | string
    expected_cell_count: number | string
  }>()
  const candidateRows = Number(source?.reference_candidate_count ?? 0)
  const strategyRows = Number(source?.strategy_count ?? 0)
  const expectedRows = Number(source?.expected_cell_count ?? 0)
  if (
    candidateRows <= 0
    || strategyRows <= 0
    || expectedRows !== candidateRows * strategyRows
  ) {
    throw new Error(`historical_strategy_decision_source_grid_invalid:${options.date}`)
  }
  const decisionRowsBefore = await countCanonicalHardGateDecisionRows(db, options)
  if (decisionRowsBefore > expectedRows) {
    throw new Error(
      `historical_strategy_decision_grid_overflow:${options.date}:${decisionRowsBefore}/${expectedRows}`,
    )
  }
  const planRow = await db.prepare(STRATEGY_DECISION_GRID_REPAIR_PLAN_SQL)
    .bind(options.date, options.canonicalProducerRunId)
    .first<{
      matrix_rows: number | string
      mismatched_symbols_json: string | null
    }>()
  const matrixRows = Number(planRow?.matrix_rows ?? 0)
  if (matrixRows !== expectedRows) {
    throw new Error(
      `historical_strategy_decision_grid_incomplete:${options.date}:matrix=${matrixRows}/${expectedRows}`,
    )
  }
  const rawMismatched = planRow?.mismatched_symbols_json ? JSON.parse(planRow.mismatched_symbols_json) : []
  const mismatchedSymbols = Array.isArray(rawMismatched)
    ? Array.from(
      new Set(
        rawMismatched
          .filter((symbol): symbol is string | number => symbol !== null && symbol !== undefined && String(symbol).length > 0)
          .map((symbol) => String(symbol)),
      ),
    ).sort((left, right) => (left < right ? -1 : left > right ? 1 : 0))
    : []
  let repairScope: StrategyDecisionGridRepairScope = requestedScope
  if (repairScope === 'mismatched_symbols' && mismatchedSymbols.length === 0) {
    console.warn('[StrategyGridRepair] mismatched scope empty; falling back to full grid', options.date)
    repairScope = 'full_grid'
  }
  let symbols: string[]
  if (repairScope === 'mismatched_symbols') {
    symbols = mismatchedSymbols
  } else {
    const symbolRow = await db.prepare(`
      SELECT json_group_array(symbol) AS symbols_json
        FROM selection_reference_snapshots_v1
       WHERE signal_date=? AND producer_run_id=? AND hard_gate_passed=1
    `).bind(options.date, options.canonicalProducerRunId).first<{ symbols_json: string | null }>()
    const rawSymbols = symbolRow?.symbols_json ? JSON.parse(symbolRow.symbols_json) : []
    symbols = Array.isArray(rawSymbols)
      ? rawSymbols.map((symbol) => String(symbol)).sort((left, right) => (left < right ? -1 : left > right ? 1 : 0))
      : []
  }
  // An identical retry must not rewrite the full grid and every index. Compare
  // all persisted payload/lineage fields; created_at changes only with the row.
  // Bounded per-segment PG tx (STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT symbols/tx, <= 5s lock_timeout).
  const gridRepairLock = advisoryLock('learning', `learning:strategy_decision_grid_repair:${options.date}`)
  let persistedRows = 0
  for (let offset = 0; offset < symbols.length; offset += STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT) {
    const segment = symbols.slice(offset, offset + STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT)
    const projection = await withDomainTransaction(db, 'learning', [gridRepairLock], () => (
      repairScope === 'mismatched_symbols'
        ? markRowImageStatement(
          db.prepare(
            strategyDecisionGridRepairUpsertSql({ kind: 'in', count: segment.length }),
          ).bind(options.date, options.canonicalProducerRunId, ...segment),
          {
            op: 'insert',
            table: 'strategy_decision_log',
            pk: ['decision_id'],
            conflictKeys: ['date', 'symbol', 'strategy_id', 'strategy_version'],
            columns: [
              'decision_id', 'date', 'symbol', 'name', 'strategy_id', 'strategy_version',
              'strategy_status', 'alpha_bucket', 'matched', 'match_score', 'reason_code',
              'context_json', 'evidence_json', 'created_at', 'context_id', 'evidence_artifact_id',
              'evaluable', 'unavailable_reason', 'evaluation_contract_version', 'evaluability_status',
            ],
          },
        ).run()
        : markRowImageStatement(
          db.prepare(
            strategyDecisionGridRepairUpsertSql({ kind: 'between' }),
          ).bind(options.date, options.canonicalProducerRunId, segment[0], segment[segment.length - 1]),
          {
            op: 'insert',
            table: 'strategy_decision_log',
            pk: ['decision_id'],
            conflictKeys: ['date', 'symbol', 'strategy_id', 'strategy_version'],
            columns: [
              'decision_id', 'date', 'symbol', 'name', 'strategy_id', 'strategy_version',
              'strategy_status', 'alpha_bucket', 'matched', 'match_score', 'reason_code',
              'context_json', 'evidence_json', 'created_at', 'context_id', 'evidence_artifact_id',
              'evaluable', 'unavailable_reason', 'evaluation_contract_version', 'evaluability_status',
            ],
          },
        ).run()
    ))
    persistedRows += Number(projection?.meta?.changes ?? 0)
  }
  const decisionRowsAfter = await countCanonicalHardGateDecisionRows(db, options)
  if (decisionRowsAfter !== expectedRows) {
    throw new Error(
      `historical_strategy_decision_grid_incomplete:${options.date}:${decisionRowsAfter}/${expectedRows}`,
    )
  }
  const parity = await assertCanonicalStrategyDecisionGridParity(db, options)
  return {
    date: options.date,
    candidateRows,
    strategyRows,
    expectedRows,
    decisionRowsBefore,
    decisionRowsAfter,
    persistedRows,
    repairScope,
    repairedSymbols: symbols.length,
    parity,
  }
}

export async function verifyOrRepairCanonicalStrategyDecisionGrid(
  db: D1Database,
  options: {
    date: string
    canonicalProducerRunId: string
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
    pacer?: LearningReadPacer
  },
): Promise<{
  repaired: boolean
  parity: CanonicalStrategyDecisionGridParity
  repair?: Awaited<ReturnType<typeof repairHistoricalStrategyDecisionGrid>>
}> {
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'decision_grid_verify_or_repair',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  const pacedDb = createPacedLearningD1(db, pacer)
  let completed = false
  try {
    try {
      const parity = await assertCanonicalStrategyDecisionGridParity(pacedDb, options)
      const decisionRows = await countCanonicalHardGateDecisionRows(pacedDb, options)
      if (decisionRows > parity.expectedRows) {
        throw new Error(
          `historical_strategy_decision_grid_overflow:${options.date}:${decisionRows}/${parity.expectedRows}`,
        )
      }
      completed = true
      return {
        repaired: false,
        parity,
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (!message.startsWith('strategy_decision_canonical_parity_failed:')) {
        throw error
      }
      const repair = await repairHistoricalStrategyDecisionGrid(pacedDb, {
        ...options,
        scope: 'mismatched_symbols',
      })
      completed = true
      return {
        repaired: true,
        parity: repair.parity,
        repair,
      }
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

export async function assertCanonicalStrategyDecisionGridParity(
  db: D1Database,
  options: { date: string; canonicalProducerRunId: string },
): Promise<CanonicalStrategyDecisionGridParity> {
  // L-3a: matrix cells outlive the decision rows of a released date; the LEFT JOIN would count
  // every cell as a mismatch. Nothing is compared (and nothing thrown) below the floor.
  if (decisionLogDateReleased(options.date, await loadReleasedDateFloor(db, DECISION_LOG_FLOOR_DATASET))) {
    return { expectedRows: 0, matrixRows: 0, decisionRows: 0, matrixEvaluableRows: 0,
      decisionEvaluableRows: 0, mismatchRows: 0, releasedBeforeHotFloor: true }
  }
  const source = await db.prepare(`
    SELECT expected_cell_count
      FROM strategy_label_matrix_runs_v4
     WHERE signal_date=? AND producer_run_id=? AND status='ready'
     LIMIT 1
  `).bind(options.date, options.canonicalProducerRunId)
    .first<{ expected_cell_count: number | string }>()
  const expectedRows = Number(source?.expected_cell_count ?? 0)
  if (expectedRows <= 0) {
    throw new Error(`strategy_decision_canonical_matrix_not_ready:${options.date}`)
  }
  const parity = await db.prepare(`
    SELECT COUNT(*) matrix_rows,
           SUM(CASE WHEN m.evaluable=1 THEN 1 ELSE 0 END) matrix_evaluable_rows,
           SUM(CASE WHEN d.decision_id IS NOT NULL THEN 1 ELSE 0 END) decision_rows,
           SUM(CASE WHEN d.evaluable=1 THEN 1 ELSE 0 END) decision_evaluable_rows,
           SUM(CASE WHEN
             d.decision_id IS NULL
             OR d.strategy_status<>m.strategy_status
             OR d.alpha_bucket<>m.alpha_bucket
             OR d.evaluable<>m.evaluable
             OR COALESCE(d.evaluability_status, '')<>COALESCE(m.evaluability_status, '')
             OR COALESCE(d.unavailable_reason, '')<>COALESCE(m.unavailable_reason, '')
             OR d.matched<>CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END
             OR CASE
               WHEN m.evaluable=1 AND m.strategy_hit=1
                 THEN d.match_score IS NULL
                   OR ABS(d.match_score - MIN(1.0, MAX(0.0, COALESCE(m.match_strength, 0)))) > 0.000000001
               ELSE d.match_score IS NOT NULL
             END
             OR d.reason_code<>CASE
               WHEN m.evaluable<>1 THEN 'strategy_spec_unavailable:' || COALESCE(m.unavailable_reason, m.evaluability_status)
               WHEN m.strategy_hit=1 THEN 'strategy_spec_matched'
               ELSE 'strategy_spec_no_match'
             END
             OR d.evaluation_contract_version<>'strategy-evaluation-v2'
           THEN 1 ELSE 0 END) mismatch_rows
      FROM strategy_label_matrix_v4 m
      LEFT JOIN strategy_decision_log d
        ON d.date=m.signal_date AND d.symbol=m.symbol
       AND d.strategy_id=m.strategy_id AND d.strategy_version=m.strategy_version
     WHERE m.signal_date=? AND m.producer_run_id=?
  `).bind(options.date, options.canonicalProducerRunId).first<{
    matrix_rows: number | string
    matrix_evaluable_rows: number | string
    decision_rows: number | string
    decision_evaluable_rows: number | string
    mismatch_rows: number | string
  }>()
  const report = {
    expectedRows,
    matrixRows: Number(parity?.matrix_rows ?? 0),
    decisionRows: Number(parity?.decision_rows ?? 0),
    matrixEvaluableRows: Number(parity?.matrix_evaluable_rows ?? 0),
    decisionEvaluableRows: Number(parity?.decision_evaluable_rows ?? 0),
    mismatchRows: Number(parity?.mismatch_rows ?? 0),
  }
  if (
    report.matrixRows !== report.expectedRows
    || report.decisionRows !== report.expectedRows
    || report.matrixEvaluableRows !== report.decisionEvaluableRows
    || report.mismatchRows !== 0
  ) {
    throw new Error(
      `strategy_decision_canonical_parity_failed:${options.date}`
      + `:rows=${report.decisionRows}/${report.matrixRows}/${report.expectedRows}`
      + `:evaluable=${report.decisionEvaluableRows}/${report.matrixEvaluableRows}`
      + `:mismatch=${report.mismatchRows}`,
    )
  }
  return report
}

export async function loadStrategyDecisionEvidenceHealth(
  db: D1Database,
  requestedDate: string,
): Promise<StrategyDecisionEvidenceHealth> {
  const latest = await db.prepare(`
    SELECT mr.producer_run_id, mr.signal_date, mr.expected_cell_count
      FROM strategy_label_matrix_runs_v4 mr
     WHERE mr.status='ready' AND mr.signal_date<=?
     ORDER BY mr.signal_date DESC, mr.updated_at DESC
     LIMIT 1
  `).bind(requestedDate).first<{
    producer_run_id: string
    signal_date: string
    expected_cell_count: number | string
  }>()
  if (!latest) {
    return {
      requested_date: requestedDate,
      requested_date_status: 'pending',
      latest_record_date: null,
      latest_valid_date: null,
      latest_record_status: 'missing',
      canonical_producer_run_id: null,
      expected_rows: 0,
      matrix_rows: 0,
      decision_rows: 0,
      matrix_evaluable_rows: 0,
      decision_evaluable_rows: 0,
      mismatch_rows: 0,
      reason: 'canonical_strategy_matrix_missing',
    }
  }
  const expectedRows = Number(latest.expected_cell_count ?? 0)
  try {
    const parity = await assertCanonicalStrategyDecisionGridParity(db, {
      date: latest.signal_date,
      canonicalProducerRunId: latest.producer_run_id,
    })
    return {
      requested_date: requestedDate,
      requested_date_status: latest.signal_date === requestedDate ? 'ready' : 'pending',
      latest_record_date: latest.signal_date,
      latest_valid_date: latest.signal_date,
      latest_record_status: 'valid',
      canonical_producer_run_id: latest.producer_run_id,
      expected_rows: parity.expectedRows,
      matrix_rows: parity.matrixRows,
      decision_rows: parity.decisionRows,
      matrix_evaluable_rows: parity.matrixEvaluableRows,
      decision_evaluable_rows: parity.decisionEvaluableRows,
      mismatch_rows: parity.mismatchRows,
      reason: 'canonical_matrix_log_parity_verified',
    }
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : String(cause)
    const values = message.match(/rows=(\d+)\/(\d+)\/(\d+):evaluable=(\d+)\/(\d+):mismatch=(\d+)/)
    return {
      requested_date: requestedDate,
      requested_date_status: latest.signal_date === requestedDate ? 'ready' : 'pending',
      latest_record_date: latest.signal_date,
      latest_valid_date: null,
      latest_record_status: 'invalid',
      canonical_producer_run_id: latest.producer_run_id,
      expected_rows: values ? Number(values[3]) : expectedRows,
      matrix_rows: values ? Number(values[2]) : 0,
      decision_rows: values ? Number(values[1]) : 0,
      matrix_evaluable_rows: values ? Number(values[5]) : 0,
      decision_evaluable_rows: values ? Number(values[4]) : 0,
      mismatch_rows: values ? Number(values[6]) : 0,
      reason: message,
    }
  }
}

export async function refreshStrategyRewardLedger(
  db: D1Database,
  options: {
    startDate?: string
    endDate?: string
    limit?: number
    dryRun?: boolean
    canonicalRunIds?: Record<string, string>
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
  } = {},
): Promise<{
  success: boolean
  mode: 'dry_run' | 'persisted'
  source_rows: number
  ledger_rows: StrategyRewardLedgerRow[]
  persisted_rows: number
  daily_decision_rows: number
  daily_reward_rows: number
  head_rows: number
  stale_rows_retired: number
  stale_daily_rewards_cleared: number
  refresh_run_id: string | null
}> {
  await ensureStrategyLearningTables(db)
  const dryRun = options.dryRun !== false
  const sharedState = options.pacing?.sharedState ?? createLearningReadPacingSharedState()
  const sourceRows = await listStrategyRewardSourceRows(db, {
    ...options,
    pacing: { ...options.pacing, sharedState },
  })
  const ledgerRows = buildStrategyRewardLedgerRows(sourceRows)
  const refreshRunId = dryRun
    ? null
    : `strategy-reward-v4-${options.endDate ?? 'latest'}-${Date.now().toString(36)}`
  const dailyProjectionStart = options.startDate
    ?? (options.endDate ? isoDateMinusCalendarDays(options.endDate, STRATEGY_DAILY_RECONCILIATION_CALENDAR_DAYS) : null)
  const dailyStatsRows = buildStrategyRewardDailyStatsRows(sourceRows, { refreshRunId })
    .filter((row) => dailyProjectionStart == null || row.date >= dailyProjectionStart)
  if (dryRun) {
    return {
      success: true,
      mode: 'dry_run',
      source_rows: sourceRows.length,
      ledger_rows: ledgerRows,
      persisted_rows: 0,
      daily_decision_rows: 0,
      daily_reward_rows: 0,
      head_rows: 0,
      stale_rows_retired: 0,
      stale_daily_rewards_cleared: 0,
      refresh_run_id: refreshRunId,
    }
  }
  await options.assertLease?.()
  const writePacer = createLearningReadPacer({
    ...options.pacing,
    stage: 'reward_ledger_writes',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
    sharedState,
  })
  const writeDb = createPacedLearningD1(db, writePacer)
  let writesCompleted = false
  try {
    const dailyDecisionRows = options.endDate
      ? await materializeStrategyDecisionDailyStats(writeDb, options.endDate, {
          canonicalProducerRunId: options.canonicalRunIds?.[options.endDate],
          skipEnsure: true,
        })
      : 0
    const persisted = await persistStrategyRewardLedgerRows(writeDb, ledgerRows, refreshRunId, { skipEnsure: true })
    const dailyRewardRows = await persistStrategyRewardDailyStatsRows(writeDb, dailyStatsRows)
    let staleRowsRetired = 0
    let staleDailyRewardsCleared = 0
    const fullLedgerRefreshComplete = shouldRetireStaleStrategyRewardRows({
      dryRun,
      hasStartDate: Boolean(options.startDate),
      refreshRunId,
      ledgerRows: ledgerRows.length,
      persistedRows: persisted,
    })
    if (fullLedgerRefreshComplete) {
      const retired = await writeDb.prepare(`
        DELETE FROM strategy_reward_ledger
         WHERE (refresh_run_id IS NULL OR refresh_run_id <> ?)
           AND (? IS NULL OR date_end IS NULL OR date(date_end) <= date(?))
      `).bind(refreshRunId, options.endDate ?? null, options.endDate ?? null).run()
      staleRowsRetired = Number(retired.meta?.changes ?? 0)
    }
    const dailyRefreshComplete = dailyStatsRows.length > 0
      && dailyRewardRows === dailyStatsRows.length
    if (dailyRefreshComplete) {
      const cleared = await writeDb.prepare(`
        UPDATE strategy_learning_daily_stats
           SET reward_samples=0,
               reward_hits=0,
               reward_sum=0,
               date_portfolio_return=NULL,
               reward_refresh_run_id=?,
               updated_at=CURRENT_TIMESTAMP
         WHERE (reward_refresh_run_id IS NULL OR reward_refresh_run_id <> ?)
           AND reward_samples > 0
           AND (? IS NULL OR date(date) >= date(?))
           AND (? IS NULL OR date(date) <= date(?))
      `).bind(
        refreshRunId,
        refreshRunId,
        dailyProjectionStart,
        dailyProjectionStart,
        options.endDate ?? null,
        options.endDate ?? null,
      ).run()
      staleDailyRewardsCleared = Number(cleared.meta?.changes ?? 0)
    }
    const headRows = await refreshStrategyLearningHeads(writeDb, { skipEnsure: true })
    writesCompleted = true
    return {
      success: true,
      mode: 'persisted',
      source_rows: sourceRows.length,
      ledger_rows: ledgerRows,
      persisted_rows: persisted,
      daily_decision_rows: dailyDecisionRows,
      daily_reward_rows: dailyRewardRows,
      head_rows: headRows,
      stale_rows_retired: staleRowsRetired,
      stale_daily_rewards_cleared: staleDailyRewardsCleared,
      refresh_run_id: refreshRunId,
    }
  } finally {
    writePacer.finish(writesCompleted ? 'ok' : 'error')
  }
}
export function shouldRetireStaleStrategyRewardRows(input: {
  dryRun: boolean
  hasStartDate: boolean
  refreshRunId: string | null
  ledgerRows: number
  persistedRows: number
}): boolean {
  return !input.dryRun
    && !input.hasStartDate
    && Boolean(input.refreshRunId)
    && input.ledgerRows > 0
    && input.persistedRows === input.ledgerRows
}

function gateEvidenceFromSpec(spec: StrategyLearningSummary['specs'][number]): StrategyPromotionGateRow['evidence'] {
  return {
    decisions: spec.learning.rolling_evaluable_decisions,
    total_decisions: spec.learning.rolling_decisions,
    evaluable_decisions: spec.learning.rolling_evaluable_decisions,
    unavailable_decisions: spec.learning.rolling_unavailable_decisions,
    matched: spec.learning.rolling_matched,
    match_rate: spec.learning.rolling_match_rate,
    samples: spec.learning.rolling_samples,
    hit_rate: spec.learning.rolling_hit_rate,
    avg_return_pct: spec.learning.rolling_avg_return_pct,
    max_drawdown_pct: spec.learning.rolling_max_drawdown_pct,
    mature_dates: spec.learning.rolling_reward_dates,
    date_return_lcb90: spec.learning.rolling_date_return_lcb90,
    lifetime_decisions: spec.learning.decisions,
  }
}

export function evaluateStrategyPromotionGate(summary: StrategyLearningSummary): StrategyPromotionGateRow[] {
  const navOwner = summary.replacement_gate.replacement_owner === 'original_paired_daily_nav'
  const ownerUnavailable = summary.replacement_gate.replacement_owner === 'unavailable'
  return summary.specs.map((spec) => {
    const lifecycleStatus = canonicalStrategyLifecycleStatus(spec.status)
    const evidence = gateEvidenceFromSpec(spec)
    const missing: string[] = []
    if (evidence.decisions < PROMOTION_MIN_DECISIONS) missing.push(`decisions_lt_${PROMOTION_MIN_DECISIONS}`)
    if (evidence.samples < PROMOTION_MIN_SAMPLES) missing.push(`samples_lt_${PROMOTION_MIN_SAMPLES}`)
    if (evidence.mature_dates < PROMOTION_MIN_MATURE_DATES) {
      missing.push(`mature_dates_lt_${PROMOTION_MIN_MATURE_DATES}`)
    }
    const activeMonitor = lifecycleStatus === 'active'
    const activeEvidenceReady = strategyWeightEvidenceReady(evidence.samples, evidence.mature_dates)
    const activeRetentionMissing = activeMonitor
      ? [
        evidence.samples < PROMOTION_MIN_SAMPLES ? `samples_lt_${PROMOTION_MIN_SAMPLES}` : null,
        evidence.mature_dates < PROMOTION_MIN_MATURE_DATES ? `mature_dates_lt_${PROMOTION_MIN_MATURE_DATES}` : null,
      ].filter((reason): reason is string => reason != null)
      : []
    const candidateReplacementDecisions = summary.replacement_gate.decisions.filter((decision) =>
      decision.candidate_strategy_id === spec.id
      && decision.candidate_strategy_version === spec.version)
    const acceptedReplacement = candidateReplacementDecisions.find((decision) =>
      decision.status === 'accepted' && decision.promotion_allowed)
    const activationDecision = acceptedReplacement
      ?? candidateReplacementDecisions.find((decision) => decision.status === 'accepted')
      ?? candidateReplacementDecisions.find((decision) => decision.status === 'proposed')
      ?? candidateReplacementDecisions.find((decision) => decision.status === 'rejected')
    const candidatePrefilter = summary.replacement_gate.candidate_prefilters.find((prefilter) =>
      prefilter.strategy_id === spec.id && prefilter.strategy_version === spec.version)
    const activationRequired = lifecycleStatus === 'candidate'
      && candidatePrefilter?.evidence_status !== 'not_applicable'
    const activationStatus: StrategyPromotionGateRow['activation_gate']['status'] = !activationRequired
      ? 'not_applicable'
      : navOwner ? 'nav_review'
      : ownerUnavailable ? 'evidence_pending'
      : activationDecision
        ? activationDecision.status
        : summary.replacement_gate.evidence_status !== 'ready'
          ? 'evidence_pending'
          : candidatePrefilter?.evidence_status !== 'ready'
            ? 'evidence_pending'
            : candidatePrefilter.production_eligible === false
              ? 'prefilter_failed'
              : candidatePrefilter.production_eligible === true
                ? 'not_evaluated'
                : 'evidence_pending'
    if (activationRequired && navOwner) {
      // Legacy reward/prefilter metrics are not a second NAV efficacy veto.
      missing.length = 0
    } else if (activationRequired && ownerUnavailable) {
      missing.push('replacement_owner_unavailable')
    } else if (activationRequired && !acceptedReplacement) {
      missing.push(activationStatus === 'evidence_pending'
        ? 'atomic_replacement_v7_evidence_pending'
        : activationStatus === 'prefilter_failed'
          ? 'atomic_replacement_v7_prefilter_failed'
          : activationStatus === 'not_evaluated'
            ? 'atomic_replacement_v7_no_pair'
            : 'atomic_replacement_v7_not_accepted')
    }
    const allocationEligible = activeMonitor && activeEvidenceReady
    const ready = activationRequired && missing.length === 0 && !navOwner && !ownerUnavailable
    const currentStage = stageForStrategyStatus(lifecycleStatus)
    const recommendedNextStatus = activeMonitor
      ? 'active'
      : ready
        ? 'active'
        : 'candidate'
    const recommendedStage = activeMonitor
      ? 'active'
      : ready
        ? 'active'
        : 'candidate_evidence'

    return {
      strategy_id: spec.id,
      strategy_version: spec.version,
      strategy_status: lifecycleStatus,
      alpha_bucket: spec.alphaBucket,
      current_stage: currentStage,
      recommended_stage: recommendedStage,
      decision: activeMonitor ? 'active_monitor' : ready ? 'candidate_ready' : 'not_ready',
      recommended_next_status: recommendedNextStatus,
      requires_wei_approval: false,
      l3_requires_wei_approval: false,
      production_effect: false,
      allocation_eligible: allocationEligible,
      gate_policy: navOwner ? 'original_paired_daily_nav' : 'candidate_evidence_then_atomic_replacement_v7',
      gate_role: activeMonitor
        ? 'incumbent_monitoring'
        : activationRequired
          ? 'atomic_replacement_to_active'
          : 'non_selection_owner_monitoring',
      hard_gate_metrics: activeMonitor
        ? ['reward_samples', 'mature_dates']
        : navOwner ? ['original_paired_daily_nav'] : ['evaluable_decisions', 'reward_samples', 'mature_dates', 'atomic_replacement_v7'],
      diagnostic_only_metrics: ['match_rate', 'hit_rate', 'avg_cost_net_alpha', 'max_drawdown', 'date_return_lcb90'],
      activation_gate: {
        policy_version: navOwner ? navReviewPolicy.revision : STRATEGY_REPLACEMENT_POLICY_V7.policy_version,
        required: activationRequired,
        status: activationStatus,
        decision_id: activationRequired && !navOwner && !ownerUnavailable ? activationDecision?.decision_id ?? null : null,
        run_id: activationRequired && !navOwner && !ownerUnavailable ? activationDecision?.run_id ?? null : null,
        applicability_reason: candidatePrefilter?.applicability_reason ?? null,
      },
      missing_evidence: activeMonitor ? activeRetentionMissing : missing,
      thresholds: STRATEGY_PROMOTION_THRESHOLDS,
      evidence,
    }
  })
}

export function buildStrategyAdaptivePolicyState(
  summary: StrategyLearningSummary,
  options: { nowIso?: string } = {},
): StrategyAdaptivePolicyState {
  const nowIso = options.nowIso ?? new Date().toISOString()
  const gates = summary.promotion_gate.length ? summary.promotion_gate : evaluateStrategyPromotionGate(summary)
  const gateById = new Map(gates.map((gate) => [`${gate.strategy_id}|${gate.strategy_version}`, gate]))
  const strategyWeights = buildStrategyReadinessWeights(summary.specs.map(spec => ({
    id: spec.id, version: spec.version, status: spec.status,
    samples: spec.learning.rolling_samples, matureDates: spec.learning.rolling_reward_dates,
  })), gates)
  const thresholdDeltas: Record<string, StrategyAdaptiveThresholdDelta> = {}
  const lifecycleRecommendations: Record<string, StrategyAdaptiveLifecycleRecommendation> = {}
  for (const spec of summary.specs.filter((row) => row.status !== 'retired')) {
    const lifecycleStatus = canonicalStrategyLifecycleStatus(spec.status)
    const gate = gateById.get(`${spec.id}|${spec.version}`)
    const weight = strategyWeights[spec.id]
    // Thresholds define the label and therefore stay owned by the immutable,
    // versioned Strategy Spec. Performance evidence only changes contribution.
    const decision = gate?.decision ?? 'not_ready'
    const recommendedStatus = decision === 'candidate_ready'
      ? 'active'
      : decision === 'active_cooldown'
        ? 'candidate'
        : lifecycleStatus === 'active'
          ? 'active'
          : 'candidate'
    lifecycleRecommendations[spec.id] = {
      current_status: lifecycleStatus,
      recommended_status: recommendedStatus,
      decision,
      production_weight: weight,
      automatic_effect: 'weight_only',
      reasons: gate?.missing_evidence ?? ['promotion_gate_missing'],
    }
  }

  return {
    policy_id: STRATEGY_POLICY_ID,
    version: STRATEGY_ADAPTIVE_POLICY_VERSION,
    status: 'active',
    strategy_weights: strategyWeights,
    threshold_deltas: thresholdDeltas,
    lifecycle_recommendations: lifecycleRecommendations,
    evidence: {
      version: STRATEGY_LEARNING_VERSION,
      date: summary.date,
      source: 'strategy_reward_ledger',
      production_effect: true,
      requires_approval_to_activate: false,
      threshold_owner: 'versioned_strategy_spec',
      pit_rule: 'knowledge_cutoff_lt_signal_date',
      weight_semantics: 'relative_pending_buy_gate_share_not_capital_allocation',
      selection_participation_semantics: 'all_non_retired_strategies_single_evaluation_stream',
      eligible_strategy_count: Object.values(strategyWeights).filter((weight) => weight > 0).length,
      missing_evidence: Object.fromEntries(gates.map((gate) => [gate.strategy_id, gate.missing_evidence])),
    },
    updated_at: nowIso,
  }
}

export async function persistStrategyPolicyState(
  db: D1Database,
  state: StrategyAdaptivePolicyState,
  options: { skipEnsure?: boolean } = {},
): Promise<number> {
  if (!options.skipEnsure) await ensureStrategyLearningTables(db)
  const stateHash = await sha256Text(safeJson({
    policy_id: state.policy_id,
    version: state.version,
    status: state.status,
    knowledge_cutoff_date: state.evidence.date,
    strategy_weights: state.strategy_weights,
    threshold_deltas: state.threshold_deltas,
    lifecycle_recommendations: state.lifecycle_recommendations,
    evidence: state.evidence,
  }))
  const currentStatement = markRowImageStatement(db.prepare(`
    INSERT INTO strategy_policy_state (
      policy_id, version, status, strategy_weights_json, threshold_deltas_json, evidence_json, updated_at
    )
    VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(policy_id) DO UPDATE SET
      version=excluded.version,
      status=excluded.status,
      strategy_weights_json=excluded.strategy_weights_json,
      threshold_deltas_json=excluded.threshold_deltas_json,
      evidence_json=excluded.evidence_json,
      updated_at=excluded.updated_at
    WHERE COALESCE(json_extract(strategy_policy_state.evidence_json, '$.date'), '')
      <= json_extract(excluded.evidence_json, '$.date')
  `).bind(
    state.policy_id,
    state.version,
    state.status,
    safeJson(state.strategy_weights),
    safeJson(state.threshold_deltas),
    safeJson({ ...state.evidence, lifecycle_recommendations: state.lifecycle_recommendations }),
    state.updated_at,
  ), {
    op: 'insert',
    table: 'strategy_policy_state',
    pk: ['policy_id'],
    columns: ['policy_id', 'version', 'status', 'strategy_weights_json', 'threshold_deltas_json', 'evidence_json', 'updated_at'],
  })
  const historyStatement = db.prepare(`
    INSERT INTO strategy_adaptive_policy_history_v2 (
      policy_id, version, status, knowledge_cutoff_date,
      strategy_weights_json, threshold_deltas_json, lifecycle_recommendations_json,
      evidence_json, state_hash, created_at
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(policy_id, knowledge_cutoff_date, state_hash) DO NOTHING
  `).bind(
    state.policy_id,
    state.version,
    state.status,
    state.evidence.date,
    safeJson(state.strategy_weights),
    safeJson(state.threshold_deltas),
    safeJson(state.lifecycle_recommendations),
    safeJson(state.evidence),
    stateHash,
    state.updated_at,
  )
  await withDomainTransaction(
    db,
    'learning',
    [advisoryLock('learning', 'learning:nav_adoption')],
    () => db.batch([currentStatement, historyStatement]),
  )
  return 2
}

export async function refreshStrategyAdaptivePolicyState(
  db: D1Database,
  options: {
    date: string
    dryRun?: boolean
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
    pacer?: LearningReadPacer
  } = { date: new Date().toISOString().slice(0, 10) },
): Promise<{
  success: boolean
  mode: 'dry_run' | 'persisted'
  date: string
  policy_state: StrategyAdaptivePolicyState
  promotion_gate: StrategyPromotionGateRow[]
  persisted_rows: number
}> {
  await ensureStrategyLearningTables(db)
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'adaptive_policy',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  const pacedDb = createPacedLearningD1(db, pacer)
  let completed = false
  try {
    const summary = await buildStrategyLearningSummary(pacedDb, options.date)
    const policyState = buildStrategyAdaptivePolicyState(summary)
    const dryRun = options.dryRun !== false
    if (!dryRun) await options.assertLease?.()
    const persisted = dryRun ? 0 : await persistStrategyPolicyState(pacedDb, policyState, { skipEnsure: true })
    completed = true
    return {
      success: true,
      mode: dryRun ? 'dry_run' : 'persisted',
      date: options.date,
      policy_state: policyState,
      promotion_gate: summary.promotion_gate,
      persisted_rows: persisted,
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}



interface StrategyReplacementCandidatePrefilterPersistenceRow {
  strategy_id: string
  strategy_version: string
  observation_dates: number | string
  candidate_observations: number | string
  marginal_edge_mean: number | string | null
  marginal_edge_lcb90: number | string | null
  absolute_hit_return_mean: number | string | null
  production_eligible: number | string | boolean
  production_weight_raw: number | string
  evidence_json?: string | null
}

export function strategyAtomicV7InapplicabilityReason(
  spec: Pick<StrategySpec, 'ownerType' | 'variantId'>,
): string | null {
  if (String(spec.variantId ?? '').startsWith('s12_')) {
    return 's12_execution_calibration_owner'
  }
  const ownerType = String(spec.ownerType ?? 'strategy')
  return ownerType === 'strategy'
    ? null
    : 'owner_type_' + ownerType + '_not_selection_replacement'
}

export function projectStrategyReplacementCandidatePrefilters(
  rows: StrategyReplacementCandidatePrefilterPersistenceRow[],
  candidateStrategyApplicability: ReadonlyMap<string, string | null>,
): StrategyReplacementCandidatePrefilterSummary[] {
  const rowByStrategyKey = new Map(
    rows
      .filter((row) => candidateStrategyApplicability.has(`${row.strategy_id}|${row.strategy_version}`))
      .map((row) => [`${row.strategy_id}|${row.strategy_version}`, row]),
  )
  return [...candidateStrategyApplicability].map(([strategyKey, applicabilityReason]) => {
    const row = rowByStrategyKey.get(strategyKey)
    const separator = strategyKey.lastIndexOf('|')
    const strategyId = separator >= 0 ? strategyKey.slice(0, separator) : strategyKey
    const strategyVersion = separator >= 0 ? strategyKey.slice(separator + 1) : ''
    if (applicabilityReason) {
      return {
        strategy_id: strategyId,
        strategy_version: strategyVersion,
        evidence_status: 'not_applicable',
        applicability_reason: applicabilityReason,
        observation_dates: null,
        candidate_observations: null,
        marginal_edge_mean: null,
        marginal_edge_lcb90: null,
        absolute_hit_return_mean: null,
        production_eligible: null,
        production_weight_raw: null,
      }
    }
    if (!row) {
      return {
        strategy_id: strategyId,
        strategy_version: strategyVersion,
        evidence_status: 'missing',
        applicability_reason: null,
        observation_dates: null,
        candidate_observations: null,
        marginal_edge_mean: null,
        marginal_edge_lcb90: null,
        absolute_hit_return_mean: null,
        production_eligible: null,
        production_weight_raw: null,
      }
    }
    const observationDates = finiteNumber(row.observation_dates) ?? 0
    const marginalEdgeLcb90 = finiteNumber(row.marginal_edge_lcb90)
    const absoluteHitReturnMean = finiteNumber(row.absolute_hit_return_mean)
    const evidence = parseJson<Record<string, unknown>>(row.evidence_json ?? '{}', {})
    const persistedPrefilterEligible = typeof evidence.candidate_prefilter_eligible === 'boolean'
      ? evidence.candidate_prefilter_eligible
      : null
    const minimumObservationDates = finiteNumber(evidence.min_dates)
      ?? STRATEGY_REPLACEMENT_POLICY_V7.candidate_prefilter_min_observation_dates
    const candidatePrefilterEligible = persistedPrefilterEligible ?? (
      observationDates >= minimumObservationDates
      && marginalEdgeLcb90 != null
      && marginalEdgeLcb90 > 0
      && absoluteHitReturnMean != null
      && absoluteHitReturnMean > 0
    )
    const persistedPrefilterWeight = finiteNumber(evidence.candidate_prefilter_weight_raw)
    const candidatePrefilterWeight = persistedPrefilterWeight
      ?? (candidatePrefilterEligible ? marginalEdgeLcb90 ?? 0 : 0)
    return {
      strategy_id: row.strategy_id,
      strategy_version: row.strategy_version,
      evidence_status: 'ready',
      applicability_reason: null,
      observation_dates: observationDates,
      candidate_observations: finiteNumber(row.candidate_observations) ?? 0,
      marginal_edge_mean: finiteNumber(row.marginal_edge_mean),
      marginal_edge_lcb90: marginalEdgeLcb90,
      absolute_hit_return_mean: absoluteHitReturnMean,
      production_eligible: candidatePrefilterEligible,
      production_weight_raw: candidatePrefilterWeight,
    }
  })
}

interface StrategyReplacementDecisionPersistenceRow {
  decision_id: string
  run_id: string
  as_of_date: string
  family_id: string
  candidate_strategy_id: string
  candidate_strategy_version: string
  replaced_strategy_id: string
  replaced_strategy_version: string
  status: 'proposed' | 'accepted' | 'rejected'
  paired_dates: number
  paired_delta_mean: number | null
  paired_delta_lcb90: number | null
  candidate_absolute_mean: number | null
  candidate_max_drawdown: number | null
  replaced_max_drawdown: number | null
  candidate_turnover: number | null
  replaced_turnover: number | null
  return_correlation: number | null
  evidence_json: string
}

export function projectStrategyReplacementDecisionSummary(
  row: StrategyReplacementDecisionPersistenceRow,
): StrategyReplacementDecisionSummary {
  const evidence = parseJson<Record<string, unknown>>(row.evidence_json, {})
  const scope = evidence.replacement_scope === 'same_family' || evidence.replacement_scope === 'cross_family'
    ? evidence.replacement_scope
    : null
  return {
    decision_id: row.decision_id,
    run_id: row.run_id,
    as_of_date: row.as_of_date,
    candidate_strategy_id: row.candidate_strategy_id,
    candidate_strategy_version: row.candidate_strategy_version,
    replaced_strategy_id: row.replaced_strategy_id,
    replaced_strategy_version: row.replaced_strategy_version,
    candidate_family_id: row.family_id,
    incumbent_family_id: typeof evidence.incumbent_family_id === 'string' ? evidence.incumbent_family_id : null,
    replacement_scope: scope,
    status: row.status,
    paired_dates: finiteNumber(row.paired_dates) ?? 0,
    paired_delta_mean: finiteNumber(row.paired_delta_mean),
    paired_delta_lcb90: finiteNumber(row.paired_delta_lcb90),
    statistical_policy_version: typeof evidence.statistical_policy_version === 'string'
      ? evidence.statistical_policy_version
      : null,
    hac_lag: finiteNumber(evidence.hac_lag),
    effective_paired_dates: finiteNumber(evidence.effective_paired_dates),
    paired_delta_hac_standard_error: finiteNumber(evidence.paired_delta_hac_standard_error),
    paired_delta_lcb95_hac: finiteNumber(evidence.paired_delta_lcb95_hac),
    paired_delta_one_sided_p_value: finiteNumber(evidence.paired_delta_one_sided_p_value),
    paired_delta_power_at_minimum_economic_delta: finiteNumber(
      evidence.paired_delta_power_at_minimum_economic_delta,
    ),
    minimum_economic_delta: finiteNumber(evidence.minimum_economic_delta),
    candidate_absolute_cost_net_mean: finiteNumber(row.candidate_absolute_mean),
    candidate_absolute_effective_dates: finiteNumber(evidence.candidate_absolute_effective_dates),
    candidate_absolute_hac_standard_error: finiteNumber(evidence.candidate_absolute_hac_standard_error),
    candidate_absolute_cost_net_lcb95_hac: finiteNumber(evidence.candidate_absolute_lcb95_hac),
    holm_family_size: finiteNumber(evidence.holm_family_size),
    holm_rank: finiteNumber(evidence.holm_rank),
    holm_local_alpha: finiteNumber(evidence.holm_critical_alpha),
    holm_adjusted_p_value: finiteNumber(evidence.holm_adjusted_p_value),
    holm_rejected: typeof evidence.holm_rejected === 'boolean' ? evidence.holm_rejected : null,
    candidate_max_drawdown: finiteNumber(row.candidate_max_drawdown),
    incumbent_max_drawdown: finiteNumber(row.replaced_max_drawdown),
    candidate_turnover: finiteNumber(row.candidate_turnover),
    incumbent_turnover: finiteNumber(row.replaced_turnover),
    return_correlation: finiteNumber(row.return_correlation),
    rejection_reasons: Array.isArray(evidence.rejection_reasons)
      ? evidence.rejection_reasons.filter((value): value is string => typeof value === 'string')
      : [],
    promotion_allowed: evidence.promotion_allowed === true,
  }
}

type StrategyReplacementRunEvidenceProjection = Pick<
  NonNullable<StrategyReplacementGateSummary['latest_run']>,
  | 'production_owner_count_before'
  | 'production_owner_count_after'
  | 'serving_owner_coverage_complete'
  | 'candidate_portfolio'
  | 'champion_comparison'
  | 'portfolio_risk'
  | 'promotion_gates'
>

function replacementPromotionGateValues(
  value: unknown,
): Record<string, boolean | number | string | string[] | null> {
  if (value == null || typeof value !== 'object' || Array.isArray(value)) return {}
  return Object.fromEntries(Object.entries(value).flatMap(([key, actual]) => {
    if (
      actual == null
      || typeof actual === 'boolean'
      || typeof actual === 'string'
      || (typeof actual === 'number' && Number.isFinite(actual))
    ) return [[key, actual]]
    if (Array.isArray(actual) && actual.every((item) => typeof item === 'string')) return [[key, actual]]
    return []
  }))
}

export function projectStrategyReplacementRunEvidence(evidenceJson: string): StrategyReplacementRunEvidenceProjection {
  const evidence = parseJson<Record<string, unknown>>(evidenceJson, {})
  const candidatePortfolio = evidence.candidate_portfolio != null
    && typeof evidence.candidate_portfolio === 'object'
    && !Array.isArray(evidence.candidate_portfolio)
    ? evidence.candidate_portfolio as Record<string, unknown>
    : {}
  const championComparison = evidence.champion_comparison != null
    && typeof evidence.champion_comparison === 'object'
    && !Array.isArray(evidence.champion_comparison)
    ? evidence.champion_comparison as Record<string, unknown>
    : {}
  const portfolioRisk = evidence.portfolio_risk != null
    && typeof evidence.portfolio_risk === 'object'
    && !Array.isArray(evidence.portfolio_risk)
    ? evidence.portfolio_risk as Record<string, unknown>
    : {}
  return {
    production_owner_count_before: finiteNumber(evidence.production_owner_count_before),
    production_owner_count_after: finiteNumber(evidence.production_owner_count_after),
    serving_owner_coverage_complete: typeof evidence.serving_owner_coverage_complete === 'boolean'
      ? evidence.serving_owner_coverage_complete
      : null,
    candidate_portfolio: {
      dates: finiteNumber(candidatePortfolio.dates),
      residual_mean: finiteNumber(candidatePortfolio.residual_mean),
      residual_lcb90: finiteNumber(candidatePortfolio.residual_lcb90),
      absolute_mean: finiteNumber(candidatePortfolio.absolute_mean),
      absolute_effective_dates: finiteNumber(candidatePortfolio.absolute_effective_dates),
      absolute_hac_standard_error: finiteNumber(candidatePortfolio.absolute_hac_standard_error),
      absolute_lcb95_hac: finiteNumber(candidatePortfolio.absolute_lcb95_hac),
    },
    champion_comparison: {
      champion_run_id: typeof championComparison.champion_run_id === 'string'
        ? championComparison.champion_run_id
        : null,
      paired_dates: finiteNumber(championComparison.paired_dates),
      hac_lag: finiteNumber(championComparison.hac_lag),
      effective_paired_dates: finiteNumber(championComparison.effective_paired_dates),
      paired_residual_delta_mean: finiteNumber(championComparison.paired_residual_delta_mean),
      paired_residual_delta_lcb90_iid_diagnostic_only: finiteNumber(
        championComparison.paired_residual_delta_lcb90_iid_diagnostic_only,
      ),
      paired_residual_delta_hac_standard_error: finiteNumber(
        championComparison.paired_residual_delta_hac_standard_error,
      ),
      paired_residual_delta_lcb95_hac: finiteNumber(championComparison.paired_residual_delta_lcb95_hac),
      paired_residual_delta_one_sided_p_value: finiteNumber(
        championComparison.paired_residual_delta_one_sided_p_value,
      ),
      power_at_minimum_economic_delta: finiteNumber(championComparison.power_at_minimum_economic_delta),
      minimum_economic_delta: finiteNumber(championComparison.minimum_economic_delta),
    },
    portfolio_risk: {
      baseline_max_drawdown: finiteNumber(portfolioRisk.baseline_max_drawdown),
      final_max_drawdown: finiteNumber(portfolioRisk.final_max_drawdown),
      baseline_turnover: finiteNumber(portfolioRisk.baseline_turnover),
      final_turnover: finiteNumber(portfolioRisk.final_turnover),
      return_correlation: finiteNumber(portfolioRisk.return_correlation),
      correlation_pass: typeof portfolioRisk.correlation_pass === 'boolean' ? portfolioRisk.correlation_pass : null,
      turnover_pass: typeof portfolioRisk.turnover_pass === 'boolean' ? portfolioRisk.turnover_pass : null,
    },
    promotion_gates: replacementPromotionGateValues(evidence.promotion_gates),
  }
}

async function loadStrategyReplacementGateSummary(
  db: D1Database,
  date: string,
  candidateStrategyApplicability: ReadonlyMap<string, string | null>,
): Promise<StrategyReplacementGateSummary> {
  try {
    const { navOwnsStrategyReplacement } = await import('./strategyAtomicNavReceipt')
    const replacementOwner = await navOwnsStrategyReplacement(db) ? 'original_paired_daily_nav' : 'legacy_atomic_v7'
    const run = await db.prepare(`
      SELECT run_id,
             as_of_date,
             status,
             strategy_count,
             eligible_strategy_count,
             sample_dates,
             evidence_json,
             created_at
        FROM strategy_marginal_edge_runs_v4
       WHERE as_of_date <= ?
         AND json_extract(evidence_json, '$.schema_version') = ?
       ORDER BY as_of_date DESC, created_at DESC
       LIMIT 1
    `).bind(date, STRATEGY_MARGINAL_EDGE_SCHEMA_VERSION).first<{
      run_id: string
      as_of_date: string
      status: 'shadow' | 'promoted' | 'failed'
      strategy_count: number
      eligible_strategy_count: number
      sample_dates: number
      evidence_json: string
      created_at: string
    }>()

    if (!run) {
      return {
        policy: STRATEGY_REPLACEMENT_POLICY_V7,
        evidence_status: 'pending',
        replacement_owner: replacementOwner,
        status_reason: 'No contract-valid V7 replacement run exists on or before this date.',
        latest_run: null,
        candidate_prefilters: projectStrategyReplacementCandidatePrefilters([], candidateStrategyApplicability),
        decisions: [],
      }
    }

    const runEvidence = projectStrategyReplacementRunEvidence(run.evidence_json)
    const { results: candidatePrefilterRows } = await db.prepare(`
      SELECT edge.strategy_id,
             edge.strategy_version,
             edge.observation_dates,
             edge.candidate_observations,
             edge.marginal_edge_mean,
             edge.marginal_edge_lcb90,
             edge.absolute_hit_return_mean,
             edge.production_eligible,
             edge.production_weight_raw,
             edge.evidence_json
        FROM strategy_marginal_edge_v4 edge
       WHERE edge.run_id = ?
         AND EXISTS (
           SELECT 1
             FROM json_each(?) candidate_key
            WHERE candidate_key.value = edge.strategy_id || '|' || edge.strategy_version
         )
       ORDER BY edge.marginal_edge_lcb90 DESC,
                edge.strategy_id,
                edge.strategy_version
    `).bind(run.run_id, JSON.stringify([...candidateStrategyApplicability.keys()])).all<StrategyReplacementCandidatePrefilterPersistenceRow>()
    const candidatePrefilters = projectStrategyReplacementCandidatePrefilters(
      candidatePrefilterRows ?? [],
      candidateStrategyApplicability,
    )
    const { results } = await db.prepare(`
      SELECT decision_id,
             run_id,
             as_of_date,
             family_id,
             candidate_strategy_id,
             candidate_strategy_version,
             replaced_strategy_id,
             replaced_strategy_version,
             status,
             paired_dates,
             paired_delta_mean,
             paired_delta_lcb90,
             candidate_absolute_mean,
             candidate_max_drawdown,
             replaced_max_drawdown,
             candidate_turnover,
             replaced_turnover,
             return_correlation,
             evidence_json
        FROM strategy_replacement_decisions_v5
       WHERE run_id = ?
       ORDER BY CASE status WHEN 'accepted' THEN 0 WHEN 'proposed' THEN 1 ELSE 2 END,
                paired_delta_lcb90 DESC,
                candidate_strategy_id,
                replaced_strategy_id
    `).bind(run.run_id).all<StrategyReplacementDecisionPersistenceRow>()
    const decisions = (results ?? []).map(projectStrategyReplacementDecisionSummary)
    return {
      policy: STRATEGY_REPLACEMENT_POLICY_V7,
      evidence_status: 'ready',
      replacement_owner: replacementOwner,
      status_reason: decisions.length > 0
        ? `${decisions.length} paired replacement decisions loaded from ${run.run_id}.`
        : `V7 run ${run.run_id} completed without a paired replacement proposal.`,
      latest_run: {
        run_id: run.run_id,
        as_of_date: run.as_of_date,
        status: run.status,
        strategy_count: Number(run.strategy_count ?? 0),
        eligible_strategy_count: Number(run.eligible_strategy_count ?? 0),
        sample_dates: Number(run.sample_dates ?? 0),
        created_at: run.created_at,
        ...runEvidence,
      },
      candidate_prefilters: candidatePrefilters,
      decisions,
    }
  } catch (cause) {
    return {
      policy: STRATEGY_REPLACEMENT_POLICY_V7,
      evidence_status: 'unavailable',
      replacement_owner: 'unavailable',
      status_reason: cause instanceof Error ? cause.message : 'Replacement evidence query failed.',
      latest_run: null,
      candidate_prefilters: projectStrategyReplacementCandidatePrefilters([], candidateStrategyApplicability),
      decisions: [],
    }
  }
}

export async function buildStrategyLearningSummary(
  db: D1Database,
  date: string,
  options: { loadDecisionEvidenceHealth?: (db: D1Database, date: string) => Promise<StrategyDecisionEvidenceHealth> } = {},
): Promise<StrategyLearningSummary> {
  const { specs, source } = await listStrategySpecsForLearning(db)
  const decisionEvidenceHealth = await (options.loadDecisionEvidenceHealth ?? loadStrategyDecisionEvidenceHealth)(db, date)
  const latestUnavailableReasonDate = decisionEvidenceHealth.latest_valid_date
  const latestUnavailableReasonRows = latestUnavailableReasonDate
    ? (await db.prepare(`
        SELECT strategy_id,
               strategy_version,
               COALESCE(NULLIF(TRIM(unavailable_reason), ''), evaluability_status) AS reason,
               COUNT(*) AS reason_count
          FROM strategy_decision_log
         WHERE date = ?
           AND evaluation_contract_version = 'strategy-evaluation-v2'
           AND evaluable <> 1
         GROUP BY strategy_id, strategy_version,
                  COALESCE(NULLIF(TRIM(unavailable_reason), ''), evaluability_status)
         ORDER BY strategy_id, strategy_version, reason_count DESC, reason
      `).bind(latestUnavailableReasonDate).all<{
        strategy_id: string
        strategy_version: string
        reason: string
        reason_count: number
      }>()).results ?? []
    : []
  const latestUnavailableReasonsBySpec = new Map<string, Array<{ reason: string; count: number }>>()
  for (const row of latestUnavailableReasonRows) {
    const key = row.strategy_id + '|' + row.strategy_version
    const reasons = latestUnavailableReasonsBySpec.get(key) ?? []
    if (reasons.length < 3) {
      reasons.push({ reason: String(row.reason || 'unavailable_reason_missing'), count: Number(row.reason_count ?? 0) })
      latestUnavailableReasonsBySpec.set(key, reasons)
    }
  }
  const candidateStrategyApplicability = new Map(
    specs
      .filter((spec) => canonicalStrategyLifecycleStatus(spec.status) === 'candidate')
      .map((spec) => [
        `${spec.id}|${spec.version}`,
        strategyAtomicV7InapplicabilityReason(spec),
      ] as const),
  )
  const projectionHead = await db.prepare(`
    SELECT MAX(latest_date) AS latest_date
      FROM (
        SELECT latest_decision_date AS latest_date FROM strategy_learning_head
         WHERE projection_version = 'strategy-learning-head-v2'
        UNION ALL
        SELECT latest_reward_date AS latest_date FROM strategy_learning_head
         WHERE projection_version = 'strategy-learning-head-v2'
      )
  `).first<{ latest_date: string | null }>()
  const canUseLatestHead = projectionHead?.latest_date != null && projectionHead.latest_date <= date
  const headRows = canUseLatestHead
    ? (await db.prepare(`
        SELECT strategy_id,
               strategy_version,
               lifetime_decisions,
               lifetime_evaluable_decisions,
               lifetime_unavailable_decisions,
               lifetime_matched,
               decision_dates,
               lifetime_reward_samples,
               lifetime_reward_hits,
               lifetime_reward_sum,
               reward_dates,
               latest_decision_date,
               latest_reward_date
          FROM strategy_learning_head
         WHERE projection_version = 'strategy-learning-head-v2'
      `).all<StrategyLearningHeadRow>()).results ?? []
    : (await db.prepare(`
        SELECT strategy_id,
               strategy_version,
               SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN decisions ELSE 0 END) AS lifetime_decisions,
               SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN evaluable_decisions ELSE 0 END) AS lifetime_evaluable_decisions,
               SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN unavailable_decisions ELSE 0 END) AS lifetime_unavailable_decisions,
               SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN matched ELSE 0 END) AS lifetime_matched,
               COUNT(DISTINCT CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END) AS decision_dates,
               SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_samples ELSE 0 END) AS lifetime_reward_samples,
               SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_hits ELSE 0 END) AS lifetime_reward_hits,
               SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_sum ELSE 0 END) AS lifetime_reward_sum,
               COUNT(DISTINCT CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END) AS reward_dates,
               MAX(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END) AS latest_decision_date,
               MAX(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END) AS latest_reward_date
          FROM strategy_learning_daily_stats
         WHERE date <= ?
         GROUP BY strategy_id, strategy_version
      `).bind(date).all<StrategyLearningHeadRow>()).results ?? []
  const headBySpec = new Map(
    headRows.map((row) => [row.strategy_id + '|' + row.strategy_version, row]),
  )
  const matureLabelRow = await db.prepare(`
      SELECT MAX(signal_date) AS mature_label_max_date
        FROM canonical_selection_labels_v4
       WHERE label_schema_version = ?
         AND outcome_known_date <= ?
    `).bind(CANONICAL_SELECTION_LABEL_SCHEMA_VERSION, date).first<{ mature_label_max_date: string | null }>()
  const firstEvidenceRowsResult = await db.prepare(`
      SELECT strategy_id,
             strategy_version,
             MIN(CASE WHEN evaluable_decisions > 0 THEN date END) AS first_decision_date,
             MIN(CASE WHEN matched > 0 THEN date END) AS first_matched_date
        FROM strategy_learning_daily_stats
       WHERE date <= ?
         AND decision_contract_version = 'strategy-evaluation-v2'
       GROUP BY strategy_id, strategy_version
    `).bind(date).all<{
      strategy_id: string
      strategy_version: string
      first_decision_date: string | null
      first_matched_date: string | null
    }>()
  const matureLabelMaxDate = matureLabelRow?.mature_label_max_date ?? null
  const firstEvidenceBySpec = new Map((firstEvidenceRowsResult.results ?? []).map((row) => [row.strategy_id + '|' + row.strategy_version, row]))


  const lifetimeMddRows = canUseLatestHead
    ? (await db.prepare(`
        SELECT strategy_id,
               strategy_version,
               MIN(max_drawdown_pct) AS max_drawdown_pct,
               MAX(horizon_days) AS horizon_days
          FROM strategy_reward_ledger
         WHERE selection_contract_version = 'selection-reference-snapshot-v3'
           AND json_extract(evidence_json, '$.max_drawdown_semantic') = ?
         GROUP BY strategy_id, strategy_version
      `).bind(STRATEGY_REWARD_MAX_DRAWDOWN_SEMANTIC_V2).all<{
        strategy_id: string
        strategy_version: string
        max_drawdown_pct: number | null
        horizon_days: number | null
      }>()).results ?? []
    : []
  const lifetimeMddBySpec = new Map(
    (lifetimeMddRows ?? []).map((row) => [
      row.strategy_id + '|' + row.strategy_version,
      row.max_drawdown_pct == null ? null : Number(row.max_drawdown_pct),
    ]),
  )
  const horizonDaysBySpec = new Map(
    (lifetimeMddRows ?? []).map((row) => {
      const parsed = finiteNumber(row.horizon_days)
      return [
        row.strategy_id + '|' + row.strategy_version,
        parsed != null && parsed >= 1 ? Math.round(parsed) : null,
      ] as const
    }),
  )

  const { results: windowDateRows } = await db.prepare(`
    SELECT DISTINCT date
      FROM strategy_learning_daily_stats
     WHERE date <= ?
       AND (
         decision_contract_version = 'strategy-evaluation-v2'
         OR reward_contract_version = 'selection-reference-snapshot-v3'
       )
     ORDER BY date DESC
     LIMIT ?
  `).bind(date, STRATEGY_LEARNING_ROLLING_SESSIONS).all<{ date: string }>()
  const windowDates = (windowDateRows ?? []).map((row) => row.date)
  const windowStart = windowDates.at(-1) ?? null
  const dailyRows = windowStart
    ? (await db.prepare(`
        SELECT date,
               strategy_id,
               strategy_version,
               decisions,
               evaluable_decisions,
               unavailable_decisions,
               matched,
               decision_contract_version,
               reward_samples,
               reward_hits,
               reward_sum,
               date_portfolio_return,
               reward_refresh_run_id,
               reward_contract_version,
               updated_at
          FROM strategy_learning_daily_stats
         WHERE date >= ?
           AND date <= ?
         ORDER BY date, strategy_id, strategy_version
      `).bind(windowStart, date).all<StrategyLearningDailyStatsRow>()).results ?? []
    : []
  const replacementGate = await loadStrategyReplacementGateSummary(db, date, candidateStrategyApplicability)
  const dailyBySpec = new Map<string, StrategyLearningDailyStatsRow[]>()
  for (const row of dailyRows) {
    const key = row.strategy_id + '|' + row.strategy_version
    dailyBySpec.set(key, [...(dailyBySpec.get(key) ?? []), row])
  }

  const summary = {
    version: STRATEGY_LEARNING_VERSION,
    date,
    spec_source: source,
    specs: specs.map((spec) => {
      const key = spec.id + '|' + spec.version
      const head = headBySpec.get(key)
      const rollingRows = dailyBySpec.get(key) ?? []
      const decisionRows = rollingRows.filter((row) => row.decision_contract_version === 'strategy-evaluation-v2')
      const todayRow = decisionRows.find((row) => row.date === date)
      const lifetimeDecisions = Number(head?.lifetime_decisions ?? 0)
      const lifetimeEvaluable = Number(head?.lifetime_evaluable_decisions ?? 0)
      const lifetimeUnavailable = Number(head?.lifetime_unavailable_decisions ?? 0)
      const lifetimeMatched = Number(head?.lifetime_matched ?? 0)
      const lifetimeSamples = Number(head?.lifetime_reward_samples ?? 0)
      const lifetimeHits = Number(head?.lifetime_reward_hits ?? 0)
      const lifetimeRewardSum = Number(head?.lifetime_reward_sum ?? 0)
      const firstEvidence = firstEvidenceBySpec.get(key)
      const firstDecisionDate = firstEvidence?.first_decision_date ?? null
      const firstMatchedDate = firstEvidence?.first_matched_date ?? null
      const latestRewardDate = head?.latest_reward_date ?? null
      const hasMatureRewardJoinGap = hasUnjoinedMatureSelectionMatches(
        decisionRows,
        latestRewardDate,
        matureLabelMaxDate,
      )
      const rewardState = hasMatureRewardJoinGap
        ? 'reward_join_missing' as const
        : lifetimeSamples > 0
        ? 'ready' as const
        : lifetimeUnavailable > 0 && lifetimeEvaluable === 0
          ? 'unavailable' as const
          : lifetimeMatched === 0
            ? 'no_matches' as const
            : matureLabelMaxDate == null || firstMatchedDate == null || firstMatchedDate > matureLabelMaxDate
              ? 'pending_maturity' as const
              : 'reward_join_missing' as const
      const rewardStatusReason = rewardState === 'ready'
        ? `reward evidence available through ${latestRewardDate ?? 'unknown'}`
        : rewardState === 'pending_maturity'
          ? `matched decisions start ${firstMatchedDate ?? 'unknown'}; canonical T+5 labels mature through ${matureLabelMaxDate ?? 'none'}`
          : rewardState === 'no_matches'
            ? 'evaluable decisions exist but no strategy setup matched'
            : rewardState === 'reward_join_missing'
              ? `mature matched decisions exist after reward frontier ${latestRewardDate ?? 'none'} through ${matureLabelMaxDate}; reward join requires repair`
              : 'strategy evidence is unavailable'
      const rollingDecisions = decisionRows.reduce((sum, row) => sum + Number(row.decisions ?? 0), 0)
      const rollingEvaluable = decisionRows.reduce((sum, row) => sum + Number(row.evaluable_decisions ?? 0), 0)
      const rollingUnavailable = decisionRows.reduce((sum, row) => sum + Number(row.unavailable_decisions ?? 0), 0)
      const rollingMatched = decisionRows.reduce((sum, row) => sum + Number(row.matched ?? 0), 0)
      const rewardRows = rollingRows.filter((row) => row.reward_contract_version === 'selection-reference-snapshot-v3'
        && Number(row.reward_samples ?? 0) > 0)
      const selectionRollingSamples = rewardRows.reduce((sum, row) => sum + Number(row.reward_samples ?? 0), 0)
      const selectionRollingHits = rewardRows.reduce((sum, row) => sum + Number(row.reward_hits ?? 0), 0)
      const selectionRollingRewardSum = rewardRows.reduce((sum, row) => sum + Number(row.reward_sum ?? 0), 0)
      const horizonDays = horizonDaysBySpec.get(key) ?? CANONICAL_SELECTION_HORIZON_DAYS
      const selectionDateReturns = rewardRows
        .map((row) => finiteNumber(row.date_portfolio_return))
        .filter((value): value is number => value != null)
      const selectionDateReturnStats = summarizeDateClusteredReturns(selectionDateReturns, horizonDays)
      const rollingSamples = selectionRollingSamples
      const rollingHits = selectionRollingHits
      const rollingRewardSum = selectionRollingRewardSum
      return {
        ...spec,
        learning: {
          evidence_available: true,
          reward_owner: 'selection_edge_v4',
          reward_unit: 'return_fraction',
          reward_cost_basis: 'net_after_roundtrip_cost',
          decisions: lifetimeDecisions,
          evaluable_decisions: lifetimeEvaluable,
          unavailable_decisions: lifetimeUnavailable,
          matched: lifetimeMatched,
          match_rate: lifetimeEvaluable > 0 ? round6(lifetimeMatched / lifetimeEvaluable) : null,
          today_decisions: Number(todayRow?.decisions ?? 0),
          today_evaluable_decisions: Number(todayRow?.evaluable_decisions ?? 0),
          today_unavailable_decisions: Number(todayRow?.unavailable_decisions ?? 0),
          latest_unavailable_reason_date: latestUnavailableReasonDate,
          latest_unavailable_reasons: latestUnavailableReasonsBySpec.get(key) ?? [],
          today_matched: Number(todayRow?.matched ?? 0),
          rolling_decisions: rollingDecisions,
          rolling_evaluable_decisions: rollingEvaluable,
          rolling_unavailable_decisions: rollingUnavailable,
          rolling_matched: rollingMatched,
          rolling_match_rate: rollingEvaluable > 0 ? round6(rollingMatched / rollingEvaluable) : null,
          rolling_sessions: decisionRows.filter((row) => Number(row.decisions ?? 0) > 0).length,
          samples: lifetimeSamples,
          hit_rate: lifetimeSamples > 0 ? round6(lifetimeHits / lifetimeSamples) : null,
          avg_return_pct: lifetimeSamples > 0 ? round6(lifetimeRewardSum / lifetimeSamples) : null,
          max_drawdown_pct: lifetimeMddBySpec.get(key) ?? null,
          rolling_samples: rollingSamples,
          rolling_hit_rate: rollingSamples > 0 ? round6(rollingHits / rollingSamples) : null,
          rolling_avg_return_pct: rollingSamples > 0 ? round6(rollingRewardSum / rollingSamples) : null,
          rolling_max_drawdown_pct: maxDrawdownFromDateReturns(selectionDateReturns, horizonDays),
          rolling_reward_dates: rewardRows.length,
          rolling_date_return_mean: selectionDateReturnStats.mean,
          rolling_date_return_lcb90: selectionDateReturnStats.lcb90,
          horizon_days: horizonDays,
          rolling_daily_series: buildStrategyRollingDailySeries(rewardRows.map((row) => ({
            date: row.date, date_return: row.date_portfolio_return, samples: row.reward_samples, hits: row.reward_hits,
          }))),
          latest_decision_date: head?.latest_decision_date ?? null,
          latest_reward_date: latestRewardDate,
          first_decision_date: firstDecisionDate,
          first_matched_date: firstMatchedDate,
          mature_label_max_date: matureLabelMaxDate,
          reward_state: rewardState,
          reward_status_reason: rewardStatusReason,
          status: lifetimeSamples > 0
            ? 'learning'
            : rewardState === 'pending_maturity'
              ? 'pending_maturity'
              : rewardState === 'no_matches'
                ? 'no_matches'
                : rewardState === 'reward_join_missing'
                  ? 'reward_join_missing'
                  : rewardState === 'unavailable'
                    ? 'unavailable'
                    : 'no_decisions',
        },
      }
    }),
    promotion_gate: [],
    rolling_window: { sessions: STRATEGY_LEARNING_ROLLING_SESSIONS, start_date: windowStart, end_date: date },
    replacement_gate: replacementGate,
    policy_state_preview: {} as StrategyAdaptivePolicyState,
    decision_evidence_health: decisionEvidenceHealth,
  } as StrategyLearningSummary
  summary.promotion_gate = evaluateStrategyPromotionGate(summary)
  summary.policy_state_preview = buildStrategyAdaptivePolicyState(summary)
  return summary
}
interface HistoricalStrategyDecisionRowV5 {
  date: string
  symbol: string
  evaluability_status: StrategyEvaluabilityStatus | null
  name: string | null
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  alpha_bucket: string
  evaluable: number | string | null
  evaluation_contract_version: string | null
}

interface HistoricalStrategyContextRowV5 {
  symbol: string
  context_json: string
  context_raw_signals_json: string | null
  context_current_price: number | string | null
  context_industry: string | null
}

export async function listHistoricalStrategyEvidenceV5Dates(
  db: D1Database,
  options: {
    asOfDate: string
    maxDates?: number
    priorityDate?: string | null
    priorityOnly?: boolean
    resolveCanonicalScreenerRunIds?: (asOfDate: string) => Promise<Record<string, string>>
    resolveHistoricalArtifactEvidence?: (
      signalDate: string,
      producerRunId: string,
    ) => Promise<HistoricalScreenerArtifactEvidence | null>
  },
): Promise<string[]> {
  const maxDates = Math.max(1, Math.min(5, Math.floor(options.maxDates ?? 2)))
  // L-3a: V5 reconstruction reads the decision grid of each date; dates below the released floor
  // have none in D1 and are not rebuilt (no cold read, Wei 2026-12-03).
  const releasedFloor = await loadReleasedDateFloor(db, DECISION_LOG_FLOOR_DATASET)
  const frontierStartDate = releasedFloor && releasedFloor > STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE
    ? releasedFloor : STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE
  if (options.priorityOnly) {
    const priorityDate = String(options.priorityDate ?? '').slice(0, 10)
    if (!/^\d{4}-\d{2}-\d{2}$/.test(priorityDate)) return []
    if (decisionLogDateReleased(priorityDate, releasedFloor)) return []
    const canonicalRunIds = await options.resolveCanonicalScreenerRunIds?.(options.asOfDate) ?? {}
    const producerRunId = canonicalRunIds[priorityDate]
    if (!producerRunId) return []
    const sourceDate = await db.prepare(`
      SELECT signal_date, reference_contract_version
        FROM strategy_label_matrix_runs_v4
       WHERE signal_date=? AND producer_run_id=? AND status='ready'
       LIMIT 1
    `).bind(priorityDate, producerRunId).first<{
      signal_date: string
      reference_contract_version: string | null
    }>()
    if (sourceDate?.signal_date !== priorityDate) return []
    const ledger = await db.prepare(`
      SELECT status, evaluation_contract_version, labeler_version, blocker_reason,
             producer_run_id, source_reference_contract_version,
             production_policy_id, production_policy_knowledge_cutoff_date,
             production_policy_checksum, production_policy_source_contract
        FROM strategy_evidence_rebuild_runs_v5
       WHERE signal_date=?
       LIMIT 1
    `).bind(priorityDate).first<{
      status: string
      evaluation_contract_version: string | null
      labeler_version: string | null
      blocker_reason: string | null
      producer_run_id: string | null
      source_reference_contract_version: string | null
      production_policy_id: string | null
      production_policy_knowledge_cutoff_date: string | null
      production_policy_checksum: string | null
      production_policy_source_contract: string | null
    }>()
    const ledgerStatus = String(ledger?.status ?? '')
    const evaluationCurrent = String(ledger?.evaluation_contract_version ?? '') === 'strategy-evaluation-v2'
    const labelerCurrent = String(ledger?.labeler_version ?? '') === STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION
    const historicalSpecLineageRetry = ledgerStatus === 'blocked'
      && String(ledger?.blocker_reason ?? '').startsWith('matrix_strategy_spec_version_missing:')
    const immutableV1CarrierRetry = ledgerStatus === 'blocked'
      && String(ledger?.blocker_reason ?? '').startsWith(
        `strategy_matrix_source_labeler_unsupported:${priorityDate}:strategy-decision-log-pit-reconstruction-v6`,
      )
    const referenceLineageBlocked = ledgerStatus === 'blocked'
      && String(ledger?.blocker_reason ?? '').startsWith('reference_lineage_incomplete')
    let verifiedReferenceLineageRetry = false
    if (referenceLineageBlocked) {
      const artifactEvidence = producerRunId
        ? await options.resolveHistoricalArtifactEvidence?.(priorityDate, producerRunId) ?? null
        : null
      if (producerRunId) {
        const {
          auditHistoricalSelectionEvidenceRecoveryPreflight,
          referenceLineageRecoveryRetryAllowed,
        } = await import('./historicalSelectionEvidenceRecoveryPreflight')
        const preflight = await auditHistoricalSelectionEvidenceRecoveryPreflight(db, {
          signalDate: priorityDate,
          producerRunId,
          asOfDate: options.asOfDate,
          artifactEvidence,
        })
        verifiedReferenceLineageRetry = referenceLineageRecoveryRetryAllowed(
          ledger?.blocker_reason,
          preflight,
        )
      }
    }
    const canonicalLineageCurrent = ledger?.producer_run_id === producerRunId
      && ledger?.source_reference_contract_version === sourceDate.reference_contract_version
      && Boolean(String(ledger?.production_policy_id ?? '').trim())
      && String(ledger?.production_policy_knowledge_cutoff_date ?? '') < priorityDate
      && /^[a-f0-9]{64}$/.test(String(ledger?.production_policy_checksum ?? ''))
      && Boolean(String(ledger?.production_policy_source_contract ?? '').trim())
    if (evaluationCurrent && (
      (ledgerStatus === 'blocked'
        && !immutableV1CarrierRetry
        && !historicalSpecLineageRetry
        && !verifiedReferenceLineageRetry)
      || (ledgerStatus === 'success' && labelerCurrent && canonicalLineageCurrent)
    )) return []
    return [priorityDate]
  }
  const canonicalRunIds = await options.resolveCanonicalScreenerRunIds?.(options.asOfDate) ?? {}
  const requestedFrontierDate = String(options.priorityDate ?? '').slice(0, 10)
  const frontierEndDate = /^\d{4}-\d{2}-\d{2}$/.test(requestedFrontierDate)
    && requestedFrontierDate <= options.asOfDate
    ? requestedFrontierDate
    : options.asOfDate
  // Ledger and run-header checks decide most dates; the matrix/reference
  // coverage counts run only for a current success ledger whose run header
  // changed after that success. Ready runs are never rewritten, and their cells
  // change only inside a rebuild of that date, between a pending and a final
  // ledger write. A migration or manual SQL that edits cells of a success date
  // must set its ledger back to pending, or this selector will not see it.
  // Summarised runs answer the projection counts from the header (see
  // strategyLabelMatrixRunSummary.ts); the version string is a code constant.
  const SUMMARY_USABLE = matrixRunSummaryUsableInline('mr', 'strategy-threshold-margin-affinity-v2')
  const dateRows = await db.prepare(`
    WITH source_dates AS (
      SELECT mr.signal_date date, mr.producer_run_id
        FROM strategy_label_matrix_runs_v4 mr
       WHERE mr.signal_date>=? AND mr.signal_date<=?
         AND mr.status='ready'
         AND EXISTS (
           SELECT 1 FROM json_each(?) h
            WHERE h.key=mr.signal_date
              AND h.value=mr.producer_run_id
         )
       GROUP BY mr.signal_date, mr.producer_run_id
    )
    SELECT d.date
      FROM source_dates d
      JOIN strategy_label_matrix_runs_v4 mr ON mr.producer_run_id=d.producer_run_id
      LEFT JOIN strategy_evidence_rebuild_runs_v5 r ON r.signal_date=d.date
     WHERE CASE
       WHEN r.signal_date IS NULL
         OR COALESCE(r.evaluation_contract_version, '') <> 'strategy-evaluation-v2'
         OR COALESCE(r.labeler_version, '') <> '${STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION}'
         OR r.status <> 'success'
         OR COALESCE(r.producer_run_id, '') <> d.producer_run_id
         OR COALESCE(r.production_policy_id, '') = ''
         OR COALESCE(r.production_policy_knowledge_cutoff_date, '') >= d.date
         OR length(COALESCE(r.production_policy_checksum, '')) <> 64
         OR COALESCE(r.production_policy_source_contract, '') = ''
       THEN 1
       WHEN NOT (
           mr.labeler_version IN (
             '${STRATEGY_FORMAL_LABELER_VERSION}',
             '${STRATEGY_FORMAL_LABELER_PRIOR_VERSION}',
             '${STRATEGY_FORMAL_LABELER_LEGACY_VERSION}',
             '${STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION}'
           )
           AND mr.reference_contract_version IN (
             'selection-reference-snapshot-v4-regime-veto-evidence',
             'selection-reference-snapshot-v3'
           )
           AND mr.expected_cell_count > 0
           AND mr.persisted_cell_count=mr.expected_cell_count
         )
         OR COALESCE(r.source_reference_contract_version, '') <> mr.reference_contract_version
       THEN 1
       WHEN julianday(mr.updated_at) <= julianday(r.updated_at) THEN 0
       WHEN (CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_challenger_projection_rows ELSE (
           SELECT COUNT(*)
             FROM strategy_label_matrix_v4 m
            WHERE m.signal_date=mr.signal_date
              AND m.producer_run_id=mr.producer_run_id
              AND m.labeler_version=mr.labeler_version
              AND m.strategy_registry_checksum=mr.strategy_registry_checksum
              AND m.reference_contract_version=mr.reference_contract_version
              AND m.challenger_affinity_version='strategy-threshold-margin-affinity-v2'
         ) END)=mr.expected_cell_count
         AND (CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_threshold_evidence_rows ELSE (
           SELECT COUNT(*)
             FROM strategy_label_matrix_v4 m
            WHERE m.signal_date=mr.signal_date
              AND m.producer_run_id=mr.producer_run_id
              AND m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0
         ) END)=(CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_projected_threshold_rows ELSE (
           SELECT COUNT(*)
             FROM strategy_label_matrix_v4 m
            WHERE m.signal_date=mr.signal_date
              AND m.producer_run_id=mr.producer_run_id
              AND m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0
              AND m.challenger_affinity_version='strategy-threshold-margin-affinity-v2'
         ) END)
         AND (
           SELECT COUNT(*)
             FROM selection_reference_snapshots_v1 sr
            WHERE sr.signal_date=mr.signal_date
              AND sr.producer_run_id=mr.producer_run_id
              AND sr.strategy_labeler_version=mr.labeler_version
              AND sr.strategy_registry_checksum=mr.strategy_registry_checksum
              AND sr.feature_contract_version=mr.reference_contract_version
              AND sr.strategy_challenger_affinity_version='strategy-threshold-margin-affinity-v2'
         )=mr.reference_candidate_count
       THEN 0
       ELSE 1
     END=1
     ORDER BY d.date ASC
     LIMIT ?
  `).bind(
    frontierStartDate,
    frontierEndDate,
    JSON.stringify(canonicalRunIds),
    maxDates,
  ).all<{ date: string }>()
  return (dateRows.results ?? []).map((row) => row.date)
}

export async function rebuildHistoricalStrategyEvidenceV5(
  db: D1Database,
  options: {
    asOfDate: string
    maxDates?: number
    identityDb?: D1Database
    priorityDate?: string | null
    priorityOnly?: boolean
    // Dates the caller just listed with these same options.
    candidateDates?: string[]
    skipEnsure?: boolean
    assertLease?: () => Promise<void>
    resolveCanonicalScreenerRunIds?: (asOfDate: string) => Promise<Record<string, string>>
    resolveHistoricalRegime?: (signalDate: string) => Promise<string | null>
    resolveHistoricalArtifactEvidence?: (
      signalDate: string,
      producerRunId: string,
    ) => Promise<HistoricalScreenerArtifactEvidence | null>
    repairHistoricalDecisionGrid?: (
      signalDate: string,
      producerRunId: string,
      learningDb?: D1Database,
    ) => Promise<unknown>
  },
): Promise<{ attemptedDates: number; successfulDates: number; blockedDates: number; rebuiltDecisions: number; rebuiltMatrixRows: number }> {
  if (!options.skipEnsure) await ensureStrategyLearningTables(db)
  const releasedFloor = await loadReleasedDateFloor(db, DECISION_LOG_FLOOR_DATASET)
  // A caller-supplied list may predate a drain pass; released dates are dropped, not rebuilt.
  const candidateDates = (options.candidateDates
    ?? await listHistoricalStrategyEvidenceV5Dates(db, options))
    .filter((date) => !decisionLogDateReleased(date, releasedFloor))
  const canonicalRunIds = await options.resolveCanonicalScreenerRunIds?.(options.asOfDate) ?? {}
  const {
    persistSelectionEvidenceV4,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION,
  } = await import('./selectionReferenceEvidence')
  const {
    assessStrategyThresholdMarginAffinity,
    resolveStrategyThresholdMarginAffinityPolicy,
    STRATEGY_AFFINITY_CHALLENGER_VERSION,
  } = await import('./multiStrategyPleRouter')
  const {
    loadLegacyStrategyProductionWeightsBefore,
    loadStrategyProductionPolicyForHistoricalReconstructionBefore,
    resolveLegacyImplicitUnitWeightsBeforeFirewall,
  } = await import('./strategyProductionPolicyStore')
  let successfulDates = 0
  let blockedDates = 0
  let rebuiltDecisions = 0
  let rebuiltMatrixRows = 0

  for (const date of candidateDates) {
    const canonicalRunId = canonicalRunIds[date] ?? null
    await db.prepare(`
      INSERT INTO strategy_evidence_rebuild_runs_v5(
        signal_date, status, labeler_version, evaluation_contract_version,
        producer_run_id, updated_at
      )
      VALUES (?, 'pending', ?, 'strategy-evaluation-v2', ?, CURRENT_TIMESTAMP)
      ON CONFLICT(signal_date) DO UPDATE SET
        status='pending', labeler_version=excluded.labeler_version,
        evaluation_contract_version='strategy-evaluation-v2',
        producer_run_id=excluded.producer_run_id,
        source_reference_contract_version=NULL,
        production_policy_id=NULL,
        production_policy_knowledge_cutoff_date=NULL,
        production_policy_checksum=NULL,
        production_policy_source_contract=NULL,
        blocker_reason=NULL, updated_at=CURRENT_TIMESTAMP
    `).bind(date, STRATEGY_EVIDENCE_RECONSTRUCTION_LABELER_VERSION, canonicalRunId).run()
    try {
      if (!canonicalRunId) throw new Error(`canonical_screener_run_missing:${date}`)
      const referencesResult = await db.prepare(`
        SELECT r.signal_date, r.symbol, r.producer_run_id, r.name, r.market_segment, r.sector,
               r.strategy_selected, r.selection_stage, r.rejection_reason, r.score_v2,
               r.score_components, r.feature_available, r.feature_rejection_reason,
               r.strategy_labeler_version, r.strategy_affinity_version,
               r.strategy_router_version, r.strategy_router_score,
               r.strategy_challenger_affinity_version,
               r.strategy_challenger_route_version, r.strategy_challenger_route_score,
               r.strategy_registry_checksum, r.feature_contract_version, r.evidence_artifact_id
          FROM selection_reference_snapshots_v1 r
         WHERE r.signal_date=?
           AND r.hard_gate_passed=1
           AND r.producer_run_id=?
         ORDER BY r.symbol
      `).bind(date, canonicalRunId).all<any>()
      const referenceRows = referencesResult.results ?? []
      const producerRunIds = new Set(referenceRows.map((row) => cleanToken(row.producer_run_id)))
      const checksums = new Set(referenceRows.map((row) => cleanToken(row.strategy_registry_checksum)).filter(Boolean))
      const artifactIds = new Set(referenceRows.map((row) => cleanToken(row.evidence_artifact_id)).filter(Boolean))
      const referenceLabelers = new Set(referenceRows.map((row) => cleanToken(row.strategy_labeler_version)).filter(Boolean))
      const referenceContracts = new Set(referenceRows.map((row) => cleanToken(row.feature_contract_version)).filter(Boolean))
      if (
        !referenceRows.length
        || producerRunIds.size !== 1
        || checksums.size !== 1
        || artifactIds.size !== 1
        || referenceLabelers.size !== 1
        || referenceContracts.size !== 1
      ) {
        throw new Error('reference_lineage_incomplete')
      }
      const referenceLabeler = [...referenceLabelers][0]
      const sourceReferenceContractVersion = [...referenceContracts][0]
      const rawReferences = [...new Map(referenceRows.map((row) => [cleanToken(row.symbol), row])).values()]

      const producerRunId = [...producerRunIds][0]
      const artifactEvidence = await options.resolveHistoricalArtifactEvidence?.(date, producerRunId) ?? null
      const { applyStrategyRouteRecoveryScores } = await import('./strategyRouteRecoveryPacket')
      const references = artifactEvidence?.route_recovery_packet_ready
        ? applyStrategyRouteRecoveryScores(
            rawReferences, artifactEvidence.route_recovery_scores, date, producerRunId,
          )
        : rawReferences
      const referenceBySymbol = new Map(references.map((row) => [cleanToken(row.symbol), row]))
      const acceptedHistoricalSourceLabelers = new Set([
        ...STRATEGY_FORMAL_LABELER_VERSIONS,
        'strategy-labeler-v1',
      ])
      const artifactBackedV1Carrier = referenceLabeler === 'strategy-decision-log-pit-reconstruction-v6'
        && artifactEvidence?.source_labeler_version === 'strategy-labeler-v1'
        && artifactEvidence.candidate_count === references.length
      if (!acceptedHistoricalSourceLabelers.has(referenceLabeler) && !artifactBackedV1Carrier) {
        throw new Error(`strategy_matrix_source_labeler_unsupported:${date}:${referenceLabeler || 'missing'}`)
      }
      const productionPolicySourceLabeler = artifactBackedV1Carrier
        ? artifactEvidence.source_labeler_version
        : referenceLabeler
      const sourceMatrixRun = await db.prepare(`
        SELECT status, labeler_version, strategy_registry_checksum, reference_contract_version,
               reference_candidate_count, strategy_count, expected_cell_count, persisted_cell_count
          FROM strategy_label_matrix_runs_v4
         WHERE producer_run_id=?
      `).bind(producerRunId).first<{
        status?: string | null
        labeler_version?: string | null
        strategy_registry_checksum?: string | null
        reference_contract_version?: string | null
        reference_candidate_count?: number | string | null
        strategy_count?: number | string | null
        expected_cell_count?: number | string | null
        persisted_cell_count?: number | string | null
      }>()
      const sourceMatrixLabeler = cleanToken(sourceMatrixRun?.labeler_version)
      const referenceChecksum = [...checksums][0]
      const legacyMatureCarrier = sourceReferenceContractVersion === SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION
        && referenceLabeler === STRATEGY_FORMAL_LABELER_LEGACY_VERSION
        && sourceMatrixLabeler === STRATEGY_FORMAL_LABELER_LEGACY_VERSION
      const currentCarrier = sourceReferenceContractVersion === SELECTION_REFERENCE_CONTRACT_VERSION
        && acceptedHistoricalSourceLabelers.has(referenceLabeler)
      if (
        !sourceMatrixRun
        || sourceMatrixRun.status !== 'ready'
        || (!acceptedHistoricalSourceLabelers.has(sourceMatrixLabeler) && !artifactBackedV1Carrier)
        || sourceMatrixLabeler !== referenceLabeler
        || cleanToken(sourceMatrixRun.strategy_registry_checksum) !== referenceChecksum
        || cleanToken(sourceMatrixRun.reference_contract_version) !== sourceReferenceContractVersion
        || (!legacyMatureCarrier && !currentCarrier && !artifactBackedV1Carrier)
        || Number(sourceMatrixRun.reference_candidate_count ?? 0) !== references.length
        || Number(sourceMatrixRun.expected_cell_count ?? 0) <= 0
        || Number(sourceMatrixRun.persisted_cell_count ?? 0) !== Number(sourceMatrixRun.expected_cell_count ?? 0)
      ) {
        throw new Error(`strategy_matrix_source_lineage_invalid:${date}:${sourceMatrixLabeler || 'missing'}`)
      }
      const loadDecisionGrid = async () => db.prepare(`
        SELECT d.date, d.symbol, d.name, d.strategy_id, d.strategy_version,
               d.strategy_status, d.alpha_bucket, d.evaluable, d.evaluability_status,
               d.evaluation_contract_version
          FROM strategy_decision_log d
         WHERE d.date=?
           AND EXISTS (
             SELECT 1 FROM selection_reference_snapshots_v1 r
              WHERE r.signal_date=d.date AND r.symbol=d.symbol
                AND r.producer_run_id=?
                 AND r.hard_gate_passed=1
           )
         ORDER BY d.symbol, d.strategy_id, d.strategy_version
      `).bind(date, producerRunId).all<HistoricalStrategyDecisionRowV5>()
      let decisions = (await loadDecisionGrid()).results ?? []
      const referenceSymbols = new Set(references.map((row) => cleanToken(row.symbol)))
      let strategyKeys = new Set(decisions.map((row) => row.strategy_id + '|' + row.strategy_version))
      let expectedCells = referenceSymbols.size * strategyKeys.size
      if ((!strategyKeys.size || decisions.length !== expectedCells) && options.repairHistoricalDecisionGrid) {
        await options.repairHistoricalDecisionGrid(date, producerRunId, db)
        decisions = (await loadDecisionGrid()).results ?? []
        strategyKeys = new Set(decisions.map((row) => row.strategy_id + '|' + row.strategy_version))
        expectedCells = referenceSymbols.size * strategyKeys.size
      }
      if (!strategyKeys.size || decisions.length !== expectedCells) {
        throw new Error(`decision_grid_incomplete:${decisions.length}/${expectedCells}`)
      }
      if (
        Number(sourceMatrixRun.strategy_count ?? 0) !== strategyKeys.size
        || Number(sourceMatrixRun.expected_cell_count ?? 0) !== expectedCells
      ) {
        throw new Error(`strategy_matrix_source_coverage_invalid:${date}:${sourceMatrixRun.expected_cell_count ?? 0}/${expectedCells}`)
      }
      const labelerVersion = STRATEGY_EVIDENCE_RECONSTRUCTION_LABELER_VERSION
      const expectedMatrixRows = references.length * strategyKeys.size
      const { specs: registrySpecs } = await listStrategySpecsForLearning(db, {
        asOfDate: date,
        includeRetired: true,
      })
      const historicalStatusByKey = new Map<string, StrategySpecStatus>()
      for (const row of decisions) {
        const key = row.strategy_id + '|' + row.strategy_version
        const existingStatus = historicalStatusByKey.get(key)
        if (existingStatus && existingStatus !== row.strategy_status) {
          throw new Error('matrix_strategy_status_inconsistent:' + key + ':' + existingStatus + '/' + row.strategy_status)
        }
        historicalStatusByKey.set(key, row.strategy_status)
      }
      const effectiveSpecs = registrySpecs
        .filter((spec) => strategyKeys.has(spec.id + '|' + spec.version))
        .map((spec) => ({
          ...spec,
          status: historicalStatusByKey.get(spec.id + '|' + spec.version) ?? spec.status,
        }))
      const specByKey = new Map(effectiveSpecs.map((spec) => [
        spec.id + '|' + spec.version,
        spec,
      ]))
      const strategyIds = [...new Set(decisions.map((row) => row.strategy_id))].sort()
      const productionPolicy = productionPolicySourceLabeler === 'strategy-labeler-v1'
        ? await loadLegacyStrategyProductionWeightsBefore(db, date, strategyIds)
        : await loadStrategyProductionPolicyForHistoricalReconstructionBefore(db, date, strategyIds)
      const implicitLegacyWeights = productionPolicy == null
        && productionPolicySourceLabeler === 'strategy-labeler-v1'
        ? resolveLegacyImplicitUnitWeightsBeforeFirewall(date, strategyIds)
        : null
      const strategyWeights = productionPolicy == null
        ? implicitLegacyWeights?.strategy_weights
        : 'state' in productionPolicy
          ? productionPolicy.state.strategy_weights
          : productionPolicy.strategy_weights
      const productionWeightEvidence = productionPolicy == null
        ? implicitLegacyWeights?.evidence ?? null
        : 'state' in productionPolicy
          ? {
              source: 'persisted_strategy_production_policy' as const,
              policy_id: productionPolicy.state.policy_id,
              knowledge_cutoff_date: productionPolicy.state.knowledge_cutoff_date,
              checksum: productionPolicy.checksum,
              reconstruction_receipt: 'reconstruction_receipt' in productionPolicy
                ? productionPolicy.reconstruction_receipt
                : null,
            }
          : {
              source: 'persisted_strategy_production_policy' as const,
              policy_id: productionPolicy.policy_id,
              knowledge_cutoff_date: productionPolicy.knowledge_cutoff_date,
              checksum: productionPolicy.checksum,
            }
      const productionPolicyId = productionPolicy == null
        ? 'implicit_runtime_default_unit_weights'
        : 'state' in productionPolicy ? productionPolicy.state.policy_id : productionPolicy.policy_id
      const productionPolicyKnowledgeCutoffDate = productionPolicy == null
        ? implicitLegacyWeights?.evidence.firewall_materialization_date ?? null
        : 'state' in productionPolicy
          ? productionPolicy.state.knowledge_cutoff_date
          : productionPolicy.knowledge_cutoff_date
      const productionPolicyChecksum = productionPolicy?.checksum
        ?? (implicitLegacyWeights
          ? (await sha256Text(JSON.stringify({
              strategy_weights: implicitLegacyWeights.strategy_weights,
              evidence: implicitLegacyWeights.evidence,
            }))).replace(/^sha256:/, '')
          : null)
      const productionPolicySourceContract = productionPolicy == null
        ? implicitLegacyWeights?.evidence.contract_version ?? null
        : 'reconstruction_receipt' in productionPolicy
          ? productionPolicy.reconstruction_receipt.source_contract
          : 'legacy-firewall-v1'
      if (!strategyWeights || !productionWeightEvidence) {
        throw new Error(`strategy_production_policy_pit_missing:${date}`)
      }
      if (
        !productionPolicyId
        || !productionPolicyKnowledgeCutoffDate
        || productionPolicyKnowledgeCutoffDate >= date
        || !/^[a-f0-9]{64}$/.test(String(productionPolicyChecksum ?? ''))
        || !productionPolicySourceContract
      ) {
        throw new Error(`strategy_production_policy_lineage_incomplete:${date}`)
      }
      if (artifactBackedV1Carrier && (
        artifactEvidence.strategy_count !== strategyKeys.size
        || artifactEvidence.expected_cell_count !== expectedMatrixRows
        || artifactEvidence.matrix_coverage_ratio !== 1
      )) {
        throw new Error(`strategy_artifact_source_coverage_invalid:${date}:${artifactEvidence.expected_cell_count}/${expectedMatrixRows}`)
      }
      const decisionContractComplete = decisions.every((row) => (
        cleanToken(row.evaluation_contract_version) === 'strategy-evaluation-v2'
        && (Number(row.evaluable) === 0 || Number(row.evaluable) === 1)
      ))
      let projectedExistingMatrix = false
      if (decisionContractComplete) {
        // A summarised run answers the matrix counts from its header; only the
        // reference count is read. Unsummarised runs count the cells as before.
        const projectionHeader = await db.prepare(`
          SELECT mr.status, mr.reference_candidate_count, mr.strategy_count,
                 mr.expected_cell_count, mr.persisted_cell_count,
                 mr.labeler_version, mr.reference_contract_version,
                 ${matrixRunSummaryUsable('mr')} AS summary_usable,${MATRIX_RUN_SUMMARY_SELECT},
                 (SELECT COUNT(*) FROM selection_reference_snapshots_v1 sr
                   WHERE sr.signal_date=mr.signal_date AND sr.producer_run_id=mr.producer_run_id
                     AND sr.strategy_labeler_version=mr.labeler_version
                     AND sr.strategy_registry_checksum=mr.strategy_registry_checksum
                     AND sr.feature_contract_version=mr.reference_contract_version) AS reference_contract_rows
            FROM strategy_label_matrix_runs_v4 mr
           WHERE mr.producer_run_id=? AND mr.signal_date=?
        `).bind(MATRIX_RUN_SUMMARY_VERSION, producerRunId, date).first<any>()
        const projectionSummary = matrixRunSummaryCounts(projectionHeader)
        const projectionSource = projectionSummary ? {
          ...projectionHeader,
          matrix_rows: projectionSummary.matrixRows,
          contract_rows: projectionSummary.contractRows,
          matched_rows: projectionSummary.matchedRows,
          threshold_evidence_rows: projectionSummary.thresholdEvidenceRows,
        } : await db.prepare(`
          SELECT mr.status, mr.reference_candidate_count, mr.strategy_count,
                 mr.expected_cell_count, mr.persisted_cell_count,
                 mr.labeler_version, mr.reference_contract_version,
                 COUNT(m.symbol) AS matrix_rows,
                 SUM(CASE
                   WHEN m.labeler_version=mr.labeler_version
                    AND m.strategy_registry_checksum=mr.strategy_registry_checksum
                    AND m.reference_contract_version=mr.reference_contract_version
                   THEN 1 ELSE 0 END) AS contract_rows,
                 (SELECT COUNT(*) FROM selection_reference_snapshots_v1 sr
                   WHERE sr.signal_date=mr.signal_date AND sr.producer_run_id=mr.producer_run_id
                     AND sr.strategy_labeler_version=mr.labeler_version
                     AND sr.strategy_registry_checksum=mr.strategy_registry_checksum
                     AND sr.feature_contract_version=mr.reference_contract_version) AS reference_contract_rows,
                 SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END) AS matched_rows,
                 SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0 THEN 1 ELSE 0 END) AS threshold_evidence_rows
            FROM strategy_label_matrix_runs_v4 mr
            LEFT JOIN strategy_label_matrix_v4 m
              ON m.signal_date=mr.signal_date AND m.producer_run_id=mr.producer_run_id
           WHERE mr.signal_date=? AND mr.producer_run_id=?
           GROUP BY mr.producer_run_id
        `).bind(date, producerRunId).first<any>()
        const projectionSourceReady = projectionSource?.status === 'ready'
          && Number(projectionSource.reference_candidate_count) === references.length
          && Number(projectionSource.strategy_count) === strategyKeys.size
          && Number(projectionSource.expected_cell_count) === expectedMatrixRows
          && Number(projectionSource.persisted_cell_count) === expectedMatrixRows
          && STRATEGY_FORMAL_LABELER_VERSIONS.some((version) => version === cleanToken(projectionSource.labeler_version))
          && cleanToken(projectionSource.reference_contract_version) === sourceReferenceContractVersion
          && Number(projectionSource.matrix_rows) === expectedMatrixRows
          && Number(projectionSource.contract_rows) === expectedMatrixRows
          && Number(projectionSource.reference_contract_rows) === references.length
          && Number(projectionSource.matched_rows) > 0
          && Number(projectionSource.threshold_evidence_rows) === Number(projectionSource.matched_rows)
        if (projectionSourceReady && !artifactBackedV1Carrier) {
          const frozenProjection = projectionSummary ? {
            matrix_rows: projectionSummary.challengerProjectionRows,
            reference_rows: Number((await db.prepare(`
              SELECT COUNT(*) reference_rows FROM selection_reference_snapshots_v1
               WHERE signal_date=? AND producer_run_id=? AND hard_gate_passed=1
                 AND strategy_challenger_affinity_version=?
            `).bind(date, producerRunId, STRATEGY_AFFINITY_CHALLENGER_VERSION)
              .first<{ reference_rows: number }>())?.reference_rows ?? 0),
          } : await db.prepare(`
            SELECT
              (SELECT COUNT(*) FROM strategy_label_matrix_v4
                WHERE signal_date=? AND producer_run_id=? AND challenger_affinity_version=?) matrix_rows,
              (SELECT COUNT(*) FROM selection_reference_snapshots_v1
                WHERE signal_date=? AND producer_run_id=? AND hard_gate_passed=1
                  AND strategy_challenger_affinity_version=?) reference_rows
          `).bind(date, producerRunId, STRATEGY_AFFINITY_CHALLENGER_VERSION,
            date, producerRunId, STRATEGY_AFFINITY_CHALLENGER_VERSION,
          ).first<{ matrix_rows: number; reference_rows: number }>()
          // A complete native projection is original evidence, not a request
          // to recompute its affinities using today's evaluator/configuration.
          const frozenProjectionComplete = Number(frozenProjection?.matrix_rows) === expectedMatrixRows
            && Number(frozenProjection?.reference_rows) === references.length
          if (!frozenProjectionComplete) {
          const regime = await options.resolveHistoricalRegime?.(date) ?? artifactEvidence?.regime ?? null
          if (!regime) throw new Error(`strategy_regime_pit_missing:${date}`)
          // The projection rewrites challenger cells: drop the run's count
          // summary first so a partial projection is never read as complete.
          await withDomainTransaction(db, 'learning', [advisoryLock('learning', `learning:selection_evidence_run:${producerRunId}`)], async () => {
          await db.prepare(MATRIX_RUN_SUMMARY_CLEAR_SQL).bind(producerRunId, date).run()
          const projectionUpdates: D1PreparedStatement[] = []
          for (const key of strategyKeys) {
            const spec = specByKey.get(key)
            if (!spec) throw new Error('matrix_strategy_spec_version_missing:' + key)
            const policy = resolveStrategyThresholdMarginAffinityPolicy(spec, { regime, strategyWeights })
            const affinityScale = 100 * policy.configuredWeight * policy.regimeWeight * policy.statusMultiplier
            projectionUpdates.push(markRowImageStatement(db.prepare(`
              UPDATE strategy_label_matrix_v4
                 SET production_owner=?,
                     challenger_affinity=CASE
                       WHEN evaluable=1 AND strategy_hit=1
                       THEN ROUND(MIN(100.0, MAX(0.0, COALESCE(match_strength, 0) * ?)), 3)
                       ELSE 0
                     END,
                     challenger_affinity_version=?
               WHERE signal_date=? AND producer_run_id=?
                 AND strategy_id=? AND strategy_version=?
            `).bind(
              policy.productionOwner ? 1 : 0,
              affinityScale,
              STRATEGY_AFFINITY_CHALLENGER_VERSION,
              date, producerRunId, spec.id, spec.version,
            ), {
              op: 'update',
              table: 'strategy_label_matrix_v4',
              pk: ['signal_date', 'symbol', 'producer_run_id', 'strategy_id', 'strategy_version'],
              columns: ['production_owner', 'challenger_affinity', 'challenger_affinity_version'],
            }))
          }
          for (let offset = 0; offset < projectionUpdates.length; offset += STRATEGY_LEARNING_D1_BATCH_SIZE) {
            await db.batch(projectionUpdates.slice(offset, offset + STRATEGY_LEARNING_D1_BATCH_SIZE))
          }
          await db.prepare(`
            UPDATE selection_reference_snapshots_v1
               SET strategy_challenger_affinity_version=?
             WHERE signal_date=? AND producer_run_id=?
          `).bind(STRATEGY_AFFINITY_CHALLENGER_VERSION, date, producerRunId).run()
          await markRowImageStatement(
            db.prepare(matrixRunSummaryRefreshSql())
              .bind(...matrixRunSummaryRefreshBinds(producerRunId, date)),
            MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC,
          ).run()
          })
          }
          projectedExistingMatrix = true
        }
      }
      const contextResult = projectedExistingMatrix ? null : await db.prepare(`
        SELECT d.symbol, d.context_json,
               c.raw_signals_json AS context_raw_signals_json,
               c.current_price AS context_current_price,
               c.industry AS context_industry
          FROM strategy_decision_log d
          LEFT JOIN strategy_candidate_contexts c ON c.context_id=d.context_id
         WHERE d.date=?
           AND EXISTS (
             SELECT 1 FROM selection_reference_snapshots_v1 r
              WHERE r.signal_date=d.date AND r.symbol=d.symbol
                AND r.producer_run_id=?
                 AND r.hard_gate_passed=1
           )
         GROUP BY d.symbol
      `).bind(date, producerRunId).all<HistoricalStrategyContextRowV5>()
      const contextBySymbol = new Map((contextResult?.results ?? []).map((row) => [row.symbol, row]))
      const historicalEvidenceOptions = { evidenceMode: 'historical_replay' as const }
      const historicalCandidateBySymbol = new Map<string, StrategyCandidateInput>()
      const resolveHistoricalCandidate = (row: HistoricalStrategyDecisionRowV5): StrategyCandidateInput => {
        const cached = historicalCandidateBySymbol.get(row.symbol)
        if (cached) return cached
        const context = contextBySymbol.get(row.symbol)
        const fullContext = parseJson<any>(context?.context_json, {})
        const contextRaw = parseJson<Record<string, any>>(context?.context_raw_signals_json, {})
        const rawSignals = Object.keys(contextRaw).length
          ? Object.fromEntries(Object.entries(contextRaw).filter(([name]) => name !== 'score_v2'))
          : fullContext?.candidate?.raw_signals ?? null
        const candidateInput: StrategyCandidateInput = {
          symbol: row.symbol,
          name: row.name ?? undefined,
          industry: firstCleanToken(context?.context_industry, fullContext?.candidate?.industry) ?? undefined,
          market_segment: referenceBySymbol.get(cleanToken(row.symbol))?.market_segment ?? undefined,
          current_price: firstFinite(context?.context_current_price, fullContext?.candidate?.current_price),
          raw_signals: rawSignals,
          score_v2: contextRaw.score_v2 ?? fullContext?.score_v2 ?? null,
        }
        const candidate: StrategyCandidateInput = {
          ...candidateInput,
          raw_signals: deriveStrategyRawSignals(candidateInput, historicalEvidenceOptions),
        }
        historicalCandidateBySymbol.set(row.symbol, candidate)
        return candidate
      }

      const decisionUpdates: D1PreparedStatement[] = []
      let evaluableRows = projectedExistingMatrix
        ? decisions.filter((row) => row.evaluability_status === 'EVALUABLE' && Number(row.evaluable) === 1).length : 0
      let unavailableRows = projectedExistingMatrix
        ? decisions.filter((row) => Number(row.evaluable) === 0
          && !isNotApplicableStrategyEvaluability(row.evaluability_status)).length
        : 0
      const rebuilt = projectedExistingMatrix ? [] : decisions.map((row) => {
        const key = row.strategy_id + '|' + row.strategy_version
        const spec = specByKey.get(key)
        const context = contextBySymbol.get(row.symbol)
        const candidate = resolveHistoricalCandidate(row)
        const evaluability = spec
          ? assessStrategySpecEvaluability(candidate, spec, historicalEvidenceOptions)
          : {
              evaluable: false,
              missingSignals: [],
              missingFeatureRefs: [],
              unavailableReasons: ['historical_strategy_spec_version_missing'],
              signalDiagnostics: [],
            }
        const classification = spec
          ? classifyStrategyEvaluability({
              spec,
              specValid: true,
              evaluable: evaluability.evaluable,
              unavailableReasons: evaluability.unavailableReasons,
            })
          : {
              status: 'INVALID_SPEC' as const, evaluable: 0 as const,
              reason: 'historical_strategy_spec_version_missing', denominator: 'data_quality' as const,
            }
        const assessment = spec && classification.evaluable === 1
          ? assessCandidateAgainstStrategySpecs(candidate, [spec], historicalEvidenceOptions)
          : { matches: [], tags: [], watchPoints: [] }
        const match = classification.evaluable === 1 ? assessment.matches[0] ?? null : null
        const matched = match != null
        const unavailableReason = classification.reason
        if (classification.evaluable === 1) evaluableRows += 1
        else if (!isNotApplicableStrategyEvaluability(classification.status)) unavailableRows += 1
        const evidence = {
          pit_reconstruction: {
            schema_version: 'strategy-decision-pit-reconstruction-v5',
            source: context?.context_raw_signals_json ? 'strategy_candidate_contexts' : 'strategy_decision_context',
            source_labeler_version: referenceLabeler,
            output_labeler_version: labelerVersion,
            canonical_artifact_source: artifactEvidence ? {
              artifact_id: artifactEvidence.artifact_id,
              artifact_checksum: artifactEvidence.artifact_checksum,
              canonical_at: artifactEvidence.canonical_at,
              source_labeler_version: artifactEvidence.source_labeler_version,
            } : null,
            production_weight_source: productionWeightEvidence,
            strategy_id: row.strategy_id,
            strategy_version: row.strategy_version,
            evaluability,
            evaluability_status: classification.status,
            matched,
            assessment,
            knowledge_cutoff: date,
            no_lookahead: true,
          },
        }
        const decisionRowNeedsUpdate = artifactBackedV1Carrier
          || cleanToken(row.evaluation_contract_version) !== 'strategy-evaluation-v2'
          || cleanToken(row.evaluability_status) === 'UNKNOWN_LEGACY'
        if (decisionRowNeedsUpdate) {
          decisionUpdates.push(markRowImageStatement(db.prepare(`
            UPDATE strategy_decision_log
               SET evaluable=?, evaluability_status=?, unavailable_reason=?,
                   evaluation_contract_version='strategy-evaluation-v2',
                   matched=?, match_score=?, reason_code=?, evidence_json=json_patch(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, ?)
             WHERE date=? AND symbol=? AND strategy_id=? AND strategy_version=?
          `).bind(
            classification.evaluable,
            classification.status,
            unavailableReason,
            matched ? 1 : 0,
            matchScore(candidate, matched, historicalEvidenceOptions.evidenceMode),
            isNotApplicableStrategyEvaluability(classification.status)
              ? 'strategy_spec_not_applicable:' + unavailableReason
              : classification.evaluable === 1 ? (matched ? 'strategy_spec_matched' : 'strategy_spec_no_match') : 'strategy_spec_unavailable:' + unavailableReason,
            JSON.stringify(evidence),
            date, row.symbol, row.strategy_id, row.strategy_version,
          ), {
            op: 'update',
            table: 'strategy_decision_log',
            pk: ['decision_id'],
            columns: [
              'evaluable', 'evaluability_status', 'unavailable_reason',
              'evaluation_contract_version', 'matched', 'match_score', 'reason_code', 'evidence_json',
            ],
            extraReturningColumns: ['date'],
          }))
        }
        return { row, spec, candidate, evaluability, matched, match }
      })
      for (let offset = 0; offset < decisionUpdates.length; offset += STRATEGY_LEARNING_D1_BATCH_SIZE) {
        await db.batch(decisionUpdates.slice(offset, offset + STRATEGY_LEARNING_D1_BATCH_SIZE))
      }

      const existingMatrix = await db.prepare(`
        SELECT signal_date, status, reference_candidate_count, strategy_count, expected_cell_count,
               persisted_cell_count, strategy_registry_checksum, labeler_version, reference_contract_version
          FROM strategy_label_matrix_runs_v4
         WHERE producer_run_id=?
      `).bind(producerRunId).first<any>()
      // The summary counts contract rows against the header's own reference
      // contract; it stands in only when that equals the reference rows' one.
      const existingMatrixSummary = existingMatrix
        && cleanToken(existingMatrix.reference_contract_version) === sourceReferenceContractVersion
        ? await readMatrixRunSummary(
            db, cleanToken(existingMatrix.signal_date), producerRunId, STRATEGY_AFFINITY_CHALLENGER_VERSION,
          )
        : null
      const existingMatrixCoverage = existingMatrixSummary ? {
        count: existingMatrixSummary.matrixRows,
        contract_rows: existingMatrixSummary.contractRows,
        matched_rows: existingMatrixSummary.matchedRows,
        threshold_evidence_rows: existingMatrixSummary.thresholdEvidenceRows,
        challenger_projection_rows: existingMatrixSummary.challengerProjectionRows,
        projected_threshold_rows: existingMatrixSummary.projectedThresholdRows,
      } : existingMatrix
        ? await db.prepare(`
          SELECT COUNT(*) AS count,
                 SUM(CASE WHEN labeler_version=? AND strategy_registry_checksum=? AND reference_contract_version=? THEN 1 ELSE 0 END) AS contract_rows,
                 SUM(CASE WHEN evaluable=1 AND strategy_hit=1 THEN 1 ELSE 0 END) AS matched_rows,
                 SUM(CASE WHEN evaluable=1 AND strategy_hit=1 AND affinity_evidence_count>0 THEN 1 ELSE 0 END) AS threshold_evidence_rows,
                 SUM(CASE WHEN challenger_affinity_version=? THEN 1 ELSE 0 END) AS challenger_projection_rows,
                 SUM(CASE WHEN evaluable=1 AND strategy_hit=1 AND affinity_evidence_count>0 AND challenger_affinity_version=? THEN 1 ELSE 0 END) AS projected_threshold_rows
            FROM strategy_label_matrix_v4
           WHERE signal_date=? AND producer_run_id=?
        `).bind(
          cleanToken(existingMatrix.labeler_version),
          cleanToken(existingMatrix.strategy_registry_checksum),
          sourceReferenceContractVersion,
          STRATEGY_AFFINITY_CHALLENGER_VERSION,
          STRATEGY_AFFINITY_CHALLENGER_VERSION,
          // Matrix cells carry their run's signal_date; the date keeps this on the PK prefix.
          cleanToken(existingMatrix.signal_date),
          producerRunId,
        ).first<{
          count: number | string
          contract_rows: number | string
          matched_rows: number | string
          threshold_evidence_rows: number | string
          challenger_projection_rows: number | string
          projected_threshold_rows: number | string
        }>()
        : null
      const existingMatrixRows = Number(existingMatrixCoverage?.count ?? 0)
      const existingMatrixContractRows = Number(existingMatrixCoverage?.contract_rows ?? 0)
      const existingMatrixMatchedRows = Number(existingMatrixCoverage?.matched_rows ?? 0)
      const existingMatrixThresholdEvidenceRows = Number(existingMatrixCoverage?.threshold_evidence_rows ?? 0)
      const existingMatrixProjectionRows = Number(existingMatrixCoverage?.challenger_projection_rows ?? 0)
      const existingMatrixProjectedThresholdRows = Number(existingMatrixCoverage?.projected_threshold_rows ?? 0)
      let matrixRows = 0
      const reusableExistingMatrix = existingMatrix?.status === 'ready'
        && cleanToken(existingMatrix.signal_date) === date
        && !artifactBackedV1Carrier
        && Number(existingMatrix.reference_candidate_count) === references.length
        && Number(existingMatrix.strategy_count) === strategyKeys.size
        && Number(existingMatrix.expected_cell_count) === expectedMatrixRows
        && Number(existingMatrix.persisted_cell_count) === expectedMatrixRows
        && STRATEGY_FORMAL_LABELER_VERSIONS.some((version) => version === cleanToken(existingMatrix.labeler_version))
        && cleanToken(existingMatrix.reference_contract_version) === sourceReferenceContractVersion
        && existingMatrixRows === expectedMatrixRows
        && existingMatrixContractRows === expectedMatrixRows
        && existingMatrixMatchedRows > 0
        && existingMatrixThresholdEvidenceRows === existingMatrixMatchedRows
        && existingMatrixProjectionRows === expectedMatrixRows
        && existingMatrixProjectedThresholdRows === existingMatrixMatchedRows
      if (reusableExistingMatrix) {
        matrixRows = expectedMatrixRows
      } else {
        if (legacyMatureCarrier) {
          throw new Error(`historical_legacy_carrier_projection_incomplete:${date}`)
        }
        const regime = await options.resolveHistoricalRegime?.(date) ?? artifactEvidence?.regime ?? null
        if (!regime) throw new Error(`strategy_regime_pit_missing:${date}`)

        const matrix = rebuilt.map(({ row, spec, candidate }) => {
          if (!spec) throw new Error('matrix_strategy_spec_version_missing:' + row.strategy_id + '|' + row.strategy_version)
          const thresholdAffinity = assessStrategyThresholdMarginAffinity(candidate, spec, { regime, strategyWeights })
          const classification = classifyStrategyEvaluability({
            spec,
            specValid: true,
            evaluable: thresholdAffinity.evaluable,
            unavailableReasons: thresholdAffinity.unavailableReasons,
          })
          return {
            signal_date: date,
            symbol: row.symbol,
            producer_run_id: producerRunId,
            strategy_id: row.strategy_id,
            strategy_version: row.strategy_version,
            strategy_status: row.strategy_status,
            alpha_bucket: row.alpha_bucket,
            family_id: cleanToken(spec.familyId) || 'UNKNOWN',
            production_owner: thresholdAffinity.productionOwner ? 1 : 0,
            strategy_hit: classification.evaluable === 1 && thresholdAffinity.matched ? 1 : 0,
            pre_regime_setup_hit: classification.evaluable === 1 && thresholdAffinity.preRegimeMatched ? 1 : 0,
            regime_eligible: thresholdAffinity.regimeEligible ? 1 : 0,
            formal_veto_reason: classification.evaluable === 1 ? thresholdAffinity.formalVetoReason : null,
            counterfactual_affinity: classification.evaluable === 1 ? thresholdAffinity.counterfactualAffinity : 0,
            counterfactual_production_effect: 0 as const,
            evaluable: classification.evaluable,
            evaluability_status: classification.status,
            unavailable_reason: classification.reason,
            weak_label: thresholdAffinity.matched ? 1 : 0,
            affinity: thresholdAffinity.matched ? 1 : 0,
            affinity_version: 'strategy-affinity-binary-pit-reconstruction-v1',
            match_strength: thresholdAffinity.match?.matchStrength ?? 0,
            threshold_margin: thresholdAffinity.match?.thresholdMargin ?? 0,
            affinity_evidence_count: thresholdAffinity.match?.evidenceCount ?? 0,
            position_weight: 0,
            challenger_affinity: thresholdAffinity.challengerAffinity,
            challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
            challenger_position_weight: 0,
            overlap: 0,
            labeler_version: labelerVersion,
            strategy_registry_checksum: [...checksums][0],
          }
        })
        const persisted = await persistSelectionEvidenceV4(db, {
          signalDate: date,
          producerRunId,
          references: references.map((row) => ({
            signal_date: date,
            symbol: cleanToken(row.symbol),
            producer_run_id: producerRunId,
            name: cleanToken(row.name) || null,
            market_segment: cleanToken(row.market_segment) || null,
            sector: cleanToken(row.sector) || null,
            strategy_selected: Number(row.strategy_selected) === 1 ? 1 : 0,
            selection_stage: cleanToken(row.selection_stage) || 'l1_labeled_observe',
            rejection_reason: cleanToken(row.rejection_reason) || null,
            score_v2: finiteNumber(row.score_v2),
            score_components: typeof row.score_components === 'string' ? row.score_components : null,
            feature_available: Number(row.feature_available) === 1 ? 1 : 0,
            feature_rejection_reason: cleanToken(row.feature_rejection_reason) || null,
            strategy_labeler_version: labelerVersion,
            strategy_affinity_version: cleanToken(row.strategy_affinity_version)
              || 'strategy-affinity-binary-pit-reconstruction-v1',
            strategy_router_version: cleanToken(row.strategy_router_version) || null,
            strategy_router_score: finiteNumber(row.strategy_router_score),
            strategy_challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
            strategy_challenger_route_version: cleanToken(row.strategy_challenger_route_version) || null,
            strategy_challenger_route_score: finiteNumber(row.strategy_challenger_route_score),
            strategy_registry_checksum: [...checksums][0],
          })),
          matrix,
          strategyCount: strategyKeys.size,
          strategyRegistryChecksum: [...checksums][0],
          labelerVersion,
          evidenceArtifactId: [...artifactIds][0],
        }, options.identityDb ?? db)
        matrixRows = persisted.matrixRows
      }
      const marginSummary = await readMatrixRunSummary(db, date, producerRunId, STRATEGY_AFFINITY_CHALLENGER_VERSION)
      const marginCoverage = marginSummary ? {
        matched_rows: marginSummary.matchedRows,
        threshold_evidence_rows: marginSummary.thresholdEvidenceRows,
        challenger_projection_rows: marginSummary.challengerProjectionRows,
        projected_threshold_rows: marginSummary.projectedThresholdRows,
      } : await db.prepare(`
        SELECT
          SUM(CASE WHEN evaluable=1 AND strategy_hit=1 THEN 1 ELSE 0 END) matched_rows,
          SUM(CASE WHEN evaluable=1 AND strategy_hit=1 AND affinity_evidence_count>0 THEN 1 ELSE 0 END) threshold_evidence_rows,
          SUM(CASE WHEN challenger_affinity_version=? THEN 1 ELSE 0 END) challenger_projection_rows,
          SUM(CASE WHEN evaluable=1 AND strategy_hit=1 AND affinity_evidence_count>0 AND challenger_affinity_version=? THEN 1 ELSE 0 END) projected_threshold_rows
          FROM strategy_label_matrix_v4
         WHERE signal_date=? AND producer_run_id=?
      `).bind(STRATEGY_AFFINITY_CHALLENGER_VERSION, STRATEGY_AFFINITY_CHALLENGER_VERSION, date, producerRunId).first<{
        matched_rows: number | string
        threshold_evidence_rows: number | string
        challenger_projection_rows: number | string
        projected_threshold_rows: number | string
      }>()
      const matchedRows = Number(marginCoverage?.matched_rows ?? 0)
      const thresholdEvidenceRows = Number(marginCoverage?.threshold_evidence_rows ?? 0)
      const challengerProjectionRows = Number(marginCoverage?.challenger_projection_rows ?? 0)
      const projectedThresholdRows = Number(marginCoverage?.projected_threshold_rows ?? 0)
      if (matchedRows <= 0 || thresholdEvidenceRows !== matchedRows) {
        throw new Error(`threshold_margin_evidence_incomplete:${date}:${thresholdEvidenceRows}/${matchedRows}`)
      }
      if (challengerProjectionRows !== expectedMatrixRows || projectedThresholdRows !== matchedRows) {
        throw new Error(`challenger_affinity_projection_incomplete:${date}:${challengerProjectionRows}/${expectedMatrixRows}:${projectedThresholdRows}/${matchedRows}`)
      }
      await materializeStrategyDecisionDailyStats(db, date, {
        canonicalProducerRunId: producerRunId,
        skipEnsure: options.skipEnsure,
      })
      await db.prepare(`
        UPDATE strategy_evidence_rebuild_runs_v5
           SET status='success', candidate_count=?, strategy_count=?, decision_rows=?,
               evaluable_rows=?, unavailable_rows=?, matrix_rows=?,
               source_checksum=?, labeler_version=?, evaluation_contract_version='strategy-evaluation-v2',
               producer_run_id=?, source_reference_contract_version=?,
               production_policy_id=?, production_policy_knowledge_cutoff_date=?,
               production_policy_checksum=?, production_policy_source_contract=?,
               blocker_reason=NULL, updated_at=CURRENT_TIMESTAMP
         WHERE signal_date=?
      `).bind(
        referenceSymbols.size, strategyKeys.size, decisions.length,
        evaluableRows, unavailableRows, matrixRows, [...checksums][0], labelerVersion,
        producerRunId, sourceReferenceContractVersion,
        productionPolicyId, productionPolicyKnowledgeCutoffDate,
        productionPolicyChecksum, productionPolicySourceContract,
        date,
      ).run()
      successfulDates += 1
      rebuiltDecisions += decisions.length
      rebuiltMatrixRows += matrixRows
    } catch (error) {
      const rawReason = error instanceof Error ? error.message : String(error)
      if (rawReason.startsWith('strategy_learning_lease_lost:') || isLearningReadRetryableError(error)) {
        throw error
      }
      await options.assertLease?.()
      const reason = rawReason.slice(0, 500)
      const status = reason.startsWith('reference_lineage_incomplete')
        || reason.startsWith('canonical_screener_run_missing')
        || reason.startsWith('decision_grid_incomplete')
        || reason.startsWith('matrix_strategy_spec_version_missing')
        || reason.startsWith('strategy_matrix_source_labeler_unsupported')
        || reason.startsWith('strategy_matrix_source_lineage_invalid')
        || reason.startsWith('strategy_matrix_source_coverage_invalid')
        || reason.startsWith('historical_legacy_carrier_projection_incomplete')
        || reason.startsWith('strategy_artifact_source_coverage_invalid')
        || reason.startsWith('strategy_production_policy_lineage_incomplete')
        ? 'blocked'
        : 'failed'
      await db.prepare(`
        UPDATE strategy_evidence_rebuild_runs_v5
           SET status=?, labeler_version=?, evaluation_contract_version='strategy-evaluation-v2',
               blocker_reason=?, updated_at=CURRENT_TIMESTAMP
         WHERE signal_date=?
      `).bind(status, STRATEGY_EVIDENCE_RECONSTRUCTION_LABELER_VERSION, reason, date).run()
      blockedDates += 1
    }
  }
  if (candidateDates.length) await refreshStrategyLearningHeads(db, { skipEnsure: options.skipEnsure })
  return {
    attemptedDates: candidateDates.length,
    successfulDates,
    blockedDates,
    rebuiltDecisions,
    rebuiltMatrixRows,
  }
}

export async function drainHistoricalStrategyEvidenceV5(
  db: D1Database,
  options: {
    asOfDate: string
    identityDb?: D1Database
    priorityDate?: string | null
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
    pacer?: LearningReadPacer
    resolveCanonicalScreenerRunIds?: (asOfDate: string) => Promise<Record<string, string>>
    resolveHistoricalRegime?: (signalDate: string) => Promise<string | null>
    resolveHistoricalArtifactEvidence?: (
      signalDate: string,
      producerRunId: string,
    ) => Promise<HistoricalScreenerArtifactEvidence | null>
    repairHistoricalDecisionGrid?: (
      signalDate: string,
      producerRunId: string,
      learningDb?: D1Database,
    ) => Promise<unknown>
  },
): Promise<{
  attemptedDates: number
  successfulDates: number
  blockedDates: number
  rebuiltDecisions: number
  rebuiltMatrixRows: number
  batches: number
  remainingDates: string[]
}> {
  await ensureStrategyLearningTables(db)
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'historical_evidence',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  const pacedDb = createPacedLearningD1(db, pacer)
  const totals = {
    attemptedDates: 0,
    successfulDates: 0,
    blockedDates: 0,
    rebuiltDecisions: 0,
    rebuiltMatrixRows: 0,
    batches: 0,
    remainingDates: [] as string[],
  }
  let completed = false
  try {
    let drained = false
    for (let batch = 0; batch < 4; batch += 1) {
      const pending = await listHistoricalStrategyEvidenceV5Dates(pacedDb, {
        ...options,
        maxDates: 5,
        priorityOnly: false,
      })
      if (!pending.length) {
        drained = true
        break
      }
      const report = await rebuildHistoricalStrategyEvidenceV5(pacedDb, {
        ...options,
        maxDates: 5,
        priorityOnly: false,
        candidateDates: pending,
        skipEnsure: true,
      })
      totals.attemptedDates += report.attemptedDates
      totals.successfulDates += report.successfulDates
      totals.blockedDates += report.blockedDates
      totals.rebuiltDecisions += report.rebuiltDecisions
      totals.rebuiltMatrixRows += report.rebuiltMatrixRows
      totals.batches += 1
      if (report.successfulDates === 0) break
    }
    totals.remainingDates = drained ? [] : await listHistoricalStrategyEvidenceV5Dates(pacedDb, {
      ...options,
      maxDates: 5,
      priorityOnly: false,
    })
    if (totals.remainingDates.length) {
      throw new Error(`formal_strategy_evidence_backlog_not_drained:${totals.remainingDates.join(',')}`)
    }
    completed = true
    return totals
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

type StrategyLearningFinalizerStageRuntime = {
  cachedStageResults?: Record<string, unknown>
  onStageTransition?: (stage: string, status: 'running' | 'cached' | 'success' | 'error', reason?: string) => Promise<void>
  onStageComplete?: (stage: string, result: unknown) => Promise<void>
  assertLease?: (stage: string) => Promise<void>
}

async function emitStrategyLearningFinalizerStage(
  runtime: StrategyLearningFinalizerStageRuntime,
  stage: string,
  status: 'running' | 'cached' | 'success' | 'error',
  reason?: string,
): Promise<void> {
  try {
    await runtime.onStageTransition?.(stage, status, reason)
  } catch (error) {
    console.warn(`[StrategyLearningFinalizer] telemetry_failed stage=${stage} status=${status}`, error)
  }
}

export async function runStrategyLearningFinalizerStage<T>(
  stage: string,
  task: () => Promise<T>,
  runtime: StrategyLearningFinalizerStageRuntime = {},
): Promise<T> {
  await runtime.assertLease?.(stage)
  if (Object.prototype.hasOwnProperty.call(runtime.cachedStageResults ?? {}, stage)) {
    await emitStrategyLearningFinalizerStage(runtime, stage, 'cached')
    return runtime.cachedStageResults?.[stage] as T
  }
  const startedAt = Date.now()
  await emitStrategyLearningFinalizerStage(runtime, stage, 'running')
  try {
    const result = await task()
    await runtime.assertLease?.(stage)
    try {
      await runtime.onStageComplete?.(stage, result ?? null)
    } catch (error) {
      console.warn(`[StrategyLearningFinalizer] checkpoint_failed stage=${stage}`, error)
    }
    await runtime.assertLease?.(stage)
    await emitStrategyLearningFinalizerStage(runtime, stage, 'success', `duration_ms=${Date.now() - startedAt}`)
    return result
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error)
    if (reason.startsWith('strategy_learning_lease_lost:')) throw error
    try {
      await runtime.assertLease?.(stage)
    } catch (leaseError) {
      throw leaseError
    }
    await emitStrategyLearningFinalizerStage(runtime, stage, 'error', reason)
    if (reason.startsWith('strategy_learning_finalizer_stage_failed:')) throw error
    throw new Error(`strategy_learning_finalizer_stage_failed:${stage}:${reason}`)
  }
}

export async function finalizeStrategyLearningEvidenceV5(
  db: D1Database,
  date: string,
  options: {
    allowPromotion?: boolean
    persistPolicy?: boolean
    beforePromotion?: (context: {
      learningDb: D1Database
      pacer: LearningReadPacer
    }) => Promise<unknown>
    identityDb?: D1Database
    historicalPriorityDate?: string | null
    pagePauseMs?: number
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
    resolveCanonicalScreenerRunIds?: (asOfDate: string) => Promise<Record<string, string>>
    resolveHistoricalRegime?: (signalDate: string) => Promise<string | null>
    resolveHistoricalArtifactEvidence?: (
      signalDate: string,
      producerRunId: string,
    ) => Promise<HistoricalScreenerArtifactEvidence | null>
    repairHistoricalDecisionGrid?: (
      signalDate: string,
      producerRunId: string,
      learningDb?: D1Database,
    ) => Promise<unknown>
    cachedStageResults?: Record<string, unknown>
    onStageTransition?: StrategyLearningFinalizerStageRuntime['onStageTransition']
    onStageComplete?: StrategyLearningFinalizerStageRuntime['onStageComplete']
    assertLease?: StrategyLearningFinalizerStageRuntime['assertLease']
  } = {},
) {
  const { materializeCanonicalSelectionLabelsV4 } = await import('./canonicalSelectionLabels')
  const { reconcileSelectionDecisionEvidenceV4 } = await import('./selectionReferenceEvidence')
  const { refreshStrategyMarginalEdgeV4 } = await import('./strategyMarginalEdgeV4')
  const canonicalRunIds = await options.resolveCanonicalScreenerRunIds?.(date)
  // Carry the previous stage's final learning-db query cost across stage boundaries
  // so back-to-back stages never burst past D1's 10-second resource window.
  const sharedPacingState = options.pacing?.sharedState ?? createLearningReadPacingSharedState()
  const stagePacing = {
    ...options.pacing,
    sharedState: sharedPacingState,
  }
  const stageLease = (stage: string) =>
    options.assertLease ? () => options.assertLease!(stage) : undefined
  const decisionEvidence = await runStrategyLearningFinalizerStage(
    'decision_evidence',
    () => reconcileSelectionDecisionEvidenceV4(db, date, {
      identityDb: options.identityDb,
      canonicalProducerRunId: canonicalRunIds?.[date],
      pagePauseMs: options.pagePauseMs,
      assertLease: stageLease('decision_evidence'),
      pacing: stagePacing,
    }),
    options,
  )
  const historicalEvidence = await runStrategyLearningFinalizerStage(
    'historical_evidence',
    () => drainHistoricalStrategyEvidenceV5(db, {
      asOfDate: date,
      priorityDate: options.historicalPriorityDate,
      identityDb: options.identityDb,
      pagePauseMs: options.pagePauseMs,
      assertLease: stageLease('historical_evidence'),
      pacing: stagePacing,
      resolveCanonicalScreenerRunIds: options.resolveCanonicalScreenerRunIds,
      resolveHistoricalRegime: options.resolveHistoricalRegime,
      resolveHistoricalArtifactEvidence: options.resolveHistoricalArtifactEvidence,
      repairHistoricalDecisionGrid: options.repairHistoricalDecisionGrid,
    }),
    options,
  )
  const labels = await runStrategyLearningFinalizerStage(
    'selection_labels',
    () => materializeCanonicalSelectionLabelsV4(db, {
      asOfDate: date,
      canonicalRunIds,
      pagePauseMs: options.pagePauseMs,
      assertLease: stageLease('selection_labels'),
      pacing: stagePacing,
    }),
    options,
  )
  const rewards = await runStrategyLearningFinalizerStage(
    'reward_ledger',
    () => refreshStrategyRewardLedger(db, {
      endDate: date,
      dryRun: false,
      canonicalRunIds,
      limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
      assertLease: options.assertLease ? () => options.assertLease!('reward_ledger') : undefined,
      pagePauseMs: options.pagePauseMs,
      pacing: stagePacing,
    }),
    options,
  )
  const { auditStrategyRouteBackfillEligibility } = await import('./strategyRouteBackfillEligibility')
  const routeBackfillEligibility = await runStrategyLearningFinalizerStage(
    'route_backfill_eligibility',
    () => auditStrategyRouteBackfillEligibility(db, date, {
      canonicalRunIds,
      pagePauseMs: options.pagePauseMs,
      assertLease: stageLease('route_backfill_eligibility'),
      pacing: stagePacing,
    }),
    options,
  )
  if (options.beforePromotion) {
    await runStrategyLearningFinalizerStage(
      'before_promotion',
      async () => {
        const beforePromotionPacer = createLearningReadPacer({
          ...stagePacing,
          stage: 'before_promotion',
          pagePauseMs: options.pagePauseMs,
          assertLease: stageLease('before_promotion'),
        })
        const pacedBeforePromotionDb = createPacedLearningD1(db, beforePromotionPacer)
        let completed = false
        try {
          const result = await options.beforePromotion!({
            learningDb: pacedBeforePromotionDb,
            pacer: beforePromotionPacer,
          })
          completed = true
          return result
        } finally {
          beforePromotionPacer.finish(completed ? 'ok' : 'error')
        }
      },
      options,
    )
  }
  const marginalEdge = await runStrategyLearningFinalizerStage(
    'marginal_edge',
    () => refreshStrategyMarginalEdgeV4(db, date, {
      allowPromotion: options.allowPromotion === true,
      canonicalRunIds,
      assertLease: options.assertLease ? () => options.assertLease!('marginal_edge') : undefined,
      pagePauseMs: options.pagePauseMs,
      pacing: stagePacing,
    }),
    options,
  )
  const { refreshStrategyRouteCalibration } = await import('./strategyRouteCalibration')
  const routeCalibration = await runStrategyLearningFinalizerStage(
    'route_calibration',
    () => refreshStrategyRouteCalibration(db, date, {
      allowPromotion: false,
      canonicalRunIds,
      pagePauseMs: options.pagePauseMs,
      assertLease: stageLease('route_calibration'),
      pacing: stagePacing,
    }),
    options,
  )
  const policy = options.persistPolicy === false
    ? null
    : await runStrategyLearningFinalizerStage(
        'adaptive_policy',
        () => refreshStrategyAdaptivePolicyState(db, {
          date,
          dryRun: false,
          pagePauseMs: options.pagePauseMs,
          assertLease: stageLease('adaptive_policy'),
          pacing: stagePacing,
        }),
        options,
      )
  const productionPolicy = policy == null
    ? null
    : await runStrategyLearningFinalizerStage(
        'production_policy',
        async () => {
          const policyPacer = createLearningReadPacer({
            ...stagePacing,
            stage: 'production_policy',
            pagePauseMs: options.pagePauseMs,
            assertLease: stageLease('production_policy'),
          })
          const pacedPolicyDb = createPacedLearningD1(db, policyPacer)
          let completed = false
          try {
            const [{ specs }, { refreshStrategyProductionContributionPolicy }] = await Promise.all([
              listStrategySpecsForLearning(pacedPolicyDb),
              import('./strategyProductionPolicyService'),
            ])
            const { strategyPolicyPublicationCutoff } = await import('./strategyMetricSnapshots')
            const result = await refreshStrategyProductionContributionPolicy(pacedPolicyDb, {
              knowledgeCutoffDate: date,
              strategies: specs,
              gates: policy.promotion_gate,
              adaptiveState: policy.policy_state,
            }, { publicationCutoffAt: strategyPolicyPublicationCutoff(date) })
            completed = true
            return result
          } finally {
            policyPacer.finish(completed ? 'ok' : 'error')
          }
        },
        options,
      )
  return {
    decisionEvidence,
    historicalEvidence,
    labels,
    marginalEdge,
    routeBackfillEligibility,
    routeCalibration,
    rewards,
    policy,
    productionPolicy,
  }
}

export async function runStrategyLearningClosure(
  db: D1Database,
  date: string,
  options: {
    allowPromotion?: boolean
    persistPolicy?: boolean
    historicalPriorityDate?: string | null
    identityDb?: D1Database
    resolveHistoricalRegime?: (signalDate: string) => Promise<string | null>
    resolveCanonicalScreenerRunIds?: (asOfDate: string) => Promise<Record<string, string>>
    resolveHistoricalArtifactEvidence?: (
      signalDate: string,
      producerRunId: string,
    ) => Promise<HistoricalScreenerArtifactEvidence | null>
  } = {},
): Promise<string> {
  if (options.allowPromotion === true || options.persistPolicy === true) {
    throw new Error('strategy_learning_direct_production_mutation_requires_evening_chain_audit')
  }
  await ensureStrategyLearningTables(db)
  const seeded = await seedDefaultStrategySpecRegistry(db)
  let decisionCursor = ''
  let decisionCandidates = 0
  let decisionRows = 0
  let decisionSpecSource: 'registry' = 'registry'
  for (;;) {
    const chunk = await materializeStrategyDecisionLogChunk(db, {
      date, afterSymbol: decisionCursor, limit: STRATEGY_LEARNING_D1_BATCH_SIZE, dryRun: false,
    })
    decisionSpecSource = chunk.spec_source
    decisionCandidates += chunk.candidate_count
    decisionRows += chunk.persisted_rows
    if (!chunk.has_more) break
    if (!chunk.next_cursor_symbol || chunk.next_cursor_symbol === decisionCursor) throw new Error('strategy_learning_pagination_stalled')
    decisionCursor = chunk.next_cursor_symbol
  }
  const { decisionEvidence, historicalEvidence, labels, marginalEdge, rewards, policy }
    = await finalizeStrategyLearningEvidenceV5(db, date, {
      ...options,
      allowPromotion: false,
      persistPolicy: false,
    })
  return [
    `seeded=${seeded.seeded}`,
    `spec_source=${decisionSpecSource}`,
    `candidates=${decisionCandidates}`,
    `decision_rows=${decisionRows}`,
    `selection_decisions=${decisionEvidence.finalSignalRows}/${decisionEvidence.referenceRows}`,
    `selection_ev_owner=${decisionEvidence.evOwnerRows}`,
    `strategy_pit_rebuild=${historicalEvidence.successfulDates}/${historicalEvidence.attemptedDates}`,
    `strategy_pit_blocked=${historicalEvidence.blockedDates}`,
    `strategy_pit_matrix_rows=${historicalEvidence.rebuiltMatrixRows}`,
    `selection_labels=${labels.persisted_rows}`,
    `strategy_edge=${marginalEdge.status}:eligible=${marginalEdge.eligibleStrategies}`,
    `reward_source_rows=${rewards.source_rows}`,
    `reward_rows=${rewards.persisted_rows}`,
    `daily_decision_rows=${rewards.daily_decision_rows}`,
    `daily_reward_rows=${rewards.daily_reward_rows}`,
    `learning_head_rows=${rewards.head_rows}`,
    `reward_stale_retired=${rewards.stale_rows_retired}`,
    `daily_reward_stale_cleared=${rewards.stale_daily_rewards_cleared}`,
    `policy=${policy ? policy.policy_state.status : R33_MONTHLY_PROMOTION_DESIGN_DISABLED}`,
    `policy_eligible=${policy ? policy.policy_state.evidence.eligible_strategy_count : 'n/a'}`,
  ].join(' ')
}

// ── Card #954 (P1 learning Batch 2): PG-native SQL & concurrency locks (additive; D1 unchanged) ──

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

// SPEC concurrency locks (all shared writers + batches enumerated per F4b / 12/26 CR rule #2):
// 1. `learning:nav_adoption`: shared 64-bit advisory lock across:
//    - worker/src/lib/strategyLearning.ts (954-b2): STRATEGY_SPEC_REGISTRY_SEED_UPSERT_PG_SQL,
//      STRATEGY_SPEC_REGISTRY_RETIRE_LEGACY_PG_SQL, buildRetireGeneratedDiscoveryStrategySpecsPgSql
//    - worker/src/lib/strategyProductionPolicyStore.ts (954-b2): STRATEGY_PRODUCTION_POLICY_INSERT_PG_SQL
//    - worker/src/lib/strategyAtomicNavAdoption.ts (954 Batch 1)
//    - worker/src/lib/strategyRouteNavAdoption.ts (954 Batch 1)
//    - worker/src/lib/strategyRouteCalibration.ts (954 Batch 1)
//    - worker/src/lib/strategyMarginalEdgeV4.ts (954-b5: 2 stmts updating strategy_spec_registry)
export const STRATEGY_LEARNING_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const STRATEGY_LEARNING_LOCK_NAV_ADOPTION_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"
// 2. `learning:decision_log_released_floor`: shared 64-bit advisory lock across ALL daily stats,
//    learning head, reward ledger, and released-floor writers:
//    - worker/src/lib/strategyLearning.ts (954-b2): buildStrategyDecisionDailyStatsResetPgSql,
//      buildStrategyDecisionDailyStatsUpsertPgSql, STRATEGY_REWARD_DAILY_STATS_UPSERT_PG_SQL,
//      STRATEGY_LEARNING_HEADS_UPSERT_PG_SQL, STRATEGY_REWARD_LEDGER_UPSERT_PG_SQL,
//      STRATEGY_REWARD_LEDGER_RETIRE_STALE_PG_SQL, STRATEGY_DAILY_STATS_CLEAR_STALE_REWARDS_PG_SQL
//    - worker/src/lib/learningReleasedDateFloor.ts:70 (954-b6)
//    - worker/src/lib/retentionColdRestamp.ts:256 (956-b3)
export const STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))"
// 3. `learning:strategy_decision_grid_repair:<signal_date>`: shared 64-bit advisory lock across ALL
//    per-date writers to learning.strategy_decision_log:
//    - worker/src/lib/strategyLearning.ts (954-b2): STRATEGY_DECISION_LOG_UPSERT_PG_SQL,
//      strategyDecisionGridRepairUpsertPgSql, STRATEGY_V5_REBUILD_UPDATE_DECISION_LOG_PG_SQL
//    - worker/src/lib/strategyNeutralRelabel.ts (954-b3: 2 stmts)
//    - worker/src/lib/legacyStrategyEvidenceMigration.ts (954-b6)
export const STRATEGY_LEARNING_LOCK_GRID_REPAIR_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))"

export const STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS: readonly string[] = [
  ...new Set(
    [...SCHEMA_DDL, STRATEGY_REWARD_LEDGER_REFRESH_INDEX]
      .map(ddlObjectName)
      .filter((name): name is string => name != null),
  ),
]

export const STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS: readonly { table: string; column: string }[] =
  STRATEGY_LEARNING_ADDED_COLUMNS.map(({ table, column }) => ({ table, column }))

export function buildStrategyLearningSchemaObjectsPgSql(nameCount: number): string {
  if (!Number.isInteger(nameCount) || nameCount < 1) {
    throw new Error('strategy_learning_schema_object_count_invalid')
  }
  const placeholders = Array.from({ length: nameCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT c.relname AS name
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'learning'
   AND c.relkind IN ('r', 'p', 'i', 'I')
   AND c.relname IN (${placeholders})
`.trim()
}

// F6: PG16 counterpart to `pragma_table_info(?)` inside `createStrategyLearningTables`.
export function buildStrategyLearningPgColumnsCheckSql(tableCount: number): string {
  if (!Number.isInteger(tableCount) || tableCount < 1) {
    throw new Error('strategy_learning_schema_table_count_invalid')
  }
  const placeholders = Array.from({ length: tableCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT table_name, column_name AS name
  FROM information_schema.columns
 WHERE table_schema = 'learning'
   AND table_name IN (${placeholders})
   AND column_name <> 'legacy_rowid'
 ORDER BY table_name ASC, ordinal_position ASC
`.trim()
}

export type StrategyLearningPgSchemaQueryFn = (
  sql: string,
  params: readonly unknown[],
) => Promise<Array<Record<string, unknown>>>

// F6: PG-path replacement for `createStrategyLearningTables(db)`.
// On PG16, domain DDL owns all 25 tables/indexes and columns — skip runtime CREATE/ALTER DDL
// and verify via `pg_catalog` + `information_schema.columns` (failing closed if anything is missing).
export async function verifyStrategyLearningPgSchema(
  queryPg: StrategyLearningPgSchemaQueryFn,
): Promise<{ tablesAndIndexesVerified: number; addedColumnsVerified: number }> {
  const objectRows = await queryPg(
    buildStrategyLearningSchemaObjectsPgSql(STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.length),
    STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS,
  )
  const existingObjects = new Set(objectRows.map((row) => String(row.name ?? '')))
  const missingObjects = STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.filter((name) => !existingObjects.has(name))
  if (missingObjects.length > 0) {
    throw new Error(`strategy_learning_pg_schema_objects_missing:${missingObjects.join(',')}`)
  }

  const tables = [...new Set(STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS.map((entry) => entry.table))]
  const columnRows = await queryPg(buildStrategyLearningPgColumnsCheckSql(tables.length), tables)
  const existingColumns = new Set(
    columnRows.map((row) => `${String(row.table_name ?? '')}.${String(row.name ?? '')}`),
  )
  const missingColumns = STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS
    .map((entry) => `${entry.table}.${entry.column}`)
    .filter((key) => !existingColumns.has(key))
  if (missingColumns.length > 0) {
    throw new Error(`strategy_learning_pg_schema_columns_missing:${missingColumns.join(',')}`)
  }

  return {
    tablesAndIndexesVerified: STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.length,
    addedColumnsVerified: STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS.length,
  }
}

export const STRATEGY_SPEC_REGISTRY_SEED_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_spec_registry (
  strategy_id, version, name, status, owner, alpha_bucket,
  family_id, variant_id, owner_type, promotion_status,
  supported_regimes_json, thesis, thresholds_json, candidate_policy_json, risk_notes_json,
  source_refs_json, created_by, created_at, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
ON CONFLICT (strategy_id, version) DO UPDATE SET
  name = EXCLUDED.name,
  status = CASE
    WHEN strategy_spec_registry.status = 'active' THEN 'active'
    WHEN strategy_spec_registry.status = 'retired' THEN 'retired'
    ELSE 'candidate'
  END,
  alpha_bucket = EXCLUDED.alpha_bucket,
  family_id = EXCLUDED.family_id,
  variant_id = EXCLUDED.variant_id,
  owner_type = CASE
    WHEN strategy_spec_registry.owner_type IN ('strategy', 'feature', 'observe', 'retired')
    THEN strategy_spec_registry.owner_type
    ELSE EXCLUDED.owner_type
  END,
  promotion_status = CASE
    WHEN strategy_spec_registry.status = 'active' THEN 'production'
    WHEN strategy_spec_registry.status = 'retired' THEN 'retired'
    ELSE 'candidate'
  END,
  supported_regimes_json = EXCLUDED.supported_regimes_json,
  thesis = EXCLUDED.thesis,
  thresholds_json = EXCLUDED.thresholds_json,
  candidate_policy_json = EXCLUDED.candidate_policy_json,
  risk_notes_json = EXCLUDED.risk_notes_json,
  source_refs_json = EXCLUDED.source_refs_json,
  updated_at = EXCLUDED.updated_at
WHERE strategy_spec_registry.name IS DISTINCT FROM EXCLUDED.name
   OR strategy_spec_registry.status IS DISTINCT FROM (CASE
     WHEN strategy_spec_registry.status = 'active' THEN 'active'
     WHEN strategy_spec_registry.status = 'retired' THEN 'retired'
     ELSE 'candidate'
   END)
   OR strategy_spec_registry.alpha_bucket IS DISTINCT FROM EXCLUDED.alpha_bucket
   OR strategy_spec_registry.family_id IS DISTINCT FROM EXCLUDED.family_id
   OR strategy_spec_registry.variant_id IS DISTINCT FROM EXCLUDED.variant_id
   OR strategy_spec_registry.owner_type IS DISTINCT FROM (CASE
     WHEN strategy_spec_registry.owner_type IN ('strategy', 'feature', 'observe', 'retired')
     THEN strategy_spec_registry.owner_type
     ELSE EXCLUDED.owner_type
   END)
   OR strategy_spec_registry.promotion_status IS DISTINCT FROM (CASE
     WHEN strategy_spec_registry.status = 'active' THEN 'production'
     WHEN strategy_spec_registry.status = 'retired' THEN 'retired'
     ELSE 'candidate'
   END)
   OR strategy_spec_registry.supported_regimes_json IS DISTINCT FROM EXCLUDED.supported_regimes_json
   OR strategy_spec_registry.thesis IS DISTINCT FROM EXCLUDED.thesis
   OR strategy_spec_registry.thresholds_json IS DISTINCT FROM EXCLUDED.thresholds_json
   OR strategy_spec_registry.candidate_policy_json IS DISTINCT FROM EXCLUDED.candidate_policy_json
   OR strategy_spec_registry.risk_notes_json IS DISTINCT FROM EXCLUDED.risk_notes_json
   OR strategy_spec_registry.source_refs_json IS DISTINCT FROM EXCLUDED.source_refs_json
`.trim()

export const STRATEGY_SPEC_REGISTRY_RETIRE_LEGACY_PG_SQL = `
UPDATE learning.strategy_spec_registry
   SET status = 'retired',
       owner_type = 'retired',
       promotion_status = 'retired',
       updated_at = $1
 WHERE strategy_id = $2
   AND status <> 'retired'
`.trim()

export function buildRetireGeneratedDiscoveryStrategySpecsPgSql(approvedCount: number): string {
  if (!Number.isInteger(approvedCount) || approvedCount < 0) {
    throw new Error('strategy_learning_approved_count_invalid')
  }
  const placeholders = approvedCount > 0
    ? Array.from({ length: approvedCount }, (_, i) => `$${i + 2}`).join(', ')
    : "''"
  return `
UPDATE learning.strategy_spec_registry
   SET status = 'retired',
       owner_type = 'retired',
       promotion_status = 'retired',
       updated_at = $1
 WHERE status <> 'retired'
   AND strategy_id NOT IN (${placeholders})
   AND (
     strategy_id LIKE 'finlab_ai_skill_%'
     OR created_by = 'finlab_ai_skill_discovery_v1'
     OR source_refs_json LIKE '%finlab_ai_skill_discovery_v1%'
     OR source_refs_json LIKE '%finlab_ai_skill%'
   )
`.trim()
}

export const STRATEGY_SPEC_REGISTRY_LIST_PG_SQL = `
SELECT strategy_id, version, name, status, owner, alpha_bucket,
       family_id, variant_id, owner_type, promotion_status,
       supported_regimes_json, thesis, thresholds_json, candidate_policy_json, risk_notes_json,
       source_refs_json, created_by, created_at, updated_at
  FROM learning.strategy_spec_registry
 WHERE status IN ('research', 'shadow', 'candidate', 'active', 'retired')
 ORDER BY CASE status
    WHEN 'active' THEN 0
    WHEN 'candidate' THEN 1
    WHEN 'shadow' THEN 2
    WHEN 'research' THEN 3
    ELSE 4
  END ASC, strategy_id ASC, updated_at DESC, legacy_rowid ASC
`.trim()

export const STRATEGY_LEARNING_CANDIDATES_SINGLE_DB_PG_SQL = `
WITH canonical_reference AS (
  SELECT r.signal_date, r.symbol, r.producer_run_id, r.name, r.sector,
         r.market_segment, r.score_components
    FROM learning.selection_reference_snapshots_v1 r
   WHERE r.signal_date = $1
     AND r.hard_gate_passed = 1
     AND r.strategy_labeled = 1
     AND r.strategy_matrix_status = 'ready'
     AND r.symbol > $2
     AND EXISTS (
       SELECT 1
         FROM ops.canonical_run_heads h
        WHERE h.logical_run_key = 'screener:' || r.signal_date || ':TW:production:market_screener'
          AND h.run_id = r.producer_run_id
     )
),
funnel_candidates AS (
  SELECT i.symbol, i.name, i.stage, i.evidence, i.score_after, i.rank,
         ROW_NUMBER() OVER (
           PARTITION BY i.symbol
           ORDER BY
             CASE i.stage
               WHEN 'scoring' THEN 1
               WHEN 'layer1_strategy_breadth_gate' THEN 2
               WHEN 'l1_candidate_seed_after_overlay' THEN 3
               WHEN 'final_selection' THEN 4
               ELSE 4
             END,
             COALESCE(i.rank, 999999) ASC,
             i.stage ASC,
             i.created_at ASC,
             i.id ASC
         ) AS row_rank
    FROM ops.screener_funnel_items i
    JOIN canonical_reference r
      ON r.producer_run_id = i.run_id AND r.symbol = i.symbol
)
SELECT r.symbol,
       COALESCE(dr.name, r.name, fc.name) AS name,
       COALESCE(dr.sector, r.sector) AS sector,
       r.market_segment,
       dr.industry,
       COALESCE(dr.score_components, r.score_components) AS score_components,
       dr.current_price,
       fc.evidence AS funnel_evidence,
       fc.score_after AS funnel_score,
       fc.rank AS funnel_rank
  FROM canonical_reference r
  LEFT JOIN funnel_candidates fc
    ON fc.symbol = r.symbol AND fc.row_rank = 1
  LEFT JOIN core.daily_recommendations dr
    ON dr.date = $3
   AND dr.symbol = r.symbol
 ORDER BY r.symbol ASC
 LIMIT $4
`.trim()

export const STRATEGY_LEARNING_CANDIDATES_REFERENCE_PAGE_PG_SQL = `
SELECT symbol, name, sector, market_segment, score_components
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND hard_gate_passed = 1
   AND strategy_labeled = 1
   AND strategy_matrix_status = 'ready'
   AND symbol > $3
 ORDER BY symbol ASC
 LIMIT $4
`.trim()

export function buildStrategyLearningFunnelPagePgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_learning_funnel_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return `
WITH ranked AS (
  SELECT i.symbol, i.name, i.evidence, i.score_after, i.rank,
         ROW_NUMBER() OVER (
           PARTITION BY i.symbol
           ORDER BY
             CASE i.stage
               WHEN 'scoring' THEN 1
               WHEN 'layer1_strategy_breadth_gate' THEN 2
               WHEN 'l1_candidate_seed_after_overlay' THEN 3
               WHEN 'final_selection' THEN 4
               ELSE 4
             END,
             COALESCE(i.rank, 999999) ASC,
             i.stage ASC,
             i.created_at ASC,
             i.id ASC
         ) AS row_rank
    FROM ops.screener_funnel_items i
   WHERE i.run_id = $1
     AND i.symbol IN (${placeholders})
)
SELECT symbol, name, evidence, score_after, rank
  FROM ranked
 WHERE row_rank = 1
`.trim()
}

export function buildStrategyLearningRecommendationsPagePgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_learning_recommendation_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return `
SELECT symbol, name, sector, industry, score_components, current_price
  FROM core.daily_recommendations
 WHERE date = $1
   AND symbol IN (${placeholders})
`.trim()
}

export function buildHydrateCandidatePricesJoinedPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_learning_hydrate_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
WITH ranked_prices AS (
  SELECT s.symbol, sp.date, sp.open, sp.high, sp.low, sp.close, sp.volume,
         ROW_NUMBER() OVER (PARTITION BY s.symbol ORDER BY sp.date DESC) AS price_rank
    FROM market.stock_prices sp
    JOIN core.stocks s ON s.id = sp.stock_id
   WHERE s.symbol IN (${placeholders})
     AND sp.date <= $${symbolCount + 1}
)
SELECT symbol, date, open, high, low, close, volume
  FROM ranked_prices
 WHERE price_rank <= 70
 ORDER BY symbol ASC, date DESC
`.trim()
}

export function buildHydrateCandidateStockIdsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_learning_hydrate_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT id, symbol
  FROM core.stocks
 WHERE symbol IN (${placeholders})
 ORDER BY id ASC
`.trim()
}

export function buildHydrateCandidatePricesByIdPgSql(idCount: number): string {
  if (!Number.isInteger(idCount) || idCount < 1) {
    throw new Error('strategy_learning_hydrate_id_count_invalid')
  }
  const placeholders = Array.from({ length: idCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
WITH ranked_prices AS (
  SELECT stock_id, date, open, high, low, close, volume,
         ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date DESC) AS price_rank
    FROM market.stock_prices
   WHERE stock_id IN (${placeholders})
     AND date <= $${idCount + 1}
)
SELECT stock_id, date, open, high, low, close, volume
  FROM ranked_prices
 WHERE price_rank <= 70
 ORDER BY stock_id ASC, date DESC
`.trim()
}

export const STRATEGY_CANDIDATE_CONTEXTS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const STRATEGY_CANDIDATE_CONTEXTS_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))"

export const STRATEGY_CANDIDATE_CONTEXTS_INSERT_PG_SQL = `
INSERT INTO learning.strategy_candidate_contexts (
  context_id, date, symbol, context_hash, raw_signals_json,
  current_price, industry, artifact_id, r2_key, checksum, created_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT DO NOTHING
`.trim()

export const STRATEGY_DECISION_LOG_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_decision_log (
  decision_id, date, symbol, name, strategy_id, strategy_version,
  strategy_status, alpha_bucket, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version,
  matched, match_score, reason_code, context_json, evidence_json, created_at, context_id, evidence_artifact_id
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
ON CONFLICT (date, symbol, strategy_id, strategy_version) DO UPDATE SET
  name = EXCLUDED.name,
  strategy_status = EXCLUDED.strategy_status,
  alpha_bucket = EXCLUDED.alpha_bucket,
  evaluability_status = EXCLUDED.evaluability_status,
  evaluable = EXCLUDED.evaluable,
  unavailable_reason = EXCLUDED.unavailable_reason,
  evaluation_contract_version = EXCLUDED.evaluation_contract_version,
  matched = EXCLUDED.matched,
  match_score = EXCLUDED.match_score,
  reason_code = EXCLUDED.reason_code,
  context_json = EXCLUDED.context_json,
  evidence_json = EXCLUDED.evidence_json,
  context_id = EXCLUDED.context_id,
  evidence_artifact_id = EXCLUDED.evidence_artifact_id
`.trim()

export const STRATEGY_DECISION_DAILY_STATS_AGGREGATE_PG_SQL = `
SELECT d.strategy_id,
       d.strategy_version,
       SUM(CASE
         WHEN d.evaluability_status NOT IN ('NOT_APPLICABLE_PHASE', 'NOT_APPLICABLE_OWNER') THEN 1 ELSE 0
       END)::bigint AS decisions,
       SUM(CASE WHEN d.evaluability_status = 'EVALUABLE' AND d.evaluable = 1 THEN 1 ELSE 0 END)::bigint
         AS evaluable_decisions,
       SUM(CASE
         WHEN d.evaluability_status NOT IN ('EVALUABLE', 'NOT_APPLICABLE_PHASE', 'NOT_APPLICABLE_OWNER')
         THEN 1 ELSE 0
       END)::bigint AS unavailable_decisions,
       SUM(CASE WHEN d.evaluable = 1 AND (
         ($1::text = '' AND d.matched = 1)
         OR ($2::text <> '' AND EXISTS (
           SELECT 1 FROM learning.strategy_label_matrix_v4 mm
            JOIN learning.strategy_label_matrix_runs_v4 mmr
              ON mmr.producer_run_id = mm.producer_run_id AND mmr.status = 'ready'
           WHERE mm.signal_date = d.date AND mm.symbol = d.symbol
             AND mm.strategy_id = d.strategy_id AND mm.strategy_version = d.strategy_version
             AND mm.producer_run_id = $3::text AND mm.evaluable = 1 AND mm.strategy_hit = 1
         ))
       ) THEN 1 ELSE 0 END)::bigint AS matched
  FROM learning.strategy_decision_log d
 WHERE d.date = $4
   AND d.evaluation_contract_version = 'strategy-evaluation-v2'
   AND (
     $5::text = ''
     OR EXISTS (
       SELECT 1 FROM learning.strategy_label_matrix_v4 m
        JOIN learning.strategy_label_matrix_runs_v4 mr
          ON mr.producer_run_id = m.producer_run_id AND mr.status = 'ready'
       WHERE m.signal_date = d.date AND m.symbol = d.symbol
         AND m.strategy_id = d.strategy_id AND m.strategy_version = d.strategy_version
         AND m.producer_run_id = $6::text
     )
   )
 GROUP BY d.strategy_id, d.strategy_version
`.trim()

function decisionLogDateHotPgSql(paramIndex: number): string {
  return `NOT EXISTS (SELECT 1 FROM learning.learning_retention_releases_v1 WHERE dataset_id = 'strategy_decision_log:released_floor' AND artifact_id > ('released-floor:strategy_decision_log:' || $${paramIndex}::text))`
}

export function buildStrategyDecisionDailyStatsResetPgSql(withHotGuard = true): string {
  const hotClause = withHotGuard ? ` AND ${decisionLogDateHotPgSql(3)}` : ''
  return `
UPDATE learning.strategy_learning_daily_stats
   SET decisions = 0, evaluable_decisions = 0, unavailable_decisions = 0, matched = 0,
       decision_contract_version = 'strategy-evaluation-v2',
       projection_version = 'strategy-learning-daily-v2', updated_at = $1
 WHERE date = $2 AND decision_contract_version = 'strategy-evaluation-v2'${hotClause}
`.trim()
}

export function buildStrategyDecisionDailyStatsUpsertPgSql(withHotGuard = true): string {
  const hotClause = withHotGuard ? ` AND ${decisionLogDateHotPgSql(11)}` : ''
  return `
INSERT INTO learning.strategy_learning_daily_stats (
  date, strategy_id, strategy_version, decisions, evaluable_decisions, unavailable_decisions,
  matched, decision_contract_version, projection_version, updated_at
)
SELECT $1::text, $2::text, $3::text, $4::bigint, $5::bigint, $6::bigint,
       $7::bigint, $8::text, $9::text, $10::text
 WHERE 1 = 1${hotClause}
ON CONFLICT (date, strategy_id, strategy_version) DO UPDATE SET
  decisions = EXCLUDED.decisions,
  evaluable_decisions = EXCLUDED.evaluable_decisions,
  unavailable_decisions = EXCLUDED.unavailable_decisions,
  matched = EXCLUDED.matched,
  decision_contract_version = EXCLUDED.decision_contract_version,
  projection_version = EXCLUDED.projection_version,
  updated_at = EXCLUDED.updated_at
`.trim()
}

export const STRATEGY_REWARD_DAILY_STATS_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_learning_daily_stats (
  date, strategy_id, strategy_version,
  reward_samples, reward_hits, reward_sum, date_portfolio_return,
  reward_refresh_run_id, reward_contract_version, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (date, strategy_id, strategy_version) DO UPDATE SET
  reward_samples = EXCLUDED.reward_samples,
  reward_hits = EXCLUDED.reward_hits,
  reward_sum = EXCLUDED.reward_sum,
  date_portfolio_return = EXCLUDED.date_portfolio_return,
  reward_refresh_run_id = EXCLUDED.reward_refresh_run_id,
  reward_contract_version = EXCLUDED.reward_contract_version,
  updated_at = EXCLUDED.updated_at
`.trim()

export const STRATEGY_LEARNING_HEADS_AGGREGATE_PG_SQL = `
SELECT strategy_id,
       strategy_version,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN decisions ELSE 0 END)::bigint AS lifetime_decisions,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN evaluable_decisions ELSE 0 END)::bigint AS lifetime_evaluable_decisions,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN unavailable_decisions ELSE 0 END)::bigint AS lifetime_unavailable_decisions,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN matched ELSE 0 END)::bigint AS lifetime_matched,
       COUNT(DISTINCT CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END)::bigint AS decision_dates,
       SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_samples ELSE 0 END)::bigint AS lifetime_reward_samples,
       SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_hits ELSE 0 END)::bigint AS lifetime_reward_hits,
       SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_sum ELSE 0.0::double precision END)::double precision AS lifetime_reward_sum,
       COUNT(DISTINCT CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END)::bigint AS reward_dates,
       MAX(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END) AS latest_decision_date,
       MAX(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END) AS latest_reward_date
  FROM learning.strategy_learning_daily_stats
 GROUP BY strategy_id, strategy_version
`.trim()

export const STRATEGY_LEARNING_HEADS_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_learning_head (
  strategy_id, strategy_version,
  lifetime_decisions, lifetime_evaluable_decisions, lifetime_unavailable_decisions, lifetime_matched, decision_dates,
  lifetime_reward_samples, lifetime_reward_hits, lifetime_reward_sum,
  reward_dates, latest_decision_date, latest_reward_date, projection_version, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
ON CONFLICT (strategy_id, strategy_version) DO UPDATE SET
  lifetime_decisions = EXCLUDED.lifetime_decisions,
  lifetime_evaluable_decisions = EXCLUDED.lifetime_evaluable_decisions,
  lifetime_unavailable_decisions = EXCLUDED.lifetime_unavailable_decisions,
  lifetime_matched = EXCLUDED.lifetime_matched,
  decision_dates = EXCLUDED.decision_dates,
  lifetime_reward_samples = EXCLUDED.lifetime_reward_samples,
  lifetime_reward_hits = EXCLUDED.lifetime_reward_hits,
  lifetime_reward_sum = EXCLUDED.lifetime_reward_sum,
  reward_dates = EXCLUDED.reward_dates,
  latest_decision_date = EXCLUDED.latest_decision_date,
  latest_reward_date = EXCLUDED.latest_reward_date,
  projection_version = EXCLUDED.projection_version,
  updated_at = EXCLUDED.updated_at
`.trim()

// F3: Aligned with main's chunked IN (...) ready-run lookup (<= 90 IDs per query, no json_each).
export function buildStrategyRewardSourceReadyRunsPgSql(runCount: number): string {
  if (!Number.isInteger(runCount) || runCount < 1 || runCount > 90) {
    throw new Error(`strategy_reward_source_ready_run_count_invalid:${runCount}`)
  }
  const placeholders = Array.from({ length: runCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT DISTINCT producer_run_id
  FROM learning.strategy_label_matrix_runs_v4
 WHERE status = 'ready'
   AND producer_run_id IN (${placeholders})
`.trim()
}

export function buildStrategyRewardSourceRowsPgSql(options: {
  hasCanonicalRunIds: boolean
  hasStartDate: boolean
  hasEndDate: boolean
  passDateMode: 'none' | 'single' | 'range'
}): string {
  let idx = 1
  const refPlaceholders = SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS.map(() => `$${idx++}`).join(', ')
  const labPlaceholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => `$${idx++}`).join(', ')
  const pCursorDate = `$${idx++}`
  const pCursorStrat = `$${idx++}`
  const pCursorSym = `$${idx++}`
  const pCursorVer = `$${idx++}`
  const clauses: string[] = [
    'm.strategy_hit = 1',
    'm.evaluable = 1',
    `m.reference_contract_version IN (${refPlaceholders})`,
    'm.reference_contract_version = r.feature_contract_version',
    "l.label_schema_version = 'canonical-strategy-selection-label-v4'",
    `m.labeler_version IN (${labPlaceholders})`,
    'r.strategy_labeler_version = m.labeler_version',
    "NOT EXISTS (SELECT 1 FROM learning.strategy_evidence_gap_dispositions_v1 d WHERE d.signal_date = m.signal_date AND d.status = 'excluded_missing_source')",
    `EXISTS (
      SELECT 1 FROM learning.strategy_label_matrix_runs_v4 mr
       WHERE mr.producer_run_id = m.producer_run_id AND mr.status = 'ready'
         AND mr.labeler_version = m.labeler_version
    )`,
    `(m.signal_date, m.strategy_id, m.symbol, m.strategy_version) > (${pCursorDate}, ${pCursorStrat}, ${pCursorSym}, ${pCursorVer})`,
  ]
  if (options.hasCanonicalRunIds) {
    if (options.passDateMode === 'single') {
      // F3: Single-date pass binds m.producer_run_id = $k and r.producer_run_id = $(k+1) directly,
      // matching main's D1 parameter count & order (no jsonb_each_text).
      clauses.push(`m.producer_run_id = $${idx++}`, `r.producer_run_id = $${idx++}`)
    } else {
      clauses.push(`EXISTS (SELECT 1 FROM jsonb_each_text($${idx++}::jsonb) AS h(key, value) WHERE h.key = m.signal_date AND h.value = m.producer_run_id)`)
    }
  } else {
    clauses.push("EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.logical_run_key = 'screener:' || m.signal_date || ':TW:production:market_screener' AND h.run_id = m.producer_run_id)")
  }
  if (options.hasStartDate) {
    clauses.push(`m.signal_date >= $${idx++}`)
  }
  if (options.hasEndDate) {
    clauses.push(`m.signal_date <= $${idx++}`, 'l.outcome_known_date IS NOT NULL', `l.outcome_known_date <= $${idx++}`)
  }
  if (options.passDateMode === 'single') {
    clauses.push(`m.signal_date = $${idx++}`, `r.signal_date = $${idx++}`)
  } else if (options.passDateMode === 'range') {
    const pA = `$${idx++}`
    const pB = `$${idx++}`
    const pC = `$${idx++}`
    const pD = `$${idx++}`
    clauses.push(`m.signal_date BETWEEN ${pA} AND ${pB}`, `r.signal_date BETWEEN ${pC} AND ${pD}`)
  }
  const pLimit = `$${idx++}`
  return `
SELECT m.signal_date AS date,
       m.symbol,
       m.strategy_id,
       m.strategy_version,
       m.strategy_status,
       m.alpha_bucket,
       r.market_segment,
       NULL::text AS alpha_context,
       l.absolute_return_net,
       l.residual_return_net,
       l.cross_section_rank,
       l.benchmark_scope
  FROM learning.strategy_label_matrix_v4 m
  JOIN learning.selection_reference_snapshots_v1 r
    ON r.signal_date = m.signal_date
   AND r.symbol = m.symbol
   AND r.producer_run_id = m.producer_run_id
  JOIN learning.canonical_selection_labels_v4 l
    ON l.signal_date = m.signal_date
   AND l.symbol = m.symbol
   AND l.producer_run_id = m.producer_run_id
 WHERE ${clauses.join(' AND ')}
 ORDER BY m.signal_date ASC, m.strategy_id ASC, m.symbol ASC, m.strategy_version ASC
 LIMIT ${pLimit}
`.trim()
}

export const STRATEGY_REWARD_LEDGER_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_reward_ledger (
  reward_id, strategy_id, strategy_version, strategy_status, alpha_bucket,
  date_start, date_end, horizon_days, samples, hit_rate, avg_return_pct,
  reward_sum, max_drawdown_pct, coverage, market_segment, regime,
  selection_contract_version, evidence_json, refresh_run_id, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
ON CONFLICT (strategy_id, strategy_version, horizon_days, market_segment, regime) DO UPDATE SET
  strategy_status = EXCLUDED.strategy_status,
  alpha_bucket = EXCLUDED.alpha_bucket,
  date_start = EXCLUDED.date_start,
  date_end = EXCLUDED.date_end,
  samples = EXCLUDED.samples,
  hit_rate = EXCLUDED.hit_rate,
  avg_return_pct = EXCLUDED.avg_return_pct,
  reward_sum = EXCLUDED.reward_sum,
  max_drawdown_pct = EXCLUDED.max_drawdown_pct,
  coverage = EXCLUDED.coverage,
  selection_contract_version = EXCLUDED.selection_contract_version,
  evidence_json = EXCLUDED.evidence_json,
  refresh_run_id = EXCLUDED.refresh_run_id,
  updated_at = EXCLUDED.updated_at
`.trim()

export function buildCanonicalStrategyDecisionRowsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error('strategy_learning_canonical_symbol_count_invalid')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 3}`).join(', ')
  return `
SELECT symbol, strategy_id, strategy_version, strategy_status, alpha_bucket,
       evaluable, evaluability_status, unavailable_reason,
       strategy_hit, match_strength, labeler_version,
       strategy_registry_checksum, reference_contract_version
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1 AND producer_run_id = $2
   AND symbol IN (${placeholders})
 ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
`.trim()
}

export const STRATEGY_DECISION_GRID_REPAIR_PLAN_PG_SQL = `
SELECT COUNT(*)::bigint AS matrix_rows,
       COALESCE(
         json_agg(
           DISTINCT (
             CASE WHEN
               pd.decision_id IS NULL
               OR pd.strategy_status IS DISTINCT FROM pm.strategy_status
               OR pd.alpha_bucket IS DISTINCT FROM pm.alpha_bucket
               OR pd.evaluable IS DISTINCT FROM pm.evaluable
               OR COALESCE(pd.evaluability_status, '') IS DISTINCT FROM COALESCE(pm.evaluability_status, '')
               OR COALESCE(pd.unavailable_reason, '') IS DISTINCT FROM COALESCE(pm.unavailable_reason, '')
               OR pd.matched IS DISTINCT FROM (CASE WHEN pm.evaluable = 1 AND pm.strategy_hit = 1 THEN 1 ELSE 0 END)
               OR CASE
                 WHEN pm.evaluable = 1 AND pm.strategy_hit = 1
                   THEN pd.match_score IS NULL
                     OR ABS(pd.match_score - LEAST(1.0::double precision, GREATEST(0.0::double precision, COALESCE(pm.match_strength, 0.0::double precision)))) > 0.000000001
                 ELSE pd.match_score IS NOT NULL
               END
               OR pd.reason_code IS DISTINCT FROM (CASE
                 WHEN pm.evaluable <> 1 THEN 'strategy_spec_unavailable:' || COALESCE(pm.unavailable_reason, pm.evaluability_status)
                 WHEN pm.strategy_hit = 1 THEN 'strategy_spec_matched'
                 ELSE 'strategy_spec_no_match'
               END)
               OR pd.evaluation_contract_version IS DISTINCT FROM 'strategy-evaluation-v2'
             THEN pm.symbol END
           )
           ORDER BY (
             CASE WHEN
               pd.decision_id IS NULL
               OR pd.strategy_status IS DISTINCT FROM pm.strategy_status
               OR pd.alpha_bucket IS DISTINCT FROM pm.alpha_bucket
               OR pd.evaluable IS DISTINCT FROM pm.evaluable
               OR COALESCE(pd.evaluability_status, '') IS DISTINCT FROM COALESCE(pm.evaluability_status, '')
               OR COALESCE(pd.unavailable_reason, '') IS DISTINCT FROM COALESCE(pm.unavailable_reason, '')
               OR pd.matched IS DISTINCT FROM (CASE WHEN pm.evaluable = 1 AND pm.strategy_hit = 1 THEN 1 ELSE 0 END)
               OR CASE
                 WHEN pm.evaluable = 1 AND pm.strategy_hit = 1
                   THEN pd.match_score IS NULL
                     OR ABS(pd.match_score - LEAST(1.0::double precision, GREATEST(0.0::double precision, COALESCE(pm.match_strength, 0.0::double precision)))) > 0.000000001
                 ELSE pd.match_score IS NOT NULL
               END
               OR pd.reason_code IS DISTINCT FROM (CASE
                 WHEN pm.evaluable <> 1 THEN 'strategy_spec_unavailable:' || COALESCE(pm.unavailable_reason, pm.evaluability_status)
                 WHEN pm.strategy_hit = 1 THEN 'strategy_spec_matched'
                 ELSE 'strategy_spec_no_match'
               END)
               OR pd.evaluation_contract_version IS DISTINCT FROM 'strategy-evaluation-v2'
             THEN pm.symbol END
           ) ASC NULLS LAST
         ),
         '[]'::json
       )::text AS mismatched_symbols_json
  FROM learning.strategy_label_matrix_v4 pm
  LEFT JOIN learning.strategy_decision_log pd
    ON pd.date = pm.signal_date AND pd.symbol = pm.symbol
   AND pd.strategy_id = pm.strategy_id AND pd.strategy_version = pm.strategy_version
 WHERE pm.signal_date = $1 AND pm.producer_run_id = $2
`.trim()

function strategyDecisionGridRepairSymbolPredicatePg(
  symbolFilter: StrategyDecisionGridRepairSymbolFilter,
): string {
  if (symbolFilter.kind === 'between') {
    return 'm.symbol BETWEEN $3 AND $4'
  }
  if (
    !Number.isInteger(symbolFilter.count)
    || symbolFilter.count <= 0
    || symbolFilter.count > STRATEGY_DECISION_GRID_REPAIR_SYMBOLS_PER_STATEMENT
  ) {
    throw new Error(`strategy_decision_grid_repair_invalid_symbol_count:${symbolFilter.count}`)
  }
  return `m.symbol IN (${Array.from({ length: symbolFilter.count }, (_, i) => `$${i + 3}`).join(', ')})`
}

export function strategyDecisionGridRepairUpsertSelectPgSql(
  symbolFilter: StrategyDecisionGridRepairSymbolFilter,
): string {
  const symbolPredicate = strategyDecisionGridRepairSymbolPredicatePg(symbolFilter)
  return `
SELECT
  'historical-matrix-projection:' || m.producer_run_id || ':' || m.symbol || ':' || m.strategy_id || ':' || m.strategy_version,
  m.signal_date, m.symbol, r.name, m.strategy_id, m.strategy_version,
  m.strategy_status, m.alpha_bucket, m.evaluable, m.evaluability_status,
  m.unavailable_reason, 'strategy-evaluation-v2',
  CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 THEN 1 ELSE 0 END,
  CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1
    THEN LEAST(1.0::double precision, GREATEST(0.0::double precision, COALESCE(m.match_strength, 0.0::double precision)))
    ELSE NULL END,
  CASE
    WHEN m.evaluable <> 1 THEN 'strategy_spec_unavailable:' || COALESCE(m.unavailable_reason, m.evaluability_status)
    WHEN m.strategy_hit = 1 THEN 'strategy_spec_matched'
    ELSE 'strategy_spec_no_match'
  END,
  '{"schema_version":"strategy-context-historical-matrix-projection-v1",' ||
    '"signal_date":' || COALESCE(to_json(m.signal_date)::text, 'null') ||
    ',"symbol":' || COALESCE(to_json(m.symbol)::text, 'null') ||
    ',"producer_run_id":' || COALESCE(to_json(m.producer_run_id)::text, 'null') ||
    ',"reference_contract_version":' || COALESCE(to_json(m.reference_contract_version)::text, 'null') || '}',
  '{"schema_version":"strategy-decision-historical-matrix-projection-v1",' ||
    '"source":"canonical_strategy_label_matrix_v4",' ||
    '"producer_run_id":' || COALESCE(to_json(m.producer_run_id)::text, 'null') ||
    ',"labeler_version":' || COALESCE(to_json(m.labeler_version)::text, 'null') ||
    ',"strategy_registry_checksum":' || COALESCE(to_json(m.strategy_registry_checksum)::text, 'null') ||
    ',"reference_contract_version":' || COALESCE(to_json(m.reference_contract_version)::text, 'null') ||
    ',"no_lookahead":true}',
  ${PG_NOW_UTC_EXPR}, NULL::text, NULL::text
  FROM learning.strategy_label_matrix_v4 m
  JOIN learning.selection_reference_snapshots_v1 r
    ON r.signal_date = m.signal_date AND r.symbol = m.symbol
   AND r.producer_run_id = m.producer_run_id AND r.hard_gate_passed = 1
 WHERE m.signal_date = $1 AND m.producer_run_id = $2
   AND ${symbolPredicate}
`.trim()
}

export function strategyDecisionGridRepairUpsertPgSql(
  symbolFilter: StrategyDecisionGridRepairSymbolFilter,
): string {
  return `
INSERT INTO learning.strategy_decision_log (
  decision_id, date, symbol, name, strategy_id, strategy_version,
  strategy_status, alpha_bucket, evaluable, evaluability_status,
  unavailable_reason, evaluation_contract_version,
  matched, match_score, reason_code, context_json, evidence_json, created_at,
  context_id, evidence_artifact_id
)
${strategyDecisionGridRepairUpsertSelectPgSql(symbolFilter)}
ON CONFLICT (date, symbol, strategy_id, strategy_version) DO UPDATE SET
  decision_id = EXCLUDED.decision_id,
  name = EXCLUDED.name,
  strategy_status = EXCLUDED.strategy_status,
  alpha_bucket = EXCLUDED.alpha_bucket,
  evaluable = EXCLUDED.evaluable,
  evaluability_status = EXCLUDED.evaluability_status,
  unavailable_reason = EXCLUDED.unavailable_reason,
  evaluation_contract_version = EXCLUDED.evaluation_contract_version,
  matched = EXCLUDED.matched,
  match_score = EXCLUDED.match_score,
  reason_code = EXCLUDED.reason_code,
  context_json = EXCLUDED.context_json,
  evidence_json = EXCLUDED.evidence_json,
  created_at = EXCLUDED.created_at,
  context_id = NULL,
  evidence_artifact_id = NULL
WHERE NOT (
  strategy_decision_log.decision_id IS NOT DISTINCT FROM EXCLUDED.decision_id
  AND strategy_decision_log.name IS NOT DISTINCT FROM EXCLUDED.name
  AND strategy_decision_log.strategy_status IS NOT DISTINCT FROM EXCLUDED.strategy_status
  AND strategy_decision_log.alpha_bucket IS NOT DISTINCT FROM EXCLUDED.alpha_bucket
  AND strategy_decision_log.evaluable IS NOT DISTINCT FROM EXCLUDED.evaluable
  AND strategy_decision_log.evaluability_status IS NOT DISTINCT FROM EXCLUDED.evaluability_status
  AND strategy_decision_log.unavailable_reason IS NOT DISTINCT FROM EXCLUDED.unavailable_reason
  AND strategy_decision_log.evaluation_contract_version IS NOT DISTINCT FROM EXCLUDED.evaluation_contract_version
  AND strategy_decision_log.matched IS NOT DISTINCT FROM EXCLUDED.matched
  AND strategy_decision_log.match_score IS NOT DISTINCT FROM EXCLUDED.match_score
  AND strategy_decision_log.reason_code IS NOT DISTINCT FROM EXCLUDED.reason_code
  AND strategy_decision_log.context_json IS NOT DISTINCT FROM EXCLUDED.context_json
  AND strategy_decision_log.evidence_json IS NOT DISTINCT FROM EXCLUDED.evidence_json
  AND strategy_decision_log.context_id IS NOT DISTINCT FROM EXCLUDED.context_id
  AND strategy_decision_log.evidence_artifact_id IS NOT DISTINCT FROM EXCLUDED.evidence_artifact_id
)
`.trim()
}

export const STRATEGY_DECISION_COUNT_CANONICAL_HARD_GATE_PG_SQL = `
SELECT COUNT(*)::bigint AS count
  FROM learning.strategy_decision_log d
 WHERE d.date = $1
   AND EXISTS (
     SELECT 1 FROM learning.selection_reference_snapshots_v1 r
      WHERE r.signal_date = d.date AND r.symbol = d.symbol
        AND r.producer_run_id = $2 AND r.hard_gate_passed = 1
   )
`.trim()

export const STRATEGY_REPAIR_MATRIX_RUN_SOURCE_PG_SQL = `
SELECT reference_candidate_count, strategy_count, expected_cell_count
  FROM learning.strategy_label_matrix_runs_v4
 WHERE signal_date = $1 AND producer_run_id = $2 AND status = 'ready'
 LIMIT 1
`.trim()

export const STRATEGY_REPAIR_FULL_GRID_SYMBOLS_PG_SQL = `
SELECT COALESCE(json_agg(symbol), '[]'::json)::text AS symbols_json
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1 AND producer_run_id = $2 AND hard_gate_passed = 1
`.trim()

export const STRATEGY_PARITY_EXPECTED_CELLS_PG_SQL = `
SELECT expected_cell_count
  FROM learning.strategy_label_matrix_runs_v4
 WHERE signal_date = $1 AND producer_run_id = $2 AND status = 'ready'
 LIMIT 1
`.trim()

export const STRATEGY_PARITY_ASSERT_GRID_PG_SQL = `
SELECT COUNT(*)::bigint AS matrix_rows,
       SUM(CASE WHEN m.evaluable = 1 THEN 1 ELSE 0 END)::bigint AS matrix_evaluable_rows,
       SUM(CASE WHEN d.decision_id IS NOT NULL THEN 1 ELSE 0 END)::bigint AS decision_rows,
       SUM(CASE WHEN d.evaluable = 1 THEN 1 ELSE 0 END)::bigint AS decision_evaluable_rows,
       SUM(CASE WHEN
         d.decision_id IS NULL
         OR d.strategy_status <> m.strategy_status
         OR d.alpha_bucket <> m.alpha_bucket
         OR d.evaluable <> m.evaluable
         OR COALESCE(d.evaluability_status, '') <> COALESCE(m.evaluability_status, '')
         OR COALESCE(d.unavailable_reason, '') <> COALESCE(m.unavailable_reason, '')
         OR d.matched <> CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 THEN 1 ELSE 0 END
         OR CASE
           WHEN m.evaluable = 1 AND m.strategy_hit = 1
             THEN d.match_score IS NULL
               OR ABS(d.match_score - LEAST(1.0::double precision, GREATEST(0.0::double precision, COALESCE(m.match_strength, 0.0::double precision)))) > 0.000000001
           ELSE d.match_score IS NOT NULL
         END
         OR d.reason_code <> CASE
           WHEN m.evaluable <> 1 THEN 'strategy_spec_unavailable:' || COALESCE(m.unavailable_reason, m.evaluability_status)
           WHEN m.strategy_hit = 1 THEN 'strategy_spec_matched'
           ELSE 'strategy_spec_no_match'
         END
         OR d.evaluation_contract_version <> 'strategy-evaluation-v2'
       THEN 1 ELSE 0 END)::bigint AS mismatch_rows
  FROM learning.strategy_label_matrix_v4 m
  LEFT JOIN learning.strategy_decision_log d
    ON d.date = m.signal_date AND d.symbol = m.symbol
   AND d.strategy_id = m.strategy_id AND d.strategy_version = m.strategy_version
 WHERE m.signal_date = $1 AND m.producer_run_id = $2
`.trim()

export const STRATEGY_DECISION_EVIDENCE_HEALTH_LATEST_RUN_PG_SQL = `
SELECT mr.producer_run_id, mr.signal_date, mr.expected_cell_count
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE mr.status = 'ready' AND mr.signal_date <= $1
 ORDER BY mr.signal_date DESC, mr.updated_at DESC, mr.legacy_rowid DESC
 LIMIT 1
`.trim()

export const STRATEGY_REWARD_LEDGER_RETIRE_STALE_PG_SQL = `
DELETE FROM learning.strategy_reward_ledger
 WHERE (refresh_run_id IS NULL OR refresh_run_id <> $1::text)
   AND ($2::text IS NULL OR date_end IS NULL OR sv_compat.sqlite_date(date_end) <= sv_compat.sqlite_date($3::text))
`.trim()

export const STRATEGY_DAILY_STATS_CLEAR_STALE_REWARDS_PG_SQL = `
UPDATE learning.strategy_learning_daily_stats
   SET reward_samples = 0,
       reward_hits = 0,
       reward_sum = 0,
       date_portfolio_return = NULL,
       reward_refresh_run_id = $1,
       updated_at = ${PG_NOW_UTC_EXPR}
 WHERE (reward_refresh_run_id IS NULL OR reward_refresh_run_id <> $2::text)
   AND reward_samples > 0
   AND ($3::text IS NULL OR sv_compat.sqlite_date(date) >= sv_compat.sqlite_date($4::text))
   AND ($5::text IS NULL OR sv_compat.sqlite_date(date) <= sv_compat.sqlite_date($6::text))
`.trim()

export const STRATEGY_POLICY_STATE_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_policy_state (
  policy_id, version, status, strategy_weights_json, threshold_deltas_json, evidence_json, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (policy_id) DO UPDATE SET
  version = EXCLUDED.version,
  status = EXCLUDED.status,
  strategy_weights_json = EXCLUDED.strategy_weights_json,
  threshold_deltas_json = EXCLUDED.threshold_deltas_json,
  evidence_json = EXCLUDED.evidence_json,
  updated_at = EXCLUDED.updated_at
WHERE COALESCE(sv_compat.json_extract(strategy_policy_state.evidence_json, '$.date'), '')
   <= sv_compat.json_extract(EXCLUDED.evidence_json, '$.date')
`.trim()

export const STRATEGY_ADAPTIVE_POLICY_HISTORY_INSERT_PG_SQL = `
INSERT INTO learning.strategy_adaptive_policy_history_v2 (
  policy_id, version, status, knowledge_cutoff_date,
  strategy_weights_json, threshold_deltas_json, lifecycle_recommendations_json,
  evidence_json, state_hash, created_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (policy_id, knowledge_cutoff_date, state_hash) DO NOTHING
`.trim()

export const STRATEGY_REPLACEMENT_LATEST_RUN_PG_SQL = `
SELECT run_id,
       as_of_date,
       status,
       strategy_count,
       eligible_strategy_count,
       sample_dates,
       evidence_json,
       created_at
  FROM learning.strategy_marginal_edge_runs_v4
 WHERE as_of_date <= $1
   AND sv_compat.json_extract(evidence_json, '$.schema_version') = $2
 ORDER BY as_of_date DESC, created_at DESC, legacy_rowid ASC
 LIMIT 1
`.trim()

export const STRATEGY_REPLACEMENT_CANDIDATE_PREFILTERS_PG_SQL = `
SELECT edge.strategy_id,
       edge.strategy_version,
       edge.observation_dates,
       edge.candidate_observations,
       edge.marginal_edge_mean,
       edge.marginal_edge_lcb90,
       edge.absolute_hit_return_mean,
       edge.production_eligible,
       edge.production_weight_raw,
       edge.evidence_json
  FROM learning.strategy_marginal_edge_v4 edge
 WHERE edge.run_id = $1
   AND EXISTS (
     SELECT 1
       FROM jsonb_array_elements_text($2::jsonb) AS candidate_key(value)
      WHERE candidate_key.value = edge.strategy_id || '|' || edge.strategy_version
   )
 ORDER BY edge.marginal_edge_lcb90 DESC NULLS LAST,
          edge.strategy_id ASC,
          edge.strategy_version ASC
`.trim()

export const STRATEGY_REPLACEMENT_DECISIONS_PG_SQL = `
SELECT decision_id,
       run_id,
       as_of_date,
       family_id,
       candidate_strategy_id,
       candidate_strategy_version,
       replaced_strategy_id,
       replaced_strategy_version,
       status,
       paired_dates,
       paired_delta_mean,
       paired_delta_lcb90,
       candidate_absolute_mean,
       candidate_max_drawdown,
       replaced_max_drawdown,
       candidate_turnover,
       replaced_turnover,
       return_correlation,
       evidence_json
  FROM learning.strategy_replacement_decisions_v5
 WHERE run_id = $1
 ORDER BY CASE status WHEN 'accepted' THEN 0 WHEN 'proposed' THEN 1 ELSE 2 END ASC,
          paired_delta_lcb90 DESC NULLS LAST,
          candidate_strategy_id ASC,
          replaced_strategy_id ASC
`.trim()

export const STRATEGY_SUMMARY_LATEST_UNAVAILABLE_REASONS_PG_SQL = `
SELECT strategy_id,
       strategy_version,
       COALESCE(NULLIF(TRIM(unavailable_reason), ''), evaluability_status) AS reason,
       COUNT(*)::bigint AS reason_count
  FROM learning.strategy_decision_log
 WHERE date = $1
   AND evaluation_contract_version = 'strategy-evaluation-v2'
   AND evaluable <> 1
 GROUP BY strategy_id, strategy_version,
          COALESCE(NULLIF(TRIM(unavailable_reason), ''), evaluability_status)
 ORDER BY strategy_id ASC, strategy_version ASC, reason_count DESC, reason ASC
`.trim()

export const STRATEGY_SUMMARY_PROJECTION_HEAD_MAX_DATE_PG_SQL = `
SELECT MAX(latest_date) AS latest_date
  FROM (
    SELECT latest_decision_date AS latest_date FROM learning.strategy_learning_head
     WHERE projection_version = 'strategy-learning-head-v2'
    UNION ALL
    SELECT latest_reward_date AS latest_date FROM learning.strategy_learning_head
     WHERE projection_version = 'strategy-learning-head-v2'
  ) latest_dates
`.trim()

export const STRATEGY_SUMMARY_HEAD_ROWS_PG_SQL = `
SELECT strategy_id,
       strategy_version,
       lifetime_decisions,
       lifetime_evaluable_decisions,
       lifetime_unavailable_decisions,
       lifetime_matched,
       decision_dates,
       lifetime_reward_samples,
       lifetime_reward_hits,
       lifetime_reward_sum,
       reward_dates,
       latest_decision_date,
       latest_reward_date
  FROM learning.strategy_learning_head
 WHERE projection_version = 'strategy-learning-head-v2'
`.trim()

export const STRATEGY_SUMMARY_DAILY_STATS_LIFETIME_PG_SQL = `
SELECT strategy_id,
       strategy_version,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN decisions ELSE 0 END)::bigint AS lifetime_decisions,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN evaluable_decisions ELSE 0 END)::bigint AS lifetime_evaluable_decisions,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN unavailable_decisions ELSE 0 END)::bigint AS lifetime_unavailable_decisions,
       SUM(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN matched ELSE 0 END)::bigint AS lifetime_matched,
       COUNT(DISTINCT CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END)::bigint AS decision_dates,
       SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_samples ELSE 0 END)::bigint AS lifetime_reward_samples,
       SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_hits ELSE 0 END)::bigint AS lifetime_reward_hits,
       SUM(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' THEN reward_sum ELSE 0.0::double precision END)::double precision AS lifetime_reward_sum,
       COUNT(DISTINCT CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END)::bigint AS reward_dates,
       MAX(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END) AS latest_decision_date,
       MAX(CASE WHEN reward_contract_version = 'selection-reference-snapshot-v3' AND reward_samples > 0 THEN date END) AS latest_reward_date
  FROM learning.strategy_learning_daily_stats
 WHERE date <= $1
 GROUP BY strategy_id, strategy_version
`.trim()

export const STRATEGY_SUMMARY_MATURE_LABEL_MAX_DATE_PG_SQL = `
SELECT MAX(signal_date) AS mature_label_max_date
  FROM learning.canonical_selection_labels_v4
 WHERE label_schema_version = $1
   AND outcome_known_date <= $2
`.trim()

export const STRATEGY_SUMMARY_FIRST_EVIDENCE_DATES_PG_SQL = `
SELECT strategy_id,
       strategy_version,
       MIN(CASE WHEN evaluable_decisions > 0 THEN date END) AS first_decision_date,
       MIN(CASE WHEN matched > 0 THEN date END) AS first_matched_date
  FROM learning.strategy_learning_daily_stats
 WHERE date <= $1
   AND decision_contract_version = 'strategy-evaluation-v2'
 GROUP BY strategy_id, strategy_version
`.trim()

export const STRATEGY_SUMMARY_LIFETIME_MDD_PG_SQL = `
SELECT strategy_id,
       strategy_version,
       MIN(max_drawdown_pct) AS max_drawdown_pct,
       MAX(horizon_days) AS horizon_days
  FROM learning.strategy_reward_ledger
 WHERE selection_contract_version = 'selection-reference-snapshot-v3'
   AND sv_compat.json_extract(evidence_json, '$.max_drawdown_semantic') = $1
 GROUP BY strategy_id, strategy_version
`.trim()

export const STRATEGY_SUMMARY_WINDOW_DATES_PG_SQL = `
SELECT DISTINCT date
  FROM learning.strategy_learning_daily_stats
 WHERE date <= $1
   AND (
     decision_contract_version = 'strategy-evaluation-v2'
     OR reward_contract_version = 'selection-reference-snapshot-v3'
   )
 ORDER BY date DESC
 LIMIT $2
`.trim()

export const STRATEGY_SUMMARY_DAILY_WINDOW_ROWS_PG_SQL = `
SELECT date,
       strategy_id,
       strategy_version,
       decisions,
       evaluable_decisions,
       unavailable_decisions,
       matched,
       decision_contract_version,
       reward_samples,
       reward_hits,
       reward_sum,
       date_portfolio_return,
       reward_refresh_run_id,
       reward_contract_version,
       updated_at
  FROM learning.strategy_learning_daily_stats
 WHERE date >= $1
   AND date <= $2
 ORDER BY date ASC, strategy_id ASC, strategy_version ASC
`.trim()

export const STRATEGY_V5_PRIORITY_SOURCE_DATE_PG_SQL = `
SELECT signal_date, reference_contract_version
  FROM learning.strategy_label_matrix_runs_v4
 WHERE signal_date = $1 AND producer_run_id = $2 AND status = 'ready'
 LIMIT 1
`.trim()

export const STRATEGY_V5_PRIORITY_REBUILD_LEDGER_PG_SQL = `
SELECT status, evaluation_contract_version, labeler_version, blocker_reason,
       producer_run_id, source_reference_contract_version,
       production_policy_id, production_policy_knowledge_cutoff_date,
       production_policy_checksum, production_policy_source_contract
  FROM learning.strategy_evidence_rebuild_runs_v5
 WHERE signal_date = $1
 LIMIT 1
`.trim()

export const STRATEGY_V5_PENDING_REBUILD_DATES_PG_SQL = (() => {
  const summaryUsable = matrixRunSummaryUsableInline('mr', 'strategy-threshold-margin-affinity-v2')
  return `
WITH source_dates AS (
  SELECT mr.signal_date AS date, mr.producer_run_id
    FROM learning.strategy_label_matrix_runs_v4 mr
   WHERE mr.signal_date >= $1 AND mr.signal_date <= $2
     AND mr.status = 'ready'
     AND EXISTS (
       SELECT 1 FROM jsonb_each_text($3::jsonb) AS h(key, value)
        WHERE h.key = mr.signal_date
          AND h.value = mr.producer_run_id
     )
   GROUP BY mr.signal_date, mr.producer_run_id
)
SELECT d.date
  FROM source_dates d
  JOIN learning.strategy_label_matrix_runs_v4 mr ON mr.producer_run_id = d.producer_run_id
  LEFT JOIN learning.strategy_evidence_rebuild_runs_v5 r ON r.signal_date = d.date
 WHERE CASE
   WHEN r.signal_date IS NULL
     OR COALESCE(r.evaluation_contract_version, '') <> 'strategy-evaluation-v2'
     OR COALESCE(r.labeler_version, '') <> '${STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION}'
     OR r.status <> 'success'
     OR COALESCE(r.producer_run_id, '') <> d.producer_run_id
     OR COALESCE(r.production_policy_id, '') = ''
     OR COALESCE(r.production_policy_knowledge_cutoff_date, '') >= d.date
     OR length(COALESCE(r.production_policy_checksum, '')) <> 64
     OR COALESCE(r.production_policy_source_contract, '') = ''
   THEN 1
   WHEN NOT (
       mr.labeler_version IN (
         '${STRATEGY_FORMAL_LABELER_VERSION}',
         '${STRATEGY_FORMAL_LABELER_PRIOR_VERSION}',
         '${STRATEGY_FORMAL_LABELER_LEGACY_VERSION}',
         '${STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION}'
       )
       AND mr.reference_contract_version IN (
         'selection-reference-snapshot-v4-regime-veto-evidence',
         'selection-reference-snapshot-v3'
       )
       AND mr.expected_cell_count > 0
       AND mr.persisted_cell_count = mr.expected_cell_count
     )
     OR COALESCE(r.source_reference_contract_version, '') <> mr.reference_contract_version
   THEN 1
   WHEN sv_compat.julianday(mr.updated_at) <= sv_compat.julianday(r.updated_at) THEN 0
   WHEN (CASE WHEN ${summaryUsable} THEN mr.summary_challenger_projection_rows ELSE (
       SELECT COUNT(*)::bigint
         FROM learning.strategy_label_matrix_v4 m
        WHERE m.signal_date = mr.signal_date
          AND m.producer_run_id = mr.producer_run_id
          AND m.labeler_version = mr.labeler_version
          AND m.strategy_registry_checksum = mr.strategy_registry_checksum
          AND m.reference_contract_version = mr.reference_contract_version
          AND m.challenger_affinity_version = 'strategy-threshold-margin-affinity-v2'
     ) END) = mr.expected_cell_count
     AND (CASE WHEN ${summaryUsable} THEN mr.summary_threshold_evidence_rows ELSE (
       SELECT COUNT(*)::bigint
         FROM learning.strategy_label_matrix_v4 m
        WHERE m.signal_date = mr.signal_date
          AND m.producer_run_id = mr.producer_run_id
          AND m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0
     ) END) = (CASE WHEN ${summaryUsable} THEN mr.summary_projected_threshold_rows ELSE (
       SELECT COUNT(*)::bigint
         FROM learning.strategy_label_matrix_v4 m
        WHERE m.signal_date = mr.signal_date
          AND m.producer_run_id = mr.producer_run_id
          AND m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0
          AND m.challenger_affinity_version = 'strategy-threshold-margin-affinity-v2'
     ) END)
     AND (
       SELECT COUNT(*)::bigint
         FROM learning.selection_reference_snapshots_v1 sr
        WHERE sr.signal_date = mr.signal_date
          AND sr.producer_run_id = mr.producer_run_id
          AND sr.strategy_labeler_version = mr.labeler_version
          AND sr.strategy_registry_checksum = mr.strategy_registry_checksum
          AND sr.feature_contract_version = mr.reference_contract_version
          AND sr.strategy_challenger_affinity_version = 'strategy-threshold-margin-affinity-v2'
     ) = mr.reference_candidate_count
   THEN 0
   ELSE 1
 END = 1
 ORDER BY d.date ASC
 LIMIT $4
`.trim()
})()

export const STRATEGY_V5_REBUILD_RUN_MARK_PENDING_PG_SQL = `
INSERT INTO learning.strategy_evidence_rebuild_runs_v5 (
  signal_date, status, labeler_version, evaluation_contract_version,
  producer_run_id, updated_at
)
VALUES ($1, 'pending', $2, 'strategy-evaluation-v2', $3, ${PG_NOW_UTC_EXPR})
ON CONFLICT (signal_date) DO UPDATE SET
  status = 'pending',
  labeler_version = EXCLUDED.labeler_version,
  evaluation_contract_version = 'strategy-evaluation-v2',
  producer_run_id = EXCLUDED.producer_run_id,
  source_reference_contract_version = NULL,
  production_policy_id = NULL,
  production_policy_knowledge_cutoff_date = NULL,
  production_policy_checksum = NULL,
  production_policy_source_contract = NULL,
  blocker_reason = NULL,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()

export const STRATEGY_V5_REBUILD_REFERENCES_PG_SQL = `
SELECT r.signal_date, r.symbol, r.producer_run_id, r.name, r.market_segment, r.sector,
       r.strategy_selected, r.selection_stage, r.rejection_reason, r.score_v2,
       r.score_components, r.feature_available, r.feature_rejection_reason,
       r.strategy_labeler_version, r.strategy_affinity_version,
       r.strategy_router_version, r.strategy_router_score,
       r.strategy_challenger_affinity_version,
       r.strategy_challenger_route_version, r.strategy_challenger_route_score,
       r.strategy_registry_checksum, r.feature_contract_version, r.evidence_artifact_id
  FROM learning.selection_reference_snapshots_v1 r
 WHERE r.signal_date = $1
   AND r.hard_gate_passed = 1
   AND r.producer_run_id = $2
 ORDER BY r.symbol ASC
`.trim()

export const STRATEGY_V5_REBUILD_SOURCE_MATRIX_RUN_PG_SQL = `
SELECT status, labeler_version, strategy_registry_checksum, reference_contract_version,
       reference_candidate_count, strategy_count, expected_cell_count, persisted_cell_count
  FROM learning.strategy_label_matrix_runs_v4
 WHERE producer_run_id = $1
`.trim()

export const STRATEGY_V5_REBUILD_LOAD_DECISION_GRID_PG_SQL = `
SELECT d.date, d.symbol, d.name, d.strategy_id, d.strategy_version,
       d.strategy_status, d.alpha_bucket, d.evaluable, d.evaluability_status,
       d.evaluation_contract_version
  FROM learning.strategy_decision_log d
 WHERE d.date = $1
   AND EXISTS (
     SELECT 1 FROM learning.selection_reference_snapshots_v1 r
      WHERE r.signal_date = d.date AND r.symbol = d.symbol
        AND r.producer_run_id = $2
        AND r.hard_gate_passed = 1
   )
 ORDER BY d.symbol ASC, d.strategy_id ASC, d.strategy_version ASC
`.trim()

export const STRATEGY_V5_REBUILD_PROJECTION_HEADER_PG_SQL = `
SELECT mr.status, mr.reference_candidate_count, mr.strategy_count,
       mr.expected_cell_count, mr.persisted_cell_count,
       mr.labeler_version, mr.reference_contract_version,
       ((mr.status = 'ready' AND mr.summary_version = $1 AND mr.summary_contract_rows = mr.summary_matrix_rows)::integer)::bigint AS summary_usable,
       ${MATRIX_RUN_SUMMARY_SELECT},
       (SELECT COUNT(*)::bigint FROM learning.selection_reference_snapshots_v1 sr
         WHERE sr.signal_date = mr.signal_date AND sr.producer_run_id = mr.producer_run_id
           AND sr.strategy_labeler_version = mr.labeler_version
           AND sr.strategy_registry_checksum = mr.strategy_registry_checksum
           AND sr.feature_contract_version = mr.reference_contract_version) AS reference_contract_rows
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE mr.producer_run_id = $2 AND mr.signal_date = $3
`.trim()

export const STRATEGY_V5_REBUILD_PROJECTION_SOURCE_FALLBACK_PG_SQL = `
SELECT mr.status, mr.reference_candidate_count, mr.strategy_count,
       mr.expected_cell_count, mr.persisted_cell_count,
       mr.labeler_version, mr.reference_contract_version,
       COUNT(m.symbol)::bigint AS matrix_rows,
       SUM(CASE
         WHEN m.labeler_version = mr.labeler_version
          AND m.strategy_registry_checksum = mr.strategy_registry_checksum
          AND m.reference_contract_version = mr.reference_contract_version
         THEN 1 ELSE 0 END)::bigint AS contract_rows,
       (SELECT COUNT(*)::bigint FROM learning.selection_reference_snapshots_v1 sr
         WHERE sr.signal_date = mr.signal_date AND sr.producer_run_id = mr.producer_run_id
           AND sr.strategy_labeler_version = mr.labeler_version
           AND sr.strategy_registry_checksum = mr.strategy_registry_checksum
           AND sr.feature_contract_version = mr.reference_contract_version) AS reference_contract_rows,
       SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 THEN 1 ELSE 0 END)::bigint AS matched_rows,
       SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0 THEN 1 ELSE 0 END)::bigint AS threshold_evidence_rows
  FROM learning.strategy_label_matrix_runs_v4 mr
  LEFT JOIN learning.strategy_label_matrix_v4 m
    ON m.signal_date = mr.signal_date AND m.producer_run_id = mr.producer_run_id
 WHERE mr.signal_date = $1 AND mr.producer_run_id = $2
 GROUP BY mr.producer_run_id
`.trim()

export const STRATEGY_V5_REBUILD_FROZEN_REFERENCE_COUNT_PG_SQL = `
SELECT COUNT(*)::bigint AS reference_rows
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1 AND producer_run_id = $2 AND hard_gate_passed = 1
   AND strategy_challenger_affinity_version = $3
`.trim()

export const STRATEGY_V5_REBUILD_FROZEN_PROJECTION_COUNTS_PG_SQL = `
SELECT
  (SELECT COUNT(*)::bigint FROM learning.strategy_label_matrix_v4
    WHERE signal_date = $1 AND producer_run_id = $2 AND challenger_affinity_version = $3) AS matrix_rows,
  (SELECT COUNT(*)::bigint FROM learning.selection_reference_snapshots_v1
    WHERE signal_date = $4 AND producer_run_id = $5 AND hard_gate_passed = 1
      AND strategy_challenger_affinity_version = $6) AS reference_rows
`.trim()

// S1 known rounding diff: PostgreSQL `ROUND(x::numeric, 3)` uses half-even (banker's) rounding on
// exact midpoints, whereas SQLite `ROUND(x, 3)` uses half-away-from-zero (max 0.001 diff on 0-100 scale,
// e.g. 0.23 * 33.25 = 7.6475 -> D1 7.647 vs PG 7.648; accepted as negligible).
export const STRATEGY_V5_REBUILD_PROJECT_MATRIX_CELLS_PG_SQL = `
UPDATE learning.strategy_label_matrix_v4
   SET production_owner = $1,
       challenger_affinity = CASE
         WHEN evaluable = 1 AND strategy_hit = 1
         THEN ROUND(LEAST(100.0::double precision, GREATEST(0.0::double precision, COALESCE(match_strength, 0.0::double precision) * $2::double precision))::numeric, 3)::double precision
         ELSE 0.0::double precision
       END,
       challenger_affinity_version = $3
 WHERE signal_date = $4 AND producer_run_id = $5
   AND strategy_id = $6 AND strategy_version = $7
`.trim()

export const STRATEGY_V5_REBUILD_UPDATE_REFERENCE_CHALLENGER_PG_SQL = `
UPDATE learning.selection_reference_snapshots_v1
   SET strategy_challenger_affinity_version = $1
 WHERE signal_date = $2 AND producer_run_id = $3
`.trim()

// F2: DISTINCT ON (d.symbol) with explicit unique tie-breaker `d.strategy_id ASC, d.strategy_version ASC`
// matching D1's PK-index scan order under bare GROUP BY d.symbol.
export const STRATEGY_V5_REBUILD_LOAD_CONTEXTS_PG_SQL = `
SELECT DISTINCT ON (d.symbol)
       d.symbol, d.context_json,
       c.raw_signals_json AS context_raw_signals_json,
       c.current_price AS context_current_price,
       c.industry AS context_industry
  FROM learning.strategy_decision_log d
  LEFT JOIN learning.strategy_candidate_contexts c ON c.context_id = d.context_id
 WHERE d.date = $1
   AND EXISTS (
     SELECT 1 FROM learning.selection_reference_snapshots_v1 r
      WHERE r.signal_date = d.date AND r.symbol = d.symbol
        AND r.producer_run_id = $2
        AND r.hard_gate_passed = 1
   )
 ORDER BY d.symbol ASC, d.strategy_id ASC, d.strategy_version ASC
`.trim()

// F1: Uses `sv_compat.json_patch` (RFC 7396 recursive merge, preserving nested existing keys and
// deleting keys patched with JSON `null` at any depth — matching SQLite `json_patch`).
export const STRATEGY_V5_REBUILD_UPDATE_DECISION_LOG_PG_SQL = `
UPDATE learning.strategy_decision_log
   SET evaluable = $1,
       evaluability_status = $2,
       unavailable_reason = $3,
       evaluation_contract_version = 'strategy-evaluation-v2',
       matched = $4,
       match_score = $5,
       reason_code = $6,
       evidence_json = sv_compat.json_patch(CASE WHEN sv_compat.json_valid(evidence_json) THEN evidence_json ELSE '{}' END, $7)
 WHERE date = $8 AND symbol = $9 AND strategy_id = $10 AND strategy_version = $11
`.trim()

export const STRATEGY_V5_REBUILD_EXISTING_MATRIX_RUN_PG_SQL = `
SELECT signal_date, status, reference_candidate_count, strategy_count, expected_cell_count,
       persisted_cell_count, strategy_registry_checksum, labeler_version, reference_contract_version
  FROM learning.strategy_label_matrix_runs_v4
 WHERE producer_run_id = $1
`.trim()

export const STRATEGY_V5_REBUILD_EXISTING_MATRIX_COVERAGE_PG_SQL = `
SELECT COUNT(*)::bigint AS count,
       SUM(CASE WHEN labeler_version = $1 AND strategy_registry_checksum = $2 AND reference_contract_version = $3 THEN 1 ELSE 0 END)::bigint AS contract_rows,
       SUM(CASE WHEN evaluable = 1 AND strategy_hit = 1 THEN 1 ELSE 0 END)::bigint AS matched_rows,
       SUM(CASE WHEN evaluable = 1 AND strategy_hit = 1 AND affinity_evidence_count > 0 THEN 1 ELSE 0 END)::bigint AS threshold_evidence_rows,
       SUM(CASE WHEN challenger_affinity_version = $4 THEN 1 ELSE 0 END)::bigint AS challenger_projection_rows,
       SUM(CASE WHEN evaluable = 1 AND strategy_hit = 1 AND affinity_evidence_count > 0 AND challenger_affinity_version = $5 THEN 1 ELSE 0 END)::bigint AS projected_threshold_rows
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $6 AND producer_run_id = $7
`.trim()

export const STRATEGY_V5_REBUILD_MARGIN_COVERAGE_FALLBACK_PG_SQL = `
SELECT SUM(CASE WHEN evaluable = 1 AND strategy_hit = 1 THEN 1 ELSE 0 END)::bigint AS matched_rows,
       SUM(CASE WHEN evaluable = 1 AND strategy_hit = 1 AND affinity_evidence_count > 0 THEN 1 ELSE 0 END)::bigint AS threshold_evidence_rows,
       SUM(CASE WHEN challenger_affinity_version = $1 THEN 1 ELSE 0 END)::bigint AS challenger_projection_rows,
       SUM(CASE WHEN evaluable = 1 AND strategy_hit = 1 AND affinity_evidence_count > 0 AND challenger_affinity_version = $2 THEN 1 ELSE 0 END)::bigint AS projected_threshold_rows
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $3 AND producer_run_id = $4
`.trim()

export const STRATEGY_V5_REBUILD_RUN_MARK_SUCCESS_PG_SQL = `
UPDATE learning.strategy_evidence_rebuild_runs_v5
   SET status = 'success', candidate_count = $1, strategy_count = $2, decision_rows = $3,
       evaluable_rows = $4, unavailable_rows = $5, matrix_rows = $6,
       source_checksum = $7, labeler_version = $8, evaluation_contract_version = 'strategy-evaluation-v2',
       producer_run_id = $9, source_reference_contract_version = $10,
       production_policy_id = $11, production_policy_knowledge_cutoff_date = $12,
       production_policy_checksum = $13, production_policy_source_contract = $14,
       blocker_reason = NULL, updated_at = ${PG_NOW_UTC_EXPR}
 WHERE signal_date = $15
`.trim()

export const STRATEGY_V5_REBUILD_RUN_MARK_FAILED_PG_SQL = `
UPDATE learning.strategy_evidence_rebuild_runs_v5
   SET status = $1, labeler_version = $2, evaluation_contract_version = 'strategy-evaluation-v2',
       blocker_reason = $3, updated_at = ${PG_NOW_UTC_EXPR}
 WHERE signal_date = $4
`.trim()

// ── Card #954 (P1 learning Batch 954-ng-2): loadDecisionGrid / V5 challenger projection write locks (additive; D1 unchanged) ──
//
// Card #954 closure Item 1: `rebuildHistoricalStrategyEvidenceV5` (inventory `fn=loadDecisionGrid`)
// updates BOTH `learning.strategy_label_matrix_v4` (`learning:write:432a6492c9c358fb`) and
// `learning.selection_reference_snapshots_v1` (`learning:write:a9df8884cc9f99c8`) between
// `MATRIX_RUN_SUMMARY_CLEAR_SQL` and `matrixRunSummaryRefreshSql()`.
//
// Cross-batch shared 64-bit advisory lock (aligned byte-for-byte with PR #937 `selectionReferenceEvidence.ts`,
// PR #946 `selectionReferenceRepair.ts`, PR #947 `strategyLabelMatrixRunSummary.ts`, and PR #951
// `strategyLearningCutoverContinuity.ts`):
//   `learning:selection_evidence_run:<producer_run_id>`
//
// Shared writers on `learning.selection_reference_snapshots_v1` / `learning.strategy_label_matrix_v4` /
// `learning.strategy_label_matrix_runs_v4`:
//   - worker/src/lib/selectionReferenceEvidence.ts (954-b3 / PR #937)
//   - worker/src/lib/selectionReferenceRepair.ts (954-b4 / PR #946)
//   - worker/src/lib/strategyLabelMatrixRunSummary.ts (954-b5 / PR #947)
//   - worker/src/lib/strategyLearningCutoverContinuity.ts (954-b6 / PR #951)
//   - worker/src/lib/strategyLearning.ts (954-b2 PR #930 + 954-ng-2 — this block)
//
// Single-transaction PG lock & write order (READ COMMITTED):
//   1. STRATEGY_LEARNING_V5_PROJECTION_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. STRATEGY_LEARNING_V5_PROJECTION_LOCK_RUN_PG_SQL (`learning:selection_evidence_run:<producer_run_id>`)
//   3. STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_HEADER_PG_SQL (`FOR UPDATE` on `strategy_label_matrix_runs_v4`)
//   4. STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_MATRIX_CELLS_PG_SQL (`FOR UPDATE` on `strategy_label_matrix_v4`, ascending PK)
//   5. STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_REFERENCES_PG_SQL (`FOR UPDATE` on `selection_reference_snapshots_v1`, ascending PK)
//   6. Re-check frozen projection completeness, then execute:
//      MATRIX_RUN_SUMMARY_CLEAR_PG_SQL -> STRATEGY_LEARNING_V5_PROJECTION_UPDATE_MATRIX_CELLS_PG_SQL
//      -> STRATEGY_LEARNING_V5_PROJECTION_UPDATE_REFERENCES_PG_SQL -> buildMatrixRunSummaryRefreshPgSql()
//
// Merge note with PR #930 (`954-b2`): PR #930 defines `STRATEGY_V5_REBUILD_PROJECT_MATRIX_CELLS_PG_SQL` and
// `STRATEGY_V5_REBUILD_UPDATE_REFERENCE_CHALLENGER_PG_SQL`; the constants below use distinct `954-ng-2` names
// for zero merge conflict and govern the exact same two `loadDecisionGrid` UPDATE statements. The PG text is
// byte-for-byte identical to PR #930 so the D1 -> PG registry never sees two PG versions of one D1 statement.

export const STRATEGY_LEARNING_V5_PROJECTION_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const STRATEGY_LEARNING_V5_PROJECTION_LOCK_RUN_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))"

export const STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_HEADER_PG_SQL = `
SELECT producer_run_id
  FROM learning.strategy_label_matrix_runs_v4
 WHERE producer_run_id = $1
   AND signal_date = $2
 ORDER BY producer_run_id ASC
   FOR UPDATE
`.trim()

export const STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_MATRIX_CELLS_PG_SQL = `
SELECT signal_date, symbol, producer_run_id, strategy_id, strategy_version
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND strategy_id = $3
   AND strategy_version = $4
 ORDER BY signal_date ASC, symbol ASC, producer_run_id ASC, strategy_id ASC, strategy_version ASC
   FOR UPDATE
`.trim()

export const STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_REFERENCES_PG_SQL = `
SELECT signal_date, symbol, producer_run_id
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1
   AND producer_run_id = $2
 ORDER BY signal_date ASC, symbol ASC, producer_run_id ASC
   FOR UPDATE
`.trim()

export const STRATEGY_LEARNING_V5_PROJECTION_UPDATE_MATRIX_CELLS_PG_SQL = `
UPDATE learning.strategy_label_matrix_v4
   SET production_owner = $1,
       challenger_affinity = CASE
         WHEN evaluable = 1 AND strategy_hit = 1
         THEN ROUND(LEAST(100.0::double precision, GREATEST(0.0::double precision, COALESCE(match_strength, 0.0::double precision) * $2::double precision))::numeric, 3)::double precision
         ELSE 0.0::double precision
       END,
       challenger_affinity_version = $3
 WHERE signal_date = $4 AND producer_run_id = $5
   AND strategy_id = $6 AND strategy_version = $7
`.trim()

export const STRATEGY_LEARNING_V5_PROJECTION_UPDATE_REFERENCES_PG_SQL = `
UPDATE learning.selection_reference_snapshots_v1
   SET strategy_challenger_affinity_version = $1
 WHERE signal_date = $2 AND producer_run_id = $3
`.trim()
