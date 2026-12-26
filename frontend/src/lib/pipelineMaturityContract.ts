import type { StrategyAbTag } from '../../../worker/src/lib/strategyAbContract'
export type ActiveMlEnsembleVersion = {
  status: 'serving' | 'blocked' | 'missing' | 'error'
  artifact_id: string | null; cohort_id: string | null; validation_end_date: string | null
  knowledge_cutoff_date: string | null; promoted_at: string | null
}

import type { IpoShadowReadModel } from './ipoShadowContract'

export type PipelineSourceErrorKind = 'd1_overloaded' | 'query_failed'

export type CandidateVersionSummary = {
  artifact_id: string | null; checksum: string | null; cohort_id: string | null
  model_version: string | null; trained_until: string | null; generated_date: string | null
  state: string | null; identity_valid: boolean; offline_decision: string | null
  offline_findings: string[]
}
export type CandidateVersionComparison = {
  latest_candidate: CandidateVersionSummary | null
  evaluated_candidate: CandidateVersionSummary | null
  different_artifacts: boolean | null
  latest_query_status: 'available' | 'missing' | 'error'
  evaluation_query_status: 'available' | 'missing' | 'error' | 'blocked'
}

export type PipelineMaturityStatus =
  | 'serving'
  | 'ready'
  | 'collecting'
  | 'failed_quality'
  | 'blocked'
  | 'unavailable'

export type PipelineContributionMode = 'production' | 'shadow' | 'evidence_only'

export type PipelineMaturityMetric = {
  key: string
  label: string
  value: number | string | boolean | null
  target?: number | string | boolean | null
  comparator?: 'gte' | 'gt' | 'lt' | 'lte' | 'eq'
  unit?: 'rows' | 'dates' | 'ratio' | 'return' | 'r_multiple' | 'score' | 'count' | 'status'
  passed?: boolean | null
  note?: string
  availability?: 'available' | 'pending' | 'not_applicable' | 'missing' | 'blocked'
  reason_code?: string | null
  scope?: 'promotion_gate' | 'lifecycle' | 'monitoring' | 'diagnostic' | 'production'
}

export type PipelineMaturityStage = {
  candidate_versions?: CandidateVersionComparison
  nav_gate?: {
    kind: 'paired_nav'; availability: 'available' | 'missing' | 'blocked';
    artifact_id: string | null; artifact_checksum: string | null; source_date: string | null; as_of_date: string | null;
    decision: string | null; reason: string; evaluable_dates: number | null;
    minimum_dates: number; maximum_dates: number; review_id: string | null;
    checkpoint_date: string | null; promotion_allowed: false;
  }
  id: 'threshold_margin_affinity_v2' | 'oof_redundancy' | 'route_score_v2' | 'l4' | 'fusion'
  layer: string
  title: string
  version: string | null
  status: PipelineMaturityStatus
  contribution_mode: PipelineContributionMode
  maturity_kind: 'daily_coverage' | 'paired_oof' | 'calibration' | 'artifact_quality'
  progress: {
    current: number
    required: number
    remaining: number
    ratio: number
    unit: 'rows' | 'dates'
    complete: boolean
  } | null
  decision: string
  contribution: string
  production_effect: string
  blockers: string[]
  // Read failures (a system state, not an unmet gate); kind only.
  source_errors?: PipelineSourceErrorKind[]
  blocker_groups?: Array<{
    scope: 'offline_candidate' | 'prospective_forward' | 'serving_pointer' | 'frozen_forward' | 'runtime_guard'
    title: string
    blockers: string[]
  }>
  metrics: PipelineMaturityMetric[]
  history?: Array<{
    evidence_date: string
    value: number | null
    target: number | null
    unit: PipelineMaturityMetric['unit']
    artifact_contract_version?: string | null
    identity_valid?: boolean
  }>
  lineage: {
    requested_date: string
    evidence_date: string | null
    data_cutoff_date?: string | null
    mature_outcome_max_date?: string | null
    oof_max_date?: string | null
    frozen_forward_business_date?: string | null
    artifact_id?: string | null
    model_version?: string | null
    oof_applicable?: boolean
    evidence_semantics?: string
    source: string
    updated_at?: string | null
    cadence?: 'daily' | 'weekly' | 'monthly' | 'manual' | 'event-driven' | 'unknown'
    role?: 'candidate' | 'serving' | 'monitoring' | 'runtime_guard'
    date_semantic?: 'candidate_cutoff' | 'current_pointer_effective_at' | 'monitoring_business_date' | 'latest_prediction_date' | 'nav_decision_as_of'
    oof_unavailable_reason?: string | null
    evidence_scopes?: {
      offline_candidate?: {
        cadence: 'daily' | 'weekly' | 'monthly' | 'manual' | 'event-driven' | 'unknown'
        role: 'candidate'
        date_semantic: 'candidate_cutoff'
        availability: 'available' | 'blocked' | 'missing'
        reason_code: string | null
        identity_assurance: string | null
        artifact_id: string | null
        model_version: string | null
        artifact_contract_version: string | null
        validation_schema_version: string | null
        source_run_date: string | null
        oof_max_date: string | null
        label_known_max_date: string | null
        updated_at: string | null
      }
      serving_pointer?: {
        cadence: 'event-driven'
        role: 'serving'
        date_semantic: 'current_pointer_effective_at'
        availability: 'available' | 'blocked' | 'missing'
        artifact_state: string | null
        observed_at: string | null
        reason_code: string | null
        artifact_id: string | null
        model_version: string | null
        artifact_contract_version: string | null
        serving_mode: string | null
        updated_at: string | null
      }
      frozen_forward?: {
        cadence: 'daily'
        role: 'monitoring'
        date_semantic: 'monitoring_business_date'
        availability: 'available' | 'blocked' | 'missing'
        reason_code: string | null
        evaluation_id: string | null
        cohort_id: string | null
        model_version: string | null
        validation_schema_version: string | null
        business_date: string | null
        previous_business_date: string | null
        evidence_comparable_to_previous_business_date: boolean | null
        evidence_advanced_from_previous_business_date: boolean | null
        oof_min_date: string | null
        oof_max_date: string | null
        oof_date_count: number | null
        oof_row_count: number | null
        sample_count: number | null
        date_count: number | null
        updated_at: string | null
      }
      runtime_guard?: {
        cadence: 'daily'
        role: 'runtime_guard'
        date_semantic: 'latest_prediction_date'
        availability: 'available' | 'blocked'
        reason_code: string | null
        artifact_id: string
        model_fingerprint: string
        model_version: string
        state: string
        evaluable_date_count: number
        degraded_streak: number
        recovery_streak: number
        last_prediction_date: string
        lineage_bound: boolean
      }
    }
  }
}

export type StrategyRouteMaturityProjection = {
  schemaVersion: 'strategy-route-maturity-projection-v1'
  asOfDate: string
  labelHorizonSessions: 5
  requiredDates: number
  eligibleDates: number
  pendingDates: number
  unavailableDates: number
  datesRemaining: number
  earliestPendingMaturityDate: string | null
  bestCaseThresholdDate: string | null
  status: 'complete' | 'projected' | 'calendar_unavailable'
  assumption: 'future_signal_dates_are_projection_only_and_require_full_v5_carrier_closure'
  dates: Array<{
    signalDate: string
    status: 'eligible' | 'unavailable' | 'pending_maturity'
    expectedMaturityDate: string | null
    blockers: string[]
  }>
}

export type StrategyRouteBundleMaturity = {
  version: string
  status: PipelineMaturityStatus
  contribution_mode: PipelineContributionMode
  threshold_coverage_ready: boolean
  current_route_coverage_complete: boolean
  current_route_rows: number
  current_reference_rows: number
  route_calibration_status: string | null
  route_mature_dates: number | null
  route_required_dates: number | null
  promoted_run_id: string | null
  blockers: string[]
  source_errors?: PipelineSourceErrorKind[]
  maturity_projection?: StrategyRouteMaturityProjection
}

export type PairedNavShadowReadModel = {
  status: 'awaiting_allocation_context' | 'awaiting_execution_pairs' | 'observing' | 'valuation_incomplete' | 'terminal_zero_nav' | 'historical_comparisons' | 'unavailable'
  allocation_context_dates: number | null
  latest_allocation_context_date: string | null
  pairs: Array<{ pair_id: string; sessions: number; latest_session: string | null; accounted_sessions: number;
    unverified_sessions: number; undefined_return_sessions?: number; zero_nav_sessions?: number;
    latest_accounting_session: string; candidate_checksum: string; baseline_checksum: string;
    comparison?: { owner: string; kind: 'incumbent_replacement' | 'incremental_layer' | 'route_policy_contrast' | 'allocator_policy_contrast' | 'atomic_strategy_replacement' | 'strategy_bundle_replacement'; baseline_kind: string; metadata_sessions: number; strategy_ab?: StrategyAbTag };
    lifecycle?: { reason: 'comparison_changed'; transition_signal_date: string; final_session_date: string;
      successor_pair_id: string; changed_fields: string[] } }>
  promotion_allowed: false
  ev_prediction_dates_added: 0
  blockers: string[]
}

export type PipelineDecisionMaturityPacket = {
  l4_distribution?: { operating_mode?: string; residual_model?: string; status: string; reason?: string; efficacy_status?: string; acceptance_mode?: string; symbol_names?: Record<string, string>; daily_review?: {
    trade_date: string; revision: number; checksum: string; finalized_at: string;
    weights: Record<string, number>; reasons: Record<string, string[]>;
  } | null; plan?: {
    plan_id: string; signal_date: string; model_checksum: string; nav_at_decision: number;
    weights: Record<string, number>; cash_weight: number;
    prediction_coverage?: { available: number; candidate_count: number; unavailable: Record<string, string[]> };
    targets: Record<string, { weight: number; expected_return_gross: number | null; current_weight: number; locked: boolean; distribution?: {p_loss?:number;gain?:number;loss?:number;mean_policy?:string}|null }>;
    proof: { evaluated_candidate_count: number; absolute_objective_gap: number };
    /** 不可新買的檔（風控 veto＋既有持股不加碼）；舊計畫可能沒有。 */
    forbidden_buys?: string[];
    /** 每檔禁買主原因碼；舊計畫可能沒有。 */
    forbidden_buy_reasons?: Record<string, string>;
    constraints: { max_positions: number | null; exposure_cap: number };
    opb: { status: string; arm_id: string; samples?: number; effective_constraints?: { buy_cost?: number; sell_cost?: number } };
  } | null }

  paired_nav_shadow?: PairedNavShadowReadModel
  active_ml_ensemble?: ActiveMlEnsembleVersion
  ipo_shadow?: IpoShadowReadModel
  schema_version: 'pipeline-decision-maturity-v2'
  requested_date: string
  generated_at: string
  current_selection_signal_owner: 'allocator_opb_policy'
  current_expected_return_owner: 'l4_alpha_ev' | 'allocator_ev_fusion' | 'l4_distribution' | null
  current_allocation_utility_owner: 'expected_return_owner' | 'risk_abstention'
  current_execution_owner: 'allocator_opb_policy'
  execution_scope: 'recommendation_allocation_only_no_order_submission' | 'full_pool_paper_target_and_fill_feedback'
  action_gate: 'expected_return_owner' | 'validated_expected_return_required'
  strategy_route_bundle?: StrategyRouteBundleMaturity
  summary: {
    production: number
    shadow: number
    ready: number
    collecting: number
    failed_or_blocked: number
  }
  stages: PipelineMaturityStage[]
}
