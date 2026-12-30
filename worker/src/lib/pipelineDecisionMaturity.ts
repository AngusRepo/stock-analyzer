import { isSingleBMode } from './paperStrategyMode'
import { readActiveMlEnsembleVersion, type ActiveMlEnsembleVersion } from './pipelineCandidateVersions'
import type { Bindings } from '../types'
import { compareNavCandidateVersions, type CandidateVersionComparison } from './pipelineCandidateVersions'
import { projectExpectedReturnNavMaturity, type ExpectedReturnNavView } from './expectedReturnNavMaturity'
import { ROUTE_NAV_ARTIFACT_VERSION, readRouteNavReceipt, routeReceiptHash } from './strategyRouteNavReceipt'
import { observeRouteCanonicalUse } from './navScreenerObservation'
import { inspectAllocatorEvMaturityCoverage } from './allocatorEvDailyLifecycle'
import { databaseForDataDomain } from './dataDomainRegistry'
import { readPairedNav, type PairedNavReadModel } from './pairedNavReadModel'
import {
  adaptExpectedReturnCandidate,
  adaptExpectedReturnShadow,
  readExpectedReturnCrossSectionDiagnostic,
  type ExpectedReturnCandidateDbRow,
  type ExpectedReturnCandidateEvidence,
  type ExpectedReturnShadowDbRow,
  type ExpectedReturnShadowEvidence,
} from './expectedReturnMaturityEvidence'
import { readCurrentExpectedReturnServingState } from './expectedReturnServingState'
import { EXPECTED_RETURN_PROSPECTIVE_MIN_DATES } from './expectedReturnServingRegistry'
import { SELECTION_REFERENCE_CONTRACT_VERSION } from './selectionReferenceEvidence'
import {
  STRATEGY_ROUTE_AFFINITY_VERSION,
  STRATEGY_ROUTE_CHALLENGER_VERSION,
  STRATEGY_ROUTE_MIN_OOS_DATES,
  STRATEGY_ROUTE_MIN_TOTAL_DATES,
  STRATEGY_ROUTE_MIN_TRAIN_DATES,
  STRATEGY_ROUTE_PURGE_DATES,
} from './strategyRouteCalibration'
import {
  STRATEGY_FORMAL_LABELER_VERSIONS,
} from './strategySpec'
import { nextTwTradingDate } from './schedulerPolicy'
import { matrixRunSummaryUsableInline } from './strategyLabelMatrixRunSummary'
import {
  projectStrategyRouteMaturity,
  type StrategyRouteBackfillEligibility,
  type StrategyRouteMaturityProjection,
} from './strategyRouteBackfillEligibility'

export type PipelineMaturityStatus =
  | 'serving'
  | 'ready'
  | 'collecting'
  | 'failed_quality'
  | 'blocked'
  | 'unavailable'

export type PipelineContributionMode = 'production' | 'shadow' | 'evidence_only'

export interface PipelineMaturityProgress {
  current: number
  required: number
  remaining: number
  ratio: number
  unit: 'rows' | 'dates'
  complete: boolean
}

export interface PipelineMaturityMetric {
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

export interface PipelineMaturityBlockerGroup {
  scope: 'offline_candidate' | 'prospective_forward' | 'serving_pointer' | 'frozen_forward' | 'runtime_guard'
  title: string
  blockers: string[]
}

export interface PipelineMaturityStage {
  candidate_versions?: CandidateVersionComparison
  nav_gate?: ExpectedReturnNavView
  id: 'threshold_margin_affinity_v2' | 'oof_redundancy' | 'route_score_v2' | 'l4' | 'fusion'
  layer: string
  title: string
  version: string | null
  status: PipelineMaturityStatus
  contribution_mode: PipelineContributionMode
  maturity_kind: 'daily_coverage' | 'paired_oof' | 'calibration' | 'artifact_quality'
  progress: PipelineMaturityProgress | null
  decision: string
  contribution: string
  production_effect: string
  blockers: string[]
  // A read failure is a system state, not an unmet gate: its kind only, the raw message stays in Workers Logs.
  source_errors?: PipelineSourceErrorKind[]
  blocker_groups?: PipelineMaturityBlockerGroup[]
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
    oof_applicable?: boolean
    evidence_semantics?: string
    artifact_id?: string | null
    model_version?: string | null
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
        identity_schema_version: string | null
        artifact_id: string | null
        artifact_path: string | null
        artifact_checksum: string | null
        identity_valid: boolean
        identity_blockers: string[]
        model_version: string | null
        artifact_contract_version: string | null
        validation_schema_version: string | null
        source_run_date: string | null
        updated_at: string | null
        oof_max_date: string | null
        label_known_max_date: string | null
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
        identity_schema_version: string | null
        subject_artifact_checksum: string | null
        evaluator_contract_checksum: string | null
        artifact_path: string | null
        artifact_checksum: string | null
        identity_blockers: string[]
        identity_valid: boolean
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
export type PipelineSourceErrorKind = 'd1_overloaded' | 'query_failed'

export function pipelineSourceErrorKind(message: string): PipelineSourceErrorKind {
  return /D1 DB is overloaded|Too many resources consumed/i.test(message) ? 'd1_overloaded' : 'query_failed'
}

// Reason codes (canonical_run_head_missing, strategy_route_nav_publication_or_execution_unverified, ...) stay blockers.
const REASON_CODE = /^[a-z0-9_]+$/

export interface StrategyRouteBundleMaturity {
  source_errors?: PipelineSourceErrorKind[]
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
  maturity_projection: StrategyRouteMaturityProjection
}


export interface PipelineDecisionMaturityPacket {
  l4_distribution?: { operating_mode?: string; residual_model?: string; status: string; plan?: unknown; daily_review?: { trade_date: string; revision: number; checksum: string; finalized_at: string; weights: Record<string, number>; reasons: Record<string, string[]> } | null; symbol_names?: Record<string, string>; reason?: string; efficacy_status?: string; acceptance_mode?: string }
  active_ml_ensemble?: ActiveMlEnsembleVersion
  paired_nav_shadow?: PairedNavReadModel
  schema_version: 'pipeline-decision-maturity-v2'
  requested_date: string
  generated_at: string
  /** Sub-reads that failed while building this packet (0 = complete read). */
  source_query_error_count?: number
  /** Fixed validation states (cached with the packet, logged on each rebuild). */
  source_verification_failures?: string[]
  current_selection_signal_owner: 'allocator_opb_policy'
  current_expected_return_owner: 'l4_alpha_ev' | 'allocator_ev_fusion' | 'l4_distribution' | null
  current_allocation_utility_owner: 'expected_return_owner' | 'risk_abstention'
  current_execution_owner: 'allocator_opb_policy'
  execution_scope: 'recommendation_allocation_only_no_order_submission' | 'full_pool_paper_target_and_fill_feedback'
  action_gate: 'expected_return_owner' | 'validated_expected_return_required'
  strategy_route_bundle: StrategyRouteBundleMaturity
  summary: {
    production: number
    shadow: number
    ready: number
    collecting: number
    failed_or_blocked: number
  }
  stages: PipelineMaturityStage[]
}

type QueryResult<T> = { value: T | null; error: string | null }

type CanonicalHead = { signal_date: string; run_id: string }

type SectorPitReadiness = {
  first_signal_date: string | null
  latest_signal_date: string | null
  signal_dates: number | null
}

type ExpectedReturnProspectiveEvidence = {
  model_name: string
  artifact_id: string
  version: string
  state: string
  source_run_date: string
  live_gate_status: string | null
  updated_at: string | null
  gate: Record<string, any>
  candidate: ExpectedReturnCandidateEvidence
}

type RouteEligibilityDbRow = {
  signal_date: string
  producer_run_id: string
  status: StrategyRouteBackfillEligibility['status']
  reference_rows: number | string
  mature_label_rows: number | string
  rejected_label_rows: number | string
  matrix_rows: number | string
  evaluable_matrix_rows: number | string
  matched_matrix_rows: number | string
  challenger_affinity_rows: number | string
  threshold_margin_rows: number | string
  challenger_route_rows: number | string
  blocker_json: string
}

function validDate(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(value)
}

function finite(value: unknown, fallback = 0): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : fallback
}

function optionalFinite(value: unknown): number | null {
  const parsed = Number(value)
  return value == null || value === '' || !Number.isFinite(parsed) ? null : parsed
}

function compactMetric(value: number | null): string {
  if (value == null) return 'NA'
  return Math.abs(value) >= 0.01 ? value.toFixed(4) : value.toFixed(6)
}

function walkForwardNote(evidence: ExpectedReturnCandidateEvidence['walk_forward']): string | undefined {
  if (!evidence) return undefined
  const header = [
    `原因=${evidence.reason ?? 'unknown'}`,
    `corr 正向 fold=${evidence.positive_corr_folds ?? 'NA'}/${evidence.fold_count ?? evidence.folds.length}`,
    `spread 正向 fold=${evidence.positive_spread_folds ?? 'NA'}/${evidence.fold_count ?? evidence.folds.length}`,
    evidence.required_positive_folds == null ? null : `至少需 ${evidence.required_positive_folds} folds`,
  ].filter(Boolean).join('；')
  const folds = evidence.folds.map((fold) => {
    const range = fold.test_start_date
      ? `${fold.test_start_date}→${fold.test_end_date ?? fold.test_start_date}`
      : '舊 artifact 未發布日期範圍'
    const status = fold.passed == null ? '資料不足' : fold.passed ? '通過' : '未過'
    return `Fold ${fold.fold ?? '?'} [${range}] corr=${compactMetric(fold.correlation)} spread=${compactMetric(fold.spread)} ${status}`
  })
  return [header, ...folds].filter(Boolean).join('；')
}

function jsonRecord(value: unknown): Record<string, any> {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value as Record<string, any>
  if (typeof value !== 'string' || !value.trim()) return {}
  try {
    const parsed = JSON.parse(value)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {}
  } catch {
    return {}
  }
}

function stringArray(value: unknown): string[] {
  if (Array.isArray(value)) return value.map((item) => String(item).trim()).filter(Boolean)
  if (typeof value !== 'string' || !value.trim()) return []
  try {
    const parsed = JSON.parse(value)
    return Array.isArray(parsed) ? parsed.map((item) => String(item).trim()).filter(Boolean) : []
  } catch {
    return []
  }
}

function safeError(error: unknown): string {
  return (error instanceof Error ? error.message : String(error)).replace(/\s+/g, ' ').slice(0, 220)
}

/**
 * Fixed states (a stored receipt or plan that fails validation, a runtime-version mismatch) stay
 * the same on every rebuild, so they are real packet content, not read failures: the packet
 * still caches and the failure is logged. Only listed validation codes and bad stored JSON
 * (SyntaxError) qualify. Everything else, including D1/KV/network failures and race codes such
 * as nav_screener_observation_canonical_changed or l4_plan_concurrent_change_retry, counts as a
 * transient source error and keeps the packet out of the cache.
 */
const FIXED_VERIFICATION_CODES = new Set(['strategy_route_nav_receipt_invalid', 'strategy_route_nav_runtime_version_unavailable'])
// L4 plan validators (l4PortfolioPlan.ts) report contract violations with these suffixes.
const FIXED_L4_PLAN_CODE = /^l4_[a-z0-9_]+_(invalid|missing|mismatch|exceeded|cannot_publish|cannot_execute)$/

export function isFixedVerificationFailure(error: unknown): boolean {
  if (error instanceof SyntaxError) return true
  const message = error instanceof Error ? error.message : String(error)
  return FIXED_VERIFICATION_CODES.has(message) || FIXED_L4_PLAN_CODE.test(message)
}

function recordSourceFailure(error: unknown, queryErrors: string[], verificationFailures: string[], context: string): string {
  const message = safeError(error)
  if (isFixedVerificationFailure(error)) verificationFailures.push(`${context}:${message}`)
  else queryErrors.push(`${context}:${message}`)
  return message
}

async function collectQuery<T>(work: () => Promise<T>, errors: string[], verificationFailures: string[] = errors): Promise<QueryResult<T>> {
  try {
    return { value: await work(), error: null }
  } catch (error) {
    const message = safeError(error)
    ;(isFixedVerificationFailure(error) ? verificationFailures : errors).push(message)
    return { value: null, error: message }
  }
}

export function maturityProgress(
  currentInput: unknown,
  requiredInput: unknown,
  unit: PipelineMaturityProgress['unit'],
): PipelineMaturityProgress | null {
  const required = optionalFinite(requiredInput)
  const currentValue = optionalFinite(currentInput)
  if (required == null || required <= 0 || currentValue == null) return null
  const current = Math.max(0, currentValue)
  return {
    current,
    required,
    remaining: Math.max(0, required - current),
    ratio: Math.max(0, Math.min(1, current / required)),
    unit,
    complete: current >= required,
  }
}

export function routeCalibrationSplitCounts(metadata: Record<string, any>) {
  const count = (value: unknown): number | null => {
    if (!Array.isArray(value) || value.some((day) => typeof day !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(day))) return null
    return new Set(value).size === value.length ? value.length : null
  }
  return { train: count(metadata.train_dates), purge: count(metadata.purge_dates), oos: count(metadata.oos_dates) }
}

function metric(
  key: string,
  label: string,
  value: unknown,
  options: Omit<PipelineMaturityMetric, 'key' | 'label' | 'value'> = {},
): PipelineMaturityMetric {
  return { key, label, value: value == null ? null : value as any, ...options }
}

function gateMetric(
  key: string,
  label: string,
  value: unknown,
  target: number,
  unit: PipelineMaturityMetric['unit'],
  comparator: 'gte' | 'gt' = 'gte',
  options: Pick<PipelineMaturityMetric, 'availability' | 'reason_code' | 'scope' | 'note'> = {},
): PipelineMaturityMetric {
  const current = optionalFinite(value)
  return metric(key, label, current, {
    target,
    comparator,
    unit,
    passed: current == null ? null : comparator === 'gte' ? current >= target : current > target,
    ...options,
  })
}

export function unavailableStage(
  id: PipelineMaturityStage['id'],
  layer: string,
  title: string,
  requestedDate: string,
  source: string,
  errors: Array<string | null>,
): PipelineMaturityStage {
  const present = errors.filter((item): item is string => Boolean(item))
  const rawErrors = present.filter((item) => !REASON_CODE.test(item))
  return {
    id,
    layer,
    title,
    version: null,
    status: 'unavailable',
    contribution_mode: 'evidence_only',
    maturity_kind: 'artifact_quality',
    progress: null,
    decision: '沒有可驗證的正式 evidence，不能推定成熟或通過。',
    contribution: '本階段不提供 production 決策貢獻。',
    production_effect: 'fail closed；不把缺資料當成 0 分或負樣本。',
    blockers: present.filter((item) => REASON_CODE.test(item)),
    ...(rawErrors.length ? { source_errors: [...new Set(rawErrors.map(pipelineSourceErrorKind))] } : {}),
    metrics: [],
    lineage: { requested_date: requestedDate, evidence_date: null, source },
  }
}

function prospectiveCandidateStatus(
  servingState: string | undefined,
  gate: Record<string, any> | null | undefined,
): PipelineMaturityStatus {
  if (servingState === 'serving') return 'serving'
  if (!gate) return 'blocked'
  const decision = String(gate.decision ?? '').toUpperCase()
  if (decision === 'PENDING' || decision === 'HOLD') return 'collecting'
  if (decision === 'PASS') return 'ready'
  if (decision === 'FAIL') {
    return stringArray(gate.contract_blockers).length ? 'blocked' : 'failed_quality'
  }
  return 'blocked'
}

function contributionModeForServing(state: string | undefined): PipelineContributionMode {
  if (state === 'serving') return 'production'
  if (state === 'safe_abstention') return 'evidence_only'
  return 'shadow'
}
function evidenceAvailability(
  evidence: { identity_valid: boolean; identity_blockers: string[] } | null | undefined,
  missingReason: string,
): { availability: 'available' | 'blocked' | 'missing'; reason_code: string | null } {
  if (!evidence) return { availability: 'missing', reason_code: missingReason }
  if (!evidence.identity_valid) {
    return {
      availability: 'blocked',
      reason_code: evidence.identity_blockers[0] ?? 'evidence_identity_invalid',
    }
  }
  return { availability: 'available', reason_code: null }
}

function servingPointerScope(
  serving: { artifact_state: string; serving_available: boolean; blockers: string[] } | null | undefined,
): { availability: 'available' | 'blocked' | 'missing'; reason_code: string | null } {
  if (!serving || serving.artifact_state === 'missing') {
    return { availability: 'missing', reason_code: 'serving_pointer_missing' }
  }
  if (serving.artifact_state === 'safe_abstention') {
    return { availability: 'available', reason_code: 'safe_abstention_pointer_active' }
  }
  if (!serving.serving_available || serving.artifact_state !== 'serving') {
    return {
      availability: 'blocked',
      reason_code: serving.blockers[0] ?? `serving_pointer_${serving.artifact_state}`,
    }
  }
  return { availability: 'available', reason_code: null }
}


// Summarised matrix runs answer their counts from the run header (alias r);
// older runs count their cells (strategyLabelMatrixRunSummary.ts).
const MATURITY_SUMMARY_USABLE = matrixRunSummaryUsableInline('r', STRATEGY_ROUTE_AFFINITY_VERSION)

const L4_SYMBOL_NAMES_CHUNK_SIZE = 90

/** Index-backed core DB lookup for L4 plan target stock names (SEARCH stocks USING INDEX sqlite_autoindex_stocks_1 (symbol=?)). */
export function l4TargetSymbolNamesSql(count: number): string {
  return `SELECT symbol, name FROM stocks WHERE symbol IN (${Array.from({ length: count }, () => '?').join(', ')})`
}

/** Resolve symbol -> stock name for L4 plan targets from core DB; unknown symbols are omitted so callers fall back to null without error. */
export async function loadL4TargetSymbolNames(
  coreDb: D1Database,
  symbols: readonly string[],
): Promise<Record<string, string>> {
  const unique = [...new Set(symbols.map((s) => String(s ?? '').trim()).filter(Boolean))]
  if (!unique.length) return {}
  const names: Record<string, string> = {}
  for (let i = 0; i < unique.length; i += L4_SYMBOL_NAMES_CHUNK_SIZE) {
    const chunk = unique.slice(i, i + L4_SYMBOL_NAMES_CHUNK_SIZE)
    const { results } = await coreDb
      .prepare(l4TargetSymbolNamesSql(chunk.length))
      .bind(...chunk)
      .all<{ symbol: string; name: string | null }>()
    for (const row of results ?? []) {
      const symbol = String(row.symbol ?? '').trim()
      const name = typeof row.name === 'string' ? row.name.trim() : ''
      if (symbol && name) names[symbol] = name
    }
  }
  return names
}

export async function buildPipelineDecisionMaturityPacket(
  env: Bindings,
  requestedDate: string,
): Promise<PipelineDecisionMaturityPacket> {
  if (!validDate(requestedDate)) throw new Error(`invalid_pipeline_maturity_date:${requestedDate}`)
  // Failed sub-reads degrade their stage instead of failing the packet; their count is returned
  // so the Worker read cache never stores a packet built during a D1 error.
  const queryErrors: string[] = []
  const verificationFailures: string[] = []
  const safeQuery = <T,>(work: () => Promise<T>) => collectQuery(work, queryErrors, verificationFailures)
  const learningDb = databaseForDataDomain(env, 'learning')

  const distributionConfig = await env.KV.get('trading:config', 'json') as { l4Distribution?: {operating_mode?: string; artifact?:{model?:{residual_tabpack?:unknown;residual_mlp?:{schema_version?:string}};release?:{efficacy_status?:string;acceptance_mode?:string}}} } | null
  const singleB = isSingleBMode(distributionConfig?.l4Distribution?.operating_mode)
  const pairedNavPromise = singleB ? Promise.resolve(undefined) : readPairedNav(learningDb, requestedDate)
  const marketDb = databaseForDataDomain(env, 'market')
  const formalLabelerPlaceholders = STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')

  const canonicalHead = await safeQuery(() => databaseForDataDomain(env, 'ops').prepare(`
    SELECT substr(logical_run_key, 10, 10) signal_date, run_id
      FROM canonical_run_heads
     WHERE logical_run_key LIKE 'screener:%:TW:production:market_screener'
       AND substr(logical_run_key, 10, 10) <= ?
     ORDER BY substr(logical_run_key, 10, 10) DESC, updated_at DESC
     LIMIT 1
  `).bind(requestedDate).first<CanonicalHead>())
  const head = canonicalHead.value

  const mlVersionPromise = safeQuery(() => readActiveMlEnsembleVersion(learningDb, env))
  const [reference, matrix, redundancy, routeRun, routeHead, evRows, evProspectiveRows, evShadowRows, serving, l4Maturity, sectorPit, routeEligibility] = await Promise.all([
    safeQuery(() => head ? learningDb.prepare(`
      SELECT COUNT(*) reference_rows,
             SUM(CASE WHEN r.strategy_challenger_affinity_version=? THEN 1 ELSE 0 END) affinity_v2_rows,
             SUM(CASE WHEN COALESCE(
                       e.route_score,
                       CASE WHEN r.strategy_challenger_route_version=?
                            THEN r.strategy_challenger_route_score END
                     ) IS NOT NULL THEN 1 ELSE 0 END) challenger_route_rows,
             AVG(r.strategy_router_score) incumbent_route_avg,
             AVG(COALESCE(
               e.route_score,
               CASE WHEN r.strategy_challenger_route_version=?
                    THEN r.strategy_challenger_route_score END
             )) challenger_route_avg,
             SUM(CASE WHEN r.strategy_selected=1 THEN 1 ELSE 0 END) strategy_selected_rows,
             SUM(CASE WHEN r.allocation_selected=1 THEN 1 ELSE 0 END) allocation_selected_rows
        FROM selection_reference_snapshots_v1 r
        LEFT JOIN strategy_route_versioned_evidence_v1 e
          ON e.signal_date=r.signal_date AND e.symbol=r.symbol
         AND e.producer_run_id=r.producer_run_id AND e.route_version=?
       WHERE r.signal_date=? AND r.producer_run_id=? AND r.hard_gate_passed=1
         AND EXISTS (
           SELECT 1 FROM strategy_label_matrix_runs_v4 mr
            WHERE mr.signal_date=r.signal_date
              AND mr.producer_run_id=r.producer_run_id
              AND mr.status='ready'
              AND mr.reference_contract_version=?
              AND mr.labeler_version IN (${formalLabelerPlaceholders})
              AND mr.labeler_version=r.strategy_labeler_version
         )
    `).bind(
      STRATEGY_ROUTE_AFFINITY_VERSION,
      STRATEGY_ROUTE_CHALLENGER_VERSION,
      STRATEGY_ROUTE_CHALLENGER_VERSION,
      STRATEGY_ROUTE_CHALLENGER_VERSION,
      head.signal_date,
      head.run_id,
      SELECTION_REFERENCE_CONTRACT_VERSION,
      ...STRATEGY_FORMAL_LABELER_VERSIONS,
    ).first<any>() : Promise.resolve(null)),
    // Matrix counts stay within the run's signal_date (the matrix key prefix);
    // a producer_run_id-only filter scans the whole matrix.
    safeQuery(() => head ? learningDb.prepare(`
      SELECT r.status, r.reference_candidate_count, r.strategy_count,
             r.expected_cell_count, r.persisted_cell_count, r.labeler_version,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_matched_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.evaluable=1 AND m.strategy_hit=1) END matched_rows,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_threshold_evidence_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.evaluable=1 AND m.strategy_hit=1
                 AND m.affinity_evidence_count>0) END raw_threshold_rows,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_projected_threshold_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.evaluable=1 AND m.strategy_hit=1
                 AND m.affinity_evidence_count>0 AND m.challenger_affinity_version=?) END projected_threshold_rows,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_challenger_projection_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.challenger_affinity_version=?) END challenger_projection_cells,
             r.updated_at
        FROM strategy_label_matrix_runs_v4 r
       WHERE r.signal_date=? AND r.producer_run_id=?
         AND r.status='ready'
         AND r.reference_contract_version=?
         AND r.labeler_version IN (${formalLabelerPlaceholders})
       LIMIT 1
    `).bind(
      STRATEGY_ROUTE_AFFINITY_VERSION,
      STRATEGY_ROUTE_AFFINITY_VERSION,
      head.signal_date,
      head.run_id,
      SELECTION_REFERENCE_CONTRACT_VERSION,
      ...STRATEGY_FORMAL_LABELER_VERSIONS,
    ).first<any>() : Promise.resolve(null)),
    safeQuery(() => learningDb.prepare(`
      SELECT artifact_id, as_of_date, status, source_contract, strategy_count,
             paired_date_count, oof_max_date, edge_count, effective_strategy_count,
             json_extract(graph_json, '$.paired_date_requirement') paired_date_requirement,
             json_extract(graph_json, '$.pair_count_with_any_overlap') overlap_pair_count,
             json_extract(graph_json, '$.eligible_oof_pair_count') eligible_pair_count,
             evidence_artifact_id, created_at
       FROM strategy_redundancy_artifacts_v1
       WHERE as_of_date<=?
       ORDER BY as_of_date DESC, created_at DESC
       LIMIT 1
    `).bind(requestedDate).first<any>()),
    // mature_outcome_max_date：只對選中的那一個 run 算一次，沿 idx_canonical_selection_labels_v4_known 倒序走，
    // 第一筆同時有 challenger reference 與 eligible 日期的標籤就是 MAX。原本 JOIN 全部 eligible 日期的標籤，
    // 每次 9.4 萬列／3.4 s（還因 ORDER BY 在 LIMIT 前算兩次），cache miss 時吃滿 learning-db 的 10 秒額度，
    // 同頁其他讀取被 D1 overloaded 拒絕（2026-12-01）；新寫法實測 3 列／2 ms、結果相同。
    safeQuery(() => learningDb.prepare(`
      SELECT route_run.run_id, route_run.artifact_version, route_run.as_of_date, route_run.status, route_run.candidate_route_version,
             route_run.route_floor, route_run.sample_count, route_run.date_count, route_run.train_start_date, route_run.train_end_date,
             oos_start_date, oos_end_date, top_bucket_net_return,
             top_bucket_net_return_lcb90, absolute_spread, absolute_spread_lcb90,
             residual_spread, residual_spread_lcb90, incumbent_sample_count,
             paired_sample_count, paired_date_count, challenger_incumbent_delta,
             challenger_incumbent_delta_lcb90,
             route_run.brier_score, route_run.climatology_brier_score, route_run.log_loss,
             route_run.gate_json, route_run.created_at,
             (
               SELECT label.outcome_known_date
                 FROM canonical_selection_labels_v4 label
                WHERE label.outcome_known_date<=route_run.as_of_date
                  AND EXISTS (
                    SELECT 1
                      FROM selection_reference_snapshots_v1 reference
                     WHERE reference.signal_date=label.signal_date
                       AND reference.symbol=label.symbol
                       AND reference.producer_run_id=label.producer_run_id
                       AND reference.strategy_challenger_route_version=?
                       AND reference.strategy_challenger_route_score IS NOT NULL
                       AND EXISTS (
                         SELECT 1
                           FROM strategy_route_backfill_eligibility_v1 eligibility
                          WHERE eligibility.signal_date=reference.signal_date
                            AND eligibility.route_version=?
                            AND eligibility.affinity_version=?
                            AND eligibility.producer_run_id=reference.producer_run_id
                            AND eligibility.status='eligible'))
                ORDER BY label.outcome_known_date DESC
                LIMIT 1
             ) mature_outcome_max_date
        FROM (
          SELECT route_run.*
            FROM strategy_route_calibration_runs_v1 route_run
           WHERE route_run.as_of_date<=?
             AND route_run.candidate_route_version=?
           ORDER BY route_run.as_of_date DESC, route_run.created_at DESC
           LIMIT 1
        ) route_run
    `).bind(
      STRATEGY_ROUTE_CHALLENGER_VERSION,
      STRATEGY_ROUTE_CHALLENGER_VERSION,
      STRATEGY_ROUTE_AFFINITY_VERSION,
      requestedDate,
      STRATEGY_ROUTE_CHALLENGER_VERSION,
    ).first<any>()),
    safeQuery(() => learningDb.prepare(`
      SELECT h.run_id, h.artifact_version, h.candidate_route_version,
             h.route_floor, h.promoted_at, r.gate_json, r.status, r.as_of_date
        FROM strategy_route_calibration_head_v1 h
        JOIN strategy_route_calibration_runs_v1 r ON r.run_id=h.run_id
       WHERE h.singleton_id=1 AND r.status='promoted' AND r.as_of_date<=?
         AND h.candidate_route_version=?
         AND h.artifact_version=r.artifact_version AND h.candidate_route_version=r.candidate_route_version
         AND h.route_floor IS r.route_floor
       LIMIT 1
    `).bind(requestedDate, STRATEGY_ROUTE_CHALLENGER_VERSION).first<any>()),
    safeQuery(() => learningDb.prepare(`
      WITH ranked AS (
        SELECT model_name, artifact_id, version, candidate_type, training_run_id,
               checksum, artifact_path, state, source_run_date,
               offline_gate_decision, offline_gate_failed_gates,
               live_gate_status, updated_at, offline_evidence_json,
               ROW_NUMBER() OVER (
                 PARTITION BY model_name
                 ORDER BY source_run_date DESC, updated_at DESC, artifact_id DESC
               ) ordinal
          FROM model_artifact_registry
         WHERE ((model_name='l4_alpha_ev' AND candidate_type='l4_alpha_ev_refresh')
             OR (model_name='allocator_ev_fusion' AND candidate_type='allocator_ev_fusion_refresh'))
           AND source_run_date IS NOT NULL
           AND source_run_date GLOB '????-??-??'
           AND source_run_date<=?
      )
      SELECT model_name, artifact_id, version, candidate_type, training_run_id,
             checksum, artifact_path, state, source_run_date,
             offline_gate_decision, offline_gate_failed_gates,
             live_gate_status, updated_at, offline_evidence_json
        FROM ranked WHERE ordinal=1
    `).bind(requestedDate).all<ExpectedReturnCandidateDbRow>().then((result) => result.results ?? [])),
    safeQuery(() => learningDb.prepare(`
      WITH ranked AS (
        SELECT model_name, artifact_id, checksum, version, state, source_run_date,
               candidate_type, training_run_id, artifact_path, offline_gate_decision,
               offline_gate_failed_gates, offline_evidence_json,
               live_gate_status, live_evidence_json, updated_at,
               ROW_NUMBER() OVER (
                 PARTITION BY model_name
                 ORDER BY
                   CASE json_extract(live_evidence_json, '$.schema_version')
                     WHEN 'expected-return-candidate-nav-gate-v1' THEN 0 ELSE 1 END,
                   CASE state
                     WHEN 'shadowing' THEN 0
                     WHEN 'live_gate_passed' THEN 1
                     WHEN 'rejected' THEN 2
                     WHEN 'production' THEN 3
                     ELSE 4
                   END,
                   CASE WHEN state IN ('shadowing','live_gate_passed') THEN source_run_date END ASC,
                   source_run_date DESC, updated_at DESC, artifact_id DESC
               ) ordinal
          FROM model_artifact_registry
         WHERE model_name IN ('l4_alpha_ev', 'allocator_ev_fusion')
           AND source_run_date<=?
           AND json_extract(live_evidence_json, '$.schema_version')
               IN ('expected-return-candidate-nav-gate-v1', 'expected-return-candidate-forward-gate-v2')
      )
      SELECT model_name, artifact_id, checksum, version, state, source_run_date,
             candidate_type, training_run_id, artifact_path, offline_gate_decision,
             offline_gate_failed_gates, offline_evidence_json,
             live_gate_status, live_evidence_json, updated_at
        FROM ranked
       WHERE ordinal=1
    `).bind(requestedDate).all<Record<string, any>>().then((result) => result.results ?? [])),
    safeQuery(() => learningDb.prepare(`
      WITH latest_batch AS (
        SELECT business_date, cohort_id, base_manifest_checksum, extension_manifest_checksum
          FROM expected_return_shadow_evaluation_packets
         WHERE business_date <= ? AND policy_decision='shadow_only'
         ORDER BY business_date DESC, updated_at DESC, evaluation_id DESC
         LIMIT 1
      ),
      ranked_batch AS (
        SELECT p.evaluation_id, p.identity_schema_version,
               p.subject_artifact_checksum, p.evaluator_contract_checksum,
               p.cohort_id, p.base_manifest_checksum,
               p.extension_manifest_checksum, p.artifact_path, p.artifact_checksum,
               p.business_date, p.model_name, p.model_version,
               p.oof_min_date, p.oof_max_date, p.oof_date_count, p.oof_row_count,
               p.quality_decision, p.policy_decision, p.validation_packet_json, p.updated_at,
               ROW_NUMBER() OVER (
                 PARTITION BY p.model_name
                 ORDER BY p.updated_at DESC, p.evaluation_id DESC
               ) ordinal
          FROM expected_return_shadow_evaluation_packets p
          JOIN latest_batch b
            ON p.business_date=b.business_date
           AND p.cohort_id=b.cohort_id
           AND p.base_manifest_checksum=b.base_manifest_checksum
           AND p.extension_manifest_checksum=b.extension_manifest_checksum
         WHERE p.policy_decision='shadow_only'
      ), prior_ranked AS (
        SELECT p.business_date, p.model_name, p.cohort_id,
               p.base_manifest_checksum, p.evaluator_contract_checksum,
               p.oof_max_date, p.oof_date_count, p.oof_row_count,
               json_extract(p.validation_packet_json, '$.sample_audit.sample_count') sample_count,
               json_extract(p.validation_packet_json, '$.sample_audit.date_count') date_count,
               ROW_NUMBER() OVER (
                 PARTITION BY p.model_name
                 ORDER BY p.business_date DESC, p.updated_at DESC, p.evaluation_id DESC
               ) ordinal
          FROM expected_return_shadow_evaluation_packets p
          JOIN latest_batch b ON p.business_date < b.business_date
         WHERE p.policy_decision='shadow_only'
      )
      SELECT latest.evaluation_id, latest.identity_schema_version,
             latest.subject_artifact_checksum, latest.evaluator_contract_checksum,
             latest.cohort_id, latest.base_manifest_checksum, latest.extension_manifest_checksum,
             latest.artifact_path, latest.artifact_checksum,
             latest.business_date, latest.model_name, latest.model_version,
             latest.oof_min_date, latest.oof_max_date, latest.oof_date_count, latest.oof_row_count,
             latest.quality_decision, latest.policy_decision,
             latest.validation_packet_json, latest.updated_at,
             prior.business_date previous_business_date,
             prior.cohort_id previous_cohort_id,
             prior.base_manifest_checksum previous_base_manifest_checksum,
             prior.evaluator_contract_checksum previous_evaluator_contract_checksum,
             prior.oof_max_date previous_oof_max_date,
             prior.oof_date_count previous_oof_date_count,
             prior.oof_row_count previous_oof_row_count,
             prior.sample_count previous_sample_count,
             prior.date_count previous_date_count
        FROM ranked_batch latest
        LEFT JOIN prior_ranked prior
          ON prior.model_name=latest.model_name AND prior.ordinal=1
       WHERE latest.ordinal=1
       ORDER BY latest.model_name
    `).bind(requestedDate).all<ExpectedReturnShadowDbRow>().then((result) => result.results ?? [])),
    safeQuery(() => readCurrentExpectedReturnServingState(env, requestedDate)),
    safeQuery(() => inspectAllocatorEvMaturityCoverage(learningDb, requestedDate)),
    safeQuery(() => marketDb.prepare(`
      WITH session_calendar AS (
        SELECT DISTINCT date(date) trading_date
          FROM canonical_market_daily
         WHERE stock_id='0050' AND source='finlab.price' AND date(date)<=date(?)
      ), sessions AS (
        SELECT trading_date,
               LAG(trading_date) OVER (ORDER BY trading_date) previous_session
          FROM session_calendar
      ), sector_sources AS (
        SELECT signal_date source_date, available_at source_available_at
          FROM sector_flow_pit_generations_v1 g
         WHERE row_count > 0
           AND json_extract(payload_json, '$.schema_version')='sector-flow-pit-generation-v1'
           AND json_extract(payload_json, '$.date')=signal_date
           AND json_array_length(json_extract(payload_json, '$.rows'))=row_count
           AND length(payload_checksum)=64
           AND (SELECT COUNT(*) FROM json_each(g.payload_json, '$.snapshot_ids'))=3
           AND (SELECT COUNT(DISTINCT json_extract(value, '$.classification'))
                  FROM json_each(g.payload_json, '$.rows')
                 WHERE json_extract(value, '$.pit_lineage_version')='sector-flow-pit-v1'
                   AND json_extract(value, '$.classification') IN ('industry','industry_theme','subindustry'))=3
           AND (SELECT COUNT(*) FROM sector_taxonomy_snapshot_runs_v1 t
                 WHERE t.snapshot_id IN (
                   json_extract(g.payload_json, '$.snapshot_ids.industry'),
                   json_extract(g.payload_json, '$.snapshot_ids.industry_theme'),
                   json_extract(g.payload_json, '$.snapshot_ids.subindustry'))
                   AND t.status='ready' AND t.expected_row_count=t.persisted_row_count
                   AND datetime(t.completed_at)<=datetime(g.available_at))=3
      ), ready_signals AS (
        SELECT DISTINCT sessions.trading_date signal_date
          FROM sessions
          JOIN sector_sources ON sector_sources.source_date=sessions.previous_session
         WHERE datetime(sector_sources.source_available_at)
               <= datetime(sessions.trading_date || 'T13:30:00+08:00')
      )
      SELECT MIN(signal_date) first_signal_date,
             MAX(signal_date) latest_signal_date,
             COUNT(*) signal_dates
        FROM ready_signals
    `).bind(requestedDate).first<SectorPitReadiness>()),
    safeQuery(() => learningDb.prepare(`
      WITH ranked AS (
        SELECT signal_date, producer_run_id, status, reference_rows, mature_label_rows,
               rejected_label_rows, matrix_rows, evaluable_matrix_rows, matched_matrix_rows,
               challenger_affinity_rows, threshold_margin_rows, challenger_route_rows,
               blocker_json,
               ROW_NUMBER() OVER (
                 PARTITION BY signal_date
                 ORDER BY datetime(updated_at) DESC, producer_run_id DESC
               ) ordinal
          FROM strategy_route_backfill_eligibility_v1
         WHERE signal_date<=? AND route_version=? AND affinity_version=?
      )
      SELECT signal_date, producer_run_id, status, reference_rows, mature_label_rows,
             rejected_label_rows, matrix_rows, evaluable_matrix_rows, matched_matrix_rows,
             challenger_affinity_rows, threshold_margin_rows, challenger_route_rows,
             blocker_json
        FROM ranked
       WHERE ordinal=1
       ORDER BY signal_date
    `).bind(
      requestedDate,
      STRATEGY_ROUTE_CHALLENGER_VERSION,
      STRATEGY_ROUTE_AFFINITY_VERSION,
    ).all<RouteEligibilityDbRow>().then((result) => result.results ?? [])),
  ])

  const eligibilityRows: StrategyRouteBackfillEligibility[] = (routeEligibility.value ?? []).map((row) => ({
    signalDate: row.signal_date,
    producerRunId: row.producer_run_id,
    status: row.status,
    referenceRows: finite(row.reference_rows),
    matureLabelRows: finite(row.mature_label_rows),
    rejectedLabelRows: finite(row.rejected_label_rows),
    matrixRows: finite(row.matrix_rows),
    evaluableMatrixRows: finite(row.evaluable_matrix_rows),
    matchedMatrixRows: finite(row.matched_matrix_rows),
    challengerAffinityRows: finite(row.challenger_affinity_rows),
    thresholdMarginRows: finite(row.threshold_margin_rows),
    challengerRouteRows: finite(row.challenger_route_rows),
    blockers: stringArray(row.blocker_json),
  }))
  const routeMaturityProjection = await projectStrategyRouteMaturity(eligibilityRows, requestedDate, {
    requiredDates: STRATEGY_ROUTE_MIN_TOTAL_DATES,
    nextTradingDate: (afterDate) => nextTwTradingDate(env.KV, afterDate, marketDb, {
      requireOfficialFutureCalendar: true,
    }),
  })

  const stages: PipelineMaturityStage[] = []
  let referenceRow = reference.value
  let matrixRow = matrix.value
  if (head && (!referenceRow || !matrixRow)) {
    const incumbentMatrix = await safeQuery(() => learningDb.prepare(`
      SELECT r.status, r.reference_candidate_count, r.strategy_count,
             r.expected_cell_count, r.persisted_cell_count, r.labeler_version,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_matched_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.evaluable=1 AND m.strategy_hit=1) END matched_rows,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_threshold_evidence_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.evaluable=1 AND m.strategy_hit=1
                 AND m.affinity_evidence_count>0) END raw_threshold_rows,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_projected_threshold_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.evaluable=1 AND m.strategy_hit=1
                 AND m.affinity_evidence_count>0 AND m.challenger_affinity_version=?) END projected_threshold_rows,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_challenger_projection_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id AND m.labeler_version=r.labeler_version AND m.challenger_affinity_version=?) END challenger_projection_cells,
             r.updated_at
        FROM strategy_label_matrix_runs_v4 r
       WHERE r.signal_date=? AND r.producer_run_id=?
         AND r.status='ready'
         AND r.reference_contract_version=?
         AND r.labeler_version NOT IN (${formalLabelerPlaceholders})
       ORDER BY r.updated_at DESC
       LIMIT 1
    `).bind(
      STRATEGY_ROUTE_AFFINITY_VERSION,
      STRATEGY_ROUTE_AFFINITY_VERSION,
      head.signal_date,
      head.run_id,
      SELECTION_REFERENCE_CONTRACT_VERSION,
      ...STRATEGY_FORMAL_LABELER_VERSIONS,
    ).first<any>())
    const incumbentMatrixRow = incumbentMatrix.value
    if (incumbentMatrixRow) {
      const incumbentReference = await safeQuery(() => learningDb.prepare(`
        SELECT COUNT(*) reference_rows,
               SUM(CASE WHEN r.strategy_challenger_affinity_version=? THEN 1 ELSE 0 END) affinity_v2_rows,
               SUM(CASE WHEN COALESCE(
                         e.route_score,
                         CASE WHEN r.strategy_challenger_route_version=?
                              THEN r.strategy_challenger_route_score END
                       ) IS NOT NULL THEN 1 ELSE 0 END) challenger_route_rows,
               AVG(r.strategy_router_score) incumbent_route_avg,
               AVG(COALESCE(
                 e.route_score,
                 CASE WHEN r.strategy_challenger_route_version=?
                      THEN r.strategy_challenger_route_score END
               )) challenger_route_avg,
               SUM(CASE WHEN r.strategy_selected=1 THEN 1 ELSE 0 END) strategy_selected_rows,
               SUM(CASE WHEN r.allocation_selected=1 THEN 1 ELSE 0 END) allocation_selected_rows
          FROM selection_reference_snapshots_v1 r
          LEFT JOIN strategy_route_versioned_evidence_v1 e
            ON e.signal_date=r.signal_date AND e.symbol=r.symbol
           AND e.producer_run_id=r.producer_run_id AND e.route_version=?
         WHERE r.signal_date=? AND r.producer_run_id=? AND r.hard_gate_passed=1
           AND r.strategy_labeler_version=?
           AND EXISTS (
             SELECT 1 FROM strategy_label_matrix_runs_v4 mr
              WHERE mr.signal_date=r.signal_date
                AND mr.producer_run_id=r.producer_run_id
                AND mr.status='ready'
                AND mr.reference_contract_version=?
                AND mr.labeler_version=r.strategy_labeler_version
           )
      `).bind(
        STRATEGY_ROUTE_AFFINITY_VERSION,
        STRATEGY_ROUTE_CHALLENGER_VERSION,
        STRATEGY_ROUTE_CHALLENGER_VERSION,
        STRATEGY_ROUTE_CHALLENGER_VERSION,
        head.signal_date,
        head.run_id,
        incumbentMatrixRow.labeler_version,
        SELECTION_REFERENCE_CONTRACT_VERSION,
      ).first<any>())
      if (incumbentReference.value) {
        matrixRow = incumbentMatrixRow
        referenceRow = incumbentReference.value
      }
    }
  }
  if (!head || !referenceRow || !matrixRow) {
    stages.push(unavailableStage(
      'threshold_margin_affinity_v2', 'L1', 'Threshold-margin affinity V2', requestedDate,
      'selection_reference_snapshots_v1 + strategy_label_matrix_v4',
      [canonicalHead.error, reference.error, matrix.error, !head ? 'canonical_run_head_missing' : null],
    ))
  } else {
    const formalLabeler = STRATEGY_FORMAL_LABELER_VERSIONS.includes(String(matrixRow.labeler_version) as typeof STRATEGY_FORMAL_LABELER_VERSIONS[number])
    const matched = finite(matrixRow.matched_rows)
    const rawCovered = finite(matrixRow.raw_threshold_rows)
    const projected = finite(matrixRow.projected_threshold_rows)
    const projectionCells = finite(matrixRow.challenger_projection_cells)
    const referenceProjectionRows = finite(referenceRow.affinity_v2_rows)
    const rawComplete = matched > 0 && rawCovered === matched
    const projectionComplete = projected === matched && projectionCells === finite(matrixRow.expected_cell_count) && referenceProjectionRows === finite(referenceRow.reference_rows)
    const complete = rawComplete && projectionComplete
    const blockers = [
      ...(formalLabeler ? [] : [`formal_labeler_upgrade_pending:${matrixRow.labeler_version}`]),
      ...(rawComplete ? [] : ['threshold_margin_evidence_incomplete']),
      ...(projectionComplete ? [] : ['challenger_affinity_projection_incomplete']),
    ]
    stages.push({
      id: 'threshold_margin_affinity_v2',
      layer: 'L1',
      title: 'Threshold-margin affinity V2',
      version: STRATEGY_ROUTE_AFFINITY_VERSION,
      status: formalLabeler ? (complete ? 'ready' : 'blocked') : 'collecting',
      contribution_mode: formalLabeler ? 'shadow' : 'evidence_only',
      maturity_kind: 'daily_coverage',
      progress: maturityProgress(projected, matched, 'rows'),
      decision: !formalLabeler
        ? `既有 production run 的 ${projected}/${matched} 筆 threshold/challenger evidence 仍存在；正式 revenue-PIT labeler 尚未物化，不能冒充 formal V2 通過。`
        : complete
          ? `當日 ${projected}/${matched} 筆策略命中均有 threshold margin 與 challenger affinity projection。`
        : rawComplete
          ? `Raw threshold margin 已完整 ${rawCovered}/${matched}；但 challenger projection 只有 ${projected}/${matched}，全矩陣 ${projectionCells}/${finite(matrixRow.expected_cell_count)}。`
          : `Raw threshold margin 只有 ${rawCovered}/${matched}，尚未具備完整 projection 前置證據。`,
      contribution: '用各策略自己的門檻距離與 signal strength 產生 challenger affinity，避免所有策略共用同一份 raw quality。',
      production_effect: formalLabeler
        ? '目前只餵給 challenger route；不直接改變 incumbent route、L4 或 BUY/HOLD。'
        : 'Incumbent production 選股仍有資料並持續運作；此 fallback 只供可觀測性，不取得 formal promotion 權限。',
      blockers,
      metrics: [
        gateMetric('raw_threshold_rows', 'Raw threshold margin', rawCovered, matched, 'rows'),
        gateMetric('projected_threshold_rows', 'Projected strategy hits', projected, matched, 'rows'),
        gateMetric('challenger_projection_cells', 'Projected PIT matrix cells', projectionCells, finite(matrixRow.expected_cell_count), 'rows'),
        gateMetric('reference_projection_rows', 'Projected reference universe', referenceProjectionRows, finite(referenceRow.reference_rows), 'rows'),
        metric('strategy_count', 'Strategy count', matrixRow.strategy_count, { unit: 'count' }),
        metric('matrix_cells', 'PIT matrix cells', matrixRow.persisted_cell_count, { target: matrixRow.expected_cell_count, comparator: 'eq', unit: 'rows', passed: finite(matrixRow.persisted_cell_count) === finite(matrixRow.expected_cell_count) }),
        metric('challenger_route_rows', 'Downstream challenger route rows', referenceRow.challenger_route_rows, { unit: 'rows', note: 'Route V2 是下游 calibration，不列入本 L1 daily coverage gate。' }),
      ],
      lineage: {
        requested_date: requestedDate,
        evidence_date: head.signal_date,
        oof_applicable: false,
        evidence_semantics: 'Daily canonical decision-universe coverage; this is not cumulative and not OOF.',
        artifact_id: head.run_id,
        source: formalLabeler
          ? 'canonical selection reference + formal strategy matrix'
          : 'canonical selection reference + incumbent exact-run strategy matrix (display-only fallback)',
        updated_at: matrixRow.updated_at ?? null,
      },
    })
  }

  const redundancyRow = redundancy.value
  if (!redundancyRow) {
    stages.push(unavailableStage('oof_redundancy', 'L1.25', 'OOF redundancy', requestedDate, 'strategy_redundancy_artifacts_v1', [redundancy.error]))
  } else {
    const required = Math.max(0, finite(redundancyRow.paired_date_requirement))
    const current = finite(redundancyRow.paired_date_count)
    const isPass = redundancyRow.status === 'pass'
    const status: PipelineMaturityStatus = isPass
      ? 'ready'
      : redundancyRow.status === 'pending_maturity'
        ? 'collecting'
        : 'failed_quality'
    stages.push({
      id: 'oof_redundancy',
      layer: 'L1.25',
      title: 'OOF redundancy',
      version: 'strategy-similarity-evidence-v1',
      status,
      contribution_mode: isPass ? 'production' : 'evidence_only',
      maturity_kind: 'paired_oof',
      progress: maturityProgress(current, required, 'dates'),
      decision: isPass
        ? `已有 ${current} 個 paired OOF dates，可估計策略重複與 residualized marginal support。`
        : `目前 ${current}/${required} 個 paired OOF dates；相似度未知，不把缺 evidence 當成零重複。`,
      contribution: '在同日、同市場、成本後 residual return 上辨識策略重複，對高度相關命中採遞減增益。',
      production_effect: isPass
        ? '相似度圖可調整策略組合的邊際支持，但不能強制 Top-K 或 sector quota。'
        : '尚未成熟時不做 redundancy shrink；保留各策略原始貢獻。',
      blockers: isPass ? [] : [redundancyRow.status === 'pending_maturity' ? 'insufficient_paired_mature_oof_residual_returns' : `redundancy_${redundancyRow.status}`],
      metrics: [
        gateMetric('paired_dates', 'Paired OOF dates', current, required, 'dates'),
        metric('oof_max_date', 'OOF max date', redundancyRow.oof_max_date, { unit: 'status' }),
        metric('overlap_pairs', 'Pairs with overlap', redundancyRow.overlap_pair_count, { unit: 'count' }),
        metric('eligible_pairs', 'Eligible OOF pairs', redundancyRow.eligible_pair_count, { unit: 'count' }),
        metric('edge_count', 'Redundancy graph edges', redundancyRow.edge_count, { unit: 'count' }),
        metric('effective_strategies', 'Effective strategies', redundancyRow.effective_strategy_count, { unit: 'count' }),
      ],
      lineage: {
        requested_date: requestedDate,
        evidence_date: redundancyRow.as_of_date,
        oof_max_date: redundancyRow.oof_max_date ?? null,
        oof_applicable: true,
        evidence_semantics: 'Latest paired mature residual-return cutoff; as_of_date can be newer than oof_max_date.',
        artifact_id: redundancyRow.evidence_artifact_id ?? redundancyRow.artifact_id,
        source: redundancyRow.source_contract,
        updated_at: redundancyRow.created_at,
      },
    })
  }

  const route = routeRun.value
  const promotedRoute = routeHead.value
  if (promotedRoute?.artifact_version === ROUTE_NAV_ARTIFACT_VERSION) {
    try {
      const receipt = await readRouteNavReceipt(promotedRoute)
      const nav = receipt.gate.nav_validation
      const execution = await observeRouteCanonicalUse(env, { owner: 'l15_route',
        artifact_id: receipt.artifact_id, artifact_checksum: receipt.artifact_checksum,
        publication_receipt_checksum: await routeReceiptHash(promotedRoute.gate_json),
        published_at: promotedRoute.promoted_at, business_date: requestedDate,
        run_id: promotedRoute.run_id, route_version: receipt.policy_definition.challenger_version })
      stages.push({
        id: 'route_score_v2', layer: 'L1.5', title: '策略路由校準',
        version: receipt.policy_definition.challenger_version, status: execution.executed ? 'serving' : 'ready', contribution_mode: 'production',
        maturity_kind: 'daily_coverage',
        progress: maturityProgress(nav.evaluable_date_count, nav.minimum_evaluable_dates, 'dates'),
        decision: '已依成本後配對 NAV 證據採用 route；未設定診斷 floor，不以缺少 floor 阻擋路由。',
        contribution: '只調整既有 L1 合格候選的路由優先程度，不改策略命中或直接乘上配置權重。',
        production_effect: execution.executed
          ? '當日 canonical 選股已使用發布版本；此證據只涵蓋 L1／L1.5 選股，不代表成交或成熟報酬。'
          : '版本已發布，尚未在當日 canonical 選股觀察到使用；不把發布成功當成已生效。',
        blockers: execution.executed ? [] : ['route_canonical_execution_not_observed'],
        metrics: [
          metric('canonical_execution_observed', 'Published route used by canonical selection', execution.executed,
            { unit: 'status', scope: 'lifecycle', note: execution.reason }),
          metric('canonical_execution_run', 'Observed canonical screener run', execution.producer_run_id, { unit: 'status', scope: 'lifecycle' }),
          gateMetric('nav_sessions', 'Paired NAV evaluable dates at adoption', nav.evaluable_date_count,
            nav.minimum_evaluable_dates, 'dates'),
          metric('nav_delta', 'Candidate minus incumbent mean daily net NAV return', nav.mean_daily_nav_delta,
            { unit: 'return', scope: 'production' }),
          metric('nav_review_date', 'Original NAV review date', nav.checkpoint_as_of_date, { unit: 'status' }),
          metric('route_floor', 'Diagnostic route floor (not required)', null, { unit: 'score', scope: 'diagnostic' }),
        ],
        lineage: { requested_date: requestedDate, evidence_date: promotedRoute.as_of_date,
          artifact_id: promotedRoute.run_id, oof_applicable: false,
          evidence_semantics: 'Original costed paired NAV adoption receipt; not weekly route OOS calibration.',
          source: ROUTE_NAV_ARTIFACT_VERSION, updated_at: promotedRoute.promoted_at },
      })
    } catch (error) {
      const detail = recordSourceFailure(error, queryErrors, verificationFailures, 'strategy_route_nav_publication_or_execution_unverified')
      stages.push(unavailableStage('route_score_v2', 'L1.5', '策略路由校準', requestedDate,
        'strategy_route_calibration_head_v1', ['strategy_route_nav_publication_or_execution_unverified', detail]))
    }
  } else if (!route) {
    stages.push(unavailableStage('route_score_v2', 'L1.5', '策略路由校準', requestedDate, 'strategy_route_calibration_runs_v1', [routeRun.error, routeHead.error]))
  } else {
    const gates = jsonRecord(route.gate_json)
    const splitCounts = routeCalibrationSplitCounts(jsonRecord(gates._metadata))
    const promoted = Boolean(promotedRoute?.run_id && promotedRoute.candidate_route_version === STRATEGY_ROUTE_CHALLENGER_VERSION)
    const dateCount = finite(route.date_count)
    const dailyEligibleDateCount = routeMaturityProjection.eligibleDates
    const latestDailyEligibleDate = eligibilityRows
      .filter((row) => row.status === 'eligible')
      .at(-1)?.signalDate ?? null
    const status: PipelineMaturityStatus = promoted
      ? 'serving'
      : route.status === 'pending_maturity'
        ? 'collecting'
        : route.status === 'pass'
          ? 'ready'
          : 'failed_quality'
    stages.push({
      id: 'route_score_v2',
      layer: 'L1.5',
      title: '策略路由校準',
      version: route.candidate_route_version ?? STRATEGY_ROUTE_CHALLENGER_VERSION,
      status,
      contribution_mode: promoted ? 'production' : 'shadow',
      maturity_kind: 'calibration',
      progress: maturityProgress(dailyEligibleDateCount, STRATEGY_ROUTE_MIN_TOTAL_DATES, 'dates'),
      decision: promoted
        ? `使用 train-only 選出的 route floor ${finite(promotedRoute.route_floor).toFixed(2)} 路由正式候選。`
        : `Daily eligibility 已累積 ${dailyEligibleDateCount}/${STRATEGY_ROUTE_MIN_TOTAL_DATES} 個成熟日期；最新 weekly calibration 使用 ${dateCount} dates，未通過前不取代 incumbent route。`,
      contribution: '融合 threshold-margin affinity、策略邊際支持、可靠度與市場情境，決定候選進入 L2/L3 的優先程度。',
      production_effect: promoted
        ? '通過 train/purge/OOS、成本後 top bucket、residual spread 與 calibration gate 後才作用於 production。'
        : 'shadow learning only；不因候選分數較高而改寫今日 production route。',
      blockers: promoted ? [] : Object.entries(gates).filter(([, passed]) => passed === false).map(([gate]) => gate),
      metrics: [
        gateMetric('mature_dates', 'Daily mature eligible dates', dailyEligibleDateCount, STRATEGY_ROUTE_MIN_TOTAL_DATES, 'dates'),
        metric('latest_daily_mature_date', 'Latest daily mature eligible date', latestDailyEligibleDate, { unit: 'status', scope: 'lifecycle' }),
        metric('weekly_candidate_mature_dates', 'Latest weekly calibration mature dates', dateCount, { unit: 'dates', scope: 'promotion_gate', note: 'Weekly frozen calibration snapshot; daily eligibility continues accumulating between weekly runs.' }),
        gateMetric('train_dates', 'Observed train dates', splitCounts.train, STRATEGY_ROUTE_MIN_TRAIN_DATES, 'dates'),
        gateMetric('purge_dates', 'Observed purged date groups', splitCounts.purge, STRATEGY_ROUTE_PURGE_DATES, 'dates'),
        gateMetric('oos_dates', 'Observed OOS dates', splitCounts.oos, STRATEGY_ROUTE_MIN_OOS_DATES, 'dates'),
        metric('sample_count', 'Labeled route observations', route.sample_count, { unit: 'rows' }),
        metric('incumbent_sample_count', 'Paired incumbent observations', route.incumbent_sample_count, { unit: 'rows' }),
        metric('paired_date_count', 'Paired incumbent dates', route.paired_date_count, { unit: 'dates' }),
        metric('incumbent_route_avg', 'Incumbent route avg', referenceRow?.incumbent_route_avg ?? null, { unit: 'score', note: '當日未成熟的 route priority 分數；不是報酬、命中率或已實現選股績效。' }),
        metric('challenger_route_avg', 'Challenger route avg', referenceRow?.challenger_route_avg ?? null, { unit: 'score', note: '當日 challenger priority 分數；高於 incumbent 只代表分數尺度／排序傾向，必須等待 paired T+5 報酬與 LCB gate 才能比較績效。' }),
        metric('route_floor', 'Train-selected route floor', route.route_floor, { unit: 'score', passed: route.route_floor == null ? null : true }),
        gateMetric('top_bucket_lcb90', 'Top bucket net return LCB90', route.top_bucket_net_return_lcb90, 0, 'return', 'gt'),
        gateMetric('absolute_spread_lcb90', 'Challenger absolute spread LCB90', route.absolute_spread_lcb90, 0, 'return', 'gt'),
        gateMetric('residual_spread_lcb90', 'Residual spread LCB90', route.residual_spread_lcb90, 0, 'return', 'gt'),
        gateMetric('challenger_incumbent_delta_lcb90', 'Challenger vs incumbent continuous-weight LCB90', route.challenger_incumbent_delta_lcb90, 0, 'return', 'gt'),
        metric('brier', 'Brier vs climatology', route.brier_score, { target: route.climatology_brier_score, comparator: 'lt', unit: 'ratio', passed: optionalFinite(route.brier_score) != null && optionalFinite(route.climatology_brier_score) != null ? finite(route.brier_score) < finite(route.climatology_brier_score) : null }),
      ],
      lineage: {
        requested_date: requestedDate,
        evidence_date: route.as_of_date,
        data_cutoff_date: route.as_of_date,
        mature_outcome_max_date: route.mature_outcome_max_date ?? null,
        artifact_id: route.run_id,
        oof_max_date: route.oos_end_date ?? null,
        oof_applicable: true,
        evidence_semantics: 'Train/purge/OOS route calibration cutoff; independent from daily affinity coverage.',
        source: 'purged chronological route calibration',
        updated_at: route.created_at,
      },
    })
  }


  const evCandidates = new Map<string, ExpectedReturnCandidateEvidence>(
    (evRows.value ?? []).map((row) => {
      const evidence = adaptExpectedReturnCandidate(row)
      return [evidence.model_name, evidence]
    }),
  )
  const evProspective = new Map<string, ExpectedReturnProspectiveEvidence>(
    (evProspectiveRows.value ?? []).flatMap((row): Array<[string, ExpectedReturnProspectiveEvidence]> => {
      const candidate = adaptExpectedReturnCandidate(row as ExpectedReturnCandidateDbRow)
      const gate = readExpectedReturnCrossSectionDiagnostic(jsonRecord(row.live_evidence_json), candidate)
      if (!gate) return []
      const evidence: ExpectedReturnProspectiveEvidence = {
        model_name: String(row.model_name ?? ''),
        artifact_id: String(row.artifact_id ?? ''),
        version: String(row.version ?? ''),
        state: String(row.state ?? ''),
        source_run_date: String(row.source_run_date ?? '').slice(0, 10),
        live_gate_status: row.live_gate_status == null ? null : String(row.live_gate_status),
        updated_at: row.updated_at == null ? null : String(row.updated_at),
        gate,
        candidate,
      }
      return [[evidence.model_name, evidence]]
    }),
  )
  const servingState = serving.value
  const runtimeGuard = servingState?.runtime_forward_guard
  const maturity = l4Maturity.value
  const sectorReadiness = sectorPit.value
  const shadowRows = evShadowRows.value ?? []
  const shadowModels = new Set(shadowRows.map((row) => row.model_name))
  const shadowPairComplete = shadowRows.length === 2
    && shadowModels.has('l4_alpha_ev')
    && shadowModels.has('allocator_ev_fusion')
    && shadowModels.size === 2
  const shadowBatchReason = shadowRows.length === 0
    ? 'frozen_forward_packet_missing'
    : shadowPairComplete ? null : 'frozen_forward_pair_incomplete'
  const evShadow = new Map<string, ExpectedReturnShadowEvidence>(
    shadowRows.map((row) => [row.model_name, adaptExpectedReturnShadow(row)]),
  )

  const l4Latest = evCandidates.get('l4_alpha_ev')
  const l4Prospective = evProspective.get('l4_alpha_ev')
  const l4 = l4Prospective?.candidate ?? l4Latest
  const l4ShadowPacket = evShadow.get('l4_alpha_ev')
  const l4Shadow = shadowPairComplete && l4ShadowPacket?.identity_valid ? l4ShadowPacket : undefined
  const l4BaseOnly = l4Shadow?.validation_scope === 'base_cohort_offline_validation'
  const l4Serving = servingState?.artifacts.l4_alpha_ev
  if (!l4 && !l4Serving && !l4Prospective) {
    stages.push(unavailableStage('l4', 'L4', 'Canonical L4 alpha EV', requestedDate, 'model_artifact_registry + allocator_ev_feature_snapshots', [evRows.error, serving.error, l4Maturity.error]))
  } else {
    const minSamples = Math.max(1, finite(l4?.fit_min_samples, 500))
    const minDates = Math.max(1, finite(l4?.fit_min_dates, 20))
    const sampleCount = optionalFinite(l4?.sample_count)
    const dateCount = optionalFinite(l4?.date_count)
    const rawOfflineBlockers = l4?.offline_gate_failed_gates ?? ['offline_candidate_missing']
    const servingBlockers = l4Serving?.blockers ?? ['serving_pointer_missing']
    const shadowBlockers = shadowBatchReason ? [shadowBatchReason] : l4ShadowPacket?.failed_gates ?? ['frozen_forward_packet_missing']
    const prospectiveGate = l4Prospective?.gate
    const prospectiveDecision = String(prospectiveGate?.decision ?? 'MISSING').toUpperCase()
    const prospectiveDateCount = optionalFinite(prospectiveGate?.evaluable_date_count)
    const offlineAdmission = prospectiveGate?.offline_admission
    const offlineAdmissionDecision = String(offlineAdmission?.decision ?? '').toUpperCase()
    const offlineBlockers = offlineAdmission
      ? stringArray(offlineAdmission.hard_blockers)
      : rawOfflineBlockers
    const candidateRejected = Boolean(l4 && (
      offlineAdmission
        ? offlineAdmissionDecision !== 'PASS'
        : String(l4.offline_gate_decision ?? '').toUpperCase() !== 'PASS'
    ))
    const prospectiveQualityReady = ['PASS', 'HOLD', 'FAIL'].includes(prospectiveDecision)
    const prospectiveBlockers = prospectiveGate
      ? stringArray(prospectiveDecision === 'PENDING'
        ? prospectiveGate.maturity_blockers
        : prospectiveGate.failed_gates)
      : [evProspectiveRows.error ? 'prospective_forward_query_failed' : 'prospective_forward_evidence_missing']
    const prospectiveMetricScope = candidateRejected
      ? { availability: 'not_applicable' as const, reason_code: 'offline_candidate_rejected' }
      : prospectiveGate
        ? { availability: 'available' as const, reason_code: null }
        : {
            availability: evProspectiveRows.error ? 'blocked' as const : 'missing' as const,
            reason_code: evProspectiveRows.error ? 'prospective_forward_query_failed' : 'prospective_forward_evidence_missing',
          }
    const candidateMetricScope = evidenceAvailability(l4, 'offline_candidate_missing')
    const shadowMetricScope = shadowBatchReason
      ? { availability: shadowRows.length ? 'blocked' as const : 'missing' as const, reason_code: shadowBatchReason }
      : evidenceAvailability(l4ShadowPacket, 'frozen_forward_packet_missing')
    const shadowPerformanceScope = l4BaseOnly
      ? { availability: 'not_applicable' as const, reason_code: 'base_validation_not_forward_performance' }
      : shadowMetricScope
    const status = l4Serving?.artifact_state === 'serving'
      ? 'serving'
      : l4 && !l4.identity_valid
        ? 'blocked'
        : candidateRejected ? 'failed_quality'
          : prospectiveCandidateStatus(l4Serving?.artifact_state, prospectiveGate)
    const blockerGroups: PipelineMaturityBlockerGroup[] = [
      {
        scope: 'offline_candidate',
        title: 'Promotion candidate (not serving)',
        blockers: offlineBlockers,
      },
      {
        scope: 'prospective_forward',
        title: candidateRejected ? 'Locked candidate daily pre-outcome gate (not applicable: offline rejected)' : 'Locked candidate daily pre-outcome gate',
        blockers: candidateRejected ? [] : prospectiveBlockers,
      },
      {
        scope: 'serving_pointer',
        title: 'Production serving pointer',
        blockers: servingBlockers,
      },
      {
        scope: 'frozen_forward',
        title: 'Frozen-forward monitoring evidence (not serving)',
        blockers: shadowBlockers,
      },
    ]
    stages.push({
      id: 'l4',
      layer: 'L4',
      title: 'Canonical L4 alpha EV',
      version: l4?.version ?? l4Serving?.model_version ?? null,
      status,
      contribution_mode: contributionModeForServing(l4Serving?.artifact_state),
      maturity_kind: 'artifact_quality',
      progress: l4?.identity_valid === false || candidateRejected
        ? null
        : maturityProgress(prospectiveDateCount, EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, 'dates'),
      decision: l4Serving?.artifact_state === 'serving'
        ? 'Canonical L4 是目前 production expected-return owner。'
        : candidateRejected
          ? `離線候選 ${l4?.source_run_date ?? '尚未建立'} 已拒絕；不進入每日 10 日 pre-outcome 門檻，也不顯示成 0/10 等待成熟。`
          : `鎖定候選 ${l4Prospective?.source_run_date ?? '尚未建立'}；每日成熟 OOS ${prospectiveDateCount ?? 0}/${EXPECTED_RETURN_PROSPECTIVE_MIN_DATES}；gate ${prospectiveDecision}。${l4Serving?.artifact_state === 'safe_abstention' ? 'Production 目前維持 safe-abstention。' : ''}`,
      contribution: '把 Active-8、Score V2、基本面、籌碼、技術面與 PIT sector alpha 校準成五日成本後絕對報酬。',
      production_effect: l4Serving?.artifact_state === 'serving'
        ? '提供 L4 expected return，與風險/流動性 gate 一起決定 BUY/HOLD。'
        : l4Serving?.artifact_state === 'safe_abstention'
          ? 'Production pointer 有效，但只提供安全 abstention fallback；不代表 L4 alpha 品質通過或正在貢獻。'
        : '候選只保存 OOF evidence；不改寫 production expected return。',
      blockers: candidateRejected ? offlineBlockers : prospectiveBlockers,
      blocker_groups: blockerGroups,
      metrics: [
        gateMetric('samples', 'Usable OOF samples', sampleCount, minSamples, 'rows', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('dates', 'Usable OOF dates', dateCount, minDates, 'dates', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('sector_samples', 'Offline candidate PIT sector-alpha samples', l4?.sector_samples, Math.max(1, finite(l4?.min_sector_samples, 300)), 'rows', 'gte', { ...candidateMetricScope, scope: 'promotion_gate', note: '只計入該 candidate OOF 截止日前已合法存在的 PIT sector features；不以今日 source coverage 回填舊 candidate。' }),
        gateMetric('sector_dates', 'Offline candidate PIT sector-alpha dates', l4?.sector_dates, Math.max(1, finite(l4?.min_sector_dates, 8)), 'dates', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        metric('corr_lcb90', 'Offline diagnostic corr LCB90', l4?.l4_corr_lcb90, { unit: 'ratio', passed: null, ...candidateMetricScope, scope: 'monitoring', note: '診斷資訊；是否取代正式 ML 由同候選 pre-outcome locked gate 決定。' }),
        metric('spread_lcb90', 'Offline diagnostic spread LCB90', l4?.l4_spread_lcb90, { unit: 'return', passed: null, ...candidateMetricScope, scope: 'monitoring' }),
        metric('top_return', 'Offline diagnostic top-quintile mean', l4?.l4_top_return, { unit: 'return', passed: null, ...candidateMetricScope, scope: 'monitoring' }),
        metric('top_lcb90', 'Offline diagnostic top-quintile LCB90', l4?.l4_top_lcb90, { unit: 'return', passed: null, ...candidateMetricScope, scope: 'monitoring' }),
        metric('walk_forward', 'Offline diagnostic walk-forward', l4?.walk_forward_passed, { unit: 'status', passed: null, ...candidateMetricScope, scope: 'monitoring', note: walkForwardNote(l4?.walk_forward ?? null) }),
        metric('strict_pit_rows', 'Materialized strict L4 PIT', maturity?.strictL4PitRows ?? null, { unit: 'rows', scope: 'lifecycle' }),
        metric('strict_pit_dates', 'Materialized strict L4 PIT dates', maturity?.strictL4PitDates ?? null, { unit: 'dates', scope: 'lifecycle' }),
        metric('latest_candidate_version', '最新候選版本（獨立於鎖定評估）', l4Latest?.version ?? null, { scope: 'lifecycle', unit: 'status' }),
        metric('latest_candidate_date', '最新候選建立日', l4Latest?.source_run_date ?? null, { scope: 'lifecycle', unit: 'status' }),
        metric('latest_candidate_offline_decision', '最新候選離線診斷結果', l4Latest?.offline_gate_decision ?? null, { scope: 'lifecycle', unit: 'status', note: (l4Latest?.offline_gate_failed_gates ?? []).join(' · ') }),
        metric('prospective_evaluated_as_of', '鎖定候選最近評估業務日', prospectiveGate?.evaluated_as_of_date ?? null, { scope: 'lifecycle', unit: 'status' }),
        metric('sector_source_signal_dates', '目前可供後續 cohort 使用的 PIT sector signal dates', sectorReadiness?.signal_dates ?? null, { unit: 'dates', scope: 'lifecycle', note: `已發布 immutable generation／taxonomy 完整的 prior-session source window：${sectorReadiness?.first_signal_date ?? '尚無'} → ${sectorReadiness?.latest_signal_date ?? '尚無'}。這是 source readiness，不是舊 candidate 的 promotion evidence。` }),
        metric('prospective_gate_decision', 'Locked candidate pre-outcome decision', prospectiveGate ? prospectiveDecision : null, { target: 'PASS', comparator: 'eq', unit: 'status', passed: ['PENDING', 'HOLD'].includes(prospectiveDecision) || !prospectiveGate ? null : prospectiveDecision === 'PASS', ...prospectiveMetricScope, scope: 'promotion_gate', note: 'PENDING：未滿10個成熟日；HOLD：10日後仍未定論，持續累積，最長30日。' }),
        metric('prospective_evaluable_dates', 'Locked candidate mature OOS dates', prospectiveGate?.evaluable_date_count ?? null, { target: EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, comparator: 'gte', unit: 'dates', passed: !prospectiveGate || prospectiveDecision === 'PENDING' ? null : finite(prospectiveGate.evaluable_date_count) >= EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, ...prospectiveMetricScope, scope: 'promotion_gate', note: '5 dates is early monitoring only; formal quality judgment starts at 10 dates.' }),
        metric('prospective_corr_lcb90', 'Locked candidate corr-delta LCB90 vs formal ML', prospectiveGate?.corr_or_delta_lcb90 ?? null, { target: 0, comparator: 'gte', unit: 'ratio', passed: prospectiveQualityReady && optionalFinite(prospectiveGate?.corr_or_delta_lcb90) != null ? finite(prospectiveGate?.corr_or_delta_lcb90) >= 0 : null, ...prospectiveMetricScope, scope: 'promotion_gate', note: `同一預測日、同一股票截面的 paired comparison；baseline=${prospectiveGate?.baseline_owner ?? 'formal_ml_buy_admission:ensemble_directional_margin'}。` }),
        metric('prospective_spread_lcb90', 'Locked candidate spread-delta LCB90 vs formal ML', prospectiveGate?.spread_or_delta_lcb90 ?? null, { target: 0, comparator: 'gte', unit: 'return', passed: prospectiveQualityReady && optionalFinite(prospectiveGate?.spread_or_delta_lcb90) != null ? finite(prospectiveGate?.spread_or_delta_lcb90) >= 0 : null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_top_return_lcb90', 'Locked candidate top-return LCB90', prospectiveGate?.top_return_lcb90 ?? null, { target: 0, comparator: 'gt', unit: 'return', passed: prospectiveQualityReady && optionalFinite(prospectiveGate?.top_return_lcb90) != null ? finite(prospectiveGate?.top_return_lcb90) > 0 : null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_prediction_max_date', 'Latest mature pre-outcome prediction date', prospectiveGate?.prediction_date_max ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_trained_until', 'Candidate training cutoff', prospectiveGate?.artifact_trained_until ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate', note: '計入日期必須晚於此訓練截止日。' }),
        metric('prospective_selection_semantic_floor', 'Clean selection semantic starts', prospectiveGate?.selection_semantic_floor_date ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate', note: '由 canonical V5 eligibility 讀取；負向排序修正前日期一律排除。' }),
        metric('prospective_label_known_min', 'First counted label-known date', prospectiveGate?.label_known_date_min ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate', note: `必須晚於 candidate freeze ${l4Prospective?.source_run_date ?? '未知'}，確保 freeze 當下答案尚未揭露。` }),
        metric('prospective_label_known_max', 'Latest counted label-known date', prospectiveGate?.label_known_date_max ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_candidate_state', 'Locked candidate registry state', l4Prospective?.state ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'lifecycle' }),
        metric('shadow_sector_samples', 'Rolling cohort diagnostic PIT sector-alpha samples', l4Shadow?.sector_samples ?? null, { unit: 'rows', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_sector_dates', 'Rolling cohort diagnostic PIT sector-alpha dates', l4Shadow?.sector_dates ?? null, { unit: 'dates', passed: null, ...shadowMetricScope, scope: 'monitoring', note: `Rolling purged temporal cohort sector subset：${l4Shadow?.sector_dates ?? '資料尚未具備'}/${l4Shadow?.date_count ?? '資料尚未具備'} usable dates；不是正式 L4 PIT 物化日數或 promotion maturity。` }),
        metric('shadow_corr_lcb90', 'Rolling cohort diagnostic corr LCB90', l4Shadow?.l4_corr_lcb90 ?? null, { unit: 'ratio', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_spread_lcb90', 'Rolling cohort diagnostic spread LCB90', l4Shadow?.l4_spread_lcb90 ?? null, { unit: 'return', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_top_return', 'Rolling cohort diagnostic top-quintile mean', l4Shadow?.l4_top_return ?? null, { unit: 'return', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_top_lcb90', 'Rolling cohort diagnostic top-quintile LCB90', l4Shadow?.l4_top_lcb90 ?? null, { unit: 'return', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_walk_forward', 'Rolling cohort diagnostic walk-forward', l4Shadow?.walk_forward_passed, { unit: 'status', passed: null, ...shadowMetricScope, scope: 'monitoring', note: [walkForwardNote(l4Shadow?.walk_forward ?? null), 'Rolling diagnostic only; not candidate promotion evidence.'].filter(Boolean).join('；') }),
        metric('frozen_forward_quality', 'Rolling cohort diagnostic quality', l4Shadow?.quality_decision ?? null, { unit: 'status', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling cohort quality label is diagnostic only; locked-candidate prospective gate is authoritative for promotion.' }),
        metric('shadow_usable_samples', 'Latest shadow usable samples', l4Shadow?.sample_count ?? null, { unit: 'rows', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_usable_dates', 'Latest shadow usable dates', l4Shadow?.date_count ?? null, { unit: 'dates', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_oof_rows', 'Latest shadow OOF rows', l4Shadow?.oof_row_count ?? null, { unit: 'rows', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_oof_max_date', '延伸資料已載入截止日（非驗證截止日）', l4Shadow?.oof_max_date ?? null, { unit: 'status', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_usable_max_date', '診斷有效樣本截止日', l4Shadow?.usable_max_date ?? null, { unit: 'status', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_evaluated_dates', '實際 OOS 驗證日期', l4Shadow?.evaluated_dates?.join('、') || null, { unit: 'status', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_evidence_advanced', 'Shadow evidence advanced vs previous business date', l4Shadow?.evidence_advanced_from_previous_business_date == null ? null : l4Shadow.evidence_advanced_from_previous_business_date ? 'advanced' : 'no_new_mature_evidence', { unit: 'status', ...shadowMetricScope, scope: 'monitoring', note: `前次監控業務日：${l4Shadow?.previous_business_date ?? '首次證據'}。no_new_mature_evidence 代表只產生新業務日封包，成熟 OOF/usable evidence 未增加。` }),
        metric('frozen_forward_dates', 'Rolling cohort diagnostic OOF dates', l4Shadow?.oof_date_count ?? null, { unit: 'dates', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal causal cohort diagnostic; not the locked candidate, production artifact, training evidence, or promotion evidence.' }),
      ],
      lineage: {
        requested_date: requestedDate,
        evidence_date: l4?.source_run_date ?? null,
        data_cutoff_date: l4?.source_run_date ?? null,
        mature_outcome_max_date: l4?.mature_outcome_max_date ?? null,
        oof_max_date: l4?.fusion_oof_max_date ?? null,
        frozen_forward_business_date: l4ShadowPacket?.business_date ?? null,
        cadence: l4?.cadence ?? 'unknown',
        role: 'candidate',
        date_semantic: 'candidate_cutoff',
        oof_unavailable_reason: l4?.fusion_oof_max_date ? null : !l4 ? 'offline_candidate_missing' : !l4.identity_valid ? l4.identity_blockers[0] ?? 'candidate_identity_invalid' : 'candidate_oof_max_not_published',
        artifact_id: l4?.artifact_id ?? null,
        oof_applicable: true,
        evidence_semantics: 'Purged Active-8 OOF and five-session net-label cutoff.',
        model_version: l4?.version ?? null,
        source: 'offline candidate; production pointer and frozen-forward shadow are separate evidence scopes',
        updated_at: l4?.updated_at ?? null,
        evidence_scopes: {
          offline_candidate: {
            cadence: l4?.cadence ?? 'unknown',
            role: 'candidate',
            date_semantic: 'candidate_cutoff',
            availability: !l4 ? 'missing' : l4.identity_valid ? 'available' : 'blocked',
            reason_code: !l4 ? 'offline_candidate_missing' : l4.identity_valid ? null : l4.identity_blockers[0] ?? 'candidate_identity_invalid',
            identity_assurance: l4?.identity_assurance ?? null,
            identity_schema_version: l4?.identity_schema_version ?? null,
            artifact_id: l4?.artifact_id ?? null,
            artifact_path: l4?.artifact_path ?? null,
            artifact_checksum: l4?.checksum ?? null,
            identity_valid: l4?.identity_valid ?? false,
            identity_blockers: l4?.identity_blockers ?? ['offline_candidate_missing'],
            model_version: l4?.version ?? null,
            artifact_contract_version: l4?.artifact_contract_version ?? null,
            validation_schema_version: l4?.validation_schema_version ?? null,
            source_run_date: l4?.source_run_date ?? null,
            updated_at: l4?.updated_at ?? null,
            oof_max_date: l4?.fusion_oof_max_date ?? null,
            label_known_max_date: l4?.mature_outcome_max_date ?? null,
          },
          serving_pointer: {
            cadence: 'event-driven',
            role: 'serving',
            date_semantic: 'current_pointer_effective_at',
            availability: servingPointerScope(l4Serving).availability,
            reason_code: servingPointerScope(l4Serving).reason_code,
            artifact_state: l4Serving?.artifact_state ?? null,
            observed_at: servingState?.evaluated_at ?? null,
            artifact_id: l4Serving?.artifact_id ?? null,
            model_version: l4Serving?.model_version ?? null,
            artifact_contract_version: l4Serving?.artifact_contract_version ?? null,
            serving_mode: l4Serving?.serving_mode ?? null,
            updated_at: l4Serving?.pointer_updated_at ?? null,
          },
          frozen_forward: {
            cadence: 'daily',
            role: 'monitoring',
            date_semantic: 'monitoring_business_date',
            availability: shadowMetricScope.availability,
            reason_code: shadowMetricScope.reason_code,
            evaluation_id: l4ShadowPacket?.evaluation_id ?? null,
            cohort_id: l4ShadowPacket?.cohort_id ?? null,
            identity_schema_version: l4ShadowPacket?.identity_schema_version ?? null,
            subject_artifact_checksum: l4ShadowPacket?.subject_artifact_checksum ?? null,
            evaluator_contract_checksum: l4ShadowPacket?.evaluator_contract_checksum ?? null,
            artifact_path: l4ShadowPacket?.artifact_path ?? null,
            artifact_checksum: l4ShadowPacket?.artifact_checksum ?? null,
            identity_blockers: l4ShadowPacket?.identity_blockers ?? ['frozen_forward_packet_missing'],
            identity_valid: l4ShadowPacket?.identity_valid ?? false,
            model_version: l4ShadowPacket?.model_version ?? null,
            validation_schema_version: l4ShadowPacket?.validation_schema_version ?? null,
            business_date: l4ShadowPacket?.business_date ?? null,
            previous_business_date: l4ShadowPacket?.previous_business_date ?? null,
            evidence_comparable_to_previous_business_date: l4ShadowPacket?.evidence_comparable_to_previous_business_date ?? null,
            evidence_advanced_from_previous_business_date: l4ShadowPacket?.evidence_advanced_from_previous_business_date ?? null,
            oof_min_date: l4ShadowPacket?.oof_min_date ?? null,
            oof_max_date: l4ShadowPacket?.oof_max_date ?? null,
            oof_date_count: l4ShadowPacket?.oof_date_count ?? null,
            oof_row_count: l4ShadowPacket?.oof_row_count ?? null,
            sample_count: l4ShadowPacket?.sample_count ?? null,
            date_count: l4ShadowPacket?.date_count ?? null,
            updated_at: l4ShadowPacket?.updated_at ?? null,
          },
        },
      },
    })
  }

  const fusionLatest = evCandidates.get('allocator_ev_fusion')
  const fusionProspective = evProspective.get('allocator_ev_fusion')
  const fusion = fusionProspective?.candidate ?? fusionLatest
  const fusionShadowPacket = evShadow.get('allocator_ev_fusion')
  const fusionShadow = shadowPairComplete && fusionShadowPacket?.identity_valid ? fusionShadowPacket : undefined
  const fusionBaseOnly = fusionShadow?.validation_scope === 'base_cohort_offline_validation'
  const fusionServing = servingState?.artifacts.allocator_ev_fusion
  if (!fusion && !fusionServing && !fusionProspective) {
    stages.push(unavailableStage('fusion', 'L4+', 'Fusion final trade EV', requestedDate, 'model_artifact_registry + allocator EV snapshots', [evRows.error, serving.error]))
  } else {
    const minSamples = Math.max(1, finite(fusion?.min_primary_samples, 1500))
    const minDates = Math.max(1, finite(fusion?.min_primary_dates, 20))
    const sampleCount = optionalFinite(fusion?.sample_count)
    const dateCount = optionalFinite(fusion?.date_count)
    const rawOfflineBlockers = fusion?.offline_gate_failed_gates ?? ['offline_candidate_missing']
    const servingBlockers = fusionServing?.blockers ?? ['serving_pointer_missing']
    const shadowBlockers = shadowBatchReason ? [shadowBatchReason] : fusionShadowPacket?.failed_gates ?? ['frozen_forward_packet_missing']
    const prospectiveGate = fusionProspective?.gate
    const prospectiveDecision = String(prospectiveGate?.decision ?? 'MISSING').toUpperCase()
    const prospectiveDateCount = optionalFinite(prospectiveGate?.evaluable_date_count)
    const offlineAdmission = prospectiveGate?.offline_admission
    const offlineAdmissionDecision = String(offlineAdmission?.decision ?? '').toUpperCase()
    const offlineBlockers = offlineAdmission
      ? stringArray(offlineAdmission.hard_blockers)
      : rawOfflineBlockers
    const candidateRejected = Boolean(fusion && (
      offlineAdmission
        ? offlineAdmissionDecision !== 'PASS'
        : String(fusion.offline_gate_decision ?? '').toUpperCase() !== 'PASS'
    ))
    const prospectiveQualityReady = ['PASS', 'HOLD', 'FAIL'].includes(prospectiveDecision)
    const prospectiveBlockers = prospectiveGate
      ? stringArray(prospectiveDecision === 'PENDING'
        ? prospectiveGate.maturity_blockers
        : prospectiveGate.failed_gates)
      : [evProspectiveRows.error ? 'prospective_forward_query_failed' : 'prospective_forward_evidence_missing']
    const prospectiveMetricScope = candidateRejected
      ? { availability: 'not_applicable' as const, reason_code: 'offline_candidate_rejected' }
      : prospectiveGate
        ? { availability: 'available' as const, reason_code: null }
        : {
            availability: evProspectiveRows.error ? 'blocked' as const : 'missing' as const,
            reason_code: evProspectiveRows.error ? 'prospective_forward_query_failed' : 'prospective_forward_evidence_missing',
          }
    const candidateMetricScope = evidenceAvailability(fusion, 'offline_candidate_missing')
    const shadowMetricScope = shadowBatchReason
      ? { availability: shadowRows.length ? 'blocked' as const : 'missing' as const, reason_code: shadowBatchReason }
      : evidenceAvailability(fusionShadowPacket, 'frozen_forward_packet_missing')
    const shadowPerformanceScope = fusionBaseOnly
      ? { availability: 'not_applicable' as const, reason_code: 'base_validation_not_forward_performance' }
      : shadowMetricScope
    const runtimeGuardBound = Boolean(
      runtimeGuard
      && runtimeGuard.artifact_id === fusionServing?.artifact_id
      && runtimeGuard.model_fingerprint === fusionServing?.model_fingerprint
    )
    const runtimeGuardMetricScope = !runtimeGuard
      ? { availability: 'not_applicable' as const, reason_code: 'no_serving_residual_guard_required' }
      : runtimeGuardBound
        ? { availability: 'available' as const, reason_code: null }
        : { availability: 'blocked' as const, reason_code: 'runtime_guard_identity_mismatch' }
    const runtimeGuardBlockers = runtimeGuard && !runtimeGuardBound
      ? ['runtime_guard_identity_mismatch']
      : runtimeGuardBound && runtimeGuard?.state === 'residual_bypass'
        ? ['serving_forward_guard_residual_bypass_active'] : []
    const status = fusionServing?.artifact_state === 'serving'
      ? 'serving'
      : fusion && !fusion.identity_valid
        ? 'blocked'
        : candidateRejected ? 'failed_quality'
          : prospectiveCandidateStatus(fusionServing?.artifact_state, prospectiveGate)
    const blockerGroups: PipelineMaturityBlockerGroup[] = [
      {
        scope: 'offline_candidate',
        title: 'Promotion candidate (not serving)',
        blockers: offlineBlockers,
      },
      {
        scope: 'prospective_forward',
        title: candidateRejected ? 'Locked candidate daily prospective gate (not applicable: offline rejected)' : 'Locked candidate daily prospective gate',
        blockers: candidateRejected ? [] : prospectiveBlockers,
      },
      {
        scope: 'serving_pointer',
        title: 'Production serving pointer',
        blockers: servingBlockers,
      },
      {
        scope: 'frozen_forward',
        title: 'Frozen-forward monitoring evidence (not serving)',
        blockers: shadowBlockers,
      },
      {
        scope: 'runtime_guard',
        title: 'Actual serving artifact T+5 guard',
        blockers: runtimeGuardBlockers,
      },
    ]
    stages.push({
      id: 'fusion',
      layer: 'L4+',
      title: 'Fusion final trade EV',
      version: fusion?.version ?? fusionServing?.model_version ?? null,
      status,
      contribution_mode: contributionModeForServing(fusionServing?.artifact_state),
      maturity_kind: 'artifact_quality',
      progress: fusion?.identity_valid === false || candidateRejected
        ? null
        : maturityProgress(prospectiveDateCount, EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, 'dates'),
      decision: fusionServing?.artifact_state === 'serving'
        ? 'Fusion 是 production primary expected-return owner。'
        : candidateRejected
          ? `離線候選 ${fusion?.source_run_date ?? '尚未建立'} 已拒絕；不進入每日 10 日前瞻門檻，也不顯示成 0/10 等待成熟。`
          : `鎖定候選 ${fusionProspective?.source_run_date ?? '尚未建立'}；每日成熟 OOS ${prospectiveDateCount ?? 0}/${EXPECTED_RETURN_PROSPECTIVE_MIN_DATES}；gate ${prospectiveDecision}。${fusionServing?.artifact_state === 'safe_abstention' ? 'Production 目前維持 safe-abstention。' : ''}`,
      contribution: '以 canonical L4 expected return 為 base，只疊加通過驗證的 v14 residual adjustment；S12 僅保留 shadow diagnostic。',
      production_effect: fusionServing?.artifact_state === 'serving'
        ? '以 L4 base 加上已驗證 residual 作 final trade EV；sparse allocator 仍是選擇與權重 owner。'
        : fusionServing?.artifact_state === 'safe_abstention'
          ? 'Production pointer 有效，但 residual adjustment 固定為 0；sparse allocator 保留，Fusion alpha 尚未貢獻。'
        : 'Residual 未通過時 adjustment 固定為 0，不得抹除或否決合格 canonical L4 base EV。',
      blockers: candidateRejected ? offlineBlockers : prospectiveBlockers,
      blocker_groups: blockerGroups,
      metrics: [
        gateMetric('samples', 'Offline candidate usable samples', sampleCount, minSamples, 'rows', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('dates', 'Offline candidate usable dates', dateCount, minDates, 'dates', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('l4_samples', 'Offline candidate L4 PIT samples', fusion?.l4_samples, Math.max(1, finite(fusion?.min_l4_samples, 300)), 'rows', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('l4_dates', 'Offline candidate L4 PIT dates', fusion?.l4_dates, Math.max(1, finite(fusion?.min_l4_dates, 8)), 'dates', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        metric('structure_samples', 'S12 shadow diagnostic structure samples', fusion?.structure_samples, { unit: 'rows', scope: 'diagnostic', availability: fusion?.structure_samples == null ? 'not_applicable' : 'available', reason_code: fusion?.structure_samples == null ? 'diagnostic_not_served_by_fusion_v14' : null, note: 'Diagnostic only; not a Fusion v14 serving gate.' }),
        metric('structure_dates', 'S12 shadow diagnostic structure dates', fusion?.structure_dates, { unit: 'dates', scope: 'diagnostic', availability: fusion?.structure_dates == null ? 'not_applicable' : 'available', reason_code: fusion?.structure_dates == null ? 'diagnostic_not_served_by_fusion_v14' : null, note: 'Diagnostic only; not a Fusion v14 serving gate.' }),
        metric('execution_samples', 'S12 shadow diagnostic executed samples', fusion?.execution_samples, { unit: 'rows', scope: 'diagnostic', availability: fusion?.execution_samples == null ? 'not_applicable' : 'available', reason_code: fusion?.execution_samples == null ? 'diagnostic_not_served_by_fusion_v14' : null, note: 'Diagnostic only; not a Fusion v14 serving gate.' }),
        metric('execution_dates', 'S12 shadow diagnostic executed dates', fusion?.execution_dates, { unit: 'dates', scope: 'diagnostic', availability: fusion?.execution_dates == null ? 'not_applicable' : 'available', reason_code: fusion?.execution_dates == null ? 'diagnostic_not_served_by_fusion_v14' : null, note: 'Diagnostic only; not a Fusion v14 serving gate.' }),
        gateMetric('market_samples', 'Offline candidate PIT market-context samples', fusion?.market_samples, Math.max(1, finite(fusion?.min_market_samples, 300)), 'rows', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('market_dates', 'Offline candidate PIT market-context dates', fusion?.market_dates, Math.max(1, finite(fusion?.min_market_dates, 8)), 'dates', 'gte', { ...candidateMetricScope, scope: 'promotion_gate' }),
        gateMetric('sector_samples', 'Offline candidate PIT sector-alpha samples', fusion?.sector_samples, Math.max(1, finite(fusion?.min_sector_samples, 300)), 'rows', 'gte', { ...candidateMetricScope, scope: 'lifecycle', note: 'Fusion v14 不以此欄作獨立 serving blocker；它顯示 candidate 是否取得 sector feature coverage。' }),
        gateMetric('sector_dates', 'Offline candidate PIT sector-alpha dates', fusion?.sector_dates, Math.max(1, finite(fusion?.min_sector_dates, 8)), 'dates', 'gte', { ...candidateMetricScope, scope: 'lifecycle' }),
        metric('latest_candidate_version', '最新候選版本（獨立於鎖定評估）', fusionLatest?.version ?? null, { scope: 'lifecycle', unit: 'status' }),
        metric('latest_candidate_date', '最新候選建立日', fusionLatest?.source_run_date ?? null, { scope: 'lifecycle', unit: 'status' }),
        metric('latest_candidate_offline_decision', '最新候選離線診斷結果', fusionLatest?.offline_gate_decision ?? null, { scope: 'lifecycle', unit: 'status', note: (fusionLatest?.offline_gate_failed_gates ?? []).join(' · ') }),
        metric('prospective_evaluated_as_of', '鎖定候選最近評估業務日', prospectiveGate?.evaluated_as_of_date ?? null, { scope: 'lifecycle', unit: 'status' }),
        metric('sector_source_signal_dates', '目前可供後續 cohort 使用的 PIT sector signal dates', sectorReadiness?.signal_dates ?? null, { unit: 'dates', scope: 'lifecycle', note: `已發布 immutable generation／taxonomy 完整的 prior-session source window：${sectorReadiness?.first_signal_date ?? '尚無'} → ${sectorReadiness?.latest_signal_date ?? '尚無'}。這是 source readiness，不是舊 candidate 的 promotion evidence。` }),
        metric('prospective_gate_decision', 'Locked candidate prospective decision', prospectiveGate ? prospectiveDecision : null, { target: 'PASS', comparator: 'eq', unit: 'status', passed: ['PENDING', 'HOLD'].includes(prospectiveDecision) || !prospectiveGate ? null : prospectiveDecision === 'PASS', ...prospectiveMetricScope, scope: 'promotion_gate', note: 'PENDING：未滿10個成熟日；HOLD：10日後仍未定論，持續累積，最長30日。' }),
        metric('prospective_evaluable_dates', 'Locked candidate mature OOS dates', prospectiveGate?.evaluable_date_count ?? null, { target: EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, comparator: 'gte', unit: 'dates', passed: !prospectiveGate || prospectiveDecision === 'PENDING' ? null : finite(prospectiveGate.evaluable_date_count) >= EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, ...prospectiveMetricScope, scope: 'promotion_gate', note: '5 dates is early monitoring only; formal quality judgment starts at 10 dates.' }),
        metric('prospective_corr_delta_lcb90', 'Locked candidate corr-delta LCB90 vs L4', prospectiveGate?.corr_or_delta_lcb90 ?? null, { target: 0, comparator: 'gte', unit: 'ratio', passed: prospectiveQualityReady && optionalFinite(prospectiveGate?.corr_or_delta_lcb90) != null ? finite(prospectiveGate?.corr_or_delta_lcb90) >= 0 : null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_spread_delta_lcb90', 'Locked candidate spread-delta LCB90 vs L4', prospectiveGate?.spread_or_delta_lcb90 ?? null, { target: 0, comparator: 'gte', unit: 'return', passed: prospectiveQualityReady && optionalFinite(prospectiveGate?.spread_or_delta_lcb90) != null ? finite(prospectiveGate?.spread_or_delta_lcb90) >= 0 : null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_top_return_lcb90', 'Locked candidate final top-return LCB90', prospectiveGate?.top_return_lcb90 ?? null, { target: 0, comparator: 'gt', unit: 'return', passed: prospectiveQualityReady && optionalFinite(prospectiveGate?.top_return_lcb90) != null ? finite(prospectiveGate?.top_return_lcb90) > 0 : null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_prediction_max_date', 'Latest mature pre-outcome prediction date', prospectiveGate?.prediction_date_max ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_trained_until', 'Candidate training cutoff', prospectiveGate?.artifact_trained_until ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate', note: '計入日期必須晚於此訓練截止日。' }),
        metric('prospective_selection_semantic_floor', 'Clean selection semantic starts', prospectiveGate?.selection_semantic_floor_date ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate', note: '由 canonical V5 eligibility 讀取；負向排序修正前日期一律排除。' }),
        metric('prospective_label_known_min', 'First counted label-known date', prospectiveGate?.label_known_date_min ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate', note: `必須晚於 candidate freeze ${fusionProspective?.source_run_date ?? '未知'}。` }),
        metric('prospective_label_known_max', 'Latest counted label-known date', prospectiveGate?.label_known_date_max ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'promotion_gate' }),
        metric('prospective_candidate_state', 'Locked candidate registry state', fusionProspective?.state ?? null, { unit: 'status', passed: null, ...prospectiveMetricScope, scope: 'lifecycle' }),
        metric('residual_corr_lcb90', 'Offline diagnostic residual corr LCB90', fusion?.residual_corr_lcb90, { unit: 'ratio', passed: null, ...candidateMetricScope, scope: 'monitoring' }),
        metric('residual_spread_lcb90', 'Offline diagnostic residual spread LCB90', fusion?.residual_spread_lcb90, { unit: 'return', passed: null, ...candidateMetricScope, scope: 'monitoring' }),
        metric('walk_forward', 'Offline diagnostic residual walk-forward', fusion?.walk_forward_passed, { unit: 'status', passed: null, ...candidateMetricScope, scope: 'monitoring', note: walkForwardNote(fusion?.walk_forward ?? null) }),
        metric('selection_corr_lcb90', 'Selection diagnostic corr LCB90', fusion?.selection_corr_lcb90, { unit: 'ratio', ...candidateMetricScope, scope: 'diagnostic', note: 'Reported for diagnosis only; the v14 serving head is residual_adjustment_model.' }),
        metric('selection_spread_lcb90', 'Selection diagnostic spread LCB90', fusion?.selection_spread_lcb90, { unit: 'return', ...candidateMetricScope, scope: 'diagnostic', note: 'Reported for diagnosis only; the v14 serving head is residual_adjustment_model.' }),
        metric('champion_corr_delta', 'Selection diagnostic corr delta vs canonical L4 LCB90', fusion?.fusion_corr_delta_lcb90, { unit: 'ratio', ...candidateMetricScope, scope: 'diagnostic', note: 'Not a v14 serving gate.' }),
        metric('champion_spread_delta', 'Selection diagnostic spread delta vs canonical L4 LCB90', fusion?.fusion_spread_delta_lcb90, { unit: 'return', ...candidateMetricScope, scope: 'diagnostic', note: 'Not a v14 serving gate.' }),
        gateMetric('top_trade_ev_lcb90', 'Offline candidate final top trade EV LCB90', fusion?.fusion_top_trade_ev_lcb90, 0, 'return', 'gt', { ...candidateMetricScope, scope: 'diagnostic', note: '此為 final trade EV 診斷，不是 Fusion v14 residual serving gate。' }),
        metric('final_champion_comparison', 'Offline candidate final trade EV paired comparison', fusion?.fusion_final_comparison_reason ? null : fusion?.fusion_final_comparison_decision, {
          unit: 'status',
          passed: fusion?.fusion_final_comparison_reason ? null : fusion?.fusion_final_comparison_decision == null ? null : fusion.fusion_final_comparison_decision === 'PASS',
          ...candidateMetricScope,
          scope: 'diagnostic',
          availability: fusion?.fusion_final_comparison_reason ? 'not_applicable' : candidateMetricScope.availability,
          reason_code: fusion?.fusion_final_comparison_reason ?? candidateMetricScope.reason_code,
          note: fusion?.fusion_final_comparison_reason ?? (optionalFinite(fusion?.fusion_final_comparison_samples) != null && optionalFinite(fusion?.fusion_final_comparison_dates) != null ? `${optionalFinite(fusion?.fusion_final_comparison_samples)}/paired rows across ${optionalFinite(fusion?.fusion_final_comparison_dates)} dates.` : 'Paired comparison evidence unavailable.'),
        }),
        metric('execution_expert', 'Shadow diagnostic conditional execution expert', fusion?.execution_decision, { unit: 'status', scope: 'diagnostic', passed: null, availability: fusion?.execution_decision == null ? 'not_applicable' : 'available', reason_code: fusion?.execution_decision == null ? 'diagnostic_not_served_by_fusion_v14' : null, note: 'Diagnostic only; not served by Fusion v14.' }),
        metric('execution_probability', 'Shadow diagnostic execution probability expert', fusion?.execution_probability_decision, { unit: 'status', scope: 'diagnostic', passed: null, availability: fusion?.execution_probability_decision == null ? 'not_applicable' : 'available', reason_code: fusion?.execution_probability_decision == null ? 'diagnostic_not_served_by_fusion_v14' : null, note: 'Diagnostic only; not served by Fusion v14.' }),
        metric('shadow_sector_samples', 'Rolling cohort diagnostic PIT sector-alpha samples', fusionShadow?.sector_samples ?? null, { unit: 'rows', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_sector_dates', 'Rolling cohort diagnostic PIT sector-alpha dates', fusionShadow?.sector_dates ?? null, { unit: 'dates', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_residual_corr_lcb90', 'Rolling cohort diagnostic residual corr LCB90', fusionShadow?.residual_corr_lcb90 ?? null, { unit: 'ratio', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_residual_spread_lcb90', 'Rolling cohort diagnostic residual spread LCB90', fusionShadow?.residual_spread_lcb90 ?? null, { unit: 'return', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal cohort refit diagnostic; not candidate promotion evidence.' }),
        metric('shadow_walk_forward', 'Rolling cohort diagnostic residual walk-forward', fusionShadow?.walk_forward_passed, { unit: 'status', passed: null, ...shadowMetricScope, scope: 'monitoring', note: [walkForwardNote(fusionShadow?.walk_forward ?? null), 'Rolling diagnostic only; not candidate promotion evidence.'].filter(Boolean).join('；') }),
        metric('frozen_forward_quality', 'Rolling cohort diagnostic quality', fusionShadow?.quality_decision ?? null, { unit: 'status', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling cohort quality label is diagnostic only; locked-candidate prospective gate is authoritative for promotion.' }),
        metric('shadow_usable_samples', 'Latest shadow usable samples', fusionShadow?.sample_count ?? null, { unit: 'rows', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_usable_dates', 'Latest shadow usable dates', fusionShadow?.date_count ?? null, { unit: 'dates', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_oof_rows', 'Latest shadow OOF rows', fusionShadow?.oof_row_count ?? null, { unit: 'rows', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_oof_max_date', '延伸資料已載入截止日（非驗證截止日）', fusionShadow?.oof_max_date ?? null, { unit: 'status', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_usable_max_date', '診斷有效樣本截止日', fusionShadow?.usable_max_date ?? null, { unit: 'status', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_evaluated_dates', '實際 OOS 驗證日期', fusionShadow?.evaluated_dates?.join('、') || null, { unit: 'status', ...shadowMetricScope, scope: 'monitoring' }),
        metric('shadow_evidence_advanced', 'Shadow evidence advanced vs previous business date', fusionShadow?.evidence_advanced_from_previous_business_date == null ? null : fusionShadow.evidence_advanced_from_previous_business_date ? 'advanced' : 'no_new_mature_evidence', { unit: 'status', ...shadowMetricScope, scope: 'monitoring', note: `前次監控業務日：${fusionShadow?.previous_business_date ?? '首次證據'}。no_new_mature_evidence 代表只產生新業務日封包，成熟 OOF/usable evidence 未增加。` }),
        metric('frozen_forward_dates', 'Rolling cohort diagnostic OOF dates', fusionShadow?.oof_date_count ?? null, { unit: 'dates', passed: null, ...shadowMetricScope, scope: 'monitoring', note: 'Rolling purged temporal causal cohort diagnostic; not the locked candidate, production artifact, training evidence, or promotion evidence.' }),
        metric('serving_forward_guard_state', 'Actual serving artifact T+5 guard', runtimeGuardBound ? runtimeGuard?.state ?? null : runtimeGuard ? 'IDENTITY_MISMATCH' : null, { unit: 'status', passed: runtimeGuardBound ? runtimeGuard?.state !== 'residual_bypass' : null, ...runtimeGuardMetricScope, scope: 'production', note: 'Bound by artifact ID and model fingerprint; it can only bypass the Fusion residual back to canonical L4.' }),
        metric('serving_forward_evaluable_dates', 'Serving-forward evaluable dates', runtimeGuardBound ? runtimeGuard?.evaluable_date_count ?? 0 : null, { unit: 'dates', ...runtimeGuardMetricScope, scope: 'production' }),
        metric('serving_forward_degraded_streak', 'Serving-forward degraded streak', runtimeGuardBound ? runtimeGuard?.degraded_streak ?? 0 : null, { unit: 'dates', target: 3, comparator: 'lt', passed: runtimeGuardBound ? (runtimeGuard?.degraded_streak ?? 0) < 3 : null, ...runtimeGuardMetricScope, scope: 'production' }),
        metric('serving_forward_recovery_streak', 'Serving-forward recovery streak', runtimeGuardBound ? runtimeGuard?.recovery_streak ?? 0 : null, { unit: 'dates', ...runtimeGuardMetricScope, scope: 'production' }),
      ],
      lineage: {
        requested_date: requestedDate,
        evidence_date: fusion?.source_run_date ?? null,
        data_cutoff_date: fusion?.source_run_date ?? null,
        mature_outcome_max_date: fusion?.mature_outcome_max_date ?? null,
        frozen_forward_business_date: fusionShadowPacket?.business_date ?? null,
        artifact_id: fusion?.artifact_id ?? null,
        model_version: fusion?.version ?? null,
        cadence: fusion?.cadence ?? 'unknown',
        role: 'candidate',
        date_semantic: 'candidate_cutoff',
        oof_unavailable_reason: fusion?.fusion_oof_max_date ? null : !fusion ? 'offline_candidate_missing' : !fusion.identity_valid ? fusion.identity_blockers[0] ?? 'candidate_identity_invalid' : 'candidate_oof_max_not_published',
        source: 'offline candidate; production pointer and frozen-forward shadow are separate evidence scopes',
        oof_max_date: fusion?.fusion_oof_max_date ?? null,
        oof_applicable: true,
        evidence_semantics: 'Fusion v14 residual-adjustment candidate uses purged OOF evidence; monitoring shadow is never promotion evidence.',
        updated_at: fusion?.updated_at ?? null,
        evidence_scopes: {
          offline_candidate: {
            cadence: fusion?.cadence ?? 'unknown',
            role: 'candidate',
            date_semantic: 'candidate_cutoff',
            availability: !fusion ? 'missing' : fusion.identity_valid ? 'available' : 'blocked',
            reason_code: !fusion ? 'offline_candidate_missing' : fusion.identity_valid ? null : fusion.identity_blockers[0] ?? 'candidate_identity_invalid',
            identity_assurance: fusion?.identity_assurance ?? null,
            identity_schema_version: fusion?.identity_schema_version ?? null,
            artifact_id: fusion?.artifact_id ?? null,
            model_version: fusion?.version ?? null,
            artifact_contract_version: fusion?.artifact_contract_version ?? null,
            artifact_path: fusion?.artifact_path ?? null,
            artifact_checksum: fusion?.checksum ?? null,
            identity_valid: fusion?.identity_valid ?? false,
            identity_blockers: fusion?.identity_blockers ?? ['offline_candidate_missing'],
            validation_schema_version: fusion?.validation_schema_version ?? null,
            source_run_date: fusion?.source_run_date ?? null,
            oof_max_date: fusion?.fusion_oof_max_date ?? null,
            label_known_max_date: fusion?.mature_outcome_max_date ?? null,
            updated_at: fusion?.updated_at ?? null,
          },
          serving_pointer: {
            cadence: 'event-driven',
            role: 'serving',
            date_semantic: 'current_pointer_effective_at',
            availability: servingPointerScope(fusionServing).availability,
            reason_code: servingPointerScope(fusionServing).reason_code,
            artifact_state: fusionServing?.artifact_state ?? null,
            observed_at: servingState?.evaluated_at ?? null,
            artifact_id: fusionServing?.artifact_id ?? null,
            model_version: fusionServing?.model_version ?? null,
            artifact_contract_version: fusionServing?.artifact_contract_version ?? null,
            serving_mode: fusionServing?.serving_mode ?? null,
            updated_at: fusionServing?.pointer_updated_at ?? null,
          },
          ...(runtimeGuard ? {
            runtime_guard: {
              cadence: 'daily',
              role: 'runtime_guard',
              date_semantic: 'latest_prediction_date',
              availability: runtimeGuardBound ? 'available' : 'blocked',
              reason_code: runtimeGuardBound ? null : 'runtime_guard_identity_mismatch',
              artifact_id: runtimeGuard.artifact_id,
              model_fingerprint: runtimeGuard.model_fingerprint,
              model_version: runtimeGuard.model_version,
              state: runtimeGuard.state,
              evaluable_date_count: runtimeGuard.evaluable_date_count,
              degraded_streak: runtimeGuard.degraded_streak,
              recovery_streak: runtimeGuard.recovery_streak,
              last_prediction_date: runtimeGuard.last_prediction_date,
              lineage_bound: runtimeGuardBound,
            },
          } : {}),
          frozen_forward: {
            cadence: 'daily',
            role: 'monitoring',
            date_semantic: 'monitoring_business_date',
            availability: shadowMetricScope.availability,
            reason_code: shadowMetricScope.reason_code,
            evaluation_id: fusionShadowPacket?.evaluation_id ?? null,
            cohort_id: fusionShadowPacket?.cohort_id ?? null,
            model_version: fusionShadowPacket?.model_version ?? null,
            validation_schema_version: fusionShadowPacket?.validation_schema_version ?? null,
            identity_schema_version: fusionShadowPacket?.identity_schema_version ?? null,
            subject_artifact_checksum: fusionShadowPacket?.subject_artifact_checksum ?? null,
            evaluator_contract_checksum: fusionShadowPacket?.evaluator_contract_checksum ?? null,
            artifact_path: fusionShadowPacket?.artifact_path ?? null,
            artifact_checksum: fusionShadowPacket?.artifact_checksum ?? null,
            identity_blockers: fusionShadowPacket?.identity_blockers ?? ['frozen_forward_packet_missing'],
            identity_valid: fusionShadowPacket?.identity_valid ?? false,
            business_date: fusionShadowPacket?.business_date ?? null,
            previous_business_date: fusionShadowPacket?.previous_business_date ?? null,
            evidence_comparable_to_previous_business_date: fusionShadowPacket?.evidence_comparable_to_previous_business_date ?? null,
            evidence_advanced_from_previous_business_date: fusionShadowPacket?.evidence_advanced_from_previous_business_date ?? null,
            oof_min_date: fusionShadowPacket?.oof_min_date ?? null,
            oof_max_date: fusionShadowPacket?.oof_max_date ?? null,
            oof_date_count: fusionShadowPacket?.oof_date_count ?? null,
            oof_row_count: fusionShadowPacket?.oof_row_count ?? null,
            sample_count: fusionShadowPacket?.sample_count ?? null,
            date_count: fusionShadowPacket?.date_count ?? null,
            updated_at: fusionShadowPacket?.updated_at ?? null,
          },
        },
      },
    })
  }

  const [thresholdHistory, redundancyHistory, routeHistory, l4History, fusionHistory] = await Promise.all([
    safeQuery(() => learningDb.prepare(`
      WITH recent_dates AS (
        SELECT signal_date
          FROM strategy_label_matrix_runs_v4
         WHERE signal_date <= ? AND status = 'ready'
           AND labeler_version IN (${formalLabelerPlaceholders})
         GROUP BY signal_date
         ORDER BY signal_date DESC
         LIMIT 7
      ), ranked_runs AS (
        SELECT producer_run_id, signal_date, labeler_version,
               ROW_NUMBER() OVER (PARTITION BY signal_date ORDER BY updated_at DESC, producer_run_id DESC) ordinal
          FROM strategy_label_matrix_runs_v4 runs
          JOIN recent_dates USING (signal_date)
         WHERE runs.status = 'ready'
           AND runs.labeler_version IN (${formalLabelerPlaceholders})
      )
      -- One latest run per date: a summarised run answers from its header,
      -- older runs count their cells within the run's signal_date (the matrix
      -- key prefix; a producer_run_id-only join scanned the whole matrix). A
      -- run without labeler cells yields no row, as the former inner join did.
      SELECT run.signal_date evidence_date,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_projected_threshold_rows ELSE (
               SELECT COUNT(*) FROM strategy_label_matrix_v4 m
                WHERE m.signal_date=run.signal_date AND m.producer_run_id=run.producer_run_id
                  AND m.labeler_version=run.labeler_version
                  AND m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0
                  AND m.challenger_affinity_version=?
             ) END value,
             CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_matched_rows ELSE (
               SELECT COUNT(*) FROM strategy_label_matrix_v4 m
                WHERE m.signal_date=run.signal_date AND m.producer_run_id=run.producer_run_id
                  AND m.labeler_version=run.labeler_version
                  AND m.evaluable=1 AND m.strategy_hit=1
             ) END target
        FROM ranked_runs run
        JOIN strategy_label_matrix_runs_v4 r ON r.producer_run_id=run.producer_run_id
       WHERE run.ordinal=1
         AND CASE WHEN ${MATURITY_SUMMARY_USABLE} THEN r.summary_matrix_rows>0 ELSE EXISTS (
               SELECT 1 FROM strategy_label_matrix_v4 m
                WHERE m.signal_date=run.signal_date AND m.producer_run_id=run.producer_run_id
                  AND m.labeler_version=run.labeler_version
             ) END
       ORDER BY run.signal_date DESC
       LIMIT 7
    `).bind(
      requestedDate,
      ...STRATEGY_FORMAL_LABELER_VERSIONS,
      ...STRATEGY_FORMAL_LABELER_VERSIONS,
      STRATEGY_ROUTE_AFFINITY_VERSION,
    ).all<{ evidence_date: string; value: number | null; target: number | null }>().then((result) => result.results ?? [])),
    safeQuery(() => learningDb.prepare(`
      WITH ranked AS (
        SELECT as_of_date, paired_date_count, graph_json,
               ROW_NUMBER() OVER (
                 PARTITION BY as_of_date
                 ORDER BY created_at DESC, artifact_id DESC
               ) ordinal
          FROM strategy_redundancy_artifacts_v1
         WHERE as_of_date <= ?
      )
      SELECT as_of_date evidence_date, paired_date_count value,
             json_extract(graph_json, '$.paired_date_requirement') target
        FROM ranked
       WHERE ordinal=1
       ORDER BY as_of_date DESC
       LIMIT 7
    `).bind(requestedDate).all<{ evidence_date: string; value: number | null; target: number | null }>().then((result) => result.results ?? [])),
    safeQuery(() => learningDb.prepare(`
      SELECT as_of_date evidence_date, date_count value, ? target
        FROM strategy_route_calibration_runs_v1
       WHERE as_of_date <= ? AND candidate_route_version=?
       ORDER BY as_of_date DESC, created_at DESC
       LIMIT 7
    `).bind(STRATEGY_ROUTE_MIN_TOTAL_DATES, requestedDate, STRATEGY_ROUTE_CHALLENGER_VERSION).all<{ evidence_date: string; value: number | null; target: number | null }>().then((result) => result.results ?? [])),
    safeQuery(() => learningDb.prepare(`
      WITH ranked AS (
        SELECT model_name, artifact_id, version, candidate_type, training_run_id,
               checksum, artifact_path, state, source_run_date,
               offline_gate_decision, offline_gate_failed_gates,
               live_gate_status, updated_at, offline_evidence_json,
               ROW_NUMBER() OVER (
                 PARTITION BY source_run_date
                 ORDER BY updated_at DESC, artifact_id DESC
               ) ordinal
          FROM model_artifact_registry
         WHERE model_name='l4_alpha_ev'
           AND candidate_type='l4_alpha_ev_refresh'
           AND source_run_date <= ?
      )
      SELECT model_name, artifact_id, version, candidate_type, training_run_id,
             checksum, artifact_path, state, source_run_date,
             offline_gate_decision, offline_gate_failed_gates,
             live_gate_status, updated_at, offline_evidence_json
        FROM ranked
       WHERE ordinal=1
       ORDER BY source_run_date DESC
       LIMIT 7
    `).bind(requestedDate).all<ExpectedReturnCandidateDbRow>().then((result) =>
      (result.results ?? []).map((row) => {
        const evidence = adaptExpectedReturnCandidate(row)
        return {
          evidence_date: evidence.source_run_date ?? '',
          value: evidence.l4_corr_lcb90,
          target: 0,
          artifact_contract_version: evidence.artifact_contract_version,
          identity_valid: evidence.identity_valid,
        }
      }))),
    safeQuery(() => learningDb.prepare(`
      WITH ranked AS (
        SELECT model_name, artifact_id, version, candidate_type, training_run_id,
               checksum, artifact_path, state, source_run_date,
               offline_gate_decision, offline_gate_failed_gates,
               live_gate_status, updated_at, offline_evidence_json,
               ROW_NUMBER() OVER (
                 PARTITION BY source_run_date
                 ORDER BY updated_at DESC, artifact_id DESC
               ) ordinal
          FROM model_artifact_registry
         WHERE model_name='allocator_ev_fusion'
           AND candidate_type='allocator_ev_fusion_refresh'
           AND source_run_date <= ?
      )
      SELECT model_name, artifact_id, version, candidate_type, training_run_id,
             checksum, artifact_path, state, source_run_date,
             offline_gate_decision, offline_gate_failed_gates,
             live_gate_status, updated_at, offline_evidence_json
        FROM ranked
       WHERE ordinal=1
       ORDER BY source_run_date DESC
       LIMIT 7
    `).bind(requestedDate).all<ExpectedReturnCandidateDbRow>().then((result) =>
      (result.results ?? []).map((row) => {
        const evidence = adaptExpectedReturnCandidate(row)
        return {
          evidence_date: evidence.source_run_date ?? '',
          value: evidence.residual_spread_lcb90,
          target: 0,
          artifact_contract_version: evidence.artifact_contract_version,
          identity_valid: evidence.identity_valid,
        }
      }))),
  ])
  const historyByStage = new Map<PipelineMaturityStage['id'], {
    rows: Array<{ evidence_date: string; value: number | null; target: number | null; artifact_contract_version?: string | null; identity_valid?: boolean }>
    unit: PipelineMaturityMetric['unit']
  }>([
    ['threshold_margin_affinity_v2', { rows: thresholdHistory.value ?? [], unit: 'rows' }],
    ['oof_redundancy', { rows: redundancyHistory.value ?? [], unit: 'dates' }],
    ['route_score_v2', { rows: routeHistory.value ?? [], unit: 'dates' }],
    ['l4', { rows: l4History.value ?? [], unit: 'ratio' }],
    ['fusion', { rows: fusionHistory.value ?? [], unit: 'return' }],
  ])
  for (const stage of stages) {
    if (stage.id === 'l4' || stage.id === 'fusion') {
      const owner = stage.id === 'l4' ? 'l4_alpha_ev' : 'allocator_ev_fusion'
      const evaluatedRow = (evProspectiveRows.value ?? []).find(row => row.model_name === owner)
      await projectExpectedReturnNavMaturity(stage,
        evaluatedRow,
        requestedDate, Boolean(evProspectiveRows.error))
      stage.candidate_versions = compareNavCandidateVersions(evCandidates.get(owner),
        evaluatedRow ? adaptExpectedReturnCandidate(evaluatedRow as ExpectedReturnCandidateDbRow) : undefined,
        stage.nav_gate, Boolean(evRows.error), Boolean(evProspectiveRows.error))
    }
    const history = historyByStage.get(stage.id)
    stage.history = (history?.rows ?? [])
      .filter((row) => validDate(String(row.evidence_date ?? '')))
      .map((row) => ({
        evidence_date: row.evidence_date,
        value: optionalFinite(row.value),
        target: optionalFinite(row.target),
        unit: history?.unit,
        artifact_contract_version: row.artifact_contract_version ?? null,
        identity_valid: row.identity_valid,
      }))
      .reverse()
  }

  const thresholdStage = stages.find((stage) => stage.id === 'threshold_margin_affinity_v2')
  const routeStage = stages.find((stage) => stage.id === 'route_score_v2')
  const currentReferenceRows = finite(referenceRow?.reference_rows)
  const currentRouteRows = finite(referenceRow?.challenger_route_rows)
  const thresholdCoverageReady = thresholdStage?.status === 'ready' || thresholdStage?.status === 'serving'
  const currentRouteCoverageComplete = currentReferenceRows > 0 && currentRouteRows === currentReferenceRows
  const routePromoted = Boolean(promotedRoute?.run_id && promotedRoute.candidate_route_version === STRATEGY_ROUTE_CHALLENGER_VERSION)
  const routeUseObserved = promotedRoute?.artifact_version !== ROUTE_NAV_ARTIFACT_VERSION || routeStage?.status === 'serving'
  const bundleBlockers = [...new Set([
    ...(thresholdStage?.blockers ?? []),
    ...(!currentRouteCoverageComplete ? ['current_day_challenger_route_incomplete'] : []),
    ...(routeStage?.blockers ?? []),
    ...(route?.status === 'pass' && !routePromoted ? ['joint_promotion_not_committed'] : []),
  ])]
  const bundleSourceErrors = [...new Set([...(thresholdStage?.source_errors ?? []), ...(routeStage?.source_errors ?? [])])]
  const strategyRouteBundle: StrategyRouteBundleMaturity = {
    version: STRATEGY_ROUTE_CHALLENGER_VERSION,
    status: routePromoted && routeUseObserved && thresholdCoverageReady && currentRouteCoverageComplete
      ? 'serving'
      : !thresholdCoverageReady || !currentRouteCoverageComplete
        ? 'blocked'
        : promotedRoute?.artifact_version === ROUTE_NAV_ARTIFACT_VERSION
          ? routeStage?.status ?? 'unavailable'
        : route?.status === 'pending_maturity'
          ? 'collecting'
          : route?.status === 'pass'
            ? 'ready'
            : route?.status === 'fail'
              ? 'failed_quality'
              : 'unavailable',
    contribution_mode: routePromoted && routeUseObserved && thresholdCoverageReady && currentRouteCoverageComplete ? 'production' : 'shadow',
    threshold_coverage_ready: thresholdCoverageReady,
    current_route_coverage_complete: currentRouteCoverageComplete,
    current_route_rows: currentRouteRows,
    current_reference_rows: currentReferenceRows,
    route_calibration_status: route?.status ?? null,
    route_mature_dates: promotedRoute?.artifact_version === ROUTE_NAV_ARTIFACT_VERSION
      ? routeStage?.progress?.current ?? null : finite(route?.date_count),
    route_required_dates: promotedRoute?.artifact_version === ROUTE_NAV_ARTIFACT_VERSION
      ? routeStage?.progress?.required ?? null : STRATEGY_ROUTE_MIN_TOTAL_DATES,
    promoted_run_id: routePromoted ? promotedRoute.run_id : null,
    blockers: bundleBlockers,
    ...(bundleSourceErrors.length ? { source_errors: bundleSourceErrors } : {}),
    maturity_projection: routeMaturityProjection,
  }

  let distributionStatus: { operating_mode?: string; residual_model?: string; status: string; plan?: unknown; daily_review?: { trade_date: string; revision: number; checksum: string; finalized_at: string; weights: Record<string, number>; reasons: Record<string, string[]> } | null; symbol_names?: Record<string, string>; reason?: string; efficacy_status?: string; acceptance_mode?: string } | undefined
  if (distributionConfig?.l4Distribution) {
    try {
      const { readL4PortfolioPlan } = await import('./l4PortfolioPlan')
      const { dailyPlanOwner, readL4ExecutionPlan } = await import('./paperDailyPlanRuntime')
      const plan = await readL4PortfolioPlan(env)
      let dailyReviewSummary: { trade_date: string; revision: number; checksum: string; finalized_at: string; weights: Record<string, number>; reasons: Record<string, string[]> } | null = null
      if (plan && dailyPlanOwner(env)) {
        const execPlan = await readL4ExecutionPlan(env, plan.plan_id, requestedDate).catch(() => null)
        if (execPlan?.execution_review && execPlan.plan_id === plan.plan_id) {
          dailyReviewSummary = {
            trade_date: execPlan.execution_review.tradeDate,
            revision: execPlan.execution_review.revision,
            checksum: execPlan.execution_review.checksum,
            finalized_at: new Date(execPlan.execution_review.finalizedAtMs).toISOString(),
            weights: execPlan.execution_review.weights,
            reasons: execPlan.execution_review.reasons,
          }
        }
      }
      let symbolNames: Record<string, string> | undefined
      if (plan && plan.targets && typeof plan.targets === 'object') {
        const targetSymbols = Object.keys(plan.targets)
        if (targetSymbols.length) {
          try {
            symbolNames = await loadL4TargetSymbolNames(databaseForDataDomain(env, 'core'), targetSymbols)
          } catch (nameError) {
            recordSourceFailure(nameError, queryErrors, verificationFailures, 'l4_symbol_names_unavailable')
            symbolNames = {}
          }
        } else {
          symbolNames = {}
        }
      }
      distributionStatus = {
        status: !plan ? 'awaiting_first_plan' : plan.signal_date === requestedDate ? 'ready' : 'stale',
        plan,
        ...(dailyReviewSummary ? { daily_review: dailyReviewSummary } : {}),
        ...(symbolNames !== undefined ? { symbol_names: symbolNames } : {}),
        ...(plan && plan.signal_date !== requestedDate ? { reason: 'plan_date_differs_from_requested_date' } : {}),
      }
    } catch (error) {
      const detail = recordSourceFailure(error, queryErrors, verificationFailures, 'portfolio_plan_unavailable')
      distributionStatus = { status: 'failed', reason: isFixedVerificationFailure(error) ? `portfolio_plan_unavailable:${detail}` : 'portfolio_plan_unavailable' }
    }
  }
  if (distributionStatus) {
    const release=distributionConfig?.l4Distribution?.artifact?.release
    distributionStatus.operating_mode=distributionConfig?.l4Distribution?.operating_mode
    const model=distributionConfig?.l4Distribution?.artifact?.model
    distributionStatus.residual_model=model?.residual_tabpack ? 'TabPack' : model?.residual_mlp ? (model.residual_mlp.schema_version==='l4-three-head-residual-mlp-median-v1' ? 'Full_MLP_median' : 'MLP') : 'none'
    distributionStatus.efficacy_status=release?.efficacy_status ?? 'unproven'
    distributionStatus.acceptance_mode=release?.acceptance_mode ?? 'unknown'
  }
  // Legacy evidence remains in its original storage; it is no longer a current-flow stage.
  const visibleStages=stages.filter(stage=>!['l4','fusion'].includes(stage.id))
  const mlVersion = await mlVersionPromise
  const pairedNav = await pairedNavPromise
  if (queryErrors.length) {
    // The page shows only the error kind; the raw messages are kept here.
    console.warn('[pipeline/maturity] source query failed', JSON.stringify({ requested_date: requestedDate, errors: queryErrors }))
  }
  if (verificationFailures.length) {
    // Cached like any packet; one line per rebuild keeps the fixed state visible in Workers Logs.
    console.warn('[pipeline/maturity] source verification failed', JSON.stringify({ requested_date: requestedDate, failures: verificationFailures }))
  }
  return {
    l4_distribution: distributionStatus,
    strategy_route_bundle: strategyRouteBundle,
    active_ml_ensemble: mlVersion.value ?? { status: 'error', artifact_id: null, cohort_id: null, validation_end_date: null, knowledge_cutoff_date: null, promoted_at: null },

    paired_nav_shadow: pairedNav,
    schema_version: 'pipeline-decision-maturity-v2',
    requested_date: requestedDate,
    generated_at: new Date().toISOString(),
    // readPairedNav catches its own learning-db errors and reports status 'unavailable'.
    source_query_error_count: queryErrors.length + (pairedNav?.status === 'unavailable' ? 1 : 0),
    source_verification_failures: verificationFailures,
    current_selection_signal_owner: servingState?.selection_signal_owner ?? 'allocator_opb_policy',
    current_expected_return_owner: servingState?.expected_return_owner ?? null,
    current_allocation_utility_owner: servingState?.allocation_utility_owner ?? 'risk_abstention',
    current_execution_owner: servingState?.execution_owner ?? 'allocator_opb_policy',
    execution_scope: servingState?.execution_scope ?? 'recommendation_allocation_only_no_order_submission',
    action_gate: servingState?.action_gate ?? 'validated_expected_return_required',
    summary: {
      production: visibleStages.filter((stage) => stage.contribution_mode === 'production').length,
      shadow: visibleStages.filter((stage) => stage.contribution_mode === 'shadow').length,
      ready: visibleStages.filter((stage) => ['serving', 'ready'].includes(stage.status)).length,
      collecting: visibleStages.filter((stage) => stage.status === 'collecting').length,
      failed_or_blocked: visibleStages.filter((stage) => ['failed_quality', 'blocked', 'unavailable'].includes(stage.status)).length,
    },
    stages: visibleStages,
  }
}

/** Card #1046 (cloudsql-migration): PG-native SQL equivalents (additive only; D1 execution paths stay untouched). */
export function l4TargetSymbolNamesPgSql(count: number): string {
  if (!Number.isInteger(count) || count <= 0) {
    throw new RangeError(`count must be positive integer, got ${count}`)
  }
  return `SELECT symbol, name FROM core.stocks WHERE symbol IN (${Array.from({ length: count }, (_, idx) => `$${idx + 1}`).join(', ')})`
}

export const PIPELINE_MATURITY_CANONICAL_HEAD_PG_SQL = `SELECT substr(logical_run_key, 10, 10) AS signal_date, run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key ILIKE 'screener:%:TW:production:market_screener'
   AND substr(logical_run_key, 10, 10) <= $1
 ORDER BY substr(logical_run_key, 10, 10) DESC, updated_at DESC, logical_run_key ASC
 LIMIT 1`

export const PIPELINE_MATURITY_SECTOR_PIT_READINESS_PG_SQL = `WITH session_calendar AS (
  SELECT DISTINCT sv_compat.sqlite_date(date) AS trading_date
    FROM market.canonical_market_daily
   WHERE stock_id = '0050' AND source = 'finlab.price' AND sv_compat.sqlite_date(date) <= sv_compat.sqlite_date($1)
), sessions AS (
  SELECT trading_date,
         LAG(trading_date) OVER (ORDER BY trading_date) AS previous_session
    FROM session_calendar
), sector_sources AS (
  SELECT signal_date AS source_date, available_at AS source_available_at
    FROM market.sector_flow_pit_generations_v1 g
   WHERE row_count > 0
     AND sv_compat.json_extract(payload_json, '$.schema_version') = 'sector-flow-pit-generation-v1'
     AND sv_compat.json_extract(payload_json, '$.date') = signal_date
     AND (CASE WHEN jsonb_typeof(g.payload_json::jsonb #> '{rows}') = 'array'
               THEN jsonb_array_length(g.payload_json::jsonb #> '{rows}')
               ELSE NULL
          END) = row_count
     AND length(payload_checksum) = 64
     AND (CASE jsonb_typeof(g.payload_json::jsonb #> '{snapshot_ids}')
            WHEN 'object' THEN (SELECT COUNT(*) FROM jsonb_each(g.payload_json::jsonb #> '{snapshot_ids}'))
            WHEN 'array' THEN jsonb_array_length(g.payload_json::jsonb #> '{snapshot_ids}')::bigint
            ELSE 0::bigint
          END) = 3
     AND (SELECT COUNT(DISTINCT elem ->> 'classification')
            FROM jsonb_array_elements(
              CASE WHEN jsonb_typeof(g.payload_json::jsonb #> '{rows}') = 'array'
                   THEN g.payload_json::jsonb #> '{rows}'
                   ELSE '[]'::jsonb
              END
            ) AS r(elem)
           WHERE jsonb_typeof(elem) = 'object'
             AND elem ->> 'pit_lineage_version' = 'sector-flow-pit-v1'
             AND elem ->> 'classification' IN ('industry', 'industry_theme', 'subindustry')) = 3
     AND (SELECT COUNT(*)
            FROM market.sector_taxonomy_snapshot_runs_v1 t
           WHERE t.snapshot_id IN (
             sv_compat.json_extract(g.payload_json, '$.snapshot_ids.industry'),
             sv_compat.json_extract(g.payload_json, '$.snapshot_ids.industry_theme'),
             sv_compat.json_extract(g.payload_json, '$.snapshot_ids.subindustry'))
             AND t.status = 'ready' AND t.expected_row_count = t.persisted_row_count
             AND sv_compat.sqlite_datetime(t.completed_at) <= sv_compat.sqlite_datetime(g.available_at)) = 3
), ready_signals AS (
  SELECT DISTINCT sessions.trading_date AS signal_date
    FROM sessions
    JOIN sector_sources ON sector_sources.source_date = sessions.previous_session
   WHERE sv_compat.sqlite_datetime(sector_sources.source_available_at)
         <= sv_compat.sqlite_datetime(sessions.trading_date || 'T13:30:00+08:00')
)
SELECT MIN(signal_date) AS first_signal_date,
       MAX(signal_date) AS latest_signal_date,
       COUNT(*)::bigint AS signal_dates
  FROM ready_signals`

