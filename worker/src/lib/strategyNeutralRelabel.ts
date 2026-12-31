/**
 * Board #232 PR-B: Governed historical relabel & rollback tool for Strategy 0193
 * neutral US sentiment days (signal_date >= 2026-10-30 per Wei 2026-12-14 AQ-1).
 *
 * Isolated from strategyLearning.ts to avoid merge conflicts with open PRs.
 * All strategy_label_matrix_v4 writes go through selectionReferenceEvidence.ts
 * (replaceSelectionEvidenceV4ForRelabel) so summary_* counts and atomic staging
 * cutover invariants remain single-owned.
 */
import type { Bindings } from '../types'
import {
  buildRelabelSignalWhitelist,
  pruneRawSignalsForRelabel,
  type StreamedAtomicRelabelSource,
} from './atomicSourceStreamParser'
import { readAtomicSourceInputsStreaming } from './atomicStrategySource'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sha256Text } from './datasetSnapshots'
import { markRowImageStatement } from './learningMirrorRecorder'
import {
  DECISION_LOG_FLOOR_DATASET,
  decisionLogDateReleased,
  loadReleasedDateFloorState,
} from './learningReleasedDateFloor'
import { readHistoricalHmmRegimeFamily } from './marketRegimeState'
import { STRATEGY_AFFINITY_CHALLENGER_VERSION } from './multiStrategyPleRouter'
import {
  buildSelectionEvidenceV4,
  isStrategyFormalMatureEvidencePair,
  replaceSelectionEvidenceV4ForRelabel,
  SELECTION_REFERENCE_CONTRACT_VERSION,
  type StrategyLabelMatrixRowV4,
} from './selectionReferenceEvidence'
import {
  buildLayer1StrategyBreadthPlan,
  type StrategyCandidatePoolCandidate,
} from './strategyCandidatePool'
import {
  assertCanonicalStrategyDecisionGridParity,
  listStrategySpecsForLearning,
  materializeStrategyDecisionDailyStats,
  refreshStrategyLearningHeads,
  validateAndMapStrategySpecRegistryRows,
} from './strategyLearning'
import {
  loadLegacyStrategyProductionWeightsBefore,
  loadStrategyProductionPolicyForHistoricalReconstructionBefore,
  resolveLegacyImplicitUnitWeightsBeforeFirewall,
} from './strategyProductionPolicyStore'
import {
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_LABELER_VERSIONS,
  type StrategySpec,
  type StrategySpecStatus,
} from './strategySpec'

export const STRATEGY_0193_ID = 'alpha_miner_pymoo_nsga3_novelty_0193' as const
export const NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON =
  'non_discriminative_feature_ref:us_sentiment_score:neutral_market_signal' as const
export const NEUTRAL_RELABEL_MIN_SIGNAL_DATE = '2026-10-30' as const
export const NEUTRAL_RELABEL_MIN_TRADING_DAYS_ABOVE_FLOOR = 5
export const NEUTRAL_RELABEL_MAX_DATES_PER_REQUEST = 5
export const NEUTRAL_RELABEL_MAX_NIGHTLY_DATES = 7

export interface NeutralRelabelFloorGuardResult {
  ok: boolean
  kind: 'ok' | 'below_floor' | 'too_close_to_floor' | 'floor_unavailable'
  floor: string | null
  tradingDaysAboveFloor: number | null
  reason: string | null
}

/**
 * Board #1036: Fail-closed released-floor & 5-trading-day safety margin guard for relabel.
 * - Rejects if signalDate < NEUTRAL_RELABEL_MIN_SIGNAL_DATE or strictly below released floor.
 * - Rejects (fail-closed, NEVER allows) if the released floor cannot be read or is missing.
 * - Rejects if fewer than `minTradingDays` (default 5) trading sessions exist in
 *   `market_trading_sessions` between `[releasedFloor, signalDate)`.
 */
export async function checkNeutralRelabelReleasedFloorGuard(
  learningDb: D1Database,
  marketDb: D1Database,
  signalDate: string,
  options: { minTradingDays?: number } = {},
): Promise<NeutralRelabelFloorGuardResult> {
  const minTradingDays = options.minTradingDays ?? NEUTRAL_RELABEL_MIN_TRADING_DAYS_ABOVE_FLOOR
  if (signalDate < NEUTRAL_RELABEL_MIN_SIGNAL_DATE) {
    return {
      ok: false,
      kind: 'below_floor',
      floor: NEUTRAL_RELABEL_MIN_SIGNAL_DATE,
      tradingDaysAboveFloor: null,
      reason: `neutral_relabel_date_below_released_floor:${signalDate}:floor=${NEUTRAL_RELABEL_MIN_SIGNAL_DATE}`,
    }
  }
  let floorState: { floor: string | null; receiptsTable: boolean }
  try {
    floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  } catch (error) {
    const detail = error instanceof Error ? error.message.slice(0, 160) : String(error).slice(0, 160)
    return {
      ok: false,
      kind: 'floor_unavailable',
      floor: null,
      tradingDaysAboveFloor: null,
      reason: `neutral_relabel_released_floor_unavailable:${signalDate}:${detail || 'read_failed'}`,
    }
  }
  if (!floorState.receiptsTable) {
    return {
      ok: false,
      kind: 'floor_unavailable',
      floor: null,
      tradingDaysAboveFloor: null,
      reason: `neutral_relabel_released_floor_unavailable:${signalDate}:receipts_table_missing`,
    }
  }
  if (!floorState.floor) {
    return {
      ok: false,
      kind: 'floor_unavailable',
      floor: null,
      tradingDaysAboveFloor: null,
      reason: `neutral_relabel_released_floor_unavailable:${signalDate}:floor_marker_missing`,
    }
  }
  const releasedFloor = floorState.floor
  if (decisionLogDateReleased(signalDate, releasedFloor)) {
    return {
      ok: false,
      kind: 'below_floor',
      floor: releasedFloor,
      tradingDaysAboveFloor: 0,
      reason: `neutral_relabel_date_below_released_floor:${signalDate}:floor=${releasedFloor}`,
    }
  }
  let tradingDaysAboveFloor: number
  try {
    const row = await marketDb.prepare(`
      SELECT COUNT(*) AS trading_days
        FROM market_trading_sessions
       WHERE session_date >= ? AND session_date < ?
    `).bind(releasedFloor, signalDate).first<{ trading_days: number | string | null }>()
    const parsed = Number(row?.trading_days)
    if (!row || !Number.isFinite(parsed) || parsed < 0) {
      return {
        ok: false,
        kind: 'floor_unavailable',
        floor: releasedFloor,
        tradingDaysAboveFloor: null,
        reason: `neutral_relabel_released_floor_buffer_unavailable:${signalDate}:floor=${releasedFloor}:invalid_session_count`,
      }
    }
    tradingDaysAboveFloor = Math.floor(parsed)
  } catch (error) {
    const detail = error instanceof Error ? error.message.slice(0, 160) : String(error).slice(0, 160)
    return {
      ok: false,
      kind: 'floor_unavailable',
      floor: releasedFloor,
      tradingDaysAboveFloor: null,
      reason: `neutral_relabel_released_floor_buffer_unavailable:${signalDate}:floor=${releasedFloor}:${detail || 'session_query_failed'}`,
    }
  }
  if (tradingDaysAboveFloor < minTradingDays) {
    return {
      ok: false,
      kind: 'too_close_to_floor',
      floor: releasedFloor,
      tradingDaysAboveFloor,
      reason:
        `neutral_relabel_too_close_to_released_floor:${signalDate}`
        + `:floor=${releasedFloor}:trading_days=${tradingDaysAboveFloor}:min_required=${minTradingDays}`,
    }
  }
  return {
    ok: true,
    kind: 'ok',
    floor: releasedFloor,
    tradingDaysAboveFloor,
    reason: null,
  }
}

async function checkNeutralRestoreReleasedFloorGuard(
  learningDb: D1Database,
  signalDate: string,
): Promise<{ ok: boolean; floor: string | null; reason: string | null }> {
  if (signalDate < NEUTRAL_RELABEL_MIN_SIGNAL_DATE) {
    return {
      ok: false,
      floor: NEUTRAL_RELABEL_MIN_SIGNAL_DATE,
      reason: `neutral_restore_date_below_released_floor:${signalDate}:floor=${NEUTRAL_RELABEL_MIN_SIGNAL_DATE}`,
    }
  }
  let floorState: { floor: string | null; receiptsTable: boolean }
  try {
    floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  } catch (error) {
    const detail = error instanceof Error ? error.message.slice(0, 160) : String(error).slice(0, 160)
    return {
      ok: false,
      floor: null,
      reason: `neutral_restore_released_floor_unavailable:${signalDate}:${detail || 'read_failed'}`,
    }
  }
  if (!floorState.receiptsTable) {
    return {
      ok: false,
      floor: null,
      reason: `neutral_restore_released_floor_unavailable:${signalDate}:receipts_table_missing`,
    }
  }
  if (!floorState.floor) {
    return {
      ok: false,
      floor: null,
      reason: `neutral_restore_released_floor_unavailable:${signalDate}:floor_marker_missing`,
    }
  }
  if (decisionLogDateReleased(signalDate, floorState.floor)) {
    return {
      ok: false,
      floor: floorState.floor,
      reason: `neutral_restore_date_below_released_floor:${signalDate}:floor=${floorState.floor}`,
    }
  }
  return { ok: true, floor: floorState.floor, reason: null }
}

/**
 * TW 01:00–07:00 learning D1 write-freeze window (SPEC §5.3 #3 / CR S5).
 * Evaluated in UTC+8 (Asia/Taipei has no DST).
 */
export function isLearningWriteFreezeWindowTw(now: Date = new Date()): {
  frozen: boolean
  twHour: number
  twMinute: number
  twTime: string
} {
  const tw = new Date(now.getTime() + 8 * 3_600_000)
  const twHour = tw.getUTCHours()
  const twMinute = tw.getUTCMinutes()
  const twTime = `${String(twHour).padStart(2, '0')}:${String(twMinute).padStart(2, '0')}`
  return {
    frozen: twHour >= 1 && twHour < 7,
    twHour,
    twMinute,
    twTime,
  }
}

/**
 * Classify whether a relabel/restore abort reason is deterministic (data/contract/invariant/floor)
 * and should be logged and acked instead of retried 8x into DLQ (CR S2).
 * Transient transport/rate-limit/5xx failures return false so UPDATE_QUEUE retries them.
 */
export function isDeterministicNeutralRelabelAbort(abortReason: string | null | undefined): boolean {
  const reason = clean(abortReason)
  if (!reason) return false
  if (/http_5\d\d|HTTP 5\d\d|HTTP 429|\b429\b|\b7429\b|overloaded|timeout|timed out|ETIMEDOUT|ECONN|network|fetch failed/i.test(reason)) {
    return false
  }
  const deterministicPrefixes = [
    'neutral_relabel_invalid_signal_date:',
    'neutral_relabel_date_below_released_floor:',
    'neutral_relabel_too_close_to_released_floor:',
    'neutral_relabel_canonical_run_missing:',
    'neutral_relabel_matrix_run_not_ready:',
    'neutral_relabel_unsupported_source_labeler:',
    'neutral_relabel_matrix_coverage_mismatch:',
    'neutral_relabel_screener_funnel_artifact_missing:',
    'neutral_relabel_missing_raw_signals:',
    'neutral_relabel_strategy_specs_incomplete:',
    'neutral_relabel_production_weights_missing:',
    'neutral_relabel_regime_missing:',
    'neutral_relabel_invariant_violation:',
    'neutral_restore_invalid_signal_date:',
    'neutral_restore_date_below_released_floor:',
    'neutral_restore_r2_backup_missing:',
    'neutral_restore_r2_backup_invalid:',
    'neutral_restore_payload_required:',
    'neutral_restore_canonical_run_missing:',
    'neutral_restore_current_run_not_ready:',
    'neutral_restore_header_identity_mismatch:',
    'neutral_restore_target_labeler_unsupported:',
    'neutral_restore_matrix_count_mismatch:',
    'neutral_restore_matrix_row_invalid:',
    'neutral_restore_decision_row_invalid:',
    'neutral_restore_decision_count_mismatch:',
  ]
  if (deterministicPrefixes.some((prefix) => reason.startsWith(prefix))) return true
  // Only missing receipts table / missing floor marker / invalid session count are non-retryable;
  // transient D1 read/busy failures before any write remain retryable on UPDATE_QUEUE.
  if (
    (
      reason.startsWith('neutral_relabel_released_floor_unavailable:')
      || reason.startsWith('neutral_relabel_released_floor_buffer_unavailable:')
      || reason.startsWith('neutral_restore_released_floor_unavailable:')
    )
    && /:(receipts_table_missing|floor_marker_missing|invalid_session_count)(?:$|:)/.test(reason)
  ) {
    return true
  }
  if (
    (reason.startsWith('neutral_relabel_r2_source_read_failed:') || reason.startsWith('neutral_relabel_funnel_read_failed:'))
    && /checksum_mismatch|missing|invalid|mismatch/.test(reason)
  ) {
    return true
  }
  return false
}

const D1_MATRIX_PAGE_SIZE = 2000
const D1_DECISION_UPDATE_BATCH_SIZE = 50
const FLOAT_EPSILON = 1e-9

export interface NeutralRelabelSelectionDelta {
  original_selected_count: number
  recomputed_selected_count: number
  selected_symbols_changed: number
  newly_selected_symbols: string[]
  dropped_selected_symbols: string[]
  route_score_changed_symbols: number
  max_route_score_delta: number
}

export interface NeutralRelabelEstimatedWrites {
  matrix_rows: number
  reference_rows: number
  decision_log_0193_rows: number
  run_header_rows: number
  total: number
}

export type NeutralRelabelDayStatus = 'ok' | 'below_floor' | 'aborted'

export interface NeutralRelabelDayReport {
  signal_date: string
  producer_run_id: string | null
  mode: 'relabel'
  dry_run: boolean
  status: NeutralRelabelDayStatus
  ok: boolean
  aborted: boolean
  abort_reason: string | null
  raw_signal_source: 'atomic_strategy_source' | 'screener_funnel_chunks' | null
  from_labeler_version: string | null
  to_labeler_version: string
  chunk_count: number
  r2_read_bytes: number
  reference_symbols: number
  recomputed_cells: number
  s0193_newly_evaluable: number
  s0193_new_hits: number
  s0193_hit_changed_symbols: number
  other_strategy_diffs: number
  day_level_overlap_recomputed_strategies: string[]
  day_level_position_weight_recomputed_strategies: string[]
  estimated_write_rows: NeutralRelabelEstimatedWrites
  selection_delta: NeutralRelabelSelectionDelta
  invariant_violation_count: number
  invariant_violation_counts_by_field: Record<string, number>
  invariant_violations: string[]
  persisted?: {
    run_id: string
    matrix_rows: number
    reference_rows: number
    decision_log_0193_updated: number
    payload_checksum: string
    previous_updated_at: string | null
    updated_at: string | null
    idempotent_noop: boolean
    rebuild_v5_marked_pending: boolean
    daily_stats_rows: number
    learning_head_rows: number
    parity_mismatch_rows: number
  }
}

export interface NeutralRelabelRestoreHeader {
  producer_run_id: string
  signal_date: string
  reference_candidate_count: number
  strategy_count: number
  expected_cell_count: number
  strategy_registry_checksum: string
  labeler_version: string
  reference_contract_version: string
  evidence_artifact_id: string
  payload_checksum?: string | null
  updated_at?: string | null
}

export interface NeutralRelabelRestoreDecisionLogRow {
  date: string
  symbol: string
  strategy_id: string
  strategy_version: string
  evaluable: number
  evaluability_status: string
  unavailable_reason: string | null
  evaluation_contract_version?: string | null
  matched: number
  match_score: number | null
  reason_code: string
  evidence_json: string
}

export interface NeutralRelabelRestorePayload {
  run_header: NeutralRelabelRestoreHeader
  matrix_rows: StrategyLabelMatrixRowV4[]
  decision_log_rows: NeutralRelabelRestoreDecisionLogRow[]
}

export interface NeutralRestoreDayReport {
  signal_date: string
  producer_run_id: string | null
  mode: 'restore'
  dry_run: boolean
  ok: boolean
  aborted: boolean
  abort_reason: string | null
  from_labeler_version: string | null
  to_labeler_version: string | null
  matrix_cells_to_restore: number
  s0193_evaluable_to_revert: number
  s0193_hits_to_revert: number
  decision_log_rows_to_restore: number
  persisted?: {
    run_id: string
    matrix_rows: number
    reference_rows: number
    decision_log_0193_restored: number
    payload_checksum: string
    previous_updated_at: string | null
    updated_at: string | null
    idempotent_noop: boolean
    rebuild_v5_marked_pending: boolean
    daily_stats_rows: number
    learning_head_rows: number
    parity_mismatch_rows: number
  }
}

export interface NeutralRelabelInvariantAudit {
  ok: boolean
  s0193NewlyEvaluable: number
  s0193NewHits: number
  s0193HitChangedSymbols: Set<string>
  otherStrategyDiffs: number
  dayLevelOverlapRecomputedStrategies: string[]
  dayLevelPositionWeightRecomputedStrategies: string[]
  violationCount: number
  violationCountsByField: Record<string, number>
  violations: string[]
}

export function isNeutralRelabelBelowFloorReport(
  day: Pick<NeutralRelabelDayReport, 'abort_reason'> & { status?: NeutralRelabelDayStatus },
): boolean {
  return day.status === 'below_floor'
    || clean(day.abort_reason).startsWith('neutral_relabel_date_below_released_floor:')
}

type MatrixRunHeaderRow = {
  producer_run_id: string
  signal_date: string
  status: string
  reference_candidate_count: number | string
  strategy_count: number | string
  expected_cell_count: number | string
  persisted_cell_count: number | string
  strategy_registry_checksum: string
  labeler_version: string
  reference_contract_version: string
  evidence_artifact_id: string | null
  payload_checksum: string | null
  promotion_attempt_id: string | null
  created_at: string | null
  updated_at: string | null
}

type StoredReferenceRow = {
  signal_date: string
  symbol: string
  producer_run_id: string
  stock_id: number | null
  name: string | null
  market_segment: string | null
  sector: string | null
  strategy_selected: number | string
  selection_stage: string
  rejection_reason: string | null
  score_v2: number | string | null
  score_components: string | null
  feature_available: number | string
  feature_rejection_reason: string | null
  strategy_labeler_version: string | null
  strategy_affinity_version: string | null
  strategy_router_version: string | null
  strategy_router_score: number | string | null
  strategy_challenger_affinity_version: string | null
  strategy_challenger_route_version: string | null
  strategy_challenger_route_score: number | string | null
  strategy_registry_checksum: string
  feature_contract_version: string
  evidence_artifact_id: string | null
}

type SourceArtifactRow = {
  artifact_id: string
  r2_key: string
  checksum: string
  created_at: string
  canonical_at: string
  schema_version: string
  producer_run_id: string
  business_date: string
}

function clean(value: unknown): string {
  return String(value ?? '').trim()
}

function finiteOrNull(value: unknown): number | null {
  if (value == null || value === '') return null
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function num(value: unknown, fallback = 0): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : fallback
}

function sameNumber(a: unknown, b: unknown): boolean {
  const na = num(a, Number.NaN)
  const nb = num(b, Number.NaN)
  if (Number.isNaN(na) && Number.isNaN(nb)) return true
  if (Number.isNaN(na) || Number.isNaN(nb)) return false
  return Math.abs(na - nb) <= FLOAT_EPSILON
}

function sameNullableText(a: unknown, b: unknown): boolean {
  return (clean(a) || null) === (clean(b) || null)
}

function isValidIsoDate(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(value)
}

function sqlUtc(value: string): string {
  return /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(value) ? value.replace(' ', 'T') + 'Z' : value
}

function emptySelectionDelta(): NeutralRelabelSelectionDelta {
  return {
    original_selected_count: 0,
    recomputed_selected_count: 0,
    selected_symbols_changed: 0,
    newly_selected_symbols: [],
    dropped_selected_symbols: [],
    route_score_changed_symbols: 0,
    max_route_score_delta: 0,
  }
}

function emptyEstimatedWrites(): NeutralRelabelEstimatedWrites {
  return {
    matrix_rows: 0,
    reference_rows: 0,
    decision_log_0193_rows: 0,
    run_header_rows: 0,
    total: 0,
  }
}

function abortedRelabelReport(
  signalDate: string,
  dryRun: boolean,
  reason: string,
  partial: Partial<NeutralRelabelDayReport> = {},
): NeutralRelabelDayReport {
  const status: NeutralRelabelDayStatus = reason.startsWith('neutral_relabel_date_below_released_floor:')
    ? 'below_floor'
    : 'aborted'
  return {
    signal_date: signalDate,
    producer_run_id: null,
    mode: 'relabel',
    dry_run: dryRun,
    status,
    ok: false,
    aborted: true,
    abort_reason: reason,
    raw_signal_source: null,
    from_labeler_version: null,
    to_labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    chunk_count: 0,
    r2_read_bytes: 0,
    reference_symbols: 0,
    recomputed_cells: 0,
    s0193_newly_evaluable: 0,
    s0193_new_hits: 0,
    s0193_hit_changed_symbols: 0,
    other_strategy_diffs: 0,
    day_level_overlap_recomputed_strategies: [],
    day_level_position_weight_recomputed_strategies: [],
    estimated_write_rows: emptyEstimatedWrites(),
    selection_delta: emptySelectionDelta(),
    invariant_violation_count: 0,
    invariant_violation_counts_by_field: {},
    invariant_violations: [],
    ...partial,
  }
}

function abortedRestoreReport(
  signalDate: string,
  dryRun: boolean,
  reason: string,
  partial: Partial<NeutralRestoreDayReport> = {},
): NeutralRestoreDayReport {
  return {
    signal_date: signalDate,
    producer_run_id: null,
    mode: 'restore',
    dry_run: dryRun,
    ok: false,
    aborted: true,
    abort_reason: reason,
    from_labeler_version: null,
    to_labeler_version: null,
    matrix_cells_to_restore: 0,
    s0193_evaluable_to_revert: 0,
    s0193_hits_to_revert: 0,
    decision_log_rows_to_restore: 0,
    ...partial,
  }
}

function hasUsableRawSignals(value: unknown): value is Record<string, unknown> {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value) && Object.keys(value).length > 0)
}

function normalizeMatrixRow(row: any): StrategyLabelMatrixRowV4 {
  return {
    signal_date: clean(row.signal_date),
    symbol: clean(row.symbol),
    producer_run_id: clean(row.producer_run_id),
    strategy_id: clean(row.strategy_id),
    strategy_version: clean(row.strategy_version),
    strategy_status: clean(row.strategy_status),
    alpha_bucket: clean(row.alpha_bucket),
    family_id: clean(row.family_id),
    production_owner: num(row.production_owner) > 0 ? 1 : 0,
    strategy_hit: num(row.strategy_hit) > 0 ? 1 : 0,
    pre_regime_setup_hit: num(row.pre_regime_setup_hit) > 0 ? 1 : 0,
    regime_eligible: num(row.regime_eligible, 1) > 0 ? 1 : 0,
    formal_veto_reason: clean(row.formal_veto_reason) || null,
    counterfactual_affinity: num(row.counterfactual_affinity),
    counterfactual_production_effect: 0,
    weak_label: num(row.weak_label),
    affinity: num(row.affinity),
    affinity_version: clean(row.affinity_version) || null,
    match_strength: num(row.match_strength),
    threshold_margin: num(row.threshold_margin),
    affinity_evidence_count: num(row.affinity_evidence_count),
    position_weight: num(row.position_weight),
    challenger_affinity: num(row.challenger_affinity),
    challenger_affinity_version: clean(row.challenger_affinity_version) || null,
    challenger_position_weight: num(row.challenger_position_weight),
    overlap: num(row.overlap),
    evaluable: num(row.evaluable) > 0 ? 1 : 0,
    evaluability_status: clean(row.evaluability_status) as StrategyLabelMatrixRowV4['evaluability_status'],
    unavailable_reason: clean(row.unavailable_reason) || null,
    labeler_version: clean(row.labeler_version),
    strategy_registry_checksum: clean(row.strategy_registry_checksum),
  }
}

function cellKey(row: Pick<StrategyLabelMatrixRowV4, 'symbol' | 'strategy_id' | 'strategy_version'>): string {
  return `${clean(row.symbol)}|${clean(row.strategy_id)}|${clean(row.strategy_version)}`
}

function rowBit0(value: unknown): number {
  return num(value) > 0 ? 1 : 0
}

function rowBit1(value: unknown): number {
  return num(value, 1) > 0 ? 1 : 0
}

function rawWeightNumber(value: unknown): number {
  return value == null || value === '' ? 0 : Number(value)
}

interface SymbolWeightSumState {
  origPos: number
  nextPos: number
  activePosCount: number
  posChanged: boolean
  origCh: number
  nextCh: number
  activeChCount: number
  chChanged: boolean
}

interface DeferredDayFieldDiff {
  kind: 'position_weight' | 'challenger_position_weight' | 'overlap'
  symbol: string
  strategyId: string
  origVal: number
  nextVal: number
}

interface RecomputedMatrixIndex {
  bySymbol: Map<string, Map<string, number>>
  strategyKeyIntern: Map<string, string>
  uniqueCount: number
}

function buildRecomputedMatrixIndex(recomputedMatrix: StrategyLabelMatrixRowV4[]): RecomputedMatrixIndex {
  const bySymbol = new Map<string, Map<string, number>>()
  const strategyKeyIntern = new Map<string, string>()
  let uniqueCount = 0
  for (let i = 0; i < recomputedMatrix.length; i += 1) {
    const row = recomputedMatrix[i]
    const symbol = clean(row.symbol)
    const rawStratKey = `${clean(row.strategy_id)}|${clean(row.strategy_version)}`
    let stratKey = strategyKeyIntern.get(rawStratKey)
    if (!stratKey) {
      stratKey = rawStratKey
      strategyKeyIntern.set(rawStratKey, stratKey)
    }
    let symMap = bySymbol.get(symbol)
    if (!symMap) {
      symMap = new Map<string, number>()
      bySymbol.set(symbol, symMap)
    }
    if (!symMap.has(stratKey)) uniqueCount += 1
    symMap.set(stratKey, i)
  }
  return { bySymbol, strategyKeyIntern, uniqueCount }
}

function lookupIndexedMatrixRow(
  index: RecomputedMatrixIndex,
  row: Pick<StrategyLabelMatrixRowV4, 'symbol' | 'strategy_id' | 'strategy_version'>,
): number | undefined {
  const symMap = index.bySymbol.get(clean(row.symbol))
  if (!symMap) return undefined
  const stratKey = index.strategyKeyIntern.get(`${clean(row.strategy_id)}|${clean(row.strategy_version)}`)
  if (!stratKey) return undefined
  return symMap.get(stratKey)
}

function checkInvariant12RowPair(
  orig: StrategyLabelMatrixRowV4,
  next: StrategyLabelMatrixRowV4,
  pushViolation: (msg: string, fieldKey?: string) => void,
  s0193HitChangedSymbols: Set<string>,
  nextOverlapValuesByStrategy: Map<string, Set<number>>,
  counters: { s0193NewlyEvaluable: number; s0193NewHits: number; otherStrategyDiffs: number },
): void {
  const origSymbol = clean(orig.symbol)
  const origStrategyId = clean(orig.strategy_id)
  const nextStrategyId = clean(next.strategy_id)
  const origEval = rowBit0(orig.evaluable)
  const nextEval = rowBit0(next.evaluable)
  const origHit = rowBit0(orig.strategy_hit)
  const nextHit = rowBit0(next.strategy_hit)
  const nextOverlapRounded = Number(num(next.overlap).toFixed(6))

  let overlapSet = nextOverlapValuesByStrategy.get(nextStrategyId)
  if (!overlapSet) {
    overlapSet = new Set<number>()
    nextOverlapValuesByStrategy.set(nextStrategyId, overlapSet)
  }
  overlapSet.add(nextOverlapRounded)

  if (origStrategyId === STRATEGY_0193_ID) {
    if (origEval === 1 && nextEval === 0) {
      pushViolation(`s0193_evaluable_regressed:${origSymbol}`)
    } else if (origEval === 0 && nextEval === 1) {
      const prevReason = clean(orig.unavailable_reason)
      if (!prevReason.includes(NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)) {
        pushViolation(`s0193_non_neutral_evaluable_flip:${origSymbol}:prev_reason=${prevReason || 'none'}`)
      }
      const origRegimeEligible = rowBit1(orig.regime_eligible)
      const nextRegimeEligible = rowBit1(next.regime_eligible)
      const nextPreRegimeHit = rowBit0(next.pre_regime_setup_hit)
      // CR F1: regime-eligibility & formal-veto invariants on every 0193 neutral-flipped cell.
      if (origRegimeEligible !== nextRegimeEligible) {
        pushViolation(
          `s0193_regime_eligible_changed:${origSymbol}:${origRegimeEligible}->${nextRegimeEligible}`,
        )
      }
      const expectedHit = nextPreRegimeHit === 1 && nextRegimeEligible === 1 ? 1 : 0
      if (nextHit !== expectedHit) {
        pushViolation(
          `s0193_strategy_hit_regime_inconsistent:${origSymbol}:hit=${nextHit}:pre=${nextPreRegimeHit}:regime=${nextRegimeEligible}`,
        )
      }
      const expectVeto = nextPreRegimeHit === 1 && nextRegimeEligible === 0
      const vetoReason = clean(next.formal_veto_reason) || null
      if (expectVeto) {
        if (!vetoReason || !vetoReason.startsWith('unsupported_regime:')) {
          pushViolation(
            `s0193_formal_veto_reason_invalid:${origSymbol}:reason=${vetoReason ?? 'null'}`,
          )
        }
      } else if (vetoReason !== null) {
        pushViolation(
          `s0193_unexpected_formal_veto_reason:${origSymbol}:reason=${vetoReason}`,
        )
      }
      // CR S12: lock flipped cell state (unavailable_reason must clear; no-setup cells stay 0).
      if (clean(next.unavailable_reason)) {
        pushViolation(
          `s0193_evaluable_unavailable_reason_non_null:${origSymbol}:reason=${clean(next.unavailable_reason)}`,
        )
      }
      if (nextPreRegimeHit === 0) {
        const nextCounterfactual = num(next.counterfactual_affinity)
        if (!sameNumber(nextCounterfactual, 0)) {
          pushViolation(
            `s0193_no_setup_counterfactual_affinity_non_zero:${origSymbol}:${nextCounterfactual}`,
          )
        }
        const nextMatchStrength = num(next.match_strength)
        if (!sameNumber(nextMatchStrength, 0)) {
          pushViolation(
            `s0193_no_setup_match_strength_non_zero:${origSymbol}:${nextMatchStrength}`,
          )
        }
      }
      counters.s0193NewlyEvaluable += 1
    } else if (origEval === 1 && nextEval === 1 && origHit !== nextHit) {
      pushViolation(`s0193_already_evaluable_hit_changed:${origSymbol}:${origHit}->${nextHit}`)
    }
    if (origHit !== nextHit) {
      s0193HitChangedSymbols.add(origSymbol)
      if (origHit === 0 && nextHit === 1) counters.s0193NewHits += 1
    }
  } else {
    const evaluableChanged = origEval !== nextEval
      || clean(orig.evaluability_status) !== clean(next.evaluability_status)
      || !sameNullableText(orig.unavailable_reason, next.unavailable_reason)
    const hitChanged = origHit !== nextHit
    if (evaluableChanged || hitChanged) {
      counters.otherStrategyDiffs += 1
      pushViolation(
        `other_strategy_evaluable_or_hit_changed:${origSymbol}:${origStrategyId}`
        + `:eval=${origEval}->${nextEval}:hit=${origHit}->${nextHit}`,
      )
    }
  }
}

function checkInvariant3StrictFields(
  orig: StrategyLabelMatrixRowV4,
  next: StrategyLabelMatrixRowV4,
  pushViolation: (msg: string, fieldKey?: string) => void,
): void {
  const origSymbol = clean(orig.symbol)
  const origStrategyId = clean(orig.strategy_id)
  const origEval = rowBit0(orig.evaluable)
  const nextEval = rowBit0(next.evaluable)
  const origHit = rowBit0(orig.strategy_hit)
  const nextHit = rowBit0(next.strategy_hit)
  const origEvalStatus = clean(orig.evaluability_status)
  const nextEvalStatus = clean(next.evaluability_status)
  const origUnavail = clean(orig.unavailable_reason)

  const isS0193NeutralNoHitFlip = origStrategyId === STRATEGY_0193_ID
    && origEval === 0
    && origUnavail.includes(NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
    && nextEval === 1
    && origHit === 0
    && nextHit === 0
  const origNeutralStrippedReason = origStrategyId === STRATEGY_0193_ID
    && origEval === 0
    && nextEval === 0
    && origEvalStatus === nextEvalStatus
    && origUnavail.includes(NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
    ? origUnavail
        .split('|')
        .map((part) => part.trim())
        .filter((part) => part && part !== NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
        .join('|') || null
    : null
  const isS0193NeutralReasonStrippedOnly = origNeutralStrippedReason != null
    && sameNullableText(origNeutralStrippedReason, next.unavailable_reason)

  const checkField = (field: string, equal: boolean) => {
    if (!equal) {
      pushViolation(`field_changed_without_s0193_hit_change:${origSymbol}:${origStrategyId}:${field}`, field)
    }
  }

  checkField('strategy_status', clean(orig.strategy_status) === clean(next.strategy_status))
  checkField('alpha_bucket', clean(orig.alpha_bucket) === clean(next.alpha_bucket))
  checkField('family_id', clean(orig.family_id) === clean(next.family_id))
  checkField('production_owner', rowBit0(orig.production_owner) === rowBit0(next.production_owner))
  checkField('regime_eligible', rowBit1(orig.regime_eligible) === rowBit1(next.regime_eligible))
  checkField('weak_label', sameNumber(num(orig.weak_label), num(next.weak_label)))
  checkField('affinity', sameNumber(num(orig.affinity), num(next.affinity)))
  checkField('challenger_affinity', sameNumber(num(orig.challenger_affinity), num(next.challenger_affinity)))

  if (!isS0193NeutralNoHitFlip) {
    checkField('pre_regime_setup_hit', rowBit0(orig.pre_regime_setup_hit) === rowBit0(next.pre_regime_setup_hit))
    checkField('formal_veto_reason', sameNullableText(orig.formal_veto_reason, next.formal_veto_reason))
    checkField('counterfactual_affinity', sameNumber(num(orig.counterfactual_affinity), num(next.counterfactual_affinity)))
    checkField('match_strength', sameNumber(num(orig.match_strength), num(next.match_strength)))
    checkField('threshold_margin', sameNumber(num(orig.threshold_margin), num(next.threshold_margin)))
    checkField('affinity_evidence_count', sameNumber(num(orig.affinity_evidence_count), num(next.affinity_evidence_count)))
    checkField('evaluable', origEval === nextEval)
    checkField('evaluability_status', origEvalStatus === nextEvalStatus)
    if (!isS0193NeutralReasonStrippedOnly) {
      checkField('unavailable_reason', sameNullableText(orig.unavailable_reason, next.unavailable_reason))
    }
  }
}

function checkDayLevelWeightOrOverlapDiff(
  diff: DeferredDayFieldDiff,
  hasS0193HitChange: boolean,
  noEvidenceStrategyIds: ReadonlySet<string>,
  nextOverlapValuesByStrategy: Map<string, Set<number>>,
  dayLevelPositionWeightStrategies: Set<string>,
  dayLevelOverlapStrategies: Set<string>,
  pushViolation: (msg: string, fieldKey?: string) => void,
): void {
  if (diff.kind === 'overlap') {
    const uniformForStrategy = (nextOverlapValuesByStrategy.get(diff.strategyId)?.size ?? 0) === 1
    const allowedNoEvidenceDayOverlap = hasS0193HitChange
      && uniformForStrategy
      && noEvidenceStrategyIds.has(diff.strategyId)
    if (allowedNoEvidenceDayOverlap) {
      dayLevelOverlapStrategies.add(diff.strategyId)
    } else {
      pushViolation(
        `field_changed_without_s0193_hit_change:${diff.symbol}:${diff.strategyId}:overlap:${diff.origVal}->${diff.nextVal}`,
        'overlap',
      )
    }
    return
  }

  const zeroWeightPreserved = diff.kind === 'position_weight'
    ? (!sameNumber(diff.origVal, 0) && !sameNumber(diff.nextVal, 0))
    : true
  const allowedDayPositionWeight = hasS0193HitChange
    && Number.isFinite(diff.origVal)
    && Number.isFinite(diff.nextVal)
    && diff.nextVal >= 0
    && diff.nextVal <= 1
    && zeroWeightPreserved
  if (allowedDayPositionWeight) {
    dayLevelPositionWeightStrategies.add(diff.strategyId)
  } else {
    pushViolation(
      `field_changed_without_s0193_hit_change:${diff.symbol}:${diff.strategyId}:${diff.kind}:${diff.origVal}->${diff.nextVal}`,
      diff.kind,
    )
  }
}

function checkSymbolWeightSums(
  symbolWeightSums: Map<string, SymbolWeightSumState>,
  pushViolation: (msg: string, fieldKey?: string) => void,
): void {
  for (const [symbol, sums] of symbolWeightSums.entries()) {
    if (sums.posChanged) {
      const maxDelta = sums.origPos === 0 ? 1e-6 : Math.max(0.002, sums.activePosCount * 0.001 + 1e-6)
      if (!Number.isFinite(sums.origPos) || !Number.isFinite(sums.nextPos) || Math.abs(sums.nextPos - sums.origPos) > maxDelta) {
        pushViolation(
          `symbol_weight_sum_changed:${symbol}:position_weight:${sums.origPos.toFixed(4)}->${sums.nextPos.toFixed(4)}`,
          'position_weight',
        )
      }
    }
    if (sums.chChanged) {
      const maxDelta = sums.origCh === 0 ? 1e-6 : Math.max(0.002, sums.activeChCount * 0.001 + 1e-6)
      if (!Number.isFinite(sums.origCh) || !Number.isFinite(sums.nextCh) || Math.abs(sums.nextCh - sums.origCh) > maxDelta) {
        pushViolation(
          `symbol_weight_sum_changed:${symbol}:challenger_position_weight:${sums.origCh.toFixed(4)}->${sums.nextCh.toFixed(4)}`,
          'challenger_position_weight',
        )
      }
    }
  }
}

/**
 * Streaming symbol-grouped invariant evaluator used when paging `strategy_label_matrix_v4`
 * from D1 (`ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC`).
 * Evaluates each symbol's ~26 rows on the fly and discards them immediately instead of
 * materializing all 22k original matrix rows or 4 normalized Maps in memory.
 */
export function createNeutralRelabelInvariantStream(
  recomputedMatrix: StrategyLabelMatrixRowV4[],
  options: {
    noEvidenceStrategyIds?: ReadonlySet<string>
    maxViolationSamples?: number
  } = {},
): {
  pushOriginalRow: (row: StrategyLabelMatrixRowV4) => void
  finalize: () => NeutralRelabelInvariantAudit
} {
  const maxSamples = Math.max(1, options.maxViolationSamples ?? 25)
  const noEvidenceStrategyIds = options.noEvidenceStrategyIds ?? new Set<string>()
  const nextIndex = buildRecomputedMatrixIndex(recomputedMatrix)
  const nextMatched = new Uint8Array(recomputedMatrix.length)
  const s0193HitChangedSymbols = new Set<string>()
  const nextOverlapValuesByStrategy = new Map<string, Set<number>>()
  const counters = { s0193NewlyEvaluable: 0, s0193NewHits: 0, otherStrategyDiffs: 0 }

  let violationCount = 0
  const violationCountsByField: Record<string, number> = {}
  const pass1Violations: string[] = []
  const pass2Violations: string[] = []
  const recordViolation = (bucket: string[], msg: string, fieldKey?: string) => {
    violationCount += 1
    const key = fieldKey ?? (msg.split(':')[0] || 'unknown')
    violationCountsByField[key] = (violationCountsByField[key] ?? 0) + 1
    if (bucket.length < maxSamples) bucket.push(msg)
  }

  let origCellCount = 0
  let currentSymbol: string | null = null
  let currentSymbolRows: StrategyLabelMatrixRowV4[] = []
  const deferredDiffs: DeferredDayFieldDiff[] = []
  const changedWeightSums = new Map<string, SymbolWeightSumState>()

  const flushSymbolGroup = () => {
    if (!currentSymbolRows.length) return
    const sym = currentSymbol!
    let symbolHitChanged = false

    // Pass 1 for this symbol: invariants 1 & 2, and detect whether 0193 hit changed on this symbol.
    for (const orig of currentSymbolRows) {
      origCellCount += 1
      const nextIdx = lookupIndexedMatrixRow(nextIndex, orig)
      if (nextIdx === undefined) {
        recordViolation(pass1Violations, `missing_recomputed_cell:${cellKey(orig)}`)
        continue
      }
      nextMatched[nextIdx] = 1
      const next = recomputedMatrix[nextIdx]
      const beforeSize = s0193HitChangedSymbols.size
      checkInvariant12RowPair(
        orig,
        next,
        (msg, fieldKey) => recordViolation(pass1Violations, msg, fieldKey),
        s0193HitChangedSymbols,
        nextOverlapValuesByStrategy,
        counters,
      )
      if (s0193HitChangedSymbols.size > beforeSize || s0193HitChangedSymbols.has(sym)) {
        symbolHitChanged = true
      }
    }

    // Pass 2 for this symbol (only when 0193 hit did NOT change on this symbol).
    if (!symbolHitChanged) {
      const symSums: SymbolWeightSumState = {
        origPos: 0,
        nextPos: 0,
        activePosCount: 0,
        posChanged: false,
        origCh: 0,
        nextCh: 0,
        activeChCount: 0,
        chChanged: false,
      }
      for (const orig of currentSymbolRows) {
        const nextIdx = lookupIndexedMatrixRow(nextIndex, orig)
        if (nextIdx === undefined) continue
        const next = recomputedMatrix[nextIdx]
        const origPosRaw = rawWeightNumber(orig.position_weight)
        const nextPosRaw = rawWeightNumber(next.position_weight)
        const origChRaw = rawWeightNumber(orig.challenger_position_weight)
        const nextChRaw = rawWeightNumber(next.challenger_position_weight)

        symSums.origPos += origPosRaw
        symSums.nextPos += nextPosRaw
        if (origPosRaw > 0 || nextPosRaw > 0) symSums.activePosCount += 1
        symSums.origCh += origChRaw
        symSums.nextCh += nextChRaw
        if (origChRaw > 0 || nextChRaw > 0) symSums.activeChCount += 1

        checkInvariant3StrictFields(
          orig,
          next,
          (msg, fieldKey) => recordViolation(pass2Violations, msg, fieldKey),
        )

        const strategyId = clean(orig.strategy_id)
        if (!Number.isFinite(origPosRaw) || !Number.isFinite(nextPosRaw) || !sameNumber(origPosRaw, nextPosRaw)) {
          symSums.posChanged = true
          deferredDiffs.push({ kind: 'position_weight', symbol: sym, strategyId, origVal: origPosRaw, nextVal: nextPosRaw })
        }
        if (!Number.isFinite(origChRaw) || !Number.isFinite(nextChRaw) || !sameNumber(origChRaw, nextChRaw)) {
          symSums.chChanged = true
          deferredDiffs.push({ kind: 'challenger_position_weight', symbol: sym, strategyId, origVal: origChRaw, nextVal: nextChRaw })
        }
        const origOverlap = num(orig.overlap)
        const nextOverlap = num(next.overlap)
        if (!sameNumber(origOverlap, nextOverlap)) {
          deferredDiffs.push({ kind: 'overlap', symbol: sym, strategyId, origVal: origOverlap, nextVal: nextOverlap })
        }
      }
      if (symSums.posChanged || symSums.chChanged) {
        changedWeightSums.set(sym, symSums)
      }
    }

    currentSymbolRows = []
  }

  return {
    pushOriginalRow(row: StrategyLabelMatrixRowV4): void {
      const sym = clean(row.symbol)
      if (currentSymbol !== null && sym !== currentSymbol) {
        flushSymbolGroup()
      }
      currentSymbol = sym
      currentSymbolRows.push(row)
    },
    finalize(): NeutralRelabelInvariantAudit {
      flushSymbolGroup()

      const sizeViolations: string[] = []
      if (origCellCount !== nextIndex.uniqueCount) {
        recordViolation(sizeViolations, `grid_size_mismatch:orig=${origCellCount}:next=${nextIndex.uniqueCount}`)
      }

      const unexpectedViolations: string[] = []
      for (const [, symMap] of nextIndex.bySymbol.entries()) {
        for (const [, idx] of symMap.entries()) {
          if (!nextMatched[idx]) {
            recordViolation(unexpectedViolations, `unexpected_recomputed_cell:${cellKey(recomputedMatrix[idx])}`)
          }
        }
      }

      const dayLevelOverlapStrategies = new Set<string>()
      const dayLevelPositionWeightStrategies = new Set<string>()
      const hasS0193HitChange = s0193HitChangedSymbols.size > 0
      for (const diff of deferredDiffs) {
        checkDayLevelWeightOrOverlapDiff(
          diff,
          hasS0193HitChange,
          noEvidenceStrategyIds,
          nextOverlapValuesByStrategy,
          dayLevelPositionWeightStrategies,
          dayLevelOverlapStrategies,
          (msg, fieldKey) => recordViolation(pass2Violations, msg, fieldKey),
        )
      }

      const weightSumViolations: string[] = []
      if (hasS0193HitChange) {
        checkSymbolWeightSums(
          changedWeightSums,
          (msg, fieldKey) => recordViolation(weightSumViolations, msg, fieldKey),
        )
      }

      const violations = [
        ...sizeViolations,
        ...pass1Violations,
        ...unexpectedViolations,
        ...pass2Violations,
        ...weightSumViolations,
      ].slice(0, maxSamples)

      const sortedViolationCountsByField = Object.fromEntries(
        Object.entries(violationCountsByField).sort(([a], [b]) => a.localeCompare(b)),
      )
      return {
        ok: violationCount === 0 && counters.otherStrategyDiffs === 0,
        s0193NewlyEvaluable: counters.s0193NewlyEvaluable,
        s0193NewHits: counters.s0193NewHits,
        s0193HitChangedSymbols,
        otherStrategyDiffs: counters.otherStrategyDiffs,
        dayLevelOverlapRecomputedStrategies: [...dayLevelOverlapStrategies].sort(),
        dayLevelPositionWeightRecomputedStrategies: [...dayLevelPositionWeightStrategies].sort(),
        violationCount,
        violationCountsByField: sortedViolationCountsByField,
        violations,
      }
    },
  }
}

/**
 * Pure invariant checker (SPEC §2 PR-B #2.4, CR r4 F1/F2, 2026-12-24 memory fix #4):
 * Evaluates row-by-row directly against `originalMatrix` and `recomputedMatrix`
 * without duplicating either array into normalized Maps (0 row clones).
 * Every criterion and violation message is 100% unchanged.
 */
export function evaluateNeutralRelabelInvariants(
  originalMatrix: StrategyLabelMatrixRowV4[],
  recomputedMatrix: StrategyLabelMatrixRowV4[],
  options: {
    noEvidenceStrategyIds?: ReadonlySet<string>
    maxViolationSamples?: number
  } = {},
): NeutralRelabelInvariantAudit {
  const maxSamples = Math.max(1, options.maxViolationSamples ?? 25)
  const violations: string[] = []
  let violationCount = 0
  const violationCountsByField: Record<string, number> = {}
  const pushViolation = (msg: string, fieldKey?: string) => {
    violationCount += 1
    const key = fieldKey ?? (msg.split(':')[0] || 'unknown')
    violationCountsByField[key] = (violationCountsByField[key] ?? 0) + 1
    if (violations.length < maxSamples) violations.push(msg)
  }

  const nextIndex = buildRecomputedMatrixIndex(recomputedMatrix)
  const nextMatched = new Uint8Array(recomputedMatrix.length)

  if (originalMatrix.length !== nextIndex.uniqueCount) {
    pushViolation(`grid_size_mismatch:orig=${originalMatrix.length}:next=${nextIndex.uniqueCount}`)
  }

  const s0193HitChangedSymbols = new Set<string>()
  const nextOverlapValuesByStrategy = new Map<string, Set<number>>()
  const counters = { s0193NewlyEvaluable: 0, s0193NewHits: 0, otherStrategyDiffs: 0 }

  for (let i = 0; i < originalMatrix.length; i += 1) {
    const orig = originalMatrix[i]
    const nextIdx = lookupIndexedMatrixRow(nextIndex, orig)
    if (nextIdx === undefined) {
      pushViolation(`missing_recomputed_cell:${cellKey(orig)}`)
      continue
    }
    nextMatched[nextIdx] = 1
    checkInvariant12RowPair(
      orig,
      recomputedMatrix[nextIdx],
      pushViolation,
      s0193HitChangedSymbols,
      nextOverlapValuesByStrategy,
      counters,
    )
  }

  for (const [, symMap] of nextIndex.bySymbol.entries()) {
    for (const [, idx] of symMap.entries()) {
      if (!nextMatched[idx]) {
        pushViolation(`unexpected_recomputed_cell:${cellKey(recomputedMatrix[idx])}`)
      }
    }
  }

  const noEvidenceStrategyIds = options.noEvidenceStrategyIds ?? new Set<string>()
  const dayLevelOverlapStrategies = new Set<string>()
  const dayLevelPositionWeightStrategies = new Set<string>()
  const symbolWeightSums = new Map<string, SymbolWeightSumState>()
  const hasS0193HitChange = s0193HitChangedSymbols.size > 0

  // Invariant 3: on symbols where 0193 hit did NOT change, other fields must not change.
  for (let i = 0; i < originalMatrix.length; i += 1) {
    const orig = originalMatrix[i]
    const nextIdx = lookupIndexedMatrixRow(nextIndex, orig)
    if (nextIdx === undefined) continue
    const origSymbol = clean(orig.symbol)
    if (s0193HitChangedSymbols.has(origSymbol)) continue

    const next = recomputedMatrix[nextIdx]
    const origPosRaw = rawWeightNumber(orig.position_weight)
    const nextPosRaw = rawWeightNumber(next.position_weight)
    const origChRaw = rawWeightNumber(orig.challenger_position_weight)
    const nextChRaw = rawWeightNumber(next.challenger_position_weight)

    let symSums = symbolWeightSums.get(origSymbol)
    if (!symSums) {
      symSums = {
        origPos: 0,
        nextPos: 0,
        activePosCount: 0,
        posChanged: false,
        origCh: 0,
        nextCh: 0,
        activeChCount: 0,
        chChanged: false,
      }
      symbolWeightSums.set(origSymbol, symSums)
    }
    symSums.origPos += origPosRaw
    symSums.nextPos += nextPosRaw
    if (origPosRaw > 0 || nextPosRaw > 0) symSums.activePosCount += 1
    symSums.origCh += origChRaw
    symSums.nextCh += nextChRaw
    if (origChRaw > 0 || nextChRaw > 0) symSums.activeChCount += 1

    checkInvariant3StrictFields(orig, next, pushViolation)

    const strategyId = clean(orig.strategy_id)
    if (!Number.isFinite(origPosRaw) || !Number.isFinite(nextPosRaw) || !sameNumber(origPosRaw, nextPosRaw)) {
      symSums.posChanged = true
      checkDayLevelWeightOrOverlapDiff(
        { kind: 'position_weight', symbol: origSymbol, strategyId, origVal: origPosRaw, nextVal: nextPosRaw },
        hasS0193HitChange,
        noEvidenceStrategyIds,
        nextOverlapValuesByStrategy,
        dayLevelPositionWeightStrategies,
        dayLevelOverlapStrategies,
        pushViolation,
      )
    }
    if (!Number.isFinite(origChRaw) || !Number.isFinite(nextChRaw) || !sameNumber(origChRaw, nextChRaw)) {
      symSums.chChanged = true
      checkDayLevelWeightOrOverlapDiff(
        { kind: 'challenger_position_weight', symbol: origSymbol, strategyId, origVal: origChRaw, nextVal: nextChRaw },
        hasS0193HitChange,
        noEvidenceStrategyIds,
        nextOverlapValuesByStrategy,
        dayLevelPositionWeightStrategies,
        dayLevelOverlapStrategies,
        pushViolation,
      )
    }
    const origOverlap = num(orig.overlap)
    const nextOverlap = num(next.overlap)
    if (!sameNumber(origOverlap, nextOverlap)) {
      checkDayLevelWeightOrOverlapDiff(
        { kind: 'overlap', symbol: origSymbol, strategyId, origVal: origOverlap, nextVal: nextOverlap },
        hasS0193HitChange,
        noEvidenceStrategyIds,
        nextOverlapValuesByStrategy,
        dayLevelPositionWeightStrategies,
        dayLevelOverlapStrategies,
        pushViolation,
      )
    }
  }

  // CR r5/r6 S21 + S23: per-symbol weight sum preservation for non-0193-hit symbols whose weights shifted.
  if (hasS0193HitChange) {
    checkSymbolWeightSums(symbolWeightSums, pushViolation)
  }

  const sortedViolationCountsByField = Object.fromEntries(
    Object.entries(violationCountsByField).sort(([a], [b]) => a.localeCompare(b)),
  )

  return {
    ok: violationCount === 0 && counters.otherStrategyDiffs === 0,
    s0193NewlyEvaluable: counters.s0193NewlyEvaluable,
    s0193NewHits: counters.s0193NewHits,
    s0193HitChangedSymbols,
    otherStrategyDiffs: counters.otherStrategyDiffs,
    dayLevelOverlapRecomputedStrategies: [...dayLevelOverlapStrategies].sort(),
    dayLevelPositionWeightRecomputedStrategies: [...dayLevelPositionWeightStrategies].sort(),
    violationCount,
    violationCountsByField: sortedViolationCountsByField,
    violations,
  }
}

async function loadCanonicalProducerRunId(
  opsDb: D1Database,
  signalDate: string,
): Promise<string | null> {
  const row = await opsDb.prepare(`
    SELECT run_id
      FROM canonical_run_heads
     WHERE logical_run_key = ?
     LIMIT 1
  `).bind(`screener:${signalDate}:TW:production:market_screener`).first<{ run_id?: string | null }>()
  return clean(row?.run_id) || null
}

async function loadReadyMatrixRunHeader(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<MatrixRunHeaderRow | null> {
  return learningDb.prepare(`
    SELECT producer_run_id, signal_date, status, reference_candidate_count,
           strategy_count, expected_cell_count, persisted_cell_count,
           strategy_registry_checksum, labeler_version, reference_contract_version,
           evidence_artifact_id, payload_checksum, promotion_attempt_id,
           created_at, updated_at
      FROM strategy_label_matrix_runs_v4
     WHERE signal_date = ? AND producer_run_id = ? AND status = 'ready'
     ORDER BY datetime(updated_at) DESC
     LIMIT 1
  `).bind(signalDate, producerRunId).first<MatrixRunHeaderRow>()
}

type CompactReferenceDeltaRow = {
  symbol: string
  strategy_selected: number | string
  strategy_router_score: number | string | null
  strategy_challenger_route_score: number | string | null
}

async function loadReferenceDeltaRows(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<CompactReferenceDeltaRow[]> {
  const rows: CompactReferenceDeltaRow[] = []
  let cursorSymbol = ''
  for (;;) {
    const page = await learningDb.prepare(`
      SELECT symbol, strategy_selected, strategy_router_score, strategy_challenger_route_score
        FROM selection_reference_snapshots_v1
       WHERE signal_date = ? AND producer_run_id = ? AND hard_gate_passed = 1
         AND symbol > ?
       ORDER BY symbol ASC
       LIMIT 500
    `).bind(signalDate, producerRunId, cursorSymbol).all<CompactReferenceDeltaRow>()
    const batch = page.results ?? []
    rows.push(...batch)
    if (batch.length < 500) break
    cursorSymbol = clean(batch.at(-1)?.symbol)
  }
  return rows
}

async function loadReferenceSymbolsOnly(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<string[]> {
  const symbols: string[] = []
  let cursorSymbol = ''
  for (;;) {
    const page = await learningDb.prepare(`
      SELECT symbol
        FROM selection_reference_snapshots_v1
       WHERE signal_date = ? AND producer_run_id = ? AND hard_gate_passed = 1
         AND symbol > ?
       ORDER BY symbol ASC
       LIMIT 500
    `).bind(signalDate, producerRunId, cursorSymbol).all<{ symbol: string }>()
    const batch = page.results ?? []
    for (const row of batch) symbols.push(clean(row.symbol))
    if (batch.length < 500) break
    cursorSymbol = clean(batch.at(-1)?.symbol)
  }
  return symbols
}

async function loadDistinctMatrixStrategies(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<Map<string, StrategySpecStatus>> {
  const res = await learningDb.prepare(`
    SELECT DISTINCT strategy_id, strategy_version, strategy_status
      FROM strategy_label_matrix_v4
     WHERE signal_date = ? AND producer_run_id = ?
  `).bind(signalDate, producerRunId).all<{
    strategy_id: string
    strategy_version: string
    strategy_status: string
  }>()
  const map = new Map<string, StrategySpecStatus>()
  for (const row of res.results ?? []) {
    map.set(
      `${clean(row.strategy_id)}|${clean(row.strategy_version)}`,
      clean(row.strategy_status) as StrategySpecStatus,
    )
  }
  return map
}

async function loadReferenceRows(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<StoredReferenceRow[]> {
  const rows: StoredReferenceRow[] = []
  let cursorSymbol = ''
  for (;;) {
    const page = await learningDb.prepare(`
      SELECT signal_date, symbol, producer_run_id, stock_id, name, market_segment, sector,
             strategy_selected, selection_stage, rejection_reason, score_v2, score_components,
             feature_available, feature_rejection_reason,
             strategy_labeler_version, strategy_affinity_version,
             strategy_router_version, strategy_router_score,
             strategy_challenger_affinity_version,
             strategy_challenger_route_version, strategy_challenger_route_score,
             strategy_registry_checksum, feature_contract_version, evidence_artifact_id
        FROM selection_reference_snapshots_v1
       WHERE signal_date = ? AND producer_run_id = ? AND hard_gate_passed = 1
         AND symbol > ?
       ORDER BY symbol ASC
       LIMIT 500
    `).bind(signalDate, producerRunId, cursorSymbol).all<StoredReferenceRow>()
    const batch = page.results ?? []
    rows.push(...batch)
    if (batch.length < 500) break
    cursorSymbol = clean(batch.at(-1)?.symbol)
  }
  return rows
}

async function streamMatrixRowsPaginated(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
  onRow: (row: StrategyLabelMatrixRowV4) => void,
): Promise<number> {
  let totalRows = 0
  let cursorSymbol = ''
  let cursorStrategyId = ''
  let cursorStrategyVersion = ''
  for (;;) {
    const page = await learningDb.prepare(`
      SELECT signal_date, symbol, producer_run_id, strategy_id, strategy_version,
             strategy_status, alpha_bucket, family_id, production_owner,
             strategy_hit, pre_regime_setup_hit, regime_eligible, formal_veto_reason,
             counterfactual_affinity, counterfactual_production_effect,
             weak_label, affinity, affinity_version, match_strength,
             threshold_margin, affinity_evidence_count, position_weight,
             challenger_affinity, challenger_affinity_version, challenger_position_weight,
             overlap, evaluable, evaluability_status, unavailable_reason,
             labeler_version, strategy_registry_checksum
        FROM strategy_label_matrix_v4
       WHERE signal_date = ? AND producer_run_id = ?
         AND (symbol, strategy_id, strategy_version) > (?, ?, ?)
       ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
       LIMIT ?
    `).bind(
      signalDate, producerRunId,
      cursorSymbol, cursorStrategyId, cursorStrategyVersion,
      D1_MATRIX_PAGE_SIZE,
    ).all<any>()
    const batch = page.results ?? []
    for (const rawRow of batch) {
      totalRows += 1
      onRow(rawRow as StrategyLabelMatrixRowV4)
    }
    if (batch.length < D1_MATRIX_PAGE_SIZE) break
    const last = batch.at(-1)!
    cursorSymbol = clean(last.symbol)
    cursorStrategyId = clean(last.strategy_id)
    cursorStrategyVersion = clean(last.strategy_version)
  }
  return totalRows
}

async function loadCurrentMatrixSummaryForRestore(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<{
  keysBySymbol: Map<string, Set<string>>
  strategyKeyIntern: Map<string, string>
  s0193StateByKey: Map<string, { evaluable: number; strategy_hit: number }>
}> {
  const keysBySymbol = new Map<string, Set<string>>()
  const strategyKeyIntern = new Map<string, string>()
  const s0193StateByKey = new Map<string, { evaluable: number; strategy_hit: number }>()
  let cursorSymbol = ''
  let cursorStrategyId = ''
  let cursorStrategyVersion = ''
  for (;;) {
    const page = await learningDb.prepare(`
      SELECT symbol, strategy_id, strategy_version, evaluable, strategy_hit
        FROM strategy_label_matrix_v4
       WHERE signal_date = ? AND producer_run_id = ?
         AND (symbol, strategy_id, strategy_version) > (?, ?, ?)
       ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
       LIMIT ?
    `).bind(
      signalDate, producerRunId,
      cursorSymbol, cursorStrategyId, cursorStrategyVersion,
      D1_MATRIX_PAGE_SIZE,
    ).all<{
      symbol: string
      strategy_id: string
      strategy_version: string
      evaluable: number | string
      strategy_hit: number | string
    }>()
    const batch = page.results ?? []
    for (const row of batch) {
      const symbol = clean(row.symbol)
      const strategyId = clean(row.strategy_id)
      const strategyVersion = clean(row.strategy_version)
      const rawStratKey = `${strategyId}|${strategyVersion}`
      let stratKey = strategyKeyIntern.get(rawStratKey)
      if (!stratKey) {
        stratKey = rawStratKey
        strategyKeyIntern.set(rawStratKey, stratKey)
      }
      let set = keysBySymbol.get(symbol)
      if (!set) {
        set = new Set<string>()
        keysBySymbol.set(symbol, set)
      }
      set.add(stratKey)
      if (strategyId === STRATEGY_0193_ID) {
        s0193StateByKey.set(`${symbol}|${stratKey}`, {
          evaluable: rowBit0(row.evaluable),
          strategy_hit: rowBit0(row.strategy_hit),
        })
      }
    }
    if (batch.length < D1_MATRIX_PAGE_SIZE) break
    const last = batch.at(-1)!
    cursorSymbol = clean(last.symbol)
    cursorStrategyId = clean(last.strategy_id)
    cursorStrategyVersion = clean(last.strategy_version)
  }
  return { keysBySymbol, strategyKeyIntern, s0193StateByKey }
}

async function loadCanonicalScreenerArtifactRow(
  opsDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<SourceArtifactRow | null> {
  return opsDb.prepare(`
    SELECT a.artifact_id, a.r2_key, a.checksum, a.created_at, a.schema_version,
           a.producer_run_id, a.business_date, p.canonical_at
      FROM pipeline_runs p
      JOIN run_artifacts a
        ON a.producer_run_id = p.run_id
       AND a.business_date = p.business_date
     WHERE p.run_id = ? AND p.business_date = ? AND p.domain = 'screener'
       AND p.canonical_at IS NOT NULL AND p.status IN ('canonical', 'superseded')
       AND a.domain = 'screener_funnel' AND a.status = 'ready'
       AND a.checksum_verified_at IS NOT NULL AND a.payload_deleted_at IS NULL
     ORDER BY CASE WHEN a.artifact_id = p.artifact_id THEN 0 ELSE 1 END, a.created_at DESC
     LIMIT 1
  `).bind(producerRunId, signalDate).first<SourceArtifactRow>()
}

interface MeteredR2Stats {
  chunkCount: number
  r2ReadBytes: number
  objectCount: number
}

function createMeteredArtifactEnv(
  artifacts: Bindings['ARTIFACTS'] | undefined,
  parentKey: string,
): { env: Pick<Bindings, 'ARTIFACTS'>; stats: MeteredR2Stats } {
  const stats: MeteredR2Stats = { chunkCount: 0, r2ReadBytes: 0, objectCount: 0 }
  const encoder = new TextEncoder()
  const wrapped = artifacts
    ? {
        get: async (key: string) => {
          const obj = await (artifacts as any).get(key)
          if (!obj) return null
          return {
            ...obj,
            text: async () => {
              const body = await obj.text()
              stats.objectCount += 1
              if (key !== parentKey) stats.chunkCount += 1
              stats.r2ReadBytes += encoder.encode(body).length
              return body
            },
          }
        },
      }
    : undefined
  return { env: { ARTIFACTS: wrapped as unknown as Bindings['ARTIFACTS'] }, stats }
}

async function readVerifiedJsonFromMeteredR2(
  env: Pick<Bindings, 'ARTIFACTS'>,
  key: string,
  checksum: string,
): Promise<any> {
  if (!key || !/^sha256:[a-f0-9]{64}$/.test(checksum)) {
    throw new Error('neutral_relabel_artifact_reference_invalid')
  }
  const obj = await (env.ARTIFACTS as any)?.get(key)
  if (!obj) throw new Error('neutral_relabel_artifact_missing')
  const body = await obj.text()
  if (await sha256Text(body) !== checksum) {
    throw new Error('neutral_relabel_artifact_checksum_mismatch')
  }
  return JSON.parse(body)
}

interface FunnelFallbackScoringData {
  rawSignalsBySymbol: Map<string, Record<string, unknown>>
  scoreBySymbol: Map<string, number>
  scoreComponentsBySymbol: Map<string, unknown>
  regimeFromMetadata: string | null
}

async function readVerifiedFunnelScoringRawSignals(
  meteredEnv: Pick<Bindings, 'ARTIFACTS'>,
  row: SourceArtifactRow,
  referenceSymbols: ReadonlySet<string>,
  signalWhitelist?: ReturnType<typeof buildRelabelSignalWhitelist>,
): Promise<FunnelFallbackScoringData> {
  const envelope = await readVerifiedJsonFromMeteredR2(meteredEnv, row.r2_key, row.checksum)
  if (
    envelope.domain !== 'screener_funnel'
    || envelope.business_date !== row.business_date
    || envelope.schema_version !== row.schema_version
  ) {
    throw new Error('neutral_relabel_parent_identity_mismatch')
  }
  const payload = envelope.payload
  const rawSignalsBySymbol = new Map<string, Record<string, unknown>>()
  const scoreBySymbol = new Map<string, number>()
  const scoreComponentsBySymbol = new Map<string, unknown>()

  const ingestItem = (item: any) => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) return
    const symbol = clean(item.symbol)
    if (!symbol || !referenceSymbols.has(symbol)) return
    const evidence = item.evidence && typeof item.evidence === 'object' ? item.evidence : null
    if (!evidence) return
    const isScoring = clean(item.stage) === 'scoring' && clean(item.decision) === 'pass'
    if (hasUsableRawSignals(evidence.raw_signals) && (isScoring || !rawSignalsBySymbol.has(symbol))) {
      const pruned = signalWhitelist
        ? pruneRawSignalsForRelabel(evidence.raw_signals, signalWhitelist) as Record<string, unknown>
        : evidence.raw_signals as Record<string, unknown>
      rawSignalsBySymbol.set(symbol, pruned)
      const scoreAfter = finiteOrNull(item.scoreAfter)
      if (scoreAfter != null) scoreBySymbol.set(symbol, scoreAfter)
      if (evidence.score_components != null) scoreComponentsBySymbol.set(symbol, evidence.score_components)
    }
  }

  let metadataRoot: any
  if (row.schema_version === 'screener-funnel-evidence-v3') {
    metadataRoot = payload?.metadata
    if (!Array.isArray(payload?.items)) throw new Error('neutral_relabel_funnel_items_invalid')
    for (const item of payload.items) ingestItem(item)
  } else if (row.schema_version === 'screener-funnel-evidence-index-v1') {
    if (
      payload?.storage_mode !== 'chunked_r2_manifest_v1'
      || payload?.logical_schema_version !== 'screener-funnel-evidence-v3'
      || !Number.isSafeInteger(payload?.item_count)
      || !Array.isArray(payload?.chunks)
      || !payload.chunks.length
    ) {
      throw new Error('neutral_relabel_funnel_manifest_invalid')
    }
    metadataRoot = payload.payload_header?.metadata
    let seenItems = 0
    const seenChunkIds = new Set<string>()
    for (const [index, ref] of payload.chunks.entries()) {
      if (
        ref.chunk_index !== index
        || !ref.artifact_id
        || seenChunkIds.has(ref.artifact_id)
        || ref.schema_version !== 'screener-funnel-evidence-chunk-v1'
        || !Number.isSafeInteger(ref.row_count)
        || ref.row_count < 0
        || ref.row_start !== seenItems
        || ref.row_end_exclusive !== seenItems + ref.row_count
      ) {
        throw new Error('neutral_relabel_funnel_chunk_reference_invalid')
      }
      seenChunkIds.add(ref.artifact_id)
      const child = await readVerifiedJsonFromMeteredR2(meteredEnv, ref.r2_key, ref.checksum)
      const body = child.payload
      if (
        child.domain !== 'screener_funnel_chunk'
        || child.business_date !== row.business_date
        || child.schema_version !== ref.schema_version
        || body?.storage_mode !== 'chunked_r2_child_v1'
        || body?.logical_domain !== 'screener_funnel'
        || body?.logical_schema_version !== 'screener-funnel-evidence-v3'
        || body?.collection != null
        || body?.chunk_index !== index
        || body?.chunk_count !== payload.chunks.length
        || body?.row_start !== ref.row_start
        || body?.row_end_exclusive !== ref.row_end_exclusive
        || !Array.isArray(body?.items)
        || body.items.length !== ref.row_count
      ) {
        throw new Error('neutral_relabel_funnel_chunk_coverage_invalid')
      }
      for (const item of body.items) ingestItem(item)
      seenItems += body.items.length
    }
    if (seenItems !== payload.item_count) {
      throw new Error('neutral_relabel_funnel_item_count_mismatch')
    }
  } else {
    throw new Error(`neutral_relabel_parent_schema_invalid:${row.schema_version}`)
  }

  const regimeFromMetadata = clean(
    metadataRoot?.strategyCandidatePool?.strategy_portfolio_metrics?.regime
    ?? metadataRoot?.strategyCandidatePool?.l1_regime_veto?.veto_regime
    ?? metadataRoot?.regime,
  ) || null

  return { rawSignalsBySymbol, scoreBySymbol, scoreComponentsBySymbol, regimeFromMetadata }
}

function decisionReasonCodeFromMatrix(cell: StrategyLabelMatrixRowV4): string {
  if (cell.evaluable !== 1) {
    return `strategy_spec_unavailable:${cell.unavailable_reason ?? cell.evaluability_status}`
  }
  return cell.strategy_hit === 1 ? 'strategy_spec_matched' : 'strategy_spec_no_match'
}

function decisionMatchScoreFromMatrix(cell: StrategyLabelMatrixRowV4): number | null {
  if (cell.evaluable === 1 && cell.strategy_hit === 1) {
    return Math.min(1, Math.max(0, num(cell.match_strength, 0)))
  }
  return null
}

/**
 * Pure-SELECT reader for `strategy_spec_registry` used in `dryRun: true` (CR S9 + S11),
 * avoiding `ensureStrategyLearningTables()` DDL while sharing the exact same fail-closed
 * registry validation checks as `listStrategySpecsForLearning()`.
 */
export async function loadStrategySpecsReadOnly(
  learningDb: D1Database,
): Promise<StrategySpec[]> {
  const { results } = await learningDb.prepare(`
    SELECT strategy_id, version, name, status, owner, alpha_bucket,
           family_id, variant_id, owner_type, promotion_status,
           supported_regimes_json, thesis, thresholds_json, candidate_policy_json,
           risk_notes_json, source_refs_json, created_by, created_at, updated_at
      FROM strategy_spec_registry
     WHERE status IN ('research','shadow','candidate','active','retired')
     ORDER BY CASE status
        WHEN 'active' THEN 0
        WHEN 'candidate' THEN 1
        WHEN 'shadow' THEN 2
        WHEN 'research' THEN 3
        ELSE 4
      END, strategy_id ASC
  `).all<Parameters<typeof validateAndMapStrategySpecRegistryRows>[0][number]>()
  return validateAndMapStrategySpecRegistryRows(results ?? [], { includeRetired: true }).specs
}

async function markRebuildV5PendingAndRefreshStats(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<{
  rebuildV5MarkedPending: boolean
  dailyStatsRows: number
  learningHeadRows: number
}> {
  // CR S4: do NOT swallow D1 errors here; let transient failures throw so queue retries.
  const pendingRes = await learningDb.prepare(`
    UPDATE strategy_evidence_rebuild_runs_v5
       SET status = 'pending',
           blocker_reason = NULL,
           updated_at = CURRENT_TIMESTAMP
     WHERE signal_date = ?
  `).bind(signalDate).run()
  const rebuildV5MarkedPending = Number(pendingRes?.meta?.changes ?? 0) > 0
  const dailyStatsRows = await materializeStrategyDecisionDailyStats(learningDb, signalDate, {
    canonicalProducerRunId: producerRunId,
  })
  const learningHeadRows = await refreshStrategyLearningHeads(learningDb)
  return { rebuildV5MarkedPending, dailyStatsRows, learningHeadRows }
}

function computeSelectionDelta(
  originalRefs: CompactReferenceDeltaRow[],
  recomputedRefs: Array<{
    symbol: string
    strategy_selected: number
    strategy_router_score: number | null
    strategy_challenger_route_score: number | null
  }>,
): NeutralRelabelSelectionDelta {
  const origBySymbol = new Map(originalRefs.map((row) => [clean(row.symbol), row]))
  let originalSelectedCount = 0
  let recomputedSelectedCount = 0
  const newlySelected: string[] = []
  const droppedSelected: string[] = []
  let routeScoreChanged = 0
  let maxRouteScoreDelta = 0

  for (const next of recomputedRefs) {
    const symbol = clean(next.symbol)
    const orig = origBySymbol.get(symbol)
    const prevSelected = num(orig?.strategy_selected) === 1
    const nextSelected = num(next.strategy_selected) === 1
    if (prevSelected) originalSelectedCount += 1
    if (nextSelected) recomputedSelectedCount += 1
    if (!prevSelected && nextSelected) newlySelected.push(symbol)
    if (prevSelected && !nextSelected) droppedSelected.push(symbol)

    const prevRouter = finiteOrNull(orig?.strategy_router_score)
    const nextRouter = finiteOrNull(next.strategy_router_score)
    const prevChallenger = finiteOrNull(orig?.strategy_challenger_route_score)
    const nextChallenger = finiteOrNull(next.strategy_challenger_route_score)
    const routerDelta = prevRouter != null && nextRouter != null ? Math.abs(nextRouter - prevRouter) : 0
    const challengerDelta = prevChallenger != null && nextChallenger != null ? Math.abs(nextChallenger - prevChallenger) : 0
    const delta = Math.max(routerDelta, challengerDelta)
    if (delta > 1e-6) {
      routeScoreChanged += 1
      if (delta > maxRouteScoreDelta) maxRouteScoreDelta = delta
    }
  }

  return {
    original_selected_count: originalSelectedCount,
    recomputed_selected_count: recomputedSelectedCount,
    selected_symbols_changed: newlySelected.length + droppedSelected.length,
    newly_selected_symbols: newlySelected.sort(),
    dropped_selected_symbols: droppedSelected.sort(),
    route_score_changed_symbols: routeScoreChanged,
    max_route_score_delta: Math.round(maxRouteScoreDelta * 1000) / 1000,
  }
}

export async function runStrategyNeutralRelabelForDate(
  env: Pick<Bindings, 'DB' | 'LEARNING_DB' | 'OPS_DB' | 'MARKET_DB' | 'ARTIFACTS' | 'KV'>,
  options: {
    signalDate: string
    dryRun?: boolean
    runId?: string
  },
): Promise<NeutralRelabelDayReport> {
  const signalDate = clean(options.signalDate)
  const dryRun = options.dryRun !== false
  const runId = clean(options.runId) || `strategy-neutral-relabel-${signalDate}-${Date.now().toString(36)}`
  if (!isValidIsoDate(signalDate)) {
    return abortedRelabelReport(signalDate, dryRun, `neutral_relabel_invalid_signal_date:${signalDate}`)
  }

  const learningDb = databaseForDataDomain(env as Bindings, 'learning')
  const opsDb = databaseForDataDomain(env as Bindings, 'ops')
  const marketDb = databaseForDataDomain(env as Bindings, 'market')

  // Enforce Wei 2026-12-14 AQ-1 scope (2026-10-30 onward), live released floor (fail-closed),
  // AND Board #1036 5-trading-day safety margin before any R2 read or recomputation.
  const entryFloorGuard = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, signalDate)
  if (!entryFloorGuard.ok) {
    return abortedRelabelReport(signalDate, dryRun, entryFloorGuard.reason)
  }

  const producerRunId = await loadCanonicalProducerRunId(opsDb, signalDate)
  if (!producerRunId) {
    return abortedRelabelReport(signalDate, dryRun, `neutral_relabel_canonical_run_missing:${signalDate}`)
  }

  const matrixRun = await loadReadyMatrixRunHeader(learningDb, signalDate, producerRunId)
  if (
    !matrixRun
    || matrixRun.status !== 'ready'
    || num(matrixRun.expected_cell_count) <= 0
    || num(matrixRun.persisted_cell_count) !== num(matrixRun.expected_cell_count)
  ) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_matrix_run_not_ready:${signalDate}:${producerRunId}`,
      { producer_run_id: producerRunId },
    )
  }
  const fromLabeler = clean(matrixRun.labeler_version)
  if (
    !STRATEGY_FORMAL_LABELER_VERSIONS.some((version) => version === fromLabeler)
    || (fromLabeler !== STRATEGY_FORMAL_LABELER_PRIOR_VERSION && fromLabeler !== STRATEGY_FORMAL_LABELER_VERSION)
  ) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_unsupported_source_labeler:${signalDate}:${fromLabeler || 'missing'}`,
      { producer_run_id: producerRunId, from_labeler_version: fromLabeler || null },
    )
  }

  const sourceRow = await loadCanonicalScreenerArtifactRow(opsDb, signalDate, producerRunId)
  if (!sourceRow) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_screener_funnel_artifact_missing:${signalDate}:${producerRunId}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: fromLabeler,
        reference_symbols: num(matrixRun.reference_candidate_count),
      },
    )
  }

  const { env: meteredEnv, stats: r2Stats } = createMeteredArtifactEnv(env.ARTIFACTS, sourceRow.r2_key)
  const normalizedSourceRow: SourceArtifactRow = {
    ...sourceRow,
    created_at: sqlUtc(sourceRow.created_at),
  }

  type CompactRecomputedRef = {
    symbol: string
    strategy_selected: number
    strategy_router_score: number | null
    strategy_challenger_route_score: number | null
  }
  type ComputePhaseResult =
    | { ok: false; report: NeutralRelabelDayReport }
    | {
        ok: true
        rawSignalSource: 'atomic_strategy_source' | 'screener_funnel_chunks'
        matrix: StrategyLabelMatrixRowV4[]
        recomputedRefs: CompactRecomputedRef[]
        strategyCount: number
        universeSymbolsWithRaw: Set<string>
        noEvidenceStrategyIds: Set<string>
        tier2ReferenceDeltaRows?: CompactReferenceDeltaRow[]
      }

  // Board #232 memory fix #3: read source -> compute -> exit helper scope so source,
  // pruned universe, specs, options, and breadth plan are released BEFORE loading
  // historical references and streaming the old matrix from D1.
  const computeRelabelOutput = async (): Promise<ComputePhaseResult> => {
    let streamedSource: StreamedAtomicRelabelSource | null = null
    let rawSignalSource: 'atomic_strategy_source' | 'screener_funnel_chunks' = 'atomic_strategy_source'
    try {
      streamedSource = await readAtomicSourceInputsStreaming(meteredEnv, normalizedSourceRow)
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (message === 'atomic_source_missing_or_wrong_run') {
        rawSignalSource = 'screener_funnel_chunks'
      } else {
        return {
          ok: false,
          report: abortedRelabelReport(
            signalDate,
            dryRun,
            `neutral_relabel_r2_source_read_failed:${signalDate}:${message}`,
            {
              producer_run_id: producerRunId,
              from_labeler_version: fromLabeler,
              chunk_count: r2Stats.chunkCount,
              r2_read_bytes: r2Stats.r2ReadBytes,
              reference_symbols: num(matrixRun.reference_candidate_count),
            },
          ),
        }
      }
    }

    const noEvidenceStrategyIds = new Set<string>()
    const universeSymbolsWithRaw = new Set<string>()

    if (streamedSource) {
      const { universe: recomputeUniverse, specs: recomputeSpecs, options: recomputeOptions } = streamedSource.inputs
      streamedSource = null
      for (const candidate of recomputeUniverse) {
        const symbol = clean(candidate?.symbol)
        if (symbol && hasUsableRawSignals(candidate.raw_signals)) {
          universeSymbolsWithRaw.add(symbol)
        }
      }
      const overrides = recomputeOptions.strategyPortfolioMetrics ?? {}
      for (const spec of recomputeSpecs) {
        const ov = overrides[spec.id] as Record<string, unknown> | undefined
        const status = clean(ov?.strategy_metric_status)
        const sources = Array.isArray(ov?.metric_sources) ? ov.metric_sources : []
        if (!ov || !['ready', 'reward_only', 'backtest_only'].includes(status) || sources.length === 0) {
          noEvidenceStrategyIds.add(spec.id)
        }
      }
      // In-place use of streamed inputs (no structuredClone copies).
      // Release universe, options, and non-l0Annotated plan fields before building the 22k-row matrix.
      let l0Annotated: any[] | null = buildLayer1StrategyBreadthPlan(recomputeUniverse, recomputeSpecs, recomputeOptions).l0Annotated
      recomputeUniverse.length = 0
      const built = buildSelectionEvidenceV4({
        signalDate,
        producerRunId,
        candidates: l0Annotated,
        specs: recomputeSpecs,
        strategyRegistryChecksum: clean(matrixRun.strategy_registry_checksum),
      })
      l0Annotated = null
      const recomputedRefs: CompactRecomputedRef[] = built.references.map((ref) => ({
        symbol: ref.symbol,
        strategy_selected: ref.strategy_selected,
        strategy_router_score: ref.strategy_router_score,
        strategy_challenger_route_score: ref.strategy_challenger_route_score,
      }))
      return {
        ok: true,
        rawSignalSource,
        matrix: built.matrix,
        recomputedRefs,
        strategyCount: built.strategyCount,
        universeSymbolsWithRaw,
        noEvidenceStrategyIds,
      }
    }

    // Tier 2 fallback (`screener_funnel_chunks`): load distinct strategy keys & specs first
    // so funnel items can be signal-pruned on ingest, and release all inputs before streaming old matrix.
    const [matrixStrategyStatusByKey, fullReferences] = await Promise.all([
      loadDistinctMatrixStrategies(learningDb, signalDate, producerRunId),
      loadReferenceRows(learningDb, signalDate, producerRunId),
    ])
    if (!fullReferences.length || fullReferences.length !== num(matrixRun.reference_candidate_count)) {
      return {
        ok: false,
        report: abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_matrix_coverage_mismatch:${signalDate}:refs=${fullReferences.length}/${matrixRun.reference_candidate_count}:cells=0/${matrixRun.expected_cell_count}`,
          {
            producer_run_id: producerRunId,
            from_labeler_version: fromLabeler,
            raw_signal_source: rawSignalSource,
            reference_symbols: fullReferences.length,
          },
        ),
      }
    }

    const referenceSymbols = fullReferences.map((row) => clean(row.symbol))
    const referenceSymbolSet = new Set(referenceSymbols)
    const registrySpecs = dryRun
      ? await loadStrategySpecsReadOnly(learningDb)
      : (await listStrategySpecsForLearning(learningDb, {
          asOfDate: signalDate,
          includeRetired: true,
        })).specs
    const recomputeSpecs = registrySpecs
      .filter((spec) => matrixStrategyStatusByKey.has(`${spec.id}|${spec.version}`))
      .map((spec) => ({
        ...spec,
        status: matrixStrategyStatusByKey.get(`${spec.id}|${spec.version}`) ?? spec.status,
      }))
    if (recomputeSpecs.length !== matrixStrategyStatusByKey.size) {
      return {
        ok: false,
        report: abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_strategy_specs_incomplete:${signalDate}:${recomputeSpecs.length}/${matrixStrategyStatusByKey.size}`,
          {
            producer_run_id: producerRunId,
            from_labeler_version: fromLabeler,
            raw_signal_source: rawSignalSource,
            chunk_count: r2Stats.chunkCount,
            r2_read_bytes: r2Stats.r2ReadBytes,
            reference_symbols: fullReferences.length,
          },
        ),
      }
    }

    const signalWhitelist = buildRelabelSignalWhitelist(recomputeSpecs)
    let fallbackScoring: FunnelFallbackScoringData
    try {
      fallbackScoring = await readVerifiedFunnelScoringRawSignals(
        meteredEnv,
        normalizedSourceRow,
        referenceSymbolSet,
        signalWhitelist,
      )
    } catch (fallbackError) {
      const fallbackMsg = fallbackError instanceof Error ? fallbackError.message : String(fallbackError)
      return {
        ok: false,
        report: abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_funnel_read_failed:${signalDate}:${fallbackMsg}`,
          {
            producer_run_id: producerRunId,
            from_labeler_version: fromLabeler,
            raw_signal_source: rawSignalSource,
            chunk_count: r2Stats.chunkCount,
            r2_read_bytes: r2Stats.r2ReadBytes,
            reference_symbols: fullReferences.length,
          },
        ),
      }
    }

    const missingRawSymbols = referenceSymbols.filter((symbol) => !fallbackScoring.rawSignalsBySymbol.has(symbol))
    if (missingRawSymbols.length) {
      return {
        ok: false,
        report: abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_missing_raw_signals:${signalDate}:count=${missingRawSymbols.length}:sample=${missingRawSymbols.slice(0, 10).join(',')}`,
          {
            producer_run_id: producerRunId,
            from_labeler_version: fromLabeler,
            raw_signal_source: rawSignalSource,
            chunk_count: r2Stats.chunkCount,
            r2_read_bytes: r2Stats.r2ReadBytes,
            reference_symbols: fullReferences.length,
          },
        ),
      }
    }
    for (const symbol of referenceSymbols) universeSymbolsWithRaw.add(symbol)

    const strategyIds = [...new Set(recomputeSpecs.map((spec) => spec.id))].sort()
    const productionPolicy = await loadStrategyProductionPolicyForHistoricalReconstructionBefore(
      learningDb, signalDate, strategyIds, { skipEnsure: dryRun },
    ) ?? await loadLegacyStrategyProductionWeightsBefore(
      learningDb, signalDate, strategyIds, { skipEnsure: dryRun },
    )
    const implicitWeights = productionPolicy == null
      ? resolveLegacyImplicitUnitWeightsBeforeFirewall(signalDate, strategyIds)
      : null
    const strategyWeights = productionPolicy == null
      ? implicitWeights?.strategy_weights
      : 'state' in productionPolicy
        ? productionPolicy.state.strategy_weights
        : productionPolicy.strategy_weights
    if (!strategyWeights) {
      return {
        ok: false,
        report: abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_production_weights_missing:${signalDate}`,
          {
            producer_run_id: producerRunId,
            from_labeler_version: fromLabeler,
            raw_signal_source: rawSignalSource,
            chunk_count: r2Stats.chunkCount,
            r2_read_bytes: r2Stats.r2ReadBytes,
            reference_symbols: fullReferences.length,
          },
        ),
      }
    }
    const regime = fallbackScoring.regimeFromMetadata
      ?? await readHistoricalHmmRegimeFamily(env.KV, signalDate, marketDb)
    if (!regime) {
      return {
        ok: false,
        report: abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_regime_missing:${signalDate}`,
          {
            producer_run_id: producerRunId,
            from_labeler_version: fromLabeler,
            raw_signal_source: rawSignalSource,
            chunk_count: r2Stats.chunkCount,
            r2_read_bytes: r2Stats.r2ReadBytes,
            reference_symbols: fullReferences.length,
          },
        ),
      }
    }

    const recomputeUniverse: StrategyCandidatePoolCandidate[] = fullReferences.map((ref) => {
      const symbol = clean(ref.symbol)
      const rawSignals = fallbackScoring.rawSignalsBySymbol.get(symbol)!
      const currentPrice = finiteOrNull((rawSignals as any).currentPrice ?? (rawSignals as any).current_price)
      return {
        symbol,
        name: ref.name ?? symbol,
        sector: ref.sector ?? undefined,
        industry: ref.sector ?? undefined,
        market_segment: ref.market_segment ?? 'listed_otc',
        score: fallbackScoring.scoreBySymbol.get(symbol) ?? finiteOrNull(ref.score_v2) ?? 0,
        score_components: fallbackScoring.scoreComponentsBySymbol.get(symbol) ?? ref.score_components ?? undefined,
        current_price: currentPrice,
        raw_signals: rawSignals as any,
      }
    })
    const tier2ReferenceDeltaRows: CompactReferenceDeltaRow[] = fullReferences.map((ref) => ({
      symbol: ref.symbol,
      strategy_selected: ref.strategy_selected,
      strategy_router_score: ref.strategy_router_score,
      strategy_challenger_route_score: ref.strategy_challenger_route_score,
    }))
    const recomputeOptions: Parameters<typeof buildLayer1StrategyBreadthPlan>[2] = {
      targetSize: recomputeUniverse.length,
      coarseMlQueueSize: recomputeUniverse.length,
      regime,
      evidenceMode: 'historical_replay',
      strategyWeights,
      productionStrategyWeights: strategyWeights,
    }
    for (const spec of recomputeSpecs) noEvidenceStrategyIds.add(spec.id)

    let l0Annotated: any[] | null = buildLayer1StrategyBreadthPlan(recomputeUniverse, recomputeSpecs, recomputeOptions).l0Annotated
    recomputeUniverse.length = 0
    const built = buildSelectionEvidenceV4({
      signalDate,
      producerRunId,
      candidates: l0Annotated,
      specs: recomputeSpecs,
      strategyRegistryChecksum: clean(matrixRun.strategy_registry_checksum),
    })
    l0Annotated = null
    const recomputedRefs: CompactRecomputedRef[] = built.references.map((ref) => ({
      symbol: ref.symbol,
      strategy_selected: ref.strategy_selected,
      strategy_router_score: ref.strategy_router_score,
      strategy_challenger_route_score: ref.strategy_challenger_route_score,
    }))
    return {
      ok: true,
      rawSignalSource,
      matrix: built.matrix,
      recomputedRefs,
      strategyCount: built.strategyCount,
      universeSymbolsWithRaw,
      noEvidenceStrategyIds,
      tier2ReferenceDeltaRows,
    }
  }

  const computed = await computeRelabelOutput()
  if (computed.ok === false) return computed.report

  const {
    rawSignalSource,
    strategyCount,
    universeSymbolsWithRaw,
    noEvidenceStrategyIds,
  } = computed

  // Source & plan are now released; load lightweight references and stream the old matrix.
  const references = computed.tier2ReferenceDeltaRows
    ?? await loadReferenceDeltaRows(learningDb, signalDate, producerRunId)
  if (!references.length || references.length !== num(matrixRun.reference_candidate_count)) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_matrix_coverage_mismatch:${signalDate}:refs=${references.length}/${matrixRun.reference_candidate_count}:cells=0/${matrixRun.expected_cell_count}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: fromLabeler,
        raw_signal_source: rawSignalSource,
        chunk_count: r2Stats.chunkCount,
        r2_read_bytes: r2Stats.r2ReadBytes,
        reference_symbols: references.length,
      },
    )
  }

  const referenceSymbols = references.map((row) => clean(row.symbol))
  const referenceSymbolSet = new Set(referenceSymbols)
  const missingRawSymbols = referenceSymbols.filter((symbol) => !universeSymbolsWithRaw.has(symbol))
  if (missingRawSymbols.length) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_missing_raw_signals:${signalDate}:count=${missingRawSymbols.length}:sample=${missingRawSymbols.slice(0, 10).join(',')}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: fromLabeler,
        raw_signal_source: rawSignalSource,
        chunk_count: r2Stats.chunkCount,
        r2_read_bytes: r2Stats.r2ReadBytes,
        reference_symbols: references.length,
      },
    )
  }

  const recomputedRefs = computed.recomputedRefs.length === referenceSymbolSet.size
    && computed.recomputedRefs.every((ref) => referenceSymbolSet.has(clean(ref.symbol)))
    ? computed.recomputedRefs
    : computed.recomputedRefs.filter((ref) => referenceSymbolSet.has(clean(ref.symbol)))
  const recomputedMatrix = recomputedRefs.length === computed.recomputedRefs.length
    ? computed.matrix
    : computed.matrix.filter((row) => referenceSymbolSet.has(clean(row.symbol)))
  computed.matrix = []
  computed.recomputedRefs = []

  const selectionDelta = computeSelectionDelta(references, recomputedRefs)
  const invariantStream = createNeutralRelabelInvariantStream(recomputedMatrix, {
    noEvidenceStrategyIds,
  })
  const originalMatrixCount = await streamMatrixRowsPaginated(
    learningDb,
    signalDate,
    producerRunId,
    (row) => invariantStream.pushOriginalRow(row),
  )
  if (originalMatrixCount !== num(matrixRun.expected_cell_count)) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_matrix_coverage_mismatch:${signalDate}:refs=${references.length}/${matrixRun.reference_candidate_count}:cells=${originalMatrixCount}/${matrixRun.expected_cell_count}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: fromLabeler,
        raw_signal_source: rawSignalSource,
        chunk_count: r2Stats.chunkCount,
        r2_read_bytes: r2Stats.r2ReadBytes,
        reference_symbols: references.length,
      },
    )
  }

  const invariantAudit = invariantStream.finalize()
  const s0193Cells = recomputedMatrix.filter((row) => row.strategy_id === STRATEGY_0193_ID)
  const estimatedWrites: NeutralRelabelEstimatedWrites = {
    matrix_rows: recomputedMatrix.length,
    reference_rows: references.length,
    decision_log_0193_rows: s0193Cells.length,
    run_header_rows: 1,
    total: recomputedMatrix.length + references.length + s0193Cells.length + 1,
  }

  if (!invariantAudit.ok) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_invariant_violation:${signalDate}:${invariantAudit.violations[0] ?? 'unknown'}`,
      {
        producer_run_id: producerRunId,
        raw_signal_source: rawSignalSource,
        from_labeler_version: fromLabeler,
        chunk_count: r2Stats.chunkCount,
        r2_read_bytes: r2Stats.r2ReadBytes,
        reference_symbols: references.length,
        recomputed_cells: recomputedMatrix.length,
        s0193_newly_evaluable: invariantAudit.s0193NewlyEvaluable,
        s0193_new_hits: invariantAudit.s0193NewHits,
        s0193_hit_changed_symbols: invariantAudit.s0193HitChangedSymbols.size,
        other_strategy_diffs: invariantAudit.otherStrategyDiffs,
        day_level_overlap_recomputed_strategies: invariantAudit.dayLevelOverlapRecomputedStrategies,
        day_level_position_weight_recomputed_strategies: invariantAudit.dayLevelPositionWeightRecomputedStrategies,
        estimated_write_rows: estimatedWrites,
        selection_delta: selectionDelta,
        invariant_violation_count: invariantAudit.violationCount,
        invariant_violation_counts_by_field: invariantAudit.violationCountsByField,
        invariant_violations: invariantAudit.violations,
      },
    )
  }

  const baseReport: NeutralRelabelDayReport = {
    signal_date: signalDate,
    producer_run_id: producerRunId,
    mode: 'relabel',
    dry_run: dryRun,
    status: 'ok',
    ok: true,
    aborted: false,
    abort_reason: null,
    raw_signal_source: rawSignalSource,
    from_labeler_version: fromLabeler,
    to_labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    chunk_count: r2Stats.chunkCount,
    r2_read_bytes: r2Stats.r2ReadBytes,
    reference_symbols: references.length,
    recomputed_cells: recomputedMatrix.length,
    s0193_newly_evaluable: invariantAudit.s0193NewlyEvaluable,
    s0193_new_hits: invariantAudit.s0193NewHits,
    s0193_hit_changed_symbols: invariantAudit.s0193HitChangedSymbols.size,
    other_strategy_diffs: invariantAudit.otherStrategyDiffs,
    day_level_overlap_recomputed_strategies: invariantAudit.dayLevelOverlapRecomputedStrategies,
    day_level_position_weight_recomputed_strategies: invariantAudit.dayLevelPositionWeightRecomputedStrategies,
    estimated_write_rows: estimatedWrites,
    selection_delta: selectionDelta,
    invariant_violation_count: 0,
    invariant_violation_counts_by_field: {},
    invariant_violations: [],
  }

  if (dryRun) return baseReport

  // Board #1036: Re-read live released floor & 5-trading-day safety margin right at write time
  // so a concurrent retention drain that advanced the floor during R2 streaming/recompute aborts
  // cleanly before mutating matrix, references, decision_log, or rebuild_runs_v5.
  const preWriteFloorGuard = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, signalDate)
  if (!preWriteFloorGuard.ok) {
    return abortedRelabelReport(signalDate, dryRun, preWriteFloorGuard.reason, {
      producer_run_id: producerRunId,
      raw_signal_source: rawSignalSource,
      from_labeler_version: fromLabeler,
      chunk_count: r2Stats.chunkCount,
      r2_read_bytes: r2Stats.r2ReadBytes,
      reference_symbols: references.length,
      recomputed_cells: recomputedMatrix.length,
      s0193_newly_evaluable: invariantAudit.s0193NewlyEvaluable,
      s0193_new_hits: invariantAudit.s0193NewHits,
      s0193_hit_changed_symbols: invariantAudit.s0193HitChangedSymbols.size,
      other_strategy_diffs: invariantAudit.otherStrategyDiffs,
      day_level_overlap_recomputed_strategies: invariantAudit.dayLevelOverlapRecomputedStrategies,
      day_level_position_weight_recomputed_strategies: invariantAudit.dayLevelPositionWeightRecomputedStrategies,
      estimated_write_rows: estimatedWrites,
      selection_delta: selectionDelta,
    })
  }

  // Apply mode: atomic replacement of matrix + reference labeler + run header (updated_at + summary_*).
  const replaced = await replaceSelectionEvidenceV4ForRelabel(learningDb, {
    signalDate,
    producerRunId,
    expectedCurrentLabelerVersion: fromLabeler,
    expectedReferenceSymbols: referenceSymbols,
    strategyCount,
    strategyRegistryChecksum: clean(matrixRun.strategy_registry_checksum),
    labelerVersion: STRATEGY_FORMAL_LABELER_VERSION,
    referenceContractVersion: clean(matrixRun.reference_contract_version) || SELECTION_REFERENCE_CONTRACT_VERSION,
    evidenceArtifactId: clean(matrixRun.evidence_artifact_id),
    challengerAffinityVersion: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    matrix: recomputedMatrix,
  })

  // Update 0193 strategy_decision_log cells with json_patch audit stamp.
  // CR S3: on idempotent retry (matrix already v4), preserve existing neutral_relabel
  // from_labeler/run_id on already-updated rows and never stamp from_labeler=v4 on remaining rows.
  const preserveExistingStamp = replaced.idempotentNoop || fromLabeler === STRATEGY_FORMAL_LABELER_VERSION ? 1 : 0
  const auditFromLabeler = fromLabeler === STRATEGY_FORMAL_LABELER_VERSION
    ? STRATEGY_FORMAL_LABELER_PRIOR_VERSION
    : fromLabeler
  const decisionStatements = s0193Cells.map((cell) => markRowImageStatement(learningDb.prepare(`
    UPDATE strategy_decision_log
       SET evaluable = ?,
           evaluability_status = ?,
           unavailable_reason = ?,
           evaluation_contract_version = 'strategy-evaluation-v2',
           matched = ?,
           match_score = ?,
           reason_code = ?,
           evidence_json = json_patch(
             CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END,
             json_object(
               'neutral_relabel',
               json_object(
                 'from_labeler', COALESCE(
                   CASE WHEN ? = 1
                     THEN NULLIF(json_extract(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, '$.neutral_relabel.from_labeler'), '')
                     ELSE NULL END,
                   ?
                 ),
                 'to_labeler', ?,
                 'run_id', COALESCE(
                   CASE WHEN ? = 1
                     THEN NULLIF(json_extract(CASE WHEN json_valid(evidence_json) THEN evidence_json ELSE '{}' END, '$.neutral_relabel.run_id'), '')
                     ELSE NULL END,
                   ?
                 )
               )
             )
           )
     WHERE date = ? AND symbol = ? AND strategy_id = ? AND strategy_version = ?
  `).bind(
    cell.evaluable,
    cell.evaluability_status,
    cell.unavailable_reason,
    cell.evaluable === 1 && cell.strategy_hit === 1 ? 1 : 0,
    decisionMatchScoreFromMatrix(cell),
    decisionReasonCodeFromMatrix(cell),
    preserveExistingStamp,
    auditFromLabeler,
    STRATEGY_FORMAL_LABELER_VERSION,
    preserveExistingStamp,
    runId,
    signalDate,
    cell.symbol,
    cell.strategy_id,
    cell.strategy_version,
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
  let decisionLogUpdated = 0
  for (let offset = 0; offset < decisionStatements.length; offset += D1_DECISION_UPDATE_BATCH_SIZE) {
    const results = await learningDb.batch(decisionStatements.slice(offset, offset + D1_DECISION_UPDATE_BATCH_SIZE))
    for (const res of results) decisionLogUpdated += Number((res as any)?.meta?.changes ?? 0)
  }

  const parity = await assertCanonicalStrategyDecisionGridParity(learningDb, {
    date: signalDate,
    canonicalProducerRunId: producerRunId,
  })
  const downstream = await markRebuildV5PendingAndRefreshStats(learningDb, signalDate, producerRunId)

  return {
    ...baseReport,
    persisted: {
      run_id: runId,
      matrix_rows: replaced.matrixRows,
      reference_rows: replaced.referenceRows,
      decision_log_0193_updated: decisionLogUpdated,
      payload_checksum: replaced.payloadChecksum,
      previous_updated_at: replaced.previousUpdatedAt,
      updated_at: replaced.updatedAt,
      idempotent_noop: replaced.idempotentNoop,
      rebuild_v5_marked_pending: downstream.rebuildV5MarkedPending,
      daily_stats_rows: downstream.dailyStatsRows,
      learning_head_rows: downstream.learningHeadRows,
      parity_mismatch_rows: parity.mismatchRows,
    },
  }
}

interface RestoreRecordSink {
  onHeader: (header: NeutralRelabelRestoreHeader) => void
  onMatrixRow: (row: StrategyLabelMatrixRowV4) => void
  onDecisionLogRow: (row: NeutralRelabelRestoreDecisionLogRow) => void
}

/**
 * Stream-parse a JSONL (or single-object JSON) restore backup from an R2 object
 * line-by-line via `obj.body` (`ReadableStream<Uint8Array>`) + streaming UTF-8
 * `TextDecoder`, never materializing a 25 MB string or `split('\n')` array.
 * Falls back cleanly to index-scanning `obj.text()` when test mocks omit `.body`.
 */
async function streamRestoreBackupFromR2Object(
  obj: any,
  sink: RestoreRecordSink,
): Promise<void> {
  const state: { sawAnyLine: boolean; mode: 'unknown' | 'jsonl' | 'json_multiline' } = {
    sawAnyLine: false,
    mode: 'unknown',
  }
  const multilineJsonParts: string[] = []

  const emitSinglePayloadObject = (parsed: any) => {
    if (!parsed || typeof parsed !== 'object' || !parsed.run_header || !Array.isArray(parsed.matrix_rows)) {
      throw new Error('neutral_restore_payload_run_header_missing')
    }
    sink.onHeader(parsed.run_header as NeutralRelabelRestoreHeader)
    for (const row of parsed.matrix_rows) sink.onMatrixRow(row)
    for (const row of parsed.decision_log_rows ?? []) sink.onDecisionLogRow(row)
  }

  const processLine = (rawLine: string) => {
    const cleanLine = rawLine.trim()
    if (!cleanLine) return
    state.sawAnyLine = true
    if (state.mode === 'json_multiline') {
      multilineJsonParts.push(rawLine)
      return
    }
    if (state.mode === 'unknown') {
      try {
        const rec = JSON.parse(cleanLine)
        if (rec && typeof rec === 'object' && rec.run_header && Array.isArray(rec.matrix_rows)) {
          state.mode = 'jsonl'
          emitSinglePayloadObject(rec)
          return
        }
        state.mode = 'jsonl'
        if (rec?.kind === 'run_header' && rec.data) sink.onHeader(rec.data)
        else if (rec?.kind === 'matrix_row' && rec.data) sink.onMatrixRow(rec.data)
        else if (rec?.kind === 'decision_log_row' && rec.data) sink.onDecisionLogRow(rec.data)
        return
      } catch (err) {
        if (cleanLine.startsWith('{')) {
          state.mode = 'json_multiline'
          multilineJsonParts.push(rawLine)
          return
        }
        throw err
      }
    }
    const rec = JSON.parse(cleanLine)
    if (rec?.kind === 'run_header' && rec.data) sink.onHeader(rec.data)
    else if (rec?.kind === 'matrix_row' && rec.data) sink.onMatrixRow(rec.data)
    else if (rec?.kind === 'decision_log_row' && rec.data) sink.onDecisionLogRow(rec.data)
  }

  const processTextIncrementally = (text: string) => {
    let start = 0
    const len = text.length
    while (start < len) {
      const nl = text.indexOf('\n', start)
      if (nl === -1) {
        processLine(text.slice(start))
        break
      }
      const end = nl > start && text.charCodeAt(nl - 1) === 13 ? nl - 1 : nl
      processLine(text.slice(start, end))
      start = nl + 1
    }
  }

  const body = obj?.body
  if (body && typeof body.getReader === 'function') {
    const reader = body.getReader() as ReadableStreamDefaultReader<Uint8Array>
    const decoder = new TextDecoder('utf-8')
    let remainder = ''
    try {
      for (;;) {
        const { done, value } = await reader.read()
        if (done) break
        if (!value || value.byteLength === 0) continue
        const decoded = decoder.decode(value, { stream: true })
        if (!decoded) continue
        let pos = 0
        let nl = decoded.indexOf('\n', pos)
        if (nl === -1) {
          remainder += decoded
          continue
        }
        const firstPart = decoded.slice(0, nl)
        const firstLine = remainder + (firstPart.endsWith('\r') ? firstPart.slice(0, -1) : firstPart)
        remainder = ''
        processLine(firstLine)
        pos = nl + 1
        while ((nl = decoded.indexOf('\n', pos)) !== -1) {
          const end = nl > pos && decoded.charCodeAt(nl - 1) === 13 ? nl - 1 : nl
          processLine(decoded.slice(pos, end))
          pos = nl + 1
        }
        if (pos < decoded.length) {
          remainder = decoded.slice(pos)
        }
      }
      const tail = decoder.decode()
      if (tail) remainder += tail
      if (remainder) {
        processLine(remainder.endsWith('\r') ? remainder.slice(0, -1) : remainder)
      }
    } finally {
      reader.releaseLock()
    }
  } else {
    const text = await obj.text()
    processTextIncrementally(text)
  }

  if (!state.sawAnyLine) throw new Error('neutral_restore_payload_empty')
  if (state.mode === 'json_multiline') {
    emitSinglePayloadObject(JSON.parse(multilineJsonParts.join('\n')))
  }
}

export async function runStrategyNeutralRestoreForDate(
  env: Pick<Bindings, 'DB' | 'LEARNING_DB' | 'OPS_DB' | 'ARTIFACTS'>,
  options: {
    signalDate: string
    dryRun?: boolean
    runId?: string
    restorePayload?: NeutralRelabelRestorePayload | null
    restoreR2Key?: string | null
  },
): Promise<NeutralRestoreDayReport> {
  const signalDate = clean(options.signalDate)
  const dryRun = options.dryRun !== false
  const runId = clean(options.runId) || `strategy-neutral-restore-${signalDate}-${Date.now().toString(36)}`
  if (!isValidIsoDate(signalDate)) {
    return abortedRestoreReport(signalDate, dryRun, `neutral_restore_invalid_signal_date:${signalDate}`)
  }

  const learningDb = databaseForDataDomain(env as Bindings, 'learning')
  const opsDb = databaseForDataDomain(env as Bindings, 'ops')
  const entryRestoreFloorGuard = await checkNeutralRestoreReleasedFloorGuard(learningDb, signalDate)
  if (!entryRestoreFloorGuard.ok) {
    return abortedRestoreReport(signalDate, dryRun, entryRestoreFloorGuard.reason)
  }

  const directPayload = options.restorePayload ?? null
  const restoreR2Key = clean(options.restoreR2Key)
  if (!directPayload && !restoreR2Key) {
    return abortedRestoreReport(signalDate, dryRun, `neutral_restore_payload_required:${signalDate}`)
  }
  if (
    directPayload
    && (!directPayload.run_header || !Array.isArray(directPayload.matrix_rows) || !Array.isArray(directPayload.decision_log_rows))
  ) {
    return abortedRestoreReport(signalDate, dryRun, `neutral_restore_payload_required:${signalDate}`)
  }

  let r2Obj: any = null
  if (!directPayload) {
    r2Obj = await (env.ARTIFACTS as any)?.get(restoreR2Key)
    if (!r2Obj) {
      return abortedRestoreReport(signalDate, dryRun, `neutral_restore_r2_backup_missing:${restoreR2Key}`)
    }
  }

  const producerRunId = await loadCanonicalProducerRunId(opsDb, signalDate)
  if (!producerRunId) {
    return abortedRestoreReport(signalDate, dryRun, `neutral_restore_canonical_run_missing:${signalDate}`)
  }
  const currentRun = await loadReadyMatrixRunHeader(learningDb, signalDate, producerRunId)
  if (!currentRun || currentRun.status !== 'ready') {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_current_run_not_ready:${signalDate}:${producerRunId}`,
      { producer_run_id: producerRunId },
    )
  }

  const [referenceSymbols, currentSummary] = await Promise.all([
    loadReferenceSymbolsOnly(learningDb, signalDate, producerRunId),
    loadCurrentMatrixSummaryForRestore(learningDb, signalDate, producerRunId),
  ])

  let header: NeutralRelabelRestoreHeader | null = null
  let matrixRowCount = 0
  let firstInvalidMatrixRowKey: string | null = null
  let firstChallengerVersion: string | null = null
  const matrixLabelerVersions = new Set<string>()
  const seenRestoreKeysBySymbol = new Map<string, Set<string>>()
  const expectedS0193DecisionKeys = new Set<string>()
  let s0193EvaluableToRevert = 0
  let s0193HitsToRevert = 0
  const restoreMatrix: StrategyLabelMatrixRowV4[] = []
  const decisionLogRows: NeutralRelabelRestoreDecisionLogRow[] = []
  const currentRegistryChecksum = clean(currentRun.strategy_registry_checksum)

  const handleMatrixRow = (rawRow: any) => {
    const row = normalizeMatrixRow(rawRow)
    matrixRowCount += 1
    if (!firstChallengerVersion && row.challenger_affinity_version) {
      firstChallengerVersion = row.challenger_affinity_version
    }
    matrixLabelerVersions.add(row.labeler_version)

    const sym = row.symbol
    const stratKey = currentSummary.strategyKeyIntern.get(`${row.strategy_id}|${row.strategy_version}`)
    const inCurrent = Boolean(stratKey && currentSummary.keysBySymbol.get(sym)?.has(stratKey))
    let symSeen = seenRestoreKeysBySymbol.get(sym)
    if (!symSeen) {
      symSeen = new Set<string>()
      seenRestoreKeysBySymbol.set(sym, symSeen)
    }
    const seenKey = stratKey ?? `${row.strategy_id}|${row.strategy_version}`
    if (
      row.signal_date !== signalDate
      || row.producer_run_id !== producerRunId
      || row.strategy_registry_checksum !== currentRegistryChecksum
      || !inCurrent
      || symSeen.has(seenKey)
    ) {
      if (!firstInvalidMatrixRowKey) firstInvalidMatrixRowKey = cellKey(row)
      return
    }
    symSeen.add(seenKey)

    if (row.strategy_id === STRATEGY_0193_ID) {
      const fullKey = `${sym}|${seenKey}`
      expectedS0193DecisionKeys.add(fullKey)
      const curr = currentSummary.s0193StateByKey.get(fullKey)
      if (curr) {
        if (curr.evaluable !== row.evaluable) s0193EvaluableToRevert += 1
        if (curr.strategy_hit !== row.strategy_hit) s0193HitsToRevert += 1
      }
    }

    if (!dryRun) {
      restoreMatrix.push(row)
    }
  }

  const handleDecisionLogRow = (row: NeutralRelabelRestoreDecisionLogRow) => {
    if (dryRun) {
      // In dryRun, keep only lightweight key fields for validation (drop evidence_json).
      decisionLogRows.push({
        date: row.date,
        symbol: row.symbol,
        strategy_id: row.strategy_id,
        strategy_version: row.strategy_version,
        evaluable: 0,
        evaluability_status: '',
        unavailable_reason: null,
        matched: 0,
        match_score: null,
        reason_code: '',
        evidence_json: '',
      })
    } else {
      decisionLogRows.push(row)
    }
  }

  if (directPayload) {
    header = directPayload.run_header
    for (const row of directPayload.matrix_rows) handleMatrixRow(row)
    for (const row of directPayload.decision_log_rows) handleDecisionLogRow(row)
  } else {
    try {
      await streamRestoreBackupFromR2Object(r2Obj, {
        onHeader: (h) => { header = h },
        onMatrixRow: handleMatrixRow,
        onDecisionLogRow: handleDecisionLogRow,
      })
      if (!header) throw new Error('neutral_restore_payload_run_header_missing')
    } catch (error) {
      return abortedRestoreReport(
        signalDate,
        dryRun,
        `neutral_restore_r2_backup_invalid:${error instanceof Error ? error.message : String(error)}`,
      )
    }
    r2Obj = null
  }

  currentSummary.keysBySymbol.clear()
  currentSummary.s0193StateByKey.clear()
  seenRestoreKeysBySymbol.clear()

  if (!header) {
    return abortedRestoreReport(signalDate, dryRun, `neutral_restore_payload_required:${signalDate}`)
  }

  const targetLabeler = clean(header.labeler_version)
  const targetContract = clean(header.reference_contract_version) || SELECTION_REFERENCE_CONTRACT_VERSION
  if (
    clean(header.signal_date) !== signalDate
    || clean(header.producer_run_id) !== producerRunId
    || clean(header.strategy_registry_checksum) !== currentRegistryChecksum
    || targetContract !== clean(currentRun.reference_contract_version)
    || clean(header.evidence_artifact_id) !== clean(currentRun.evidence_artifact_id)
    || num(header.reference_candidate_count) !== num(currentRun.reference_candidate_count)
    || num(header.strategy_count) !== num(currentRun.strategy_count)
    || num(header.expected_cell_count) !== num(currentRun.expected_cell_count)
  ) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_header_identity_mismatch:${signalDate}:${producerRunId}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: clean(currentRun.labeler_version),
        to_labeler_version: targetLabeler || null,
      },
    )
  }
  if (
    !STRATEGY_FORMAL_LABELER_VERSIONS.some((version) => version === targetLabeler)
    || !isStrategyFormalMatureEvidencePair(targetContract, targetLabeler)
  ) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_target_labeler_unsupported:${signalDate}:${targetLabeler || 'missing'}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: clean(currentRun.labeler_version),
        to_labeler_version: targetLabeler || null,
      },
    )
  }

  if (matrixRowCount !== num(currentRun.expected_cell_count)) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_matrix_count_mismatch:${matrixRowCount}/${currentRun.expected_cell_count}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: clean(currentRun.labeler_version),
        to_labeler_version: targetLabeler,
      },
    )
  }
  const hasLabelerMismatch = matrixLabelerVersions.size !== 1 || !matrixLabelerVersions.has(targetLabeler)
  if (firstInvalidMatrixRowKey || hasLabelerMismatch) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_matrix_row_invalid:${firstInvalidMatrixRowKey ?? `labeler_mismatch:${[...matrixLabelerVersions].join(',')}`}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: clean(currentRun.labeler_version),
        to_labeler_version: targetLabeler,
      },
    )
  }

  const seenDecisionKeys = new Set<string>()
  for (const row of decisionLogRows) {
    const key = `${clean(row.symbol)}|${clean(row.strategy_id)}|${clean(row.strategy_version)}`
    if (
      clean(row.date) !== signalDate
      || clean(row.strategy_id) !== STRATEGY_0193_ID
      || !expectedS0193DecisionKeys.has(key)
      || seenDecisionKeys.has(key)
    ) {
      return abortedRestoreReport(
        signalDate,
        dryRun,
        `neutral_restore_decision_row_invalid:${key}`,
        {
          producer_run_id: producerRunId,
          from_labeler_version: clean(currentRun.labeler_version),
          to_labeler_version: targetLabeler,
        },
      )
    }
    seenDecisionKeys.add(key)
  }
  if (seenDecisionKeys.size !== expectedS0193DecisionKeys.size) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_decision_count_mismatch:${seenDecisionKeys.size}/${expectedS0193DecisionKeys.size}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: clean(currentRun.labeler_version),
        to_labeler_version: targetLabeler,
      },
    )
  }

  const baseReport: NeutralRestoreDayReport = {
    signal_date: signalDate,
    producer_run_id: producerRunId,
    mode: 'restore',
    dry_run: dryRun,
    ok: true,
    aborted: false,
    abort_reason: null,
    from_labeler_version: clean(currentRun.labeler_version),
    to_labeler_version: targetLabeler,
    matrix_cells_to_restore: matrixRowCount,
    s0193_evaluable_to_revert: s0193EvaluableToRevert,
    s0193_hits_to_revert: s0193HitsToRevert,
    decision_log_rows_to_restore: decisionLogRows.length,
  }
  if (dryRun) return baseReport

  // Board #1036: Re-read live released floor right before mutating D1 in restore mode.
  const preWriteRestoreFloorGuard = await checkNeutralRestoreReleasedFloorGuard(learningDb, signalDate)
  if (!preWriteRestoreFloorGuard.ok) {
    return abortedRestoreReport(signalDate, dryRun, preWriteRestoreFloorGuard.reason, {
      producer_run_id: producerRunId,
      from_labeler_version: clean(currentRun.labeler_version),
      to_labeler_version: targetLabeler,
      matrix_cells_to_restore: matrixRowCount,
      s0193_evaluable_to_revert: s0193EvaluableToRevert,
      s0193_hits_to_revert: s0193HitsToRevert,
      decision_log_rows_to_restore: decisionLogRows.length,
    })
  }

  const challengerVersion = firstChallengerVersion ?? STRATEGY_AFFINITY_CHALLENGER_VERSION
  const replaced = await replaceSelectionEvidenceV4ForRelabel(learningDb, {
    signalDate,
    producerRunId,
    expectedCurrentLabelerVersion: clean(currentRun.labeler_version),
    expectedReferenceSymbols: referenceSymbols,
    strategyCount: num(currentRun.strategy_count),
    strategyRegistryChecksum: currentRegistryChecksum,
    labelerVersion: targetLabeler,
    referenceContractVersion: targetContract,
    evidenceArtifactId: clean(currentRun.evidence_artifact_id),
    challengerAffinityVersion: challengerVersion,
    matrix: restoreMatrix,
  })
  restoreMatrix.length = 0

  const restoreStatements = decisionLogRows.map((row) => learningDb.prepare(`
    UPDATE strategy_decision_log
       SET evaluable = ?,
           evaluability_status = ?,
           unavailable_reason = ?,
           evaluation_contract_version = ?,
           matched = ?,
           match_score = ?,
           reason_code = ?,
           evidence_json = ?
     WHERE date = ? AND symbol = ? AND strategy_id = ? AND strategy_version = ?
  `).bind(
    num(row.evaluable) > 0 ? 1 : 0,
    clean(row.evaluability_status),
    clean(row.unavailable_reason) || null,
    clean(row.evaluation_contract_version) || 'strategy-evaluation-v2',
    num(row.matched) > 0 ? 1 : 0,
    row.match_score == null ? null : finiteOrNull(row.match_score),
    clean(row.reason_code),
    typeof row.evidence_json === 'string' ? row.evidence_json : JSON.stringify(row.evidence_json ?? {}),
    signalDate,
    clean(row.symbol),
    STRATEGY_0193_ID,
    clean(row.strategy_version),
  ))
  let restoredDecisionRows = 0
  for (let offset = 0; offset < restoreStatements.length; offset += D1_DECISION_UPDATE_BATCH_SIZE) {
    const results = await learningDb.batch(restoreStatements.slice(offset, offset + D1_DECISION_UPDATE_BATCH_SIZE))
    for (const res of results) restoredDecisionRows += Number((res as any)?.meta?.changes ?? 0)
  }

  const parity = await assertCanonicalStrategyDecisionGridParity(learningDb, {
    date: signalDate,
    canonicalProducerRunId: producerRunId,
  })
  const downstream = await markRebuildV5PendingAndRefreshStats(learningDb, signalDate, producerRunId)

  return {
    ...baseReport,
    persisted: {
      run_id: runId,
      matrix_rows: replaced.matrixRows,
      reference_rows: replaced.referenceRows,
      decision_log_0193_restored: restoredDecisionRows,
      payload_checksum: replaced.payloadChecksum,
      previous_updated_at: replaced.previousUpdatedAt,
      updated_at: replaced.updatedAt,
      idempotent_noop: replaced.idempotentNoop,
      rebuild_v5_marked_pending: downstream.rebuildV5MarkedPending,
      daily_stats_rows: downstream.dailyStatsRows,
      learning_head_rows: downstream.learningHeadRows,
      parity_mismatch_rows: parity.mismatchRows,
    },
  }
}


// ── Card #954 (P1 learning Batch 3): PG-native SQL & locks (additive; D1 unchanged) ──
//
// CRITICAL Cross-Batch Lock Alignment (PR #930 / `954-b2` `worker/src/lib/strategyLearning.ts`):
//   `learning:strategy_decision_grid_repair:<signal_date>`: shared 64-bit advisory lock across
//   ALL per-date writers to `learning.strategy_decision_log` and `learning.strategy_evidence_rebuild_runs_v5`:
//     - worker/src/lib/strategyLearning.ts (954-b2): STRATEGY_DECISION_LOG_UPSERT_PG_SQL,
//       strategyDecisionGridRepairUpsertPgSql, STRATEGY_V5_REBUILD_UPDATE_DECISION_LOG_PG_SQL
//     - worker/src/lib/strategyNeutralRelabel.ts (954-b3): STRATEGY_NEUTRAL_RELABEL_UPDATE_DECISION_LOG_PG_SQL,
//       STRATEGY_NEUTRAL_RELABEL_RESTORE_DECISION_LOG_PG_SQL, STRATEGY_NEUTRAL_RELABEL_MARK_REBUILD_PENDING_PG_SQL
//     - worker/src/lib/legacyStrategyEvidenceMigration.ts (954-b6)
//     - worker/src/lib/retentionExactRows.ts (957-b2) / worker/src/lib/auditJsonArchive.ts (955-b3)
//
// Transaction lock sequence (READ COMMITTED):
//   1. STRATEGY_NEUTRAL_RELABEL_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. STRATEGY_NEUTRAL_RELABEL_LOCK_GRID_REPAIR_PG_SQL (`learning:strategy_decision_grid_repair:<signal_date>`)
//   3. Standalone row-locks (`ORDER BY ... FOR UPDATE`):
//      - STRATEGY_NEUTRAL_RELABEL_ROW_LOCK_DECISION_LOG_PG_SQL before decision_log UPDATE
//      - STRATEGY_NEUTRAL_RELABEL_ROW_LOCK_REBUILD_RUN_PG_SQL before rebuild_runs_v5 UPDATE
//   4. Uses `sv_compat.json_patch_jsonb` (RFC 7396 recursive merge from
//      `scripts/cloudsql/pg_migrations/sv_compat/0002_add_sqlite_json_patch.sql`) with
//      single-pass JSONB parsing of `evidence_json` (Rule #7 + Rule #8 / Card #979).

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const STRATEGY_NEUTRAL_RELABEL_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const STRATEGY_NEUTRAL_RELABEL_LOCK_GRID_REPAIR_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))"

export const STRATEGY_NEUTRAL_RELABEL_ROW_LOCK_DECISION_LOG_PG_SQL = `
SELECT decision_id
  FROM learning.strategy_decision_log
 WHERE date = $1
   AND symbol = $2
   AND strategy_id = $3
   AND strategy_version = $4
 ORDER BY decision_id ASC
   FOR UPDATE
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_ROW_LOCK_REBUILD_RUN_PG_SQL = `
SELECT signal_date
  FROM learning.strategy_evidence_rebuild_runs_v5
 WHERE signal_date = $1
 ORDER BY signal_date ASC
   FOR UPDATE
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_CANONICAL_PRODUCER_PG_SQL = `
SELECT run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key = $1
 ORDER BY logical_run_key ASC
 LIMIT 1
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_READY_RUN_HEADER_PG_SQL = `
SELECT producer_run_id, signal_date, status, reference_candidate_count,
       strategy_count, expected_cell_count, persisted_cell_count,
       strategy_registry_checksum, labeler_version, reference_contract_version,
       evidence_artifact_id, payload_checksum, promotion_attempt_id,
       created_at, updated_at
  FROM learning.strategy_label_matrix_runs_v4
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND status = 'ready'
 ORDER BY sv_compat.sqlite_datetime(updated_at) DESC NULLS LAST, producer_run_id ASC
 LIMIT 1
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_REFERENCE_DELTA_PAGE_PG_SQL = `
SELECT symbol, strategy_selected, strategy_router_score, strategy_challenger_route_score
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND hard_gate_passed = 1
   AND symbol > $3
 ORDER BY symbol ASC
 LIMIT 500
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_REFERENCE_SYMBOLS_PAGE_PG_SQL = `
SELECT symbol
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND hard_gate_passed = 1
   AND symbol > $3
 ORDER BY symbol ASC
 LIMIT 500
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_DISTINCT_STRATEGIES_PG_SQL = `
SELECT DISTINCT strategy_id, strategy_version, strategy_status
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1
   AND producer_run_id = $2
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_REFERENCE_ROWS_PAGE_PG_SQL = `
SELECT signal_date, symbol, producer_run_id, stock_id, name, market_segment, sector,
       strategy_selected, selection_stage, rejection_reason, score_v2, score_components,
       feature_available, feature_rejection_reason,
       strategy_labeler_version, strategy_affinity_version,
       strategy_router_version, strategy_router_score,
       strategy_challenger_affinity_version,
       strategy_challenger_route_version, strategy_challenger_route_score,
       strategy_registry_checksum, feature_contract_version, evidence_artifact_id
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND hard_gate_passed = 1
   AND symbol > $3
 ORDER BY symbol ASC
 LIMIT 500
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_STREAM_MATRIX_PAGE_PG_SQL = `
SELECT signal_date, symbol, producer_run_id, strategy_id, strategy_version,
       strategy_status, alpha_bucket, family_id, production_owner,
       strategy_hit, pre_regime_setup_hit, regime_eligible, formal_veto_reason,
       counterfactual_affinity, counterfactual_production_effect,
       weak_label, affinity, affinity_version, match_strength,
       threshold_margin, affinity_evidence_count, position_weight,
       challenger_affinity, challenger_affinity_version, challenger_position_weight,
       overlap, evaluable, evaluability_status, unavailable_reason,
       labeler_version, strategy_registry_checksum
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND (symbol, strategy_id, strategy_version) > ($3, $4, $5)
 ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
 LIMIT $6
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_RESTORE_MATRIX_SUMMARY_PAGE_PG_SQL = `
SELECT symbol, strategy_id, strategy_version, evaluable, strategy_hit
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND (symbol, strategy_id, strategy_version) > ($3, $4, $5)
 ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
 LIMIT $6
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_CANONICAL_SCREENER_ARTIFACT_PG_SQL = `
SELECT a.artifact_id, a.r2_key, a.checksum, a.created_at, a.schema_version,
       a.producer_run_id, a.business_date, p.canonical_at
  FROM ops.pipeline_runs p
  JOIN ops.run_artifacts a
    ON a.producer_run_id = p.run_id
   AND a.business_date = p.business_date
 WHERE p.run_id = $1
   AND p.business_date = $2
   AND p.domain = 'screener'
   AND p.canonical_at IS NOT NULL
   AND p.status IN ('canonical', 'superseded')
   AND a.domain = 'screener_funnel'
   AND a.status = 'ready'
   AND a.checksum_verified_at IS NOT NULL
   AND a.payload_deleted_at IS NULL
 ORDER BY CASE WHEN a.artifact_id = p.artifact_id THEN 0 ELSE 1 END,
          a.created_at DESC,
          a.legacy_rowid ASC
 LIMIT 1
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_SPECS_READONLY_PG_SQL = `
SELECT strategy_id, version, name, status, owner, alpha_bucket,
       family_id, variant_id, owner_type, promotion_status,
       supported_regimes_json, thesis, thresholds_json, candidate_policy_json,
       risk_notes_json, source_refs_json, created_by, created_at, updated_at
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

export const STRATEGY_NEUTRAL_RELABEL_MARK_REBUILD_PENDING_PG_SQL = `
UPDATE learning.strategy_evidence_rebuild_runs_v5
   SET status = 'pending',
       blocker_reason = NULL,
       updated_at = ${PG_NOW_UTC_EXPR}
 WHERE signal_date = $1
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_UPDATE_DECISION_LOG_PG_SQL = `
UPDATE learning.strategy_decision_log AS d
   SET evaluable = $1,
       evaluability_status = $2,
       unavailable_reason = $3,
       evaluation_contract_version = 'strategy-evaluation-v2',
       matched = $4,
       match_score = $5,
       reason_code = $6,
       evidence_json = sv_compat.json_patch_jsonb(
         src.ev_json,
         jsonb_build_object(
           'neutral_relabel',
           jsonb_build_object(
             'from_labeler', COALESCE(
               CASE WHEN $7::integer = 1
                 THEN NULLIF(src.ev_json #>> '{neutral_relabel,from_labeler}', '')
                 ELSE NULL END,
               $8::text
             ),
             'to_labeler', $9::text,
             'run_id', COALESCE(
               CASE WHEN $10::integer = 1
                 THEN NULLIF(src.ev_json #>> '{neutral_relabel,run_id}', '')
                 ELSE NULL END,
               $11::text
             )
           )
         )
       )::text
  FROM (
    SELECT decision_id,
           CASE WHEN sv_compat.json_valid(evidence_json)
                THEN evidence_json::jsonb
                ELSE '{}'::jsonb END AS ev_json
      FROM learning.strategy_decision_log
     WHERE date = $12
       AND symbol = $13
       AND strategy_id = $14
       AND strategy_version = $15
  ) AS src
 WHERE d.decision_id = src.decision_id
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_RESTORE_DECISION_LOG_PG_SQL = `
UPDATE learning.strategy_decision_log
   SET evaluable = $1,
       evaluability_status = $2,
       unavailable_reason = $3,
       evaluation_contract_version = $4,
       matched = $5,
       match_score = $6,
       reason_code = $7,
       evidence_json = $8
 WHERE date = $9
   AND symbol = $10
   AND strategy_id = $11
   AND strategy_version = $12
`.trim()

export const STRATEGY_NEUTRAL_RELABEL_FLOOR_BUFFER_TRADING_DAYS_PG_SQL = `
SELECT COUNT(*) AS trading_days
  FROM market.market_trading_sessions
 WHERE session_date >= $1
   AND session_date < $2
`.trim()
