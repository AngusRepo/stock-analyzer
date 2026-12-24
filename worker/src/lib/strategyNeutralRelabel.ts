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
import { readAtomicSourcePayload } from './atomicStrategySource'
import type { AtomicStrategySource } from './atomicStrategyShadow'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sha256Text } from './datasetSnapshots'
import { markRowImageStatement } from './learningMirrorRecorder'
import {
  DECISION_LOG_FLOOR_DATASET,
  decisionLogDateReleased,
  loadReleasedDateFloor,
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
export const NEUTRAL_RELABEL_MAX_DATES_PER_REQUEST = 5
export const NEUTRAL_RELABEL_MAX_NIGHTLY_DATES = 7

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
  if (
    (reason.startsWith('neutral_relabel_r2_source_read_failed:') || reason.startsWith('neutral_relabel_funnel_read_failed:'))
    && /checksum_mismatch|missing|invalid|mismatch/.test(reason)
  ) {
    return true
  }
  return false
}

const D1_MATRIX_PAGE_SIZE = 4000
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

/**
 * Pure invariant checker (SPEC §2 PR-B #2.4, CR r4 F1/F2):
 * 1. Non-0193 strategies: evaluable, evaluability_status, unavailable_reason, and
 *    strategy_hit MUST match original matrix cell-by-cell (0 changes).
 * 2. Strategy 0193: ONLY cells whose previous unavailable_reason contains
 *    non_discriminative_feature_ref:us_sentiment_score:neutral_market_signal may
 *    flip evaluable 0 -> 1. Never 1 -> 0, and already-evaluable hits cannot flip.
 * 3. Other fields (affinity, challenger_affinity, etc.) may ONLY change on symbols
 *    where 0193 hit changed — with two narrow day-level recomputation accountings
 *    strictly gated on `s0193HitChangedSymbols.size > 0`:
 *    (a) uniform strategy-level `overlap` recomputation on 'no_evidence' strategies;
 *    (b) day-level crowding/diversification recomputation of `position_weight` and
 *        `challenger_position_weight` (Wei 2026-12-15 AQ; multiStrategyPleRouter.ts:800-958,1192-1214).
 *    When `s0193HitChangedSymbols.size === 0`, both remain 100% strict (0 changes allowed).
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

  const rawWeight = (value: unknown): number => (value == null || value === '' ? 0 : Number(value))
  const origByKey = new Map<string, StrategyLabelMatrixRowV4>()
  const origRawByKey = new Map<string, StrategyLabelMatrixRowV4>()
  for (const row of originalMatrix) {
    const key = cellKey(row)
    origRawByKey.set(key, row)
    origByKey.set(key, normalizeMatrixRow(row))
  }
  const nextByKey = new Map<string, StrategyLabelMatrixRowV4>()
  const nextRawByKey = new Map<string, StrategyLabelMatrixRowV4>()
  for (const row of recomputedMatrix) {
    const key = cellKey(row)
    nextRawByKey.set(key, row)
    nextByKey.set(key, normalizeMatrixRow(row))
  }

  if (origByKey.size !== nextByKey.size) {
    pushViolation(`grid_size_mismatch:orig=${origByKey.size}:next=${nextByKey.size}`)
  }

  const s0193HitChangedSymbols = new Set<string>()
  const nextOverlapValuesByStrategy = new Map<string, Set<number>>()
  let s0193NewlyEvaluable = 0
  let s0193NewHits = 0
  let otherStrategyDiffs = 0

  for (const [key, orig] of origByKey.entries()) {
    const next = nextByKey.get(key)
    if (!next) {
      pushViolation(`missing_recomputed_cell:${key}`)
      continue
    }
    const overlapSet = nextOverlapValuesByStrategy.get(next.strategy_id) ?? new Set<number>()
    overlapSet.add(Number(next.overlap.toFixed(6)))
    nextOverlapValuesByStrategy.set(next.strategy_id, overlapSet)

    if (orig.strategy_id === STRATEGY_0193_ID) {
      if (orig.evaluable === 1 && next.evaluable === 0) {
        pushViolation(`s0193_evaluable_regressed:${orig.symbol}`)
      } else if (orig.evaluable === 0 && next.evaluable === 1) {
        const prevReason = clean(orig.unavailable_reason)
        if (!prevReason.includes(NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)) {
          pushViolation(`s0193_non_neutral_evaluable_flip:${orig.symbol}:prev_reason=${prevReason || 'none'}`)
        }
        // CR F1: regime-eligibility & formal-veto invariants on every 0193 neutral-flipped cell.
        if (orig.regime_eligible !== next.regime_eligible) {
          pushViolation(
            `s0193_regime_eligible_changed:${orig.symbol}:${orig.regime_eligible}->${next.regime_eligible}`,
          )
        }
        const expectedHit = next.pre_regime_setup_hit === 1 && next.regime_eligible === 1 ? 1 : 0
        if (next.strategy_hit !== expectedHit) {
          pushViolation(
            `s0193_strategy_hit_regime_inconsistent:${orig.symbol}:hit=${next.strategy_hit}:pre=${next.pre_regime_setup_hit}:regime=${next.regime_eligible}`,
          )
        }
        const expectVeto = next.pre_regime_setup_hit === 1 && next.regime_eligible === 0
        const vetoReason = clean(next.formal_veto_reason) || null
        if (expectVeto) {
          if (!vetoReason || !vetoReason.startsWith('unsupported_regime:')) {
            pushViolation(
              `s0193_formal_veto_reason_invalid:${orig.symbol}:reason=${vetoReason ?? 'null'}`,
            )
          }
        } else if (vetoReason !== null) {
          pushViolation(
            `s0193_unexpected_formal_veto_reason:${orig.symbol}:reason=${vetoReason}`,
          )
        }
        // CR S12: lock flipped cell state (unavailable_reason must clear; no-setup cells stay 0).
        if (clean(next.unavailable_reason)) {
          pushViolation(
            `s0193_evaluable_unavailable_reason_non_null:${orig.symbol}:reason=${clean(next.unavailable_reason)}`,
          )
        }
        if (next.pre_regime_setup_hit === 0) {
          if (!sameNumber(next.counterfactual_affinity, 0)) {
            pushViolation(
              `s0193_no_setup_counterfactual_affinity_non_zero:${orig.symbol}:${next.counterfactual_affinity}`,
            )
          }
          if (!sameNumber(next.match_strength, 0)) {
            pushViolation(
              `s0193_no_setup_match_strength_non_zero:${orig.symbol}:${next.match_strength}`,
            )
          }
        }
        s0193NewlyEvaluable += 1
      } else if (orig.evaluable === 1 && next.evaluable === 1 && orig.strategy_hit !== next.strategy_hit) {
        pushViolation(`s0193_already_evaluable_hit_changed:${orig.symbol}:${orig.strategy_hit}->${next.strategy_hit}`)
      }
      if (orig.strategy_hit !== next.strategy_hit) {
        s0193HitChangedSymbols.add(orig.symbol)
        if (orig.strategy_hit === 0 && next.strategy_hit === 1) s0193NewHits += 1
      }
    } else {
      const evaluableChanged = orig.evaluable !== next.evaluable
        || orig.evaluability_status !== next.evaluability_status
        || !sameNullableText(orig.unavailable_reason, next.unavailable_reason)
      const hitChanged = orig.strategy_hit !== next.strategy_hit
      if (evaluableChanged || hitChanged) {
        otherStrategyDiffs += 1
        pushViolation(
          `other_strategy_evaluable_or_hit_changed:${orig.symbol}:${orig.strategy_id}`
          + `:eval=${orig.evaluable}->${next.evaluable}:hit=${orig.strategy_hit}->${next.strategy_hit}`,
        )
      }
    }
  }

  for (const key of nextByKey.keys()) {
    if (!origByKey.has(key)) {
      pushViolation(`unexpected_recomputed_cell:${key}`)
    }
  }

  const noEvidenceStrategyIds = options.noEvidenceStrategyIds ?? new Set<string>()
  const dayLevelOverlapStrategies = new Set<string>()
  const dayLevelPositionWeightStrategies = new Set<string>()
  const symbolWeightSums = new Map<string, {
    origPos: number
    nextPos: number
    activePosCount: number
    posChanged: boolean
    origCh: number
    nextCh: number
    activeChCount: number
    chChanged: boolean
  }>()

  // Invariant 3: on symbols where 0193 hit did NOT change, other fields must not change.
  for (const [key, orig] of origByKey.entries()) {
    const next = nextByKey.get(key)
    if (!next) continue
    if (s0193HitChangedSymbols.has(orig.symbol)) continue

    const rawOrig = origRawByKey.get(key) ?? orig
    const rawNext = nextRawByKey.get(key) ?? next
    const origPosRaw = rawWeight(rawOrig.position_weight)
    const nextPosRaw = rawWeight(rawNext.position_weight)
    const origChRaw = rawWeight(rawOrig.challenger_position_weight)
    const nextChRaw = rawWeight(rawNext.challenger_position_weight)

    let symSums = symbolWeightSums.get(orig.symbol)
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
      symbolWeightSums.set(orig.symbol, symSums)
    }
    symSums.origPos += origPosRaw
    symSums.nextPos += nextPosRaw
    if (origPosRaw > 0 || nextPosRaw > 0) symSums.activePosCount += 1
    symSums.origCh += origChRaw
    symSums.nextCh += nextChRaw
    if (origChRaw > 0 || nextChRaw > 0) symSums.activeChCount += 1

    const isS0193NeutralNoHitFlip = orig.strategy_id === STRATEGY_0193_ID
      && orig.evaluable === 0
      && clean(orig.unavailable_reason).includes(NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
      && next.evaluable === 1
      && orig.strategy_hit === 0
      && next.strategy_hit === 0
    const origNeutralStrippedReason = orig.strategy_id === STRATEGY_0193_ID
      && orig.evaluable === 0
      && next.evaluable === 0
      && orig.evaluability_status === next.evaluability_status
      && clean(orig.unavailable_reason).includes(NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
      ? clean(orig.unavailable_reason)
          .split('|')
          .map((part) => part.trim())
          .filter((part) => part && part !== NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
          .join('|') || null
      : null
    const isS0193NeutralReasonStrippedOnly = origNeutralStrippedReason != null
      && sameNullableText(origNeutralStrippedReason, next.unavailable_reason)

    const strictFields: Array<[string, boolean]> = [
      ['strategy_status', orig.strategy_status === next.strategy_status],
      ['alpha_bucket', orig.alpha_bucket === next.alpha_bucket],
      ['family_id', orig.family_id === next.family_id],
      ['production_owner', orig.production_owner === next.production_owner],
      ['regime_eligible', orig.regime_eligible === next.regime_eligible],
      ['weak_label', sameNumber(orig.weak_label, next.weak_label)],
      ['affinity', sameNumber(orig.affinity, next.affinity)],
      ['challenger_affinity', sameNumber(orig.challenger_affinity, next.challenger_affinity)],
    ]
    if (!isS0193NeutralNoHitFlip) {
      // Non-0193 strategies and non-neutral-flipped 0193 cells remain 100% strict on all fields.
      strictFields.push(
        ['pre_regime_setup_hit', orig.pre_regime_setup_hit === next.pre_regime_setup_hit],
        ['formal_veto_reason', sameNullableText(orig.formal_veto_reason, next.formal_veto_reason)],
        ['counterfactual_affinity', sameNumber(orig.counterfactual_affinity, next.counterfactual_affinity)],
        ['match_strength', sameNumber(orig.match_strength, next.match_strength)],
        ['threshold_margin', sameNumber(orig.threshold_margin, next.threshold_margin)],
        ['affinity_evidence_count', sameNumber(orig.affinity_evidence_count, next.affinity_evidence_count)],
        ['evaluable', orig.evaluable === next.evaluable],
        ['evaluability_status', orig.evaluability_status === next.evaluability_status],
      )
      if (!isS0193NeutralReasonStrippedOnly) {
        strictFields.push(
          ['unavailable_reason', sameNullableText(orig.unavailable_reason, next.unavailable_reason)],
        )
      }
    }

    for (const [field, equal] of strictFields) {
      if (!equal) {
        pushViolation(`field_changed_without_s0193_hit_change:${orig.symbol}:${orig.strategy_id}:${field}`, field)
      }
    }

    // CR r4 F1 + r5/r6 S21 (Wei 2026-12-15 AQ): allow day-level crowding/diversification recomputation of
    // position_weight and challenger_position_weight ONLY when s0193HitChangedSymbols.size > 0,
    // values are finite in [0, 1], and per-symbol weight sum is preserved within round3 tolerance.
    // Zero-weight support invariance (0 stays 0; >0 stays >0) applies ONLY to position_weight —
    // challenger_position_weight may legitimately swap cluster representatives (0 <-> >0) when crowding changes.
    // On days with 0 0193 hit changes, both remain 100% strict (any change aborts).
    for (const [pwField, pwOrig, pwNext] of [
      ['position_weight', origPosRaw, nextPosRaw],
      ['challenger_position_weight', origChRaw, nextChRaw],
    ] as const) {
      if (!Number.isFinite(pwOrig) || !Number.isFinite(pwNext) || !sameNumber(pwOrig, pwNext)) {
        if (pwField === 'position_weight') symSums.posChanged = true
        else symSums.chChanged = true
        const zeroWeightPreserved = pwField === 'position_weight'
          ? (!sameNumber(pwOrig, 0) && !sameNumber(pwNext, 0))
          : true
        const allowedDayPositionWeight = s0193HitChangedSymbols.size > 0
          && Number.isFinite(pwOrig)
          && Number.isFinite(pwNext)
          && pwNext >= 0
          && pwNext <= 1
          && zeroWeightPreserved
        if (allowedDayPositionWeight) {
          dayLevelPositionWeightStrategies.add(next.strategy_id)
        } else {
          pushViolation(
            `field_changed_without_s0193_hit_change:${orig.symbol}:${orig.strategy_id}:${pwField}:${pwOrig}->${pwNext}`,
            pwField,
          )
        }
      }
    }

    if (!sameNumber(orig.overlap, next.overlap)) {
      const uniformForStrategy = (nextOverlapValuesByStrategy.get(next.strategy_id)?.size ?? 0) === 1
      const allowedNoEvidenceDayOverlap = s0193HitChangedSymbols.size > 0
        && uniformForStrategy
        && noEvidenceStrategyIds.has(next.strategy_id)
      if (allowedNoEvidenceDayOverlap) {
        dayLevelOverlapStrategies.add(next.strategy_id)
      } else {
        pushViolation(
          `field_changed_without_s0193_hit_change:${orig.symbol}:${orig.strategy_id}:overlap:${orig.overlap}->${next.overlap}`,
          'overlap',
        )
      }
    }
  }

  // CR r5/r6 S21 + S23: per-symbol weight sum preservation for non-0193-hit symbols whose weights shifted.
  if (s0193HitChangedSymbols.size > 0) {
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

  const sortedViolationCountsByField = Object.fromEntries(
    Object.entries(violationCountsByField).sort(([a], [b]) => a.localeCompare(b)),
  )

  return {
    ok: violationCount === 0 && otherStrategyDiffs === 0,
    s0193NewlyEvaluable,
    s0193NewHits,
    s0193HitChangedSymbols,
    otherStrategyDiffs,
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

async function loadMatrixRowsPaginated(
  learningDb: D1Database,
  signalDate: string,
  producerRunId: string,
): Promise<StrategyLabelMatrixRowV4[]> {
  const rows: StrategyLabelMatrixRowV4[] = []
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
    const batch = (page.results ?? []).map(normalizeMatrixRow)
    rows.push(...batch)
    if (batch.length < D1_MATRIX_PAGE_SIZE) break
    const last = batch.at(-1)!
    cursorSymbol = last.symbol
    cursorStrategyId = last.strategy_id
    cursorStrategyVersion = last.strategy_version
  }
  return rows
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
      rawSignalsBySymbol.set(symbol, evidence.raw_signals as Record<string, unknown>)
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
  originalRefs: StoredReferenceRow[],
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

  // Enforce Wei 2026-12-14 AQ-1 scope (2026-10-30 onward) AND live released floor.
  const releasedFloor = await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (signalDate < NEUTRAL_RELABEL_MIN_SIGNAL_DATE || decisionLogDateReleased(signalDate, releasedFloor)) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_date_below_released_floor:${signalDate}:floor=${releasedFloor ?? NEUTRAL_RELABEL_MIN_SIGNAL_DATE}`,
    )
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

  const [references, originalMatrix] = await Promise.all([
    loadReferenceRows(learningDb, signalDate, producerRunId),
    loadMatrixRowsPaginated(learningDb, signalDate, producerRunId),
  ])
  if (
    !references.length
    || references.length !== num(matrixRun.reference_candidate_count)
    || originalMatrix.length !== num(matrixRun.expected_cell_count)
  ) {
    return abortedRelabelReport(
      signalDate,
      dryRun,
      `neutral_relabel_matrix_coverage_mismatch:${signalDate}:refs=${references.length}/${matrixRun.reference_candidate_count}:cells=${originalMatrix.length}/${matrixRun.expected_cell_count}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: fromLabeler,
        reference_symbols: references.length,
      },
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
        reference_symbols: references.length,
      },
    )
  }

  const referenceSymbols = references.map((row) => clean(row.symbol))
  const referenceSymbolSet = new Set(referenceSymbols)
  const { env: meteredEnv, stats: r2Stats } = createMeteredArtifactEnv(env.ARTIFACTS, sourceRow.r2_key)
  const normalizedSourceRow: SourceArtifactRow = {
    ...sourceRow,
    created_at: sqlUtc(sourceRow.created_at),
  }

  let atomicSource: AtomicStrategySource | null = null
  let fallbackScoring: FunnelFallbackScoringData | null = null
  let rawSignalSource: 'atomic_strategy_source' | 'screener_funnel_chunks' = 'atomic_strategy_source'
  try {
    atomicSource = await readAtomicSourcePayload(meteredEnv, normalizedSourceRow)
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    if (message === 'atomic_source_missing_or_wrong_run') {
      rawSignalSource = 'screener_funnel_chunks'
      try {
        fallbackScoring = await readVerifiedFunnelScoringRawSignals(meteredEnv, normalizedSourceRow, referenceSymbolSet)
      } catch (fallbackError) {
        const fallbackMsg = fallbackError instanceof Error ? fallbackError.message : String(fallbackError)
        return abortedRelabelReport(
          signalDate,
          dryRun,
          `neutral_relabel_funnel_read_failed:${signalDate}:${fallbackMsg}`,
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
    } else {
      return abortedRelabelReport(
        signalDate,
        dryRun,
        `neutral_relabel_r2_source_read_failed:${signalDate}:${message}`,
        {
          producer_run_id: producerRunId,
          from_labeler_version: fromLabeler,
          chunk_count: r2Stats.chunkCount,
          r2_read_bytes: r2Stats.r2ReadBytes,
          reference_symbols: references.length,
        },
      )
    }
  }

  let recomputeUniverse: StrategyCandidatePoolCandidate[]
  let recomputeSpecs: StrategySpec[]
  let recomputeOptions: Parameters<typeof buildLayer1StrategyBreadthPlan>[2]
  const noEvidenceStrategyIds = new Set<string>()

  if (atomicSource) {
    const candidateBySymbol = new Map<string, StrategyCandidatePoolCandidate>()
    for (const candidate of atomicSource.inputs.universe ?? []) {
      const symbol = clean(candidate?.symbol)
      if (symbol) candidateBySymbol.set(symbol, candidate)
    }
    const missingRawSymbols = referenceSymbols.filter((symbol) => {
      const candidate = candidateBySymbol.get(symbol)
      return !candidate || !hasUsableRawSignals(candidate.raw_signals)
    })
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
    recomputeUniverse = structuredClone(atomicSource.inputs.universe)
    recomputeSpecs = structuredClone(atomicSource.inputs.specs)
    recomputeOptions = structuredClone(atomicSource.inputs.options)

    const overrides = recomputeOptions.strategyPortfolioMetrics ?? {}
    for (const spec of recomputeSpecs) {
      const ov = overrides[spec.id] as Record<string, unknown> | undefined
      const status = clean(ov?.strategy_metric_status)
      const sources = Array.isArray(ov?.metric_sources) ? ov.metric_sources : []
      if (!ov || !['ready', 'reward_only', 'backtest_only'].includes(status) || sources.length === 0) {
        noEvidenceStrategyIds.add(spec.id)
      }
    }
  } else {
    const scoring = fallbackScoring!
    const missingRawSymbols = referenceSymbols.filter((symbol) => !scoring.rawSignalsBySymbol.has(symbol))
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

    const matrixStrategyStatusByKey = new Map<string, StrategySpecStatus>()
    for (const row of originalMatrix) {
      matrixStrategyStatusByKey.set(
        `${row.strategy_id}|${row.strategy_version}`,
        row.strategy_status as StrategySpecStatus,
      )
    }
    // CR S9: in dryRun mode use pure SELECT reads (zero CREATE TABLE/INDEX IF NOT EXISTS).
    const registrySpecs = dryRun
      ? await loadStrategySpecsReadOnly(learningDb)
      : (await listStrategySpecsForLearning(learningDb, {
          asOfDate: signalDate,
          includeRetired: true,
        })).specs
    recomputeSpecs = registrySpecs
      .filter((spec) => matrixStrategyStatusByKey.has(`${spec.id}|${spec.version}`))
      .map((spec) => ({
        ...spec,
        status: matrixStrategyStatusByKey.get(`${spec.id}|${spec.version}`) ?? spec.status,
      }))
    if (recomputeSpecs.length !== matrixStrategyStatusByKey.size) {
      return abortedRelabelReport(
        signalDate,
        dryRun,
        `neutral_relabel_strategy_specs_incomplete:${signalDate}:${recomputeSpecs.length}/${matrixStrategyStatusByKey.size}`,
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
      return abortedRelabelReport(
        signalDate,
        dryRun,
        `neutral_relabel_production_weights_missing:${signalDate}`,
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
    const regime = scoring.regimeFromMetadata
      ?? await readHistoricalHmmRegimeFamily(env.KV, signalDate, marketDb)
    if (!regime) {
      return abortedRelabelReport(
        signalDate,
        dryRun,
        `neutral_relabel_regime_missing:${signalDate}`,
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

    recomputeUniverse = references.map((ref) => {
      const symbol = clean(ref.symbol)
      const rawSignals = scoring.rawSignalsBySymbol.get(symbol)!
      const currentPrice = finiteOrNull((rawSignals as any).currentPrice ?? (rawSignals as any).current_price)
      return {
        symbol,
        name: ref.name ?? symbol,
        sector: ref.sector ?? undefined,
        industry: ref.sector ?? undefined,
        market_segment: ref.market_segment ?? 'listed_otc',
        score: scoring.scoreBySymbol.get(symbol) ?? finiteOrNull(ref.score_v2) ?? 0,
        score_components: scoring.scoreComponentsBySymbol.get(symbol) ?? ref.score_components ?? undefined,
        current_price: currentPrice,
        raw_signals: rawSignals as any,
      }
    })
    recomputeOptions = {
      targetSize: recomputeUniverse.length,
      coarseMlQueueSize: recomputeUniverse.length,
      regime,
      evidenceMode: 'historical_replay',
      strategyWeights,
      productionStrategyWeights: strategyWeights,
    }
    for (const spec of recomputeSpecs) noEvidenceStrategyIds.add(spec.id)
  }

  // Full-day recompute through the exact production L1 -> L1.25 -> L1.5 router.
  const plan = buildLayer1StrategyBreadthPlan(recomputeUniverse, recomputeSpecs, recomputeOptions)
  const filteredAnnotated = plan.l0Annotated.filter((candidate) => referenceSymbolSet.has(clean(candidate.symbol)))
  const built = buildSelectionEvidenceV4({
    signalDate,
    producerRunId,
    candidates: filteredAnnotated as any[],
    specs: recomputeSpecs,
    strategyRegistryChecksum: clean(matrixRun.strategy_registry_checksum),
  })

  const selectionDelta = computeSelectionDelta(references, built.references)
  const invariantAudit = evaluateNeutralRelabelInvariants(originalMatrix, built.matrix, {
    noEvidenceStrategyIds,
  })
  const s0193Cells = built.matrix.filter((row) => row.strategy_id === STRATEGY_0193_ID)
  const estimatedWrites: NeutralRelabelEstimatedWrites = {
    matrix_rows: built.matrix.length,
    reference_rows: references.length,
    decision_log_0193_rows: s0193Cells.length,
    run_header_rows: 1,
    total: built.matrix.length + references.length + s0193Cells.length + 1,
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
        recomputed_cells: built.matrix.length,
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
    recomputed_cells: built.matrix.length,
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

  // Apply mode: atomic replacement of matrix + reference labeler + run header (updated_at + summary_*).
  const replaced = await replaceSelectionEvidenceV4ForRelabel(learningDb, {
    signalDate,
    producerRunId,
    expectedCurrentLabelerVersion: fromLabeler,
    expectedReferenceSymbols: referenceSymbols,
    strategyCount: built.strategyCount,
    strategyRegistryChecksum: clean(matrixRun.strategy_registry_checksum),
    labelerVersion: STRATEGY_FORMAL_LABELER_VERSION,
    referenceContractVersion: clean(matrixRun.reference_contract_version) || SELECTION_REFERENCE_CONTRACT_VERSION,
    evidenceArtifactId: clean(matrixRun.evidence_artifact_id),
    challengerAffinityVersion: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    matrix: built.matrix,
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

function parseRestorePayloadText(text: string): NeutralRelabelRestorePayload {
  const trimmed = text.trim()
  if (!trimmed) throw new Error('neutral_restore_payload_empty')
  if (trimmed.startsWith('{')) {
    try {
      const parsed = JSON.parse(trimmed)
      if (parsed && typeof parsed === 'object' && parsed.run_header && Array.isArray(parsed.matrix_rows)) {
        return parsed as NeutralRelabelRestorePayload
      }
    } catch {
      // Multi-line JSONL starts with '{' too; fall through to line-by-line parsing.
    }
  }
  // Support JSONL backup bundle where lines carry { kind: 'run_header'|'matrix_row'|'decision_log_row', data: ... }
  let runHeader: NeutralRelabelRestoreHeader | null = null
  const matrixRows: StrategyLabelMatrixRowV4[] = []
  const decisionLogRows: NeutralRelabelRestoreDecisionLogRow[] = []
  for (const line of trimmed.split(/\r?\n/)) {
    const cleanLine = line.trim()
    if (!cleanLine) continue
    const rec = JSON.parse(cleanLine)
    if (rec?.kind === 'run_header' && rec.data) runHeader = rec.data
    else if (rec?.kind === 'matrix_row' && rec.data) matrixRows.push(rec.data)
    else if (rec?.kind === 'decision_log_row' && rec.data) decisionLogRows.push(rec.data)
  }
  if (!runHeader) throw new Error('neutral_restore_payload_run_header_missing')
  return { run_header: runHeader, matrix_rows: matrixRows, decision_log_rows: decisionLogRows }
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
  const releasedFloor = await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (signalDate < NEUTRAL_RELABEL_MIN_SIGNAL_DATE || decisionLogDateReleased(signalDate, releasedFloor)) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_date_below_released_floor:${signalDate}:floor=${releasedFloor ?? NEUTRAL_RELABEL_MIN_SIGNAL_DATE}`,
    )
  }

  let payload = options.restorePayload ?? null
  if (!payload && clean(options.restoreR2Key)) {
    const obj = await (env.ARTIFACTS as any)?.get(clean(options.restoreR2Key))
    if (!obj) {
      return abortedRestoreReport(signalDate, dryRun, `neutral_restore_r2_backup_missing:${clean(options.restoreR2Key)}`)
    }
    try {
      payload = parseRestorePayloadText(await obj.text())
    } catch (error) {
      return abortedRestoreReport(
        signalDate,
        dryRun,
        `neutral_restore_r2_backup_invalid:${error instanceof Error ? error.message : String(error)}`,
      )
    }
  }
  if (
    !payload
    || !payload.run_header
    || !Array.isArray(payload.matrix_rows)
    || !Array.isArray(payload.decision_log_rows)
  ) {
    return abortedRestoreReport(signalDate, dryRun, `neutral_restore_payload_required:${signalDate}`)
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

  const header = payload.run_header
  const targetLabeler = clean(header.labeler_version)
  const targetContract = clean(header.reference_contract_version) || SELECTION_REFERENCE_CONTRACT_VERSION
  if (
    clean(header.signal_date) !== signalDate
    || clean(header.producer_run_id) !== producerRunId
    || clean(header.strategy_registry_checksum) !== clean(currentRun.strategy_registry_checksum)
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

  const [references, currentMatrix] = await Promise.all([
    loadReferenceRows(learningDb, signalDate, producerRunId),
    loadMatrixRowsPaginated(learningDb, signalDate, producerRunId),
  ])
  const referenceSymbols = references.map((row) => clean(row.symbol))
  const restoreMatrix = payload.matrix_rows.map(normalizeMatrixRow)
  if (restoreMatrix.length !== num(currentRun.expected_cell_count)) {
    return abortedRestoreReport(
      signalDate,
      dryRun,
      `neutral_restore_matrix_count_mismatch:${restoreMatrix.length}/${currentRun.expected_cell_count}`,
      {
        producer_run_id: producerRunId,
        from_labeler_version: clean(currentRun.labeler_version),
        to_labeler_version: targetLabeler,
      },
    )
  }
  const currentKeys = new Set(currentMatrix.map(cellKey))
  const restoreByKey = new Map<string, StrategyLabelMatrixRowV4>()
  for (const row of restoreMatrix) {
    const key = cellKey(row)
    if (
      row.signal_date !== signalDate
      || row.producer_run_id !== producerRunId
      || row.labeler_version !== targetLabeler
      || row.strategy_registry_checksum !== clean(currentRun.strategy_registry_checksum)
      || !currentKeys.has(key)
      || restoreByKey.has(key)
    ) {
      return abortedRestoreReport(
        signalDate,
        dryRun,
        `neutral_restore_matrix_row_invalid:${key}`,
        {
          producer_run_id: producerRunId,
          from_labeler_version: clean(currentRun.labeler_version),
          to_labeler_version: targetLabeler,
        },
      )
    }
    restoreByKey.set(key, row)
  }

  const expectedS0193DecisionKeys = new Set(
    restoreMatrix.filter((row) => row.strategy_id === STRATEGY_0193_ID).map(cellKey),
  )
  const seenDecisionKeys = new Set<string>()
  for (const row of payload.decision_log_rows) {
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

  let s0193EvaluableToRevert = 0
  let s0193HitsToRevert = 0
  for (const curr of currentMatrix) {
    if (curr.strategy_id !== STRATEGY_0193_ID) continue
    const target = restoreByKey.get(cellKey(curr))
    if (!target) continue
    if (curr.evaluable !== target.evaluable) s0193EvaluableToRevert += 1
    if (curr.strategy_hit !== target.strategy_hit) s0193HitsToRevert += 1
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
    matrix_cells_to_restore: restoreMatrix.length,
    s0193_evaluable_to_revert: s0193EvaluableToRevert,
    s0193_hits_to_revert: s0193HitsToRevert,
    decision_log_rows_to_restore: payload.decision_log_rows.length,
  }
  if (dryRun) return baseReport

  const challengerVersion = restoreMatrix[0]?.challenger_affinity_version ?? STRATEGY_AFFINITY_CHALLENGER_VERSION
  const replaced = await replaceSelectionEvidenceV4ForRelabel(learningDb, {
    signalDate,
    producerRunId,
    expectedCurrentLabelerVersion: clean(currentRun.labeler_version),
    expectedReferenceSymbols: referenceSymbols,
    strategyCount: num(currentRun.strategy_count),
    strategyRegistryChecksum: clean(currentRun.strategy_registry_checksum),
    labelerVersion: targetLabeler,
    referenceContractVersion: targetContract,
    evidenceArtifactId: clean(currentRun.evidence_artifact_id),
    challengerAffinityVersion: challengerVersion,
    matrix: restoreMatrix,
  })

  const restoreStatements = payload.decision_log_rows.map((row) => learningDb.prepare(`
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
