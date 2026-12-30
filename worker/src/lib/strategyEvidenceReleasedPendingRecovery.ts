/**
 * Board #1036 (12/28 Supplement): PROPOSAL-ONLY read-only verification & plan builder
 * for closing an already-released pending date (e.g., 2026-11-11) after Wei's explicit go.
 *
 * CRITICAL GOVERNANCE INVARIANT:
 * - This module is NOT wired into any route, cron, queue, orchestrator, or migration.
 * - It performs ZERO database mutations (pure SELECT + verified R2 cold-archive read).
 * - Deployment MUST NEVER auto-modify 2026-11-11 production rows.
 */
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sha256Text } from './datasetSnapshots'
import {
  DECISION_LOG_FLOOR_DATASET,
  decisionLogDateReleased,
  loadReleasedDateFloorState,
} from './learningReleasedDateFloor'
import { archivedLearningRows, type LearningColdEnv } from './retentionLearningColdReader'
import {
  SELECTION_REFERENCE_CONTRACT_VERSION,
  SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION,
} from './selectionReferenceEvidence'
import { loadStrategyProductionPolicyForHistoricalReconstructionBefore } from './strategyProductionPolicyStore'
import { STRATEGY_ROUTE_AFFINITY_VERSION } from './strategyRouteCalibration'
import { isNotApplicableStrategyEvaluability } from './strategyEvaluability'
import {
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
} from './strategySpec'
import { STRATEGY_0193_ID } from './strategyNeutralRelabel'

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/
const SHA256_HEX_RE = /^[a-f0-9]{64}$/
const MATRIX_PAGE_SIZE = 2000

const SUPPORTED_MATRIX_LABELERS = new Set<string>([
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
])

const SUPPORTED_REFERENCE_CONTRACTS = new Set<string>([
  SELECTION_REFERENCE_CONTRACT_VERSION,
  SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION,
])

export const REBUILD_LEDGER_SNAPSHOT_COLUMNS = [
  'signal_date',
  'status',
  'candidate_count',
  'strategy_count',
  'decision_rows',
  'evaluable_rows',
  'unavailable_rows',
  'matrix_rows',
  'labeler_version',
  'evaluation_contract_version',
  'source_checksum',
  'producer_run_id',
  'source_reference_contract_version',
  'production_policy_id',
  'production_policy_knowledge_cutoff_date',
  'production_policy_checksum',
  'production_policy_source_contract',
  'blocker_reason',
  'updated_at',
] as const

export type RebuildLedgerRowSnapshot = {
  signal_date: string
  status: string
  candidate_count: number
  strategy_count: number
  decision_rows: number
  evaluable_rows: number
  unavailable_rows: number
  matrix_rows: number
  labeler_version: string
  evaluation_contract_version: string | null
  source_checksum: string | null
  producer_run_id: string | null
  source_reference_contract_version: string | null
  production_policy_id: string | null
  production_policy_knowledge_cutoff_date: string | null
  production_policy_checksum: string | null
  production_policy_source_contract: string | null
  blocker_reason: string | null
  updated_at: string
}

/**
 * Canonical compact JSON serialization of a `strategy_evidence_rebuild_runs_v5` row using
 * the fixed 19-column order in `REBUILD_LEDGER_SNAPSHOT_COLUMNS` (never `SELECT *`).
 * Used to compute and verify `rollback_plan.pre_change_row_sha256`.
 */
export function serializeRebuildLedgerRowSnapshot(row: RebuildLedgerRowSnapshot): string {
  const ordered: Record<string, unknown> = {}
  for (const col of REBUILD_LEDGER_SNAPSHOT_COLUMNS) {
    ordered[col] = row[col]
  }
  return JSON.stringify(ordered)
}

export type ReleasedPendingClosureTargetFields = {
  status: 'success'
  candidate_count: number
  strategy_count: number
  decision_rows: number
  evaluable_rows: number
  unavailable_rows: number
  matrix_rows: number
  source_checksum: string
  labeler_version: typeof STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION
  evaluation_contract_version: 'strategy-evaluation-v2'
  producer_run_id: string
  source_reference_contract_version: string
  production_policy_id: string
  production_policy_knowledge_cutoff_date: string
  production_policy_checksum: string
  production_policy_source_contract: string
  blocker_reason: null
}

export type ReleasedPendingClosurePlan = {
  target_domain: 'learning'
  target_table: 'strategy_evidence_rebuild_runs_v5'
  affected_rows: 1
  where: {
    signal_date: string
    expected_status: 'pending'
    expected_updated_at: string
  }
  set: ReleasedPendingClosureTargetFields
}

export type ReleasedPendingRollbackPlan = {
  target_domain: 'learning'
  target_table: 'strategy_evidence_rebuild_runs_v5'
  affected_rows: 1
  where: {
    signal_date: string
    expected_status: 'success'
    expected_updated_at_placeholder: '<APPLIED_UPDATED_AT_FROM_CLOSURE_READBACK>'
  }
  snapshot_columns: readonly string[]
  pre_change_row_sha256: string
  restore_fields: Omit<RebuildLedgerRowSnapshot, 'signal_date'>
}

export type ReleasedPendingRecoveryAuditResult = {
  ok: boolean
  read_only: true
  signal_date: string
  released_floor: string | null
  producer_run_id: string | null
  abort_reason: string | null
  checks: {
    date_past_released_floor: boolean
    ledger_row_pending: boolean
    matrix_and_references_complete: boolean
    archived_decision_log_parity_ok: boolean
    archived_s0193_relabel_stamp_ok: boolean
    daily_stats_parity_ok: boolean
    production_policy_lineage_ok: boolean
    archived_artifact_ids: string[]
    archived_decision_rows: number
    expected_cell_count: number
    evaluable_rows: number
    unavailable_rows: number
    matched_rows: number
    parity_mismatches: string[]
    daily_stats_mismatches: string[]
  }
  closure_plan: ReleasedPendingClosurePlan | null
  rollback_plan: ReleasedPendingRollbackPlan | null
}

type MatrixCellRow = {
  symbol: string
  strategy_id: string
  strategy_version: string
  strategy_status: string
  evaluable: number | string
  evaluability_status: string
  unavailable_reason: string | null
  strategy_hit: number | string
  affinity_evidence_count: number | string
  challenger_affinity_version: string | null
  labeler_version: string
  strategy_registry_checksum: string
  reference_contract_version: string
}

type DailyStatsRow = {
  strategy_id: string
  strategy_version: string
  decisions: number | string
  evaluable_decisions: number | string
  unavailable_decisions: number | string
  matched: number | string
}

function clean(value: unknown): string {
  return String(value ?? '').trim()
}

function num(value: unknown): number {
  const n = Number(value)
  return Number.isFinite(n) ? n : 0
}

function parseJsonSafe(raw: unknown): Record<string, any> | null {
  if (typeof raw !== 'string' || !raw.trim()) return null
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' ? parsed : null
  } catch {
    return null
  }
}

function emptyChecks(): ReleasedPendingRecoveryAuditResult['checks'] {
  return {
    date_past_released_floor: false,
    ledger_row_pending: false,
    matrix_and_references_complete: false,
    archived_decision_log_parity_ok: false,
    archived_s0193_relabel_stamp_ok: false,
    daily_stats_parity_ok: false,
    production_policy_lineage_ok: false,
    archived_artifact_ids: [],
    archived_decision_rows: 0,
    expected_cell_count: 0,
    evaluable_rows: 0,
    unavailable_rows: 0,
    matched_rows: 0,
    parity_mismatches: [],
    daily_stats_mismatches: [],
  }
}

function failAudit(
  signalDate: string,
  reason: string,
  partial: Partial<Pick<ReleasedPendingRecoveryAuditResult, 'released_floor' | 'producer_run_id' | 'checks'>> = {},
): ReleasedPendingRecoveryAuditResult {
  return {
    ok: false,
    read_only: true,
    signal_date: signalDate,
    released_floor: partial.released_floor ?? null,
    producer_run_id: partial.producer_run_id ?? null,
    abort_reason: reason,
    checks: partial.checks ?? emptyChecks(),
    closure_plan: null,
    rollback_plan: null,
  }
}

/**
 * Pure read-only verification for an already-released pending date (e.g., 2026-11-11).
 * Cross-checks online `strategy_label_matrix_v4`, `selection_reference_snapshots_v1`,
 * `strategy_learning_daily_stats`, and PIT `strategy_production_policy_history_v1`
 * against the SHA-256 + release-receipt verified R2 cold archive of `strategy_decision_log`.
 *
 * Returns a deterministic 1-row `closure_plan` and `rollback_plan` ONLY when 100% of
 * invariants pass; otherwise fails closed with `ok: false, closure_plan: null`.
 */
export async function auditReleasedPendingEvidenceClosure(
  env: LearningColdEnv & Pick<Bindings, 'OPS_DB' | 'LEARNING_DB' | 'ARTIFACTS'>,
  options: {
    signalDate: string
    requireNeutralRelabelStamp?: boolean
  },
): Promise<ReleasedPendingRecoveryAuditResult> {
  const signalDate = clean(options.signalDate)
  const checks = emptyChecks()
  if (!ISO_DATE_RE.test(signalDate)) {
    return failAudit(signalDate, `released_pending_recovery_invalid_date:${signalDate}`, { checks })
  }

  const learningDb = databaseForDataDomain(env as Bindings, 'learning')
  const opsDb = databaseForDataDomain(env as Bindings, 'ops')

  const floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (!floorState.receiptsTable || !floorState.floor) {
    return failAudit(signalDate, 'released_pending_recovery_floor_unavailable', { checks })
  }
  const releasedFloor = floorState.floor
  if (!decisionLogDateReleased(signalDate, releasedFloor)) {
    return failAudit(
      signalDate,
      `released_pending_recovery_date_still_hot:${signalDate}:floor=${releasedFloor}`,
      { released_floor: releasedFloor, checks },
    )
  }
  checks.date_past_released_floor = true

  const ledgerRow = await learningDb.prepare(`
    SELECT signal_date, status, candidate_count, strategy_count, decision_rows,
           evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
           evaluation_contract_version, source_checksum, producer_run_id,
           source_reference_contract_version, production_policy_id,
           production_policy_knowledge_cutoff_date, production_policy_checksum,
           production_policy_source_contract, blocker_reason, updated_at
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date = ?
     LIMIT 1
  `).bind(signalDate).first<RebuildLedgerRowSnapshot>()
  if (!ledgerRow || ledgerRow.status !== 'pending') {
    return failAudit(
      signalDate,
      `released_pending_recovery_ledger_not_pending:${ledgerRow?.status ?? 'missing'}`,
      { released_floor: releasedFloor, checks },
    )
  }
  checks.ledger_row_pending = true

  const head = await opsDb.prepare(`
    SELECT run_id
      FROM canonical_run_heads
     WHERE logical_run_key = ?
     LIMIT 1
  `).bind(`screener:${signalDate}:TW:production:market_screener`).first<{ run_id: string | null }>()
  const producerRunId = clean(head?.run_id)
  if (!producerRunId) {
    return failAudit(signalDate, `released_pending_recovery_canonical_head_missing:${signalDate}`, {
      released_floor: releasedFloor,
      checks,
    })
  }

  const matrixRun = await learningDb.prepare(`
    SELECT signal_date, producer_run_id, status, reference_candidate_count, strategy_count,
           expected_cell_count, persisted_cell_count, strategy_registry_checksum,
           labeler_version, reference_contract_version
      FROM strategy_label_matrix_runs_v4
     WHERE signal_date = ? AND producer_run_id = ?
     LIMIT 1
  `).bind(signalDate, producerRunId).first<{
    signal_date: string
    producer_run_id: string
    status: string
    reference_candidate_count: number | string
    strategy_count: number | string
    expected_cell_count: number | string
    persisted_cell_count: number | string
    strategy_registry_checksum: string
    labeler_version: string
    reference_contract_version: string
  }>()
  const expectedCells = num(matrixRun?.expected_cell_count)
  const referenceCandidates = num(matrixRun?.reference_candidate_count)
  const strategyCount = num(matrixRun?.strategy_count)
  const matrixLabeler = clean(matrixRun?.labeler_version)
  const referenceContract = clean(matrixRun?.reference_contract_version)
  const registryChecksum = clean(matrixRun?.strategy_registry_checksum)
  checks.expected_cell_count = expectedCells

  if (
    !matrixRun
    || matrixRun.status !== 'ready'
    || referenceCandidates <= 0
    || strategyCount <= 0
    || expectedCells <= 0
    || num(matrixRun.persisted_cell_count) !== expectedCells
    || expectedCells !== referenceCandidates * strategyCount
    || !SUPPORTED_MATRIX_LABELERS.has(matrixLabeler)
    || !SUPPORTED_REFERENCE_CONTRACTS.has(referenceContract)
    || !registryChecksum
  ) {
    return failAudit(signalDate, `released_pending_recovery_matrix_run_invalid:${producerRunId}`, {
      released_floor: releasedFloor,
      producer_run_id: producerRunId,
      checks,
    })
  }

  const refRowsRes = await learningDb.prepare(`
    SELECT symbol, strategy_labeler_version, strategy_registry_checksum,
           feature_contract_version, strategy_challenger_affinity_version
      FROM selection_reference_snapshots_v1
     WHERE signal_date = ? AND producer_run_id = ? AND hard_gate_passed = 1
     ORDER BY symbol ASC
  `).bind(signalDate, producerRunId).all<{
    symbol: string
    strategy_labeler_version: string | null
    strategy_registry_checksum: string | null
    feature_contract_version: string | null
    strategy_challenger_affinity_version: string | null
  }>()
  const refRows = refRowsRes.results ?? []
  const referenceSymbols = new Set<string>()
  for (const row of refRows) {
    if (
      clean(row.strategy_labeler_version) !== matrixLabeler
      || clean(row.strategy_registry_checksum) !== registryChecksum
      || clean(row.feature_contract_version) !== referenceContract
      || clean(row.strategy_challenger_affinity_version) !== STRATEGY_ROUTE_AFFINITY_VERSION
    ) {
      return failAudit(signalDate, `released_pending_recovery_reference_lineage_mismatch:${row.symbol}`, {
        released_floor: releasedFloor,
        producer_run_id: producerRunId,
        checks,
      })
    }
    referenceSymbols.add(clean(row.symbol))
  }
  if (referenceSymbols.size !== referenceCandidates) {
    return failAudit(
      signalDate,
      `released_pending_recovery_reference_count_mismatch:${referenceSymbols.size}/${referenceCandidates}`,
      { released_floor: releasedFloor, producer_run_id: producerRunId, checks },
    )
  }

  const matrixByKey = new Map<string, MatrixCellRow>()
  const strategyIdsSet = new Set<string>()
  let matrixMatched = 0
  let matrixThresholdEvidence = 0
  let matrixProjectedThreshold = 0
  for (let offset = 0; ; offset += MATRIX_PAGE_SIZE) {
    const page = await learningDb.prepare(`
      SELECT symbol, strategy_id, strategy_version, strategy_status,
             evaluable, evaluability_status, unavailable_reason, strategy_hit,
             affinity_evidence_count, challenger_affinity_version,
             labeler_version, strategy_registry_checksum, reference_contract_version
        FROM strategy_label_matrix_v4
       WHERE signal_date = ? AND producer_run_id = ?
       ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
       LIMIT ? OFFSET ?
    `).bind(signalDate, producerRunId, MATRIX_PAGE_SIZE, offset).all<MatrixCellRow>()
    const rows = page.results ?? []
    for (const row of rows) {
      if (
        clean(row.labeler_version) !== matrixLabeler
        || clean(row.strategy_registry_checksum) !== registryChecksum
        || clean(row.reference_contract_version) !== referenceContract
        || clean(row.challenger_affinity_version) !== STRATEGY_ROUTE_AFFINITY_VERSION
      ) {
        return failAudit(signalDate, `released_pending_recovery_matrix_cell_contract_mismatch:${row.symbol}:${row.strategy_id}`, {
          released_floor: releasedFloor,
          producer_run_id: producerRunId,
          checks,
        })
      }
      const key = `${clean(row.symbol)}|${clean(row.strategy_id)}|${clean(row.strategy_version)}`
      matrixByKey.set(key, row)
      strategyIdsSet.add(clean(row.strategy_id))
      if (num(row.evaluable) === 1 && num(row.strategy_hit) === 1) {
        matrixMatched += 1
        if (num(row.affinity_evidence_count) > 0) {
          matrixThresholdEvidence += 1
          if (clean(row.challenger_affinity_version) === STRATEGY_ROUTE_AFFINITY_VERSION) {
            matrixProjectedThreshold += 1
          }
        }
      }
    }
    if (rows.length < MATRIX_PAGE_SIZE) break
  }

  checks.matched_rows = matrixMatched
  if (
    matrixByKey.size !== expectedCells
    || matrixMatched <= 0
    || matrixThresholdEvidence !== matrixMatched
    || matrixProjectedThreshold !== matrixMatched
  ) {
    return failAudit(
      signalDate,
      `released_pending_recovery_matrix_coverage_invalid:cells=${matrixByKey.size}/${expectedCells}:matched=${matrixMatched}:evidence=${matrixThresholdEvidence}:projected=${matrixProjectedThreshold}`,
      { released_floor: releasedFloor, producer_run_id: producerRunId, checks },
    )
  }
  checks.matrix_and_references_complete = true

  // Read archived strategy_decision_log rows for signalDate from R2 with full SHA-256 & release proof.
  const archivedByKey = new Map<string, Record<string, unknown>>()
  const artifactIds = new Set<string>()
  const parityMismatches: string[] = []
  let s0193RowsChecked = 0
  let s0193StampedV4 = 0
  try {
    for await (const batch of archivedLearningRows(env, learningDb, DECISION_LOG_FLOOR_DATASET, {
      startDate: signalDate,
      endDate: signalDate,
    })) {
      for (const item of batch) {
        const symbol = clean(item.row.symbol)
        if (!referenceSymbols.has(symbol)) continue
        artifactIds.add(item.artifactId)
        const key = `${symbol}|${clean(item.row.strategy_id)}|${clean(item.row.strategy_version)}`
        if (archivedByKey.has(key)) {
          parityMismatches.push(`duplicate_archived_key:${key}`)
          continue
        }
        archivedByKey.set(key, item.row)
      }
    }
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error)
    return failAudit(signalDate, `released_pending_recovery_cold_archive_read_failed:${detail}`, {
      released_floor: releasedFloor,
      producer_run_id: producerRunId,
      checks,
    })
  }
  checks.archived_artifact_ids = [...artifactIds].sort()
  checks.archived_decision_rows = archivedByKey.size

  if (archivedByKey.size !== expectedCells) {
    parityMismatches.push(`archived_grid_count_mismatch:${archivedByKey.size}/${expectedCells}`)
  }

  let evaluableRows = 0
  let unavailableRows = 0
  const archivedStatsByStrategy = new Map<string, { decisions: number; evaluable: number; unavailable: number; matched: number }>()
  for (const [key, matrixCell] of matrixByKey.entries()) {
    const archived = archivedByKey.get(key)
    if (!archived) {
      if (parityMismatches.length < 20) parityMismatches.push(`missing_archived_decision:${key}`)
      continue
    }
    const archivedContract = clean(archived.evaluation_contract_version)
    const archivedEvaluable = num(archived.evaluable)
    const archivedStatus = clean(archived.evaluability_status)
    const archivedUnavailableReason = clean(archived.unavailable_reason) || null
    const archivedMatched = num(archived.matched)
    const archivedStrategyStatus = clean(archived.strategy_status)

    const matrixEvaluable = num(matrixCell.evaluable)
    const matrixStatus = clean(matrixCell.evaluability_status)
    const matrixUnavailableReason = clean(matrixCell.unavailable_reason) || null
    const matrixExpectedMatched = matrixEvaluable === 1 && num(matrixCell.strategy_hit) === 1 ? 1 : 0
    const matrixStrategyStatus = clean(matrixCell.strategy_status)

    if (
      archivedContract !== 'strategy-evaluation-v2'
      || archivedEvaluable !== matrixEvaluable
      || archivedStatus !== matrixStatus
      || archivedUnavailableReason !== matrixUnavailableReason
      || archivedMatched !== matrixExpectedMatched
      || archivedStrategyStatus !== matrixStrategyStatus
    ) {
      if (parityMismatches.length < 20) {
        parityMismatches.push(
          `cell_mismatch:${key}:eval=${archivedEvaluable}/${matrixEvaluable}`
          + `:status=${archivedStatus}/${matrixStatus}`
          + `:matched=${archivedMatched}/${matrixExpectedMatched}`
          + `:contract=${archivedContract}`,
        )
      }
    }

    const notApplicable = isNotApplicableStrategyEvaluability(archivedStatus)
    if (archivedStatus === 'EVALUABLE' && archivedEvaluable === 1) {
      evaluableRows += 1
    } else if (archivedEvaluable === 0 && !notApplicable) {
      unavailableRows += 1
    }

    const stratKey = `${clean(matrixCell.strategy_id)}|${clean(matrixCell.strategy_version)}`
    const bucket = archivedStatsByStrategy.get(stratKey) ?? { decisions: 0, evaluable: 0, unavailable: 0, matched: 0 }
    if (!notApplicable) bucket.decisions += 1
    if (archivedStatus === 'EVALUABLE' && archivedEvaluable === 1) bucket.evaluable += 1
    else if (!notApplicable && archivedStatus !== 'EVALUABLE') bucket.unavailable += 1
    if (archivedEvaluable === 1 && archivedMatched === 1) bucket.matched += 1
    archivedStatsByStrategy.set(stratKey, bucket)

    if (clean(matrixCell.strategy_id) === STRATEGY_0193_ID) {
      s0193RowsChecked += 1
      const evidence = parseJsonSafe(archived.evidence_json)
      if (clean(evidence?.neutral_relabel?.to_labeler) === STRATEGY_FORMAL_LABELER_VERSION) {
        s0193StampedV4 += 1
      }
    }
  }
  checks.evaluable_rows = evaluableRows
  checks.unavailable_rows = unavailableRows
  checks.parity_mismatches = parityMismatches
  if (parityMismatches.length > 0) {
    return failAudit(signalDate, `released_pending_recovery_archive_parity_failed:${parityMismatches[0]}`, {
      released_floor: releasedFloor,
      producer_run_id: producerRunId,
      checks,
    })
  }
  checks.archived_decision_log_parity_ok = true

  const requireStamp = options.requireNeutralRelabelStamp ?? (matrixLabeler === STRATEGY_FORMAL_LABELER_VERSION)
  if (requireStamp && s0193RowsChecked > 0 && s0193StampedV4 !== s0193RowsChecked) {
    return failAudit(
      signalDate,
      `released_pending_recovery_s0193_relabel_stamp_incomplete:${s0193StampedV4}/${s0193RowsChecked}`,
      { released_floor: releasedFloor, producer_run_id: producerRunId, checks },
    )
  }
  checks.archived_s0193_relabel_stamp_ok = true

  // Verify hot strategy_learning_daily_stats matches the archived decision aggregate 100%.
  const hotStatsRes = await learningDb.prepare(`
    SELECT strategy_id, strategy_version, decisions, evaluable_decisions, unavailable_decisions, matched
      FROM strategy_learning_daily_stats
     WHERE date = ? AND decision_contract_version = 'strategy-evaluation-v2'
     ORDER BY strategy_id ASC, strategy_version ASC
  `).bind(signalDate).all<DailyStatsRow>()
  const hotStatsByKey = new Map(
    (hotStatsRes.results ?? []).map((row) => [`${clean(row.strategy_id)}|${clean(row.strategy_version)}`, row]),
  )
  const dailyStatsMismatches: string[] = []
  if (hotStatsByKey.size !== archivedStatsByStrategy.size) {
    dailyStatsMismatches.push(`strategy_count_mismatch:${hotStatsByKey.size}/${archivedStatsByStrategy.size}`)
  }
  for (const [stratKey, expected] of archivedStatsByStrategy.entries()) {
    const actual = hotStatsByKey.get(stratKey)
    if (!actual) {
      dailyStatsMismatches.push(`missing_hot_stats:${stratKey}`)
      continue
    }
    if (
      num(actual.decisions) !== expected.decisions
      || num(actual.evaluable_decisions) !== expected.evaluable
      || num(actual.unavailable_decisions) !== expected.unavailable
      || num(actual.matched) !== expected.matched
    ) {
      dailyStatsMismatches.push(
        `stats_drift:${stratKey}:d=${num(actual.decisions)}/${expected.decisions}`
        + `:e=${num(actual.evaluable_decisions)}/${expected.evaluable}`
        + `:u=${num(actual.unavailable_decisions)}/${expected.unavailable}`
        + `:m=${num(actual.matched)}/${expected.matched}`,
      )
    }
  }
  checks.daily_stats_mismatches = dailyStatsMismatches
  if (dailyStatsMismatches.length > 0) {
    return failAudit(signalDate, `released_pending_recovery_daily_stats_mismatch:${dailyStatsMismatches[0]}`, {
      released_floor: releasedFloor,
      producer_run_id: producerRunId,
      checks,
    })
  }
  checks.daily_stats_parity_ok = true

  // Verify active PIT production policy lineage (< signalDate).
  const strategyIds = [...strategyIdsSet].sort()
  const policy = await loadStrategyProductionPolicyForHistoricalReconstructionBefore(
    learningDb,
    signalDate,
    strategyIds,
    { skipEnsure: true },
  )
  const policyId = clean(policy?.state?.policy_id)
  const policyCutoff = clean(policy?.state?.knowledge_cutoff_date)
  const policyChecksum = clean(policy?.checksum)
  const policySourceContract = clean(policy?.reconstruction_receipt?.source_contract)
  if (
    !policy
    || !policyId
    || !ISO_DATE_RE.test(policyCutoff)
    || policyCutoff >= signalDate
    || !SHA256_HEX_RE.test(policyChecksum)
    || !policySourceContract
  ) {
    return failAudit(signalDate, `released_pending_recovery_production_policy_invalid:${signalDate}`, {
      released_floor: releasedFloor,
      producer_run_id: producerRunId,
      checks,
    })
  }
  const activePolicyRow = await learningDb.prepare(`
    SELECT COUNT(*) AS n
      FROM strategy_production_policy_history_v1
     WHERE policy_id = ?
       AND knowledge_cutoff_date = ?
       AND checksum = ?
       AND status = 'active'
  `).bind(policyId, policyCutoff, policyChecksum).first<{ n: number | string }>()
  if (num(activePolicyRow?.n) !== 1) {
    return failAudit(signalDate, `released_pending_recovery_production_policy_not_active:${policyId}`, {
      released_floor: releasedFloor,
      producer_run_id: producerRunId,
      checks,
    })
  }
  checks.production_policy_lineage_ok = true

  const preChangeRowSha256 = await sha256Text(serializeRebuildLedgerRowSnapshot(ledgerRow))
  const { signal_date: _ignoredSignalDate, ...restoreFields } = ledgerRow

  return {
    ok: true,
    read_only: true,
    signal_date: signalDate,
    released_floor: releasedFloor,
    producer_run_id: producerRunId,
    abort_reason: null,
    checks,
    closure_plan: {
      target_domain: 'learning',
      target_table: 'strategy_evidence_rebuild_runs_v5',
      affected_rows: 1,
      where: {
        signal_date: signalDate,
        expected_status: 'pending',
        expected_updated_at: ledgerRow.updated_at,
      },
      set: {
        status: 'success',
        candidate_count: referenceSymbols.size,
        strategy_count: strategyCount,
        decision_rows: archivedByKey.size,
        evaluable_rows: evaluableRows,
        unavailable_rows: unavailableRows,
        matrix_rows: expectedCells,
        source_checksum: registryChecksum,
        labeler_version: STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
        evaluation_contract_version: 'strategy-evaluation-v2',
        producer_run_id: producerRunId,
        source_reference_contract_version: referenceContract,
        production_policy_id: policyId,
        production_policy_knowledge_cutoff_date: policyCutoff,
        production_policy_checksum: policyChecksum,
        production_policy_source_contract: policySourceContract,
        blocker_reason: null,
      },
    },
    rollback_plan: {
      target_domain: 'learning',
      target_table: 'strategy_evidence_rebuild_runs_v5',
      affected_rows: 1,
      where: {
        signal_date: signalDate,
        expected_status: 'success',
        expected_updated_at_placeholder: '<APPLIED_UPDATED_AT_FROM_CLOSURE_READBACK>',
      },
      snapshot_columns: [...REBUILD_LEDGER_SNAPSHOT_COLUMNS],
      pre_change_row_sha256: preChangeRowSha256,
      restore_fields: restoreFields,
    },
  }
}

// Card #1036 (F4 / 954-b3): Additive PG-native read SQL constants (D1 runtime untouched).
export const RELEASED_PENDING_RECOVERY_LEDGER_ROW_PG_SQL = `
SELECT signal_date, status, candidate_count, strategy_count, decision_rows,
       evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
       evaluation_contract_version, source_checksum, producer_run_id,
       source_reference_contract_version, production_policy_id,
       production_policy_knowledge_cutoff_date, production_policy_checksum,
       production_policy_source_contract, blocker_reason, updated_at
  FROM learning.strategy_evidence_rebuild_runs_v5
 WHERE signal_date = $1
 LIMIT 1
`.trim()

export const RELEASED_PENDING_RECOVERY_CANONICAL_HEAD_PG_SQL = `
SELECT run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key = $1
 ORDER BY logical_run_key ASC
 LIMIT 1
`.trim()

export const RELEASED_PENDING_RECOVERY_MATRIX_RUN_PG_SQL = `
SELECT signal_date, producer_run_id, status, reference_candidate_count, strategy_count,
       expected_cell_count, persisted_cell_count, strategy_registry_checksum,
       labeler_version, reference_contract_version
  FROM learning.strategy_label_matrix_runs_v4
 WHERE signal_date = $1 AND producer_run_id = $2
 LIMIT 1
`.trim()

export const RELEASED_PENDING_RECOVERY_REFERENCE_ROWS_PG_SQL = `
SELECT symbol, strategy_labeler_version, strategy_registry_checksum,
       feature_contract_version, strategy_challenger_affinity_version
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $1 AND producer_run_id = $2 AND hard_gate_passed = 1
 ORDER BY symbol ASC
`.trim()

export const RELEASED_PENDING_RECOVERY_MATRIX_CELLS_PAGE_PG_SQL = `
SELECT symbol, strategy_id, strategy_version, strategy_status,
       evaluable, evaluability_status, unavailable_reason, strategy_hit,
       affinity_evidence_count, challenger_affinity_version,
       labeler_version, strategy_registry_checksum, reference_contract_version
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1 AND producer_run_id = $2
 ORDER BY symbol ASC, strategy_id ASC, strategy_version ASC
 LIMIT $3 OFFSET $4
`.trim()

export const RELEASED_PENDING_RECOVERY_DAILY_STATS_PG_SQL = `
SELECT strategy_id, strategy_version, decisions, evaluable_decisions, unavailable_decisions, matched
  FROM learning.strategy_learning_daily_stats
 WHERE date = $1 AND decision_contract_version = 'strategy-evaluation-v2'
 ORDER BY strategy_id ASC, strategy_version ASC
`.trim()

export const RELEASED_PENDING_RECOVERY_ACTIVE_POLICY_COUNT_PG_SQL = `
SELECT COUNT(*) AS n
  FROM learning.strategy_production_policy_history_v1
 WHERE policy_id = $1
   AND knowledge_cutoff_date = $2
   AND checksum = $3
   AND status = 'active'
`.trim()
