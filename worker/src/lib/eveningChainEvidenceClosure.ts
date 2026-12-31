import type { Bindings } from '../types'
import { loadHistoricalEvidenceExclusions, validHistoricalEvidenceExclusion, type HistoricalEvidenceExclusion } from './historicalEvidenceExclusions'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  SELECTION_REFERENCE_CONTRACT_VERSION,
  SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION,
} from './selectionReferenceEvidence'
import {
  CANONICAL_SELECTION_ADJUSTMENT_SOURCE,
  CANONICAL_SELECTION_LABEL_SCHEMA_VERSION,
} from './canonicalSelectionLabels'
import { PRICE_HORIZON_PROJECTION_VERSION } from './priceHorizonProjection'
import { STRATEGY_ROUTE_AFFINITY_VERSION } from './strategyRouteCalibration'
import { matrixRunSummaryCounts, matrixRunSummaryUsable, matrixRunSummaryUsableInline, matrixRunSummaryVersion, MATRIX_RUN_SUMMARY_SELECT } from './strategyLabelMatrixRunSummary'
import {
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
} from './strategySpec'
import {
  inspectMatureSelectionEvidenceGaps,
  isMatureSelectionEvidenceGapRecoverable,
  resolveExpectedMatureSignalDate,
} from './matureSelectionEvidenceRecovery'
import { STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE } from './strategyEvidenceV5Contract'
import {
  DECISION_LOG_FLOOR_DATASET,
  decisionLogDateReleased,
  loadReleasedDateFloor,
} from './learningReleasedDateFloor'
import {
  createLearningReadPacer,
  createPacedLearningD1,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'

export type EveningChainEvidenceClosure = {
  businessDate: string
  referenceRows: number
  referenceIdentityRows: number
  referenceArtifactRows: number
  referenceProjectionRows: number
  decisionReconciledRows: number
  matrixRows: number
  expectedMatrixRows: number
  matchedMatrixRows: number
  challengerProjectionRows: number
  projectedThresholdRows: number
  thresholdEvidenceRows: number
  similarityArtifactStatus: string
  sectorRows: number
  sectorBreadthRows: number
  matureSignalDate: string | null
  matureReferenceRows: number
  priceHorizonRows: number
  priceHorizonUnavailableRows: number
  canonicalLabelRows: number
  matureBlockedDates: string[]
  canonicalUnavailableRows: number
  matureBacklogDates: string[]
  formalLatestClosureDate: string | null
  formalReadyDates: string[]
  formalBacklogDates: string[]
  formalExcludedDates: string[]
  historicalCoverage: 'complete' | 'known_missing_source'
}

type FormalClosureRow = {
  signal_date: string
  producer_run_id: string
  ledger_status: string | null
  ledger_labeler_version: string | null
  evaluation_contract_version: string | null
  ledger_producer_run_id: string | null
  source_reference_contract_version: string | null
  production_policy_id: string | null
  production_policy_knowledge_cutoff_date: string | null
  production_policy_checksum: string | null
  production_policy_source_contract: string | null
  production_policy_rows: number | string | null
  matrix_status: string | null
  matrix_labeler_version: string | null
  reference_contract_version: string | null
  reference_candidate_count: number | string | null
  expected_cell_count: number | string | null
  persisted_cell_count: number | string | null
  matrix_contract_rows: number | string | null
  reference_contract_rows: number | string | null
  reference_projection_rows: number | string | null
  challenger_projection_rows: number | string | null
  matched_rows: number | string | null
  threshold_evidence_rows: number | string | null
  projected_threshold_rows: number | string | null
}

export async function auditFormalStrategyEvidenceFrontier(
  learningDb: D1Database,
  opsDb: D1Database,
  marketDb: D1Database,
  matureSignalDate: string | null,
): Promise<{ readyDates: string[]; backlog: Array<{ date: string; blockers: string[] }>; exclusions: HistoricalEvidenceExclusion[] }> {
  if (!matureSignalDate || matureSignalDate < STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE) {
    return { readyDates: [], backlog: [], exclusions: [] }
  }
  const heads = await opsDb.prepare(`
    SELECT substr(logical_run_key, 10, 10) signal_date, run_id producer_run_id
      FROM canonical_run_heads
     WHERE logical_run_key LIKE 'screener:%:TW:production:market_screener'
       AND substr(logical_run_key, 10, 10) BETWEEN ? AND ?
     ORDER BY signal_date
  `).bind(
    STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE,
    matureSignalDate,
  ).all<{ signal_date: string; producer_run_id: string }>()
  const sessions = await marketDb.prepare(`
    SELECT session_date
      FROM market_trading_sessions
     WHERE session_date BETWEEN ? AND ?
     ORDER BY session_date
  `).bind(
    STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE,
    matureSignalDate,
  ).all<{ session_date: string }>()
  // Summarised runs answer the matrix counts from the run header; older runs
  // count their cells (strategyLabelMatrixRunSummary.ts).
  const rows: FormalClosureRow[] = []
  const canonicalHeads = heads.results ?? []
  for (let offset = 0; offset < canonicalHeads.length; offset += 16) {
    const page = canonicalHeads.slice(offset, offset + 16)
    const values = page.map(() => '(?, ?)').join(', ')
    const binds = page.flatMap((head) => [head.signal_date, head.producer_run_id])
    const result = await learningDb.prepare(buildFormalFrontierClosureSql(values)).bind(
      ...binds,
      STRATEGY_ROUTE_AFFINITY_VERSION,
      STRATEGY_ROUTE_AFFINITY_VERSION,
      STRATEGY_ROUTE_AFFINITY_VERSION,
    ).all<FormalClosureRow>()
    rows.push(...(result.results ?? []))
  }
  const readyDates: string[] = []
  const dispositions = await loadHistoricalEvidenceExclusions(learningDb, STRATEGY_EVIDENCE_V5_LIVE_FRONTIER_START_DATE, matureSignalDate)
  const exclusions: HistoricalEvidenceExclusion[] = []
  const canonicalHeadDates = new Set(canonicalHeads.map((head) => head.signal_date))
  const backlog: Array<{ date: string; blockers: string[] }> = (sessions.results ?? [])
    .filter((row) => !canonicalHeadDates.has(row.session_date))
    .map((row) => ({ date: row.session_date, blockers: ['formal_canonical_head_missing'] }))
  for (const disposition of dispositions) {
    if (validHistoricalEvidenceExclusion(disposition) && !canonicalHeadDates.has(disposition.signal_date)) {
      const index = backlog.findIndex(row => row.date === disposition.signal_date
        && row.blockers.length === 1 && row.blockers[0] === 'formal_canonical_head_missing')
      if (index >= 0) {
        backlog.splice(index,1)
        exclusions.push(disposition)
      }
    } else {
      backlog.push({date:disposition.signal_date,blockers:['historical_exclusion_invalid_or_source_reappeared']})
    }
  }
  let decisionLogReleasedFloor: string | null = null
  let decisionLogReleasedFloorUnreadable = false
  if (rows.some((row) => row.ledger_status != null && row.ledger_status !== 'success')) {
    try {
      decisionLogReleasedFloor = await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET)
    } catch {
      decisionLogReleasedFloorUnreadable = true
    }
  }
  for (const row of rows) {
    const blockers: string[] = []
    const referenceRows = Number(row.reference_candidate_count ?? 0)
    const expectedRows = Number(row.expected_cell_count ?? 0)
    const matchedRows = Number(row.matched_rows ?? 0)
    const supportedContract = row.reference_contract_version === SELECTION_REFERENCE_CONTRACT_VERSION
      || row.reference_contract_version === SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION
    const supportedLabeler = [
      STRATEGY_FORMAL_LABELER_VERSION,
      STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
      STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
      STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
    ].includes(String(row.matrix_labeler_version ?? '') as any)
    if (
      row.ledger_status != null
      && row.ledger_status !== 'success'
      && decisionLogDateReleased(row.signal_date, decisionLogReleasedFloor)
    ) {
      const statusToken = String(row.ledger_status).trim().toLowerCase().replace(/[^a-z0-9_]+/g, '_') || 'unknown'
      blockers.push(
        `formal_ledger_${statusToken}_past_released_floor(已過放行界線，無法自動補建;floor=${decisionLogReleasedFloor})`,
      )
    } else if (
      row.ledger_status !== 'success'
      || row.ledger_labeler_version !== STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION
      || row.evaluation_contract_version !== 'strategy-evaluation-v2'
    ) {
      blockers.push('formal_ledger_not_closed')
      if (row.ledger_status != null && row.ledger_status !== 'success' && decisionLogReleasedFloorUnreadable) {
        blockers.push('formal_ledger_released_floor_unreadable')
      }
    }
    if (
      row.ledger_producer_run_id !== row.producer_run_id
      || row.source_reference_contract_version !== row.reference_contract_version
      || !String(row.production_policy_id ?? '').trim()
      || !/^\d{4}-\d{2}-\d{2}$/.test(String(row.production_policy_knowledge_cutoff_date ?? ''))
      || String(row.production_policy_knowledge_cutoff_date) >= row.signal_date
      || !/^[a-f0-9]{64}$/.test(String(row.production_policy_checksum ?? ''))
      || !String(row.production_policy_source_contract ?? '').trim()
      || Number(row.production_policy_rows ?? 0) !== 1
    ) blockers.push('formal_ledger_lineage_invalid')
    if (row.matrix_status !== 'ready' || !supportedContract || !supportedLabeler) {
      blockers.push('formal_matrix_lineage_invalid')
    }
    if (
      referenceRows <= 0
      || expectedRows <= 0
      || Number(row.persisted_cell_count ?? 0) !== expectedRows
      || Number(row.matrix_contract_rows ?? 0) !== expectedRows
      || Number(row.reference_contract_rows ?? 0) !== referenceRows
    ) blockers.push('formal_matrix_coverage_incomplete')
    if (
      Number(row.reference_projection_rows ?? 0) !== referenceRows
      || Number(row.challenger_projection_rows ?? 0) !== expectedRows
      || matchedRows <= 0
      || Number(row.threshold_evidence_rows ?? 0) !== matchedRows
      || Number(row.projected_threshold_rows ?? 0) !== matchedRows
    ) blockers.push('formal_affinity_projection_incomplete')
    if (blockers.length) backlog.push({ date: row.signal_date, blockers })
    else if (!dispositions.some(d => d.signal_date === row.signal_date)) readyDates.push(row.signal_date)
  }
  readyDates.sort()
  backlog.sort((left, right) => left.date.localeCompare(right.date))
  return { readyDates, backlog, exclusions }
}


// Each head date's matrix cells are read once (matrix_counts). Five correlated
// COUNTs re-read the date's cells once each: the matrix key prefix is
// signal_date alone, so every COUNT walked all producers' cells of the date
// (~22k cells per producer, 60+ frontier dates per closure). A canonical head
// has at most one matrix run (producer_run_id is its key) and one ledger row
// (signal_date is its key), so every count keeps its former value; a head
// without matrix cells keeps 0. Bind order: the head pairs, the affinity
// version twice for matrix_counts, then once for reference_projection_rows.
// A head whose run header carries a usable summary (learning 0065) is read from
// the header and skips matrix_counts entirely.
export function buildFormalFrontierClosureSql(values: string): string {
  const SUMMARY_USABLE = matrixRunSummaryUsableInline('mr', STRATEGY_ROUTE_AFFINITY_VERSION)
  return `
      WITH target(signal_date, producer_run_id) AS (VALUES ${values}),
      -- Summarised heads leave before the cell join. Filtering them after it
      -- still read every cell of each date (831k rows, 12.6 s per 16-head page
      -- on 2026-11-18).
      cell_heads AS MATERIALIZED (
        SELECT DISTINCT t.signal_date, t.producer_run_id
          FROM target t
          LEFT JOIN strategy_label_matrix_runs_v4 mr
            ON mr.signal_date=t.signal_date AND mr.producer_run_id=t.producer_run_id
         WHERE NOT COALESCE(${SUMMARY_USABLE}, 0)
      ),
      matrix_counts AS MATERIALIZED (
        SELECT t.signal_date, t.producer_run_id,
               SUM(CASE WHEN m.labeler_version=mr.labeler_version
                         AND m.strategy_registry_checksum=mr.strategy_registry_checksum
                         AND m.reference_contract_version=mr.reference_contract_version
                        THEN 1 ELSE 0 END) matrix_contract_rows,
               SUM(CASE WHEN m.challenger_affinity_version=? THEN 1 ELSE 0 END) challenger_projection_rows,
               SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END) matched_rows,
               SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0
                        THEN 1 ELSE 0 END) threshold_evidence_rows,
               SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0
                         AND m.challenger_affinity_version=?
                        THEN 1 ELSE 0 END) projected_threshold_rows
          FROM cell_heads t
          JOIN strategy_label_matrix_v4 m
            ON m.signal_date=t.signal_date AND m.producer_run_id=t.producer_run_id
          LEFT JOIN strategy_label_matrix_runs_v4 mr
            ON mr.signal_date=t.signal_date AND mr.producer_run_id=t.producer_run_id
         GROUP BY t.signal_date, t.producer_run_id
      )
      SELECT t.signal_date, t.producer_run_id,
             e.status ledger_status, e.labeler_version ledger_labeler_version,
             e.evaluation_contract_version,
             e.producer_run_id ledger_producer_run_id,
             e.source_reference_contract_version,
             e.production_policy_id,
             e.production_policy_knowledge_cutoff_date,
             e.production_policy_checksum,
             e.production_policy_source_contract,
             (SELECT COUNT(*) FROM strategy_production_policy_history_v1 p
               WHERE p.policy_id=e.production_policy_id
                 AND p.knowledge_cutoff_date=e.production_policy_knowledge_cutoff_date
                 AND p.checksum=e.production_policy_checksum
                 AND p.status='active') production_policy_rows,
             mr.status matrix_status, mr.labeler_version matrix_labeler_version,
             mr.reference_contract_version, mr.reference_candidate_count,
             mr.expected_cell_count, mr.persisted_cell_count,
             CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_contract_rows ELSE COALESCE(c.matrix_contract_rows, 0) END matrix_contract_rows,
             (SELECT COUNT(*) FROM selection_reference_snapshots_v1 r
               WHERE r.signal_date=t.signal_date AND r.producer_run_id=t.producer_run_id
                 AND r.hard_gate_passed=1
                 AND r.strategy_labeler_version=mr.labeler_version
                 AND r.strategy_registry_checksum=mr.strategy_registry_checksum
                 AND r.feature_contract_version=mr.reference_contract_version) reference_contract_rows,
             (SELECT COUNT(*) FROM selection_reference_snapshots_v1 r
               WHERE r.signal_date=t.signal_date AND r.producer_run_id=t.producer_run_id
                 AND r.hard_gate_passed=1
                 AND r.strategy_challenger_affinity_version=?) reference_projection_rows,
             CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_challenger_projection_rows ELSE COALESCE(c.challenger_projection_rows, 0) END challenger_projection_rows,
             CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_matched_rows ELSE COALESCE(c.matched_rows, 0) END matched_rows,
             CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_threshold_evidence_rows ELSE COALESCE(c.threshold_evidence_rows, 0) END threshold_evidence_rows,
             CASE WHEN ${SUMMARY_USABLE} THEN mr.summary_projected_threshold_rows ELSE COALESCE(c.projected_threshold_rows, 0) END projected_threshold_rows
        FROM target t
        LEFT JOIN strategy_label_matrix_runs_v4 mr
          ON mr.signal_date=t.signal_date AND mr.producer_run_id=t.producer_run_id
        LEFT JOIN strategy_evidence_rebuild_runs_v5 e ON e.signal_date=t.signal_date
        LEFT JOIN matrix_counts c
          ON c.signal_date=t.signal_date AND c.producer_run_id=t.producer_run_id
       ORDER BY t.signal_date
  `
}

// Diagnostic only (the closure fails either way): one screener_funnel_runs row by its key. Returns
// the error_type the screener recorded when the run's similarity artifact write failed, else null.
async function loadSimilarityPersistFailure(opsDb: D1Database, producerRunId: string): Promise<string | null> {
  try {
    return await readSimilarityPersistFailure(opsDb, producerRunId)
  } catch {
    return null
  }
}

async function readSimilarityPersistFailure(opsDb: D1Database, producerRunId: string): Promise<string | null> {
  const row = await opsDb.prepare(`
    SELECT json_extract(metadata, '$.strategyCandidatePool.strategy_similarity_evidence_status') status,
           json_extract(metadata, '$.strategyCandidatePool.strategy_similarity_blocked_reason') reason
      FROM screener_funnel_runs
     WHERE run_id=?
     LIMIT 1
  `).bind(producerRunId).first<{ status: string | null; reason: string | null }>()
  if (row?.status !== 'persist_failed') return null
  const match = /^strategy_redundancy_artifact_persist_failed:\d{4}-\d{2}-\d{2}:([a-z0-9_]+):/.exec(String(row.reason ?? ''))
  return match?.[1] ?? 'unknown'
}

function dateOnly(value: unknown): string {
  const date = String(value ?? '').slice(0, 10)
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw new Error(`invalid_evening_chain_closure_date:${value}`)
  return date
}

export { resolveExpectedMatureSignalDate } from './matureSelectionEvidenceRecovery'

export async function auditEveningChainEvidenceClosure(
  env: Bindings,
  businessDateInput: string,
  producerRunIdInput: string,
  options: {
    requireSectorBreadth?: boolean
    learningDb?: D1Database
    pacer?: LearningReadPacer
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: Omit<LearningReadPacingOptions, 'stage' | 'pagePauseMs' | 'assertLease'>
  } = {},
): Promise<EveningChainEvidenceClosure> {
  const businessDate = dateOnly(businessDateInput)
  const producerRunId = String(producerRunIdInput ?? '').trim()
  if (!producerRunId) throw new Error('evening_chain_closure_producer_run_id_missing')
  const marketDb = databaseForDataDomain(env, 'market')
  const rawLearningDb = options.learningDb ?? databaseForDataDomain(env, 'learning')
  const shouldWrapPacer = !options.learningDb && Boolean(
    options.pacer || options.pacing || options.assertLease || options.pagePauseMs !== undefined,
  )
  const ownsPacer = shouldWrapPacer && !options.pacer
  const pacer = shouldWrapPacer
    ? (options.pacer ?? createLearningReadPacer({
        ...options.pacing,
        stage: 'before_promotion',
        pagePauseMs: options.pagePauseMs,
        assertLease: options.assertLease,
      }))
    : null
  const learningDb = pacer ? createPacedLearningD1(rawLearningDb, pacer) : rawLearningDb
  const learningDbPaced = Boolean(options.learningDb || pacer)
  const pacedEnv: Bindings = learningDbPaced
    ? ({ ...env, LEARNING_DB: learningDb, DB: learningDb } as Bindings)
    : env
  const opsDb = databaseForDataDomain(env, 'ops')
  let completed = false
  try {

  const current = await learningDb.prepare(`
    SELECT COUNT(*) reference_rows,
           SUM(CASE WHEN r.stock_id IS NOT NULL THEN 1 ELSE 0 END) identity_rows,
           SUM(CASE WHEN r.evidence_artifact_id IS NOT NULL THEN 1 ELSE 0 END) artifact_rows,
           SUM(CASE WHEN r.decision_evidence_reconciled_at IS NOT NULL THEN 1 ELSE 0 END) reconciled_rows,
           SUM(CASE WHEN r.strategy_challenger_affinity_version=? THEN 1 ELSE 0 END) reference_projection_rows
      FROM selection_reference_snapshots_v1 r
     WHERE r.signal_date=?
       AND r.hard_gate_passed=1
       AND r.feature_contract_version=?
       AND r.producer_run_id=?
       AND EXISTS (
         SELECT 1 FROM strategy_label_matrix_runs_v4 mr
          WHERE mr.signal_date=r.signal_date
            AND mr.producer_run_id=r.producer_run_id
            AND mr.status='ready'
            AND mr.reference_contract_version=?
            AND mr.labeler_version IN (?, ?, ?)
            AND mr.labeler_version=r.strategy_labeler_version
       )
  `).bind(
    STRATEGY_ROUTE_AFFINITY_VERSION,
    businessDate,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    producerRunId,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    STRATEGY_FORMAL_LABELER_VERSION,
    STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
  ).first<any>()
  const referenceRows = Number(current?.reference_rows ?? 0)
  const referenceIdentityRows = Number(current?.identity_rows ?? 0)
  const referenceArtifactRows = Number(current?.artifact_rows ?? 0)
  const decisionReconciledRows = Number(current?.reconciled_rows ?? 0)
  const referenceProjectionRows = Number(current?.reference_projection_rows ?? 0)
  if (referenceRows <= 0) throw new Error(`evening_chain_reference_universe_missing:${businessDate}`)
  if (referenceIdentityRows !== referenceRows) {
    throw new Error(`evening_chain_reference_identity_incomplete:${referenceIdentityRows}/${referenceRows}`)
  }
  if (referenceArtifactRows !== referenceRows) {
    throw new Error(`evening_chain_reference_artifact_incomplete:${referenceArtifactRows}/${referenceRows}`)
  }
  if (decisionReconciledRows !== referenceRows) {
    throw new Error(`evening_chain_decision_reconciliation_incomplete:${decisionReconciledRows}/${referenceRows}`)
  }

  // One pass over the run's cells within its signal_date, the matrix key
  // prefix; matrix cells always carry their run's signal_date. Five COUNTs
  // filtered by producer_run_id alone scanned the whole matrix (7.56M rows per
  // call on 2026-11-12).
  // A summarised run (strategyLabelMatrixRunSummary.ts) answers from its
  // header with one PK lookup; older runs take the cell pass below.
  const matrixHeader = await learningDb.prepare(`
    SELECT mr.expected_cell_count, mr.persisted_cell_count,
           ${matrixRunSummaryUsable('mr')} AS summary_usable,${MATRIX_RUN_SUMMARY_SELECT}
      FROM strategy_label_matrix_runs_v4 mr
     WHERE mr.producer_run_id=? AND mr.signal_date=? AND mr.status='ready'
       AND mr.reference_contract_version=?
       AND mr.labeler_version IN (?, ?, ?)
  `).bind(
    matrixRunSummaryVersion(STRATEGY_ROUTE_AFFINITY_VERSION),
    producerRunId,
    businessDate,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    STRATEGY_FORMAL_LABELER_VERSION,
    STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
  ).first<any>()
  const matrixSummary = matrixRunSummaryCounts(matrixHeader)
  const matrix = matrixSummary ? {
    expected_cell_count: matrixHeader.expected_cell_count,
    persisted_cell_count: matrixHeader.persisted_cell_count,
    matrix_rows: matrixSummary.matrixRows,
    matched_rows: matrixSummary.matchedRows,
    threshold_evidence_rows: matrixSummary.thresholdEvidenceRows,
    challenger_projection_rows: matrixSummary.challengerProjectionRows,
    projected_threshold_rows: matrixSummary.projectedThresholdRows,
  } : await learningDb.prepare(`
    SELECT r.expected_cell_count, r.persisted_cell_count,
           COUNT(m.producer_run_id) matrix_rows,
           SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END) matched_rows,
           SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0 THEN 1 ELSE 0 END) threshold_evidence_rows,
           SUM(CASE WHEN m.challenger_affinity_version=? THEN 1 ELSE 0 END) challenger_projection_rows,
           SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0 AND m.challenger_affinity_version=? THEN 1 ELSE 0 END) projected_threshold_rows
      FROM strategy_label_matrix_runs_v4 r
      LEFT JOIN strategy_label_matrix_v4 m
        ON m.signal_date=r.signal_date AND m.producer_run_id=r.producer_run_id
       AND m.labeler_version=r.labeler_version
     WHERE r.signal_date=? AND r.status='ready' AND r.producer_run_id=?
       AND r.reference_contract_version=?
       AND r.labeler_version IN (?, ?, ?)
     GROUP BY r.producer_run_id
     LIMIT 1
  `).bind(
    STRATEGY_ROUTE_AFFINITY_VERSION,
    STRATEGY_ROUTE_AFFINITY_VERSION,
    businessDate,
    producerRunId,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    STRATEGY_FORMAL_LABELER_VERSION,
    STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
  ).first<any>()
  const matrixRows = Number(matrix?.matrix_rows ?? 0)
  const expectedMatrixRows = Number(matrix?.expected_cell_count ?? 0)
  const matchedMatrixRows = Number(matrix?.matched_rows ?? 0)
  const thresholdEvidenceRows = Number(matrix?.threshold_evidence_rows ?? 0)
  const challengerProjectionRows = Number(matrix?.challenger_projection_rows ?? 0)
  const projectedThresholdRows = Number(matrix?.projected_threshold_rows ?? 0)
  if (
    expectedMatrixRows <= 0
    || Number(matrix?.persisted_cell_count ?? 0) !== expectedMatrixRows
    || matrixRows !== expectedMatrixRows
  ) {
    throw new Error(`evening_chain_strategy_matrix_incomplete:${matrixRows}/${expectedMatrixRows}`)
  }

  if (matchedMatrixRows <= 0 || thresholdEvidenceRows !== matchedMatrixRows) {
    throw new Error(`evening_chain_threshold_margin_evidence_incomplete:${thresholdEvidenceRows}/${matchedMatrixRows}`)
  }
  if (referenceProjectionRows !== referenceRows || challengerProjectionRows !== expectedMatrixRows || projectedThresholdRows !== matchedMatrixRows) {
    throw new Error(`evening_chain_challenger_affinity_projection_incomplete:${referenceProjectionRows}/${referenceRows}:${challengerProjectionRows}/${expectedMatrixRows}:${projectedThresholdRows}/${matchedMatrixRows}`)
  }


  const similarity = await learningDb.prepare(`
    SELECT status, evidence_artifact_id
      FROM strategy_redundancy_artifacts_v1
     WHERE as_of_date=?
     ORDER BY created_at DESC
     LIMIT 1
  `).bind(businessDate).first<{ status: string; evidence_artifact_id: string | null }>()
  if (!similarity?.evidence_artifact_id || !['pass', 'pending_maturity', 'fail'].includes(String(similarity.status))) {
    // The screener keeps its candidates when the artifact write fails after its retries and marks
    // the run persist_failed; name that here. The reason keeps the _incomplete token, which the
    // strategy-learning watchdog matches to hold redispatch until the artifact exists.
    const persistFailure = await loadSimilarityPersistFailure(opsDb, producerRunId)
    throw new Error(
      `evening_chain_similarity_artifact_incomplete:${businessDate}`
      + (persistFailure ? `:persist_failed:${persistFailure}` : ''),
    )
  }

  const sector = await marketDb.prepare(`
    SELECT COUNT(*) sector_rows,
           SUM(CASE
             WHEN stock_count IS NOT NULL AND stock_count>0
              AND up_count IS NOT NULL
              AND turnover_value IS NOT NULL
              AND turnover_share IS NOT NULL
              AND turnover_share_delta IS NOT NULL
             THEN 1 ELSE 0 END
           ) breadth_rows
      FROM sector_flow
     WHERE date=? AND pit_lineage_version='sector-flow-pit-v1'
  `).bind(businessDate).first<any>()
  const sectorRows = Number(sector?.sector_rows ?? 0)
  const sectorBreadthRows = Number(sector?.breadth_rows ?? 0)
  if (options.requireSectorBreadth !== false && (sectorRows <= 0 || sectorBreadthRows !== sectorRows)) {
    throw new Error(`evening_chain_sector_breadth_incomplete:${sectorBreadthRows}/${sectorRows}`)
  }

  const matureSignalDate = await resolveExpectedMatureSignalDate(env, businessDate)
  let matureReferenceRows = 0
  let priceHorizonRows = 0
  let priceHorizonUnavailableRows = 0
  let canonicalLabelRows = 0
  let canonicalUnavailableRows = 0
  if (matureSignalDate) {
    const matureHead = await opsDb.prepare(`
      SELECT run_id
        FROM canonical_run_heads
       WHERE logical_run_key=?
       LIMIT 1
    `).bind(
      `screener:${matureSignalDate}:TW:production:market_screener`,
    ).first<{ run_id: string | null }>()
    const matureProducerRunId = String(matureHead?.run_id ?? '').trim()
    if (!matureProducerRunId) {
      throw new Error(`evening_chain_mature_canonical_head_missing:${matureSignalDate}`)
    }
    // Summarised runs: every cell matched the header's labeler and contract,
    // so the cell count and the labeler check come from the header.
    const matureSummaryUsable = matrixRunSummaryUsableInline('mr', STRATEGY_ROUTE_AFFINITY_VERSION)
    const matureMatrix = await learningDb.prepare(`
      SELECT reference_candidate_count, expected_cell_count, persisted_cell_count,
             labeler_version, reference_contract_version,
             CASE WHEN ${matureSummaryUsable} THEN mr.summary_matrix_rows ELSE
             (SELECT COUNT(*) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=mr.signal_date AND m.producer_run_id=mr.producer_run_id
                 AND m.labeler_version=mr.labeler_version
                 AND m.reference_contract_version=mr.reference_contract_version) END matrix_rows,
             (SELECT COUNT(*) FROM selection_reference_snapshots_v1 r
               WHERE r.signal_date=mr.signal_date AND r.producer_run_id=mr.producer_run_id
                 AND r.hard_gate_passed=1
                 AND r.strategy_labeler_version=mr.labeler_version
                 AND r.feature_contract_version=mr.reference_contract_version) reference_contract_rows
        FROM strategy_label_matrix_runs_v4 mr
       WHERE signal_date=? AND producer_run_id=? AND status='ready'
         AND (
           (reference_contract_version=? AND labeler_version IN (?, ?, ?))
           OR
           (reference_contract_version=? AND labeler_version IN (?, ?))
         )
         AND (${matureSummaryUsable} OR NOT EXISTS (
           SELECT 1 FROM strategy_label_matrix_v4 m
            WHERE m.signal_date=mr.signal_date AND m.producer_run_id=mr.producer_run_id
              AND m.labeler_version<>mr.labeler_version
         ))
       LIMIT 1
    `).bind(
      matureSignalDate,
      matureProducerRunId,
      SELECTION_REFERENCE_CONTRACT_VERSION,
      STRATEGY_FORMAL_LABELER_VERSION,
      STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
      STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
      SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION,
      STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
      STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
    ).first<any>()
    const matureReferenceContractVersion = String(matureMatrix?.reference_contract_version ?? '')
    if (
      Number(matureMatrix?.reference_candidate_count ?? 0) <= 0
      || Number(matureMatrix?.expected_cell_count ?? 0) <= 0
      || Number(matureMatrix?.persisted_cell_count ?? 0) !== Number(matureMatrix?.expected_cell_count ?? 0)
      || Number(matureMatrix?.matrix_rows ?? 0) !== Number(matureMatrix?.expected_cell_count ?? 0)
      || Number(matureMatrix?.reference_contract_rows ?? 0) !== Number(matureMatrix?.reference_candidate_count ?? 0)
    ) {
      throw new Error(`evening_chain_mature_strategy_matrix_incomplete:${matureSignalDate}`)
    }
    const coverage = await learningDb.prepare(`
      SELECT
        COUNT(*) reference_rows,
        SUM(CASE WHEN EXISTS (
          SELECT 1 FROM price_horizon_labels_v1 p
           WHERE p.price_date=r.signal_date AND p.stock_id=r.stock_id
             AND p.projection_version=?
        ) THEN 1 ELSE 0 END) horizon_rows,
        SUM(CASE WHEN EXISTS (
          SELECT 1 FROM price_horizon_label_rejections_v1 p
           WHERE p.price_date=r.signal_date AND p.stock_id=r.stock_id
             AND p.projection_version=?
        ) THEN 1 ELSE 0 END) horizon_unavailable_rows,
        SUM(CASE WHEN EXISTS (
          SELECT 1 FROM canonical_selection_labels_v4 l
           WHERE l.signal_date=r.signal_date AND l.symbol=r.symbol
             AND l.producer_run_id=r.producer_run_id
             AND l.label_schema_version=?
             AND l.reference_contract_version=?
             AND l.adjustment_source=?
        ) THEN 1 ELSE 0 END) label_rows,
        SUM(CASE WHEN EXISTS (
          SELECT 1 FROM canonical_selection_label_rejections_v4 x
           WHERE x.signal_date=r.signal_date AND x.symbol=r.symbol
             AND x.producer_run_id=r.producer_run_id
        ) THEN 1 ELSE 0 END) label_unavailable_rows
        FROM selection_reference_snapshots_v1 r
       WHERE r.signal_date=? AND r.hard_gate_passed=1
         AND r.feature_contract_version=?
         AND r.producer_run_id=?
         AND r.strategy_labeler_version=?
    `).bind(
      PRICE_HORIZON_PROJECTION_VERSION,
      PRICE_HORIZON_PROJECTION_VERSION,
      CANONICAL_SELECTION_LABEL_SCHEMA_VERSION,
      matureReferenceContractVersion,
      CANONICAL_SELECTION_ADJUSTMENT_SOURCE,
      matureSignalDate,
      matureReferenceContractVersion,
      matureProducerRunId,
      String(matureMatrix?.labeler_version ?? ''),
    ).first<any>()
    matureReferenceRows = Number(coverage?.reference_rows ?? 0)
    priceHorizonRows = Number(coverage?.horizon_rows ?? 0)
    priceHorizonUnavailableRows = Number(coverage?.horizon_unavailable_rows ?? 0)
    canonicalLabelRows = Number(coverage?.label_rows ?? 0)
    canonicalUnavailableRows = Number(coverage?.label_unavailable_rows ?? 0)
    const projection = await opsDb.prepare(`
      SELECT status, candidate_count, materialized_count, rejected_count
        FROM price_horizon_projection_status
       WHERE signal_date=? AND projection_version=?
    `).bind(matureSignalDate, PRICE_HORIZON_PROJECTION_VERSION).first<any>()
    const projectionMaterialized = Number(projection?.materialized_count ?? 0)
    const projectionRejected = Number(projection?.rejected_count ?? 0)
    const projectionCandidates = Number(projection?.candidate_count ?? 0)
    const projectionCoverageComplete = ['success', 'incomplete'].includes(String(projection?.status ?? ''))
      && projectionCandidates === matureReferenceRows
      && projectionMaterialized === priceHorizonRows
      && projectionRejected === priceHorizonUnavailableRows
      && projectionMaterialized + projectionRejected === projectionCandidates
    if (
      matureReferenceRows <= 0
      || !projectionCoverageComplete
      || priceHorizonRows + priceHorizonUnavailableRows !== matureReferenceRows
      || canonicalLabelRows + canonicalUnavailableRows !== matureReferenceRows
    ) {
      throw new Error(
        `evening_chain_mature_evidence_incomplete:${matureSignalDate}:reference=${matureReferenceRows}`
        + `:horizon=${priceHorizonRows}:horizon_unavailable=${priceHorizonUnavailableRows}`
        + `:labels=${canonicalLabelRows}:label_unavailable=${canonicalUnavailableRows}`
        + `:projection=${projection?.status ?? 'missing'}`,
      )
    }
  }

  const matureBacklog = await inspectMatureSelectionEvidenceGaps(
    pacedEnv,
    businessDate,
    learningDbPaced ? { learningDbPaced: true } : {},
  )
  const recoverableBacklog = matureBacklog.gaps.filter(isMatureSelectionEvidenceGapRecoverable)
  if (recoverableBacklog.length > 0) {
    throw new Error(
      `evening_chain_mature_evidence_backlog:${recoverableBacklog.map((gap) => (
        `${gap.signalDate}:${gap.blockers.join('|')}`
      )).join(',')}`,
    )
  }
  const formalFrontier = await auditFormalStrategyEvidenceFrontier(
    learningDb,
    opsDb,
    marketDb,
    matureSignalDate,
  )
  if (formalFrontier.backlog.length > 0) {
    throw new Error(
      `evening_chain_formal_evidence_backlog:${formalFrontier.backlog.map((row) => (
        `${row.date}:${row.blockers.join('|')}`
      )).join(',')}`,
    )
  }

  completed = true
  return {
    businessDate,
    referenceRows,
    referenceIdentityRows,
    referenceArtifactRows,
    decisionReconciledRows,
    referenceProjectionRows,
    matrixRows,
    expectedMatrixRows,
    matchedMatrixRows,
    thresholdEvidenceRows,
    challengerProjectionRows,
    projectedThresholdRows,
    similarityArtifactStatus: String(similarity.status),
    sectorRows,
    sectorBreadthRows,
    matureSignalDate,
    matureReferenceRows,
    priceHorizonRows,
    priceHorizonUnavailableRows,
    canonicalLabelRows,
    canonicalUnavailableRows,
    matureBacklogDates: recoverableBacklog.map((gap) => gap.signalDate),
    matureBlockedDates: matureBacklog.gaps.filter((gap) => !isMatureSelectionEvidenceGapRecoverable(gap)).map((gap) => gap.signalDate),
    formalLatestClosureDate: formalFrontier.readyDates.at(-1) ?? null,
    formalReadyDates: formalFrontier.readyDates,
    formalBacklogDates: formalFrontier.backlog.map((row) => row.date),
    formalExcludedDates: formalFrontier.exclusions.map(row => row.signal_date),
    historicalCoverage: formalFrontier.exclusions.length ? 'known_missing_source' : 'complete',
  }
  } finally {
    if (ownsPacer && pacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

export function summarizeEveningChainEvidenceClosure(audit: EveningChainEvidenceClosure): string {
  return [
    `reference_identity=${audit.referenceIdentityRows}/${audit.referenceRows}`,
    `strategy_matrix=${audit.matrixRows}/${audit.expectedMatrixRows}`,
    `threshold_margin=${audit.thresholdEvidenceRows}/${audit.matchedMatrixRows}`,
    `threshold_projection=${audit.projectedThresholdRows}/${audit.matchedMatrixRows}:matrix=${audit.challengerProjectionRows}/${audit.expectedMatrixRows}:reference=${audit.referenceProjectionRows}/${audit.referenceRows}`,
    `similarity_artifact=${audit.similarityArtifactStatus}`,
    `sector_breadth=${audit.sectorBreadthRows}/${audit.sectorRows}`,
    `mature_date=${audit.matureSignalDate ?? 'none'}`,
    `price_horizon=${audit.priceHorizonRows}+${audit.priceHorizonUnavailableRows}/${audit.matureReferenceRows}`,
    `canonical_labels=${audit.canonicalLabelRows}+${audit.canonicalUnavailableRows}/${audit.matureReferenceRows}`,
    `mature_blocked=${audit.matureBlockedDates.join(',') || 'none'}`,
    `mature_backlog=${audit.matureBacklogDates.join(',') || 'none'}`,
    `formal_latest=${audit.formalLatestClosureDate ?? 'none'}`,
    `formal_ready=${audit.formalReadyDates.join(',') || 'none'}`,
    `formal_backlog=${audit.formalBacklogDates.join(',') || 'none'}`,
    `historical_excluded=${audit.formalExcludedDates?.join(',') || 'none'}`,
    `historical_coverage=${audit.historicalCoverage ?? 'complete'}`,
  ].join(' ')
}

// ── Card #954 (P1 learning Batch 3): PG-native SQL (additive; D1 unchanged) ──
// Read-only module (13 SELECT statements, 0 writes).
// - Uses real production `matrixRunSummaryUsable` / `matrixRunSummaryUsableInline` /
//   `MATRIX_RUN_SUMMARY_SELECT` fragments (Rule #5) converted to PG boolean semantics.
// - `EVENING_CHAIN_SIMILARITY_PERSIST_FAILURE_PG_SQL` parses `metadata` ONCE in a
//   `MATERIALIZED` CTE (Card #979 / duplicate JSON parsing rule).
// - `EVENING_CHAIN_FORMAL_CANONICAL_HEADS_PG_SQL` uses `ILIKE` matching SQLite `LIKE`.

export const EVENING_CHAIN_FORMAL_CANONICAL_HEADS_PG_SQL = `
SELECT substr(logical_run_key, 10, 10) AS signal_date, run_id AS producer_run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key ILIKE 'screener:%:TW:production:market_screener'
   AND substr(logical_run_key, 10, 10) BETWEEN $1 AND $2
 ORDER BY signal_date ASC, logical_run_key ASC
`.trim()

export const EVENING_CHAIN_FORMAL_TRADING_SESSIONS_PG_SQL = `
SELECT session_date
  FROM market.market_trading_sessions
 WHERE session_date BETWEEN $1 AND $2
 ORDER BY session_date ASC
`.trim()

export function buildFormalFrontierClosurePgSql(headCount: number): string {
  if (!Number.isInteger(headCount) || headCount < 1) {
    throw new Error(`formal_frontier_closure_invalid_head_count:${headCount}`)
  }
  const values = Array.from(
    { length: headCount },
    (_, i) => `($${i * 2 + 1}::text, $${i * 2 + 2}::text)`,
  ).join(', ')
  const pAff1 = `$${headCount * 2 + 1}`
  const pAff2 = `$${headCount * 2 + 2}`
  const pAff3 = `$${headCount * 2 + 3}`
  const summaryUsable = matrixRunSummaryUsableInline('mr', STRATEGY_ROUTE_AFFINITY_VERSION)
  return `
WITH target(signal_date, producer_run_id) AS (VALUES ${values}),
cell_heads AS MATERIALIZED (
  SELECT DISTINCT t.signal_date, t.producer_run_id
    FROM target t
    LEFT JOIN learning.strategy_label_matrix_runs_v4 mr
      ON mr.signal_date = t.signal_date AND mr.producer_run_id = t.producer_run_id
   WHERE NOT COALESCE(${summaryUsable}, FALSE)
),
matrix_counts AS MATERIALIZED (
  SELECT t.signal_date, t.producer_run_id,
         SUM(CASE WHEN m.labeler_version = mr.labeler_version
                   AND m.strategy_registry_checksum = mr.strategy_registry_checksum
                   AND m.reference_contract_version = mr.reference_contract_version
                  THEN 1 ELSE 0 END) AS matrix_contract_rows,
         SUM(CASE WHEN m.challenger_affinity_version = ${pAff1} THEN 1 ELSE 0 END) AS challenger_projection_rows,
         SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 THEN 1 ELSE 0 END) AS matched_rows,
         SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0
                  THEN 1 ELSE 0 END) AS threshold_evidence_rows,
         SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0
                   AND m.challenger_affinity_version = ${pAff2}
                  THEN 1 ELSE 0 END) AS projected_threshold_rows
    FROM cell_heads t
    JOIN learning.strategy_label_matrix_v4 m
      ON m.signal_date = t.signal_date AND m.producer_run_id = t.producer_run_id
    LEFT JOIN learning.strategy_label_matrix_runs_v4 mr
      ON mr.signal_date = t.signal_date AND mr.producer_run_id = t.producer_run_id
   GROUP BY t.signal_date, t.producer_run_id
)
SELECT t.signal_date, t.producer_run_id,
       e.status AS ledger_status, e.labeler_version AS ledger_labeler_version,
       e.evaluation_contract_version,
       e.producer_run_id AS ledger_producer_run_id,
       e.source_reference_contract_version,
       e.production_policy_id,
       e.production_policy_knowledge_cutoff_date,
       e.production_policy_checksum,
       e.production_policy_source_contract,
       (SELECT COUNT(*) FROM learning.strategy_production_policy_history_v1 p
         WHERE p.policy_id = e.production_policy_id
           AND p.knowledge_cutoff_date = e.production_policy_knowledge_cutoff_date
           AND p.checksum = e.production_policy_checksum
           AND p.status = 'active') AS production_policy_rows,
       mr.status AS matrix_status, mr.labeler_version AS matrix_labeler_version,
       mr.reference_contract_version, mr.reference_candidate_count,
       mr.expected_cell_count, mr.persisted_cell_count,
       CASE WHEN ${summaryUsable} THEN mr.summary_contract_rows ELSE COALESCE(c.matrix_contract_rows, 0) END AS matrix_contract_rows,
       (SELECT COUNT(*) FROM learning.selection_reference_snapshots_v1 r
         WHERE r.signal_date = t.signal_date AND r.producer_run_id = t.producer_run_id
           AND r.hard_gate_passed = 1
           AND r.strategy_labeler_version = mr.labeler_version
           AND r.strategy_registry_checksum = mr.strategy_registry_checksum
           AND r.feature_contract_version = mr.reference_contract_version) AS reference_contract_rows,
       (SELECT COUNT(*) FROM learning.selection_reference_snapshots_v1 r
         WHERE r.signal_date = t.signal_date AND r.producer_run_id = t.producer_run_id
           AND r.hard_gate_passed = 1
           AND r.strategy_challenger_affinity_version = ${pAff3}) AS reference_projection_rows,
       CASE WHEN ${summaryUsable} THEN mr.summary_challenger_projection_rows ELSE COALESCE(c.challenger_projection_rows, 0) END AS challenger_projection_rows,
       CASE WHEN ${summaryUsable} THEN mr.summary_matched_rows ELSE COALESCE(c.matched_rows, 0) END AS matched_rows,
       CASE WHEN ${summaryUsable} THEN mr.summary_threshold_evidence_rows ELSE COALESCE(c.threshold_evidence_rows, 0) END AS threshold_evidence_rows,
       CASE WHEN ${summaryUsable} THEN mr.summary_projected_threshold_rows ELSE COALESCE(c.projected_threshold_rows, 0) END AS projected_threshold_rows
  FROM target t
  LEFT JOIN learning.strategy_label_matrix_runs_v4 mr
    ON mr.signal_date = t.signal_date AND mr.producer_run_id = t.producer_run_id
  LEFT JOIN learning.strategy_evidence_rebuild_runs_v5 e ON e.signal_date = t.signal_date
  LEFT JOIN matrix_counts c
    ON c.signal_date = t.signal_date AND c.producer_run_id = t.producer_run_id
 ORDER BY t.signal_date ASC NULLS FIRST, t.producer_run_id ASC NULLS FIRST
`.trim()
}

export const EVENING_CHAIN_SIMILARITY_PERSIST_FAILURE_PG_SQL = `
WITH row_meta AS MATERIALIZED (
  SELECT CASE WHEN sv_compat.json_valid(metadata) THEN metadata::jsonb END AS m
    FROM ops.screener_funnel_runs
   WHERE run_id = $1
   ORDER BY run_id ASC
   LIMIT 1
)
SELECT m #>> '{strategyCandidatePool,strategy_similarity_evidence_status}' AS status,
       m #>> '{strategyCandidatePool,strategy_similarity_blocked_reason}' AS reason
  FROM row_meta
`.trim()

export const EVENING_CHAIN_CURRENT_REFERENCE_COUNTS_PG_SQL = `
SELECT COUNT(*) AS reference_rows,
       SUM(CASE WHEN r.stock_id IS NOT NULL THEN 1 ELSE 0 END) AS identity_rows,
       SUM(CASE WHEN r.evidence_artifact_id IS NOT NULL THEN 1 ELSE 0 END) AS artifact_rows,
       SUM(CASE WHEN r.decision_evidence_reconciled_at IS NOT NULL THEN 1 ELSE 0 END) AS reconciled_rows,
       SUM(CASE WHEN r.strategy_challenger_affinity_version = $1 THEN 1 ELSE 0 END) AS reference_projection_rows
  FROM learning.selection_reference_snapshots_v1 r
 WHERE r.signal_date = $2
   AND r.hard_gate_passed = 1
   AND r.feature_contract_version = $3
   AND r.producer_run_id = $4
   AND EXISTS (
     SELECT 1 FROM learning.strategy_label_matrix_runs_v4 mr
      WHERE mr.signal_date = r.signal_date
        AND mr.producer_run_id = r.producer_run_id
        AND mr.status = 'ready'
        AND mr.reference_contract_version = $5
        AND mr.labeler_version IN ($6, $7, $8)
        AND mr.labeler_version = r.strategy_labeler_version
   )
`.trim()

export const EVENING_CHAIN_MATRIX_HEADER_SUMMARY_PG_SQL = (() => {
  const usablePg = matrixRunSummaryUsable('mr').replace('?', '$1')
  return `
SELECT mr.expected_cell_count, mr.persisted_cell_count,
       (${usablePg})::integer AS summary_usable,${MATRIX_RUN_SUMMARY_SELECT}
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE mr.producer_run_id = $2
   AND mr.signal_date = $3
   AND mr.status = 'ready'
   AND mr.reference_contract_version = $4
   AND mr.labeler_version IN ($5, $6, $7)
`.trim()
})()

export const EVENING_CHAIN_MATRIX_CELL_FALLBACK_PG_SQL = `
SELECT r.expected_cell_count, r.persisted_cell_count,
       COUNT(m.producer_run_id) AS matrix_rows,
       SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 THEN 1 ELSE 0 END) AS matched_rows,
       SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0 THEN 1 ELSE 0 END) AS threshold_evidence_rows,
       SUM(CASE WHEN m.challenger_affinity_version = $1 THEN 1 ELSE 0 END) AS challenger_projection_rows,
       SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0 AND m.challenger_affinity_version = $2 THEN 1 ELSE 0 END) AS projected_threshold_rows
  FROM learning.strategy_label_matrix_runs_v4 r
  LEFT JOIN learning.strategy_label_matrix_v4 m
    ON m.signal_date = r.signal_date
   AND m.producer_run_id = r.producer_run_id
   AND m.labeler_version = r.labeler_version
 WHERE r.signal_date = $3
   AND r.status = 'ready'
   AND r.producer_run_id = $4
   AND r.reference_contract_version = $5
   AND r.labeler_version IN ($6, $7, $8)
 GROUP BY r.producer_run_id, r.expected_cell_count, r.persisted_cell_count
 ORDER BY r.producer_run_id ASC
 LIMIT 1
`.trim()

export const EVENING_CHAIN_SIMILARITY_ARTIFACT_PG_SQL = `
SELECT status, evidence_artifact_id
  FROM learning.strategy_redundancy_artifacts_v1
 WHERE as_of_date = $1
 ORDER BY created_at DESC NULLS LAST, status ASC NULLS FIRST, legacy_rowid ASC
 LIMIT 1
`.trim()

export const EVENING_CHAIN_SECTOR_BREADTH_PG_SQL = `
SELECT COUNT(*) AS sector_rows,
       SUM(CASE
         WHEN stock_count IS NOT NULL AND stock_count > 0
          AND up_count IS NOT NULL
          AND turnover_value IS NOT NULL
          AND turnover_share IS NOT NULL
          AND turnover_share_delta IS NOT NULL
         THEN 1 ELSE 0 END
       ) AS breadth_rows
  FROM market.sector_flow
 WHERE date = $1
   AND pit_lineage_version = 'sector-flow-pit-v1'
`.trim()

export const EVENING_CHAIN_MATURE_CANONICAL_HEAD_PG_SQL = `
SELECT run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key = $1
 ORDER BY logical_run_key ASC
 LIMIT 1
`.trim()

export const EVENING_CHAIN_MATURE_MATRIX_PG_SQL = (() => {
  const matureSummaryUsable = matrixRunSummaryUsableInline('mr', STRATEGY_ROUTE_AFFINITY_VERSION)
  return `
SELECT reference_candidate_count, expected_cell_count, persisted_cell_count,
       labeler_version, reference_contract_version,
       CASE WHEN ${matureSummaryUsable} THEN mr.summary_matrix_rows ELSE
       (SELECT COUNT(*) FROM learning.strategy_label_matrix_v4 m
         WHERE m.signal_date = mr.signal_date AND m.producer_run_id = mr.producer_run_id
           AND m.labeler_version = mr.labeler_version
           AND m.reference_contract_version = mr.reference_contract_version) END AS matrix_rows,
       (SELECT COUNT(*) FROM learning.selection_reference_snapshots_v1 r
         WHERE r.signal_date = mr.signal_date AND r.producer_run_id = mr.producer_run_id
           AND r.hard_gate_passed = 1
           AND r.strategy_labeler_version = mr.labeler_version
           AND r.feature_contract_version = mr.reference_contract_version) AS reference_contract_rows
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE signal_date = $1
   AND producer_run_id = $2
   AND status = 'ready'
   AND (
     (reference_contract_version = $3 AND labeler_version IN ($4, $5, $6))
     OR
     (reference_contract_version = $7 AND labeler_version IN ($8, $9))
   )
   AND (${matureSummaryUsable} OR NOT EXISTS (
     SELECT 1 FROM learning.strategy_label_matrix_v4 m
      WHERE m.signal_date = mr.signal_date AND m.producer_run_id = mr.producer_run_id
        AND m.labeler_version <> mr.labeler_version
   ))
 ORDER BY producer_run_id ASC
 LIMIT 1
`.trim()
})()

export const EVENING_CHAIN_MATURE_COVERAGE_PG_SQL = `
SELECT COUNT(*) AS reference_rows,
       SUM(CASE WHEN EXISTS (
         SELECT 1 FROM learning.price_horizon_labels_v1 p
          WHERE p.price_date = r.signal_date AND p.stock_id = r.stock_id
            AND p.projection_version = $1
       ) THEN 1 ELSE 0 END) AS horizon_rows,
       SUM(CASE WHEN EXISTS (
         SELECT 1 FROM learning.price_horizon_label_rejections_v1 p
          WHERE p.price_date = r.signal_date AND p.stock_id = r.stock_id
            AND p.projection_version = $2
       ) THEN 1 ELSE 0 END) AS horizon_unavailable_rows,
       SUM(CASE WHEN EXISTS (
         SELECT 1 FROM learning.canonical_selection_labels_v4 l
          WHERE l.signal_date = r.signal_date AND l.symbol = r.symbol
            AND l.producer_run_id = r.producer_run_id
            AND l.label_schema_version = $3
            AND l.reference_contract_version = $4
            AND l.adjustment_source = $5
       ) THEN 1 ELSE 0 END) AS label_rows,
       SUM(CASE WHEN EXISTS (
         SELECT 1 FROM learning.canonical_selection_label_rejections_v4 x
          WHERE x.signal_date = r.signal_date AND x.symbol = r.symbol
            AND x.producer_run_id = r.producer_run_id
       ) THEN 1 ELSE 0 END) AS label_unavailable_rows
  FROM learning.selection_reference_snapshots_v1 r
 WHERE r.signal_date = $6
   AND r.hard_gate_passed = 1
   AND r.feature_contract_version = $7
   AND r.producer_run_id = $8
   AND r.strategy_labeler_version = $9
`.trim()

export const EVENING_CHAIN_MATURE_PROJECTION_STATUS_PG_SQL = `
SELECT status, candidate_count, materialized_count, rejected_count
  FROM ops.price_horizon_projection_status
 WHERE signal_date = $1
   AND projection_version = $2
`.trim()
