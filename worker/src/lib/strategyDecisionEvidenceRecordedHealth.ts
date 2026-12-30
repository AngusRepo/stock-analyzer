import type { StrategyDecisionEvidenceHealth } from './strategyLearning'

type MatrixRunRow = {
  producer_run_id: string
  signal_date: string
  expected_cell_count: number | string
  summary_evaluable_rows: number | string | null
}

type OpsLearningRunRow = {
  status: string | null
  producer_run_id: string | null
  expected_decision_rows: number | string | null
  persisted_decision_rows: number | string | null
  last_error: string | null
}

const PARITY_FAILURE_MARKER = 'strategy_decision_canonical_parity_failed:'
const PARITY_FAILURE_VALUES = /rows=(\d+)\/(\d+)\/(\d+):evaluable=(\d+)\/(\d+):mismatch=(\d+)/

/**
 * Read-only decision evidence health backed by finalized records (learning matrix run + ops run).
 * Avoids running live canonical grid parity during GET /api/admin/strategy/learning.
 */
export async function loadRecordedStrategyDecisionEvidenceHealth(
  learningDb: D1Database,
  opsDb: D1Database,
  requestedDate: string,
): Promise<StrategyDecisionEvidenceHealth> {
  const latest = await learningDb.prepare(`
    SELECT mr.producer_run_id, mr.signal_date, mr.expected_cell_count, mr.summary_evaluable_rows
      FROM strategy_label_matrix_runs_v4 mr
     WHERE mr.status='ready' AND mr.signal_date<=?
     ORDER BY mr.signal_date DESC, mr.updated_at DESC
     LIMIT 1
  `).bind(requestedDate).first<MatrixRunRow>()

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
  const requestedDateStatus: StrategyDecisionEvidenceHealth['requested_date_status'] =
    latest.signal_date === requestedDate ? 'ready' : 'pending'

  const run = await opsDb.prepare(`
    SELECT status, producer_run_id, expected_decision_rows, persisted_decision_rows, last_error
      FROM strategy_learning_runs
     WHERE business_date=?
  `).bind(latest.signal_date).first<OpsLearningRunRow>()

  if (run?.status === 'success') {
    const persistedRows = Number(run.persisted_decision_rows ?? 0)
    const expectedDecisionRows = Number(run.expected_decision_rows ?? 0)
    if (
      run.producer_run_id === latest.producer_run_id
      && persistedRows === expectedRows
      && expectedDecisionRows === expectedRows
    ) {
      const evaluableUnrecorded = latest.summary_evaluable_rows == null
      const evaluableRows = evaluableUnrecorded ? 0 : Number(latest.summary_evaluable_rows)
      return {
        requested_date: requestedDate,
        requested_date_status: requestedDateStatus,
        latest_record_date: latest.signal_date,
        latest_valid_date: latest.signal_date,
        latest_record_status: 'valid',
        canonical_producer_run_id: latest.producer_run_id,
        expected_rows: expectedRows,
        matrix_rows: expectedRows,
        decision_rows: expectedRows,
        matrix_evaluable_rows: evaluableRows,
        decision_evaluable_rows: evaluableRows,
        mismatch_rows: 0,
        reason: evaluableUnrecorded
          ? 'canonical_matrix_log_parity_verified_at_finalize:evaluable_unrecorded'
          : 'canonical_matrix_log_parity_verified_at_finalize',
      }
    }

    const matrixEvaluable = latest.summary_evaluable_rows == null ? 0 : Number(latest.summary_evaluable_rows)
    return {
      requested_date: requestedDate,
      requested_date_status: 'pending',
      latest_record_date: latest.signal_date,
      latest_valid_date: null,
      latest_record_status: 'invalid',
      canonical_producer_run_id: latest.producer_run_id,
      expected_rows: expectedDecisionRows,
      matrix_rows: expectedRows,
      decision_rows: persistedRows,
      matrix_evaluable_rows: matrixEvaluable,
      decision_evaluable_rows: 0,
      mismatch_rows: Math.max(Math.abs(expectedDecisionRows - persistedRows), Math.abs(expectedRows - persistedRows)),
      reason: `strategy_learning_run_record_mismatch:producer=${run.producer_run_id ?? 'none'}/${latest.producer_run_id}:rows=${persistedRows}/${expectedDecisionRows}/${expectedRows}`,
    }
  }

  const lastError = String(run?.last_error ?? '')
  if (run?.status === 'error' && lastError.includes(PARITY_FAILURE_MARKER)) {
    const values = lastError.match(PARITY_FAILURE_VALUES)
    return {
      requested_date: requestedDate,
      requested_date_status: 'pending',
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
      reason: lastError.slice(0, 300),
    }
  }

  const priorSuccess = await opsDb.prepare(`
    SELECT business_date
      FROM strategy_learning_runs
     WHERE status='success' AND business_date<=?
     ORDER BY business_date DESC
     LIMIT 1
  `).bind(latest.signal_date).first<{ business_date: string | null }>()

  return {
    requested_date: requestedDate,
    requested_date_status: 'pending',
    latest_record_date: latest.signal_date,
    latest_valid_date: priorSuccess?.business_date ?? null,
    latest_record_status: 'missing',
    canonical_producer_run_id: latest.producer_run_id,
    expected_rows: expectedRows,
    matrix_rows: 0,
    decision_rows: 0,
    matrix_evaluable_rows: 0,
    decision_evaluable_rows: 0,
    mismatch_rows: 0,
    reason: `strategy_learning_run_not_verified:${run?.status ?? 'none'}`,
  }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
// `loadLatestReadyStrategyMatrixRun` tie-breaker (`mr.legacy_rowid DESC`) matches SQLite reverse
// scan of `idx_strategy_label_matrix_runs_v4_date (signal_date, status, updated_at DESC)` + stable
// temp B-tree sort on `updated_at DESC`.
export const STRATEGY_DECISION_EVIDENCE_RECORDED_HEALTH_PG_SQL = {
  loadLatestReadyStrategyMatrixRun: {
    statementKey: 'learning:read:0d6c07643dcd87c4',
    pgSql: `SELECT mr.producer_run_id, mr.signal_date, mr.expected_cell_count, mr.summary_evaluable_rows
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE mr.status = 'ready' AND mr.signal_date <= $1
 ORDER BY mr.signal_date DESC NULLS LAST, mr.updated_at DESC NULLS LAST, mr.legacy_rowid DESC
 LIMIT 1`,
  },
  loadOpsStrategyLearningRunByDate: {
    statementKey: 'ops:read:6acf512d93b94160',
    pgSql: `SELECT status, producer_run_id, expected_decision_rows, persisted_decision_rows, last_error
  FROM ops.strategy_learning_runs
 WHERE business_date = $1`,
  },
  loadPriorSuccessfulStrategyLearningDate: {
    statementKey: 'ops:read:86d274f89869792b',
    pgSql: `SELECT business_date
  FROM ops.strategy_learning_runs
 WHERE status = 'success' AND business_date <= $1
 ORDER BY business_date DESC NULLS LAST
 LIMIT 1`,
  },
} as const
