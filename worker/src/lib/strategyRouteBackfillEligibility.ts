import { CANONICAL_SELECTION_LABEL_SCHEMA_VERSION } from './canonicalSelectionLabels'
import {
  createLearningReadPacer,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'
import { MATRIX_RUN_SUMMARY_CHALLENGER_VERSION, matrixRunSummaryUsableInline } from './strategyLabelMatrixRunSummary'
import { buildStrategyFormalMatureCompatibilitySql } from './selectionReferenceEvidence'
import { STRATEGY_ROUTE_AFFINITY_VERSION, STRATEGY_ROUTE_CHALLENGER_VERSION } from './strategyRouteCalibration'

export type StrategyRouteBackfillEligibilityPacingOptions = Omit<
  LearningReadPacingOptions,
  'stage' | 'pagePauseMs' | 'assertLease'
>

type EligibilityRow = {
  signal_date: string
  producer_run_id: string
  reference_rows: number | string
  mature_label_rows: number | string
  rejected_label_rows: number | string
  matrix_rows: number | string
  expected_matrix_rows: number | string
  evaluable_matrix_rows: number | string
  matched_matrix_rows: number | string
  challenger_affinity_rows: number | string
  threshold_margin_rows: number | string
  challenger_route_rows: number | string
}

export type StrategyRouteBackfillEligibility = {
  signalDate: string
  producerRunId: string
  status: 'eligible' | 'unavailable' | 'pending_maturity'
  referenceRows: number
  matureLabelRows: number
  rejectedLabelRows: number
  matrixRows: number
  evaluableMatrixRows: number
  matchedMatrixRows: number
  challengerAffinityRows: number
  thresholdMarginRows: number
  challengerRouteRows: number
  blockers: string[]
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
    status: StrategyRouteBackfillEligibility['status']
    expectedMaturityDate: string | null
    blockers: string[]
  }>
}

function count(value: unknown): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? Math.max(0, Math.floor(parsed)) : 0
}

function shiftUtcDate(date: string, days: number): string {
  const timestamp = Date.parse(`${date}T00:00:00Z`)
  return new Date(timestamp + days * 86_400_000).toISOString().slice(0, 10)
}

// Summarised matrix runs answer their counts from the run header.
const ELIGIBILITY_SUMMARY_USABLE = matrixRunSummaryUsableInline('mr', MATRIX_RUN_SUMMARY_CHALLENGER_VERSION)
// Canonical heads per eligibility statement; see auditStrategyRouteBackfillEligibility.
export const ROUTE_ELIGIBILITY_HEADS_PER_STATEMENT = 4
// Pages run back to back otherwise: ~21 pages of up to ~1.8 s right after the finalizer's label and reward writes
// kept learning-db busy past its 10 s resource window (11/21 manual 11-10 finalize).
export const ROUTE_ELIGIBILITY_PAGE_PAUSE_MS = 1_000

export async function projectStrategyRouteMaturity(
  rows: StrategyRouteBackfillEligibility[],
  asOfDate: string,
  options: {
    requiredDates: number
    nextTradingDate: (afterDate: string) => Promise<string>
    labelHorizonSessions?: number
  },
): Promise<StrategyRouteMaturityProjection> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(asOfDate)) throw new Error(`invalid_strategy_route_projection_date:${asOfDate}`)
  const requiredDates = Math.max(1, Math.floor(options.requiredDates))
  const labelHorizonSessions = Math.max(1, Math.floor(options.labelHorizonSessions ?? 5))
  if (labelHorizonSessions !== 5) throw new Error(`unsupported_strategy_route_label_horizon:${labelHorizonSessions}`)
  const canonicalRows = [...rows]
    .filter((row) => /^\d{4}-\d{2}-\d{2}$/.test(row.signalDate) && row.signalDate <= asOfDate)
    .sort((left, right) => left.signalDate.localeCompare(right.signalDate))
  const eligibleDates = canonicalRows.filter((row) => row.status === 'eligible').length
  const pendingRows = canonicalRows.filter((row) => row.status === 'pending_maturity')
  const unavailableDates = canonicalRows.filter((row) => row.status === 'unavailable').length
  const datesRemaining = Math.max(0, requiredDates - eligibleDates)
  const nextByDate = new Map<string, string>()
  const next = async (date: string): Promise<string> => {
    const cached = nextByDate.get(date)
    if (cached) return cached
    const resolved = await options.nextTradingDate(date)
    if (!/^\d{4}-\d{2}-\d{2}$/.test(resolved) || resolved <= date) {
      throw new Error(`invalid_next_trading_date:${date}:${resolved}`)
    }
    nextByDate.set(date, resolved)
    return resolved
  }
  const advance = async (date: string, sessions: number): Promise<string> => {
    let cursor = date
    for (let offset = 0; offset < sessions; offset += 1) cursor = await next(cursor)
    return cursor
  }
  const projectedDates: StrategyRouteMaturityProjection['dates'] = canonicalRows.map((row) => ({
    signalDate: row.signalDate,
    status: row.status,
    expectedMaturityDate: row.status === 'eligible' ? row.signalDate : null,
    blockers: [...row.blockers],
  }))
  try {
    for (const pending of pendingRows) {
      const date = projectedDates.find((row) => row.signalDate === pending.signalDate)!
      date.expectedMaturityDate = await advance(pending.signalDate, labelHorizonSessions)
    }
    const pendingThatCanClose = Math.min(datesRemaining, pendingRows.length)
    const futureDatesNeeded = Math.max(0, datesRemaining - pendingThatCanClose)
    let futureSignalDate = canonicalRows.at(-1)?.signalDate ?? asOfDate
    if (futureSignalDate < asOfDate) futureSignalDate = asOfDate
    const thresholdMaturityDates = pendingRows
      .slice(0, pendingThatCanClose)
      .map((row) => projectedDates.find((item) => item.signalDate === row.signalDate)?.expectedMaturityDate)
      .filter((date): date is string => Boolean(date))
    for (let offset = 0; offset < futureDatesNeeded; offset += 1) {
      futureSignalDate = await next(futureSignalDate)
      const expectedMaturityDate = await advance(futureSignalDate, labelHorizonSessions)
      thresholdMaturityDates.push(expectedMaturityDate)
      projectedDates.push({
        signalDate: futureSignalDate,
        status: 'pending_maturity',
        expectedMaturityDate,
        blockers: ['future_signal_date_projection_requires_full_v5_carrier'],
      })
    }
    return {
      schemaVersion: 'strategy-route-maturity-projection-v1',
      asOfDate,
      labelHorizonSessions: 5,
      requiredDates,
      eligibleDates,
      pendingDates: pendingRows.length,
      unavailableDates,
      datesRemaining,
      earliestPendingMaturityDate: pendingRows
        .map((row) => projectedDates.find((item) => item.signalDate === row.signalDate)?.expectedMaturityDate)
        .filter((date): date is string => Boolean(date))
        .sort()[0] ?? null,
      bestCaseThresholdDate: datesRemaining === 0 ? asOfDate : thresholdMaturityDates.sort().at(-1) ?? null,
      status: datesRemaining === 0 ? 'complete' : 'projected',
      assumption: 'future_signal_dates_are_projection_only_and_require_full_v5_carrier_closure',
      dates: projectedDates,
    }
  } catch {
    return {
      schemaVersion: 'strategy-route-maturity-projection-v1',
      asOfDate,
      labelHorizonSessions: 5,
      requiredDates,
      eligibleDates,
      pendingDates: pendingRows.length,
      unavailableDates,
      datesRemaining,
      earliestPendingMaturityDate: null,
      bestCaseThresholdDate: null,
      status: 'calendar_unavailable',
      assumption: 'future_signal_dates_are_projection_only_and_require_full_v5_carrier_closure',
      dates: projectedDates,
    }
  }
}

export async function auditStrategyRouteBackfillEligibility(
  db: D1Database,
  asOfDate: string,
  options: {
    startDate?: string
    persist?: boolean
    canonicalRunIds?: Record<string, string>
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: StrategyRouteBackfillEligibilityPacingOptions
    pacer?: LearningReadPacer
  } = {},
): Promise<StrategyRouteBackfillEligibility[]> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(asOfDate)) throw new Error(`invalid_strategy_route_eligibility_date:${asOfDate}`)
  const startDate = /^\d{4}-\d{2}-\d{2}$/.test(String(options.startDate ?? ''))
    ? String(options.startDate)
    : shiftUtcDate(asOfDate, -540)
  const canonicalRunIds = Object.fromEntries(Object.entries(options.canonicalRunIds ?? {})
    .filter(([date, runId]) => (
      /^\d{4}-\d{2}-\d{2}$/.test(date)
      && date >= startDate
      && date <= asOfDate
      && String(runId ?? '').trim().length > 0
    ))
    .sort(([left], [right]) => left.localeCompare(right)))
  if (Object.keys(canonicalRunIds).length === 0) return []

  const canonicalRunIdsJson = JSON.stringify(canonicalRunIds)
  const formalMatureCompatibility = buildStrategyFormalMatureCompatibilitySql('mr')
  // matrix_counts reads each head date's matrix cells once. Four correlated
  // COUNTs re-read every cell of the date once each (6.1M rows per call on
  // 2026-11-12). A formal run is unique per producer, so it has one row per head.
  // Every head's row depends on that head alone, so the heads are read in pages:
  // one statement over all 83 heads took 11.6 s (420,574 rows) on 2026-11-18,
  // past D1's 10 s window. A summarised head costs ~70 ms; the 20 heads of
  // 2026-07-15..08-17, promoted before learning 0065, count their cells at
  // ~0.45 s each (8 of them: 3.6 s), so a page holds 4 heads (<= ~1.8 s).
  const sql = `
    WITH canonical_heads AS (
      SELECT h.key signal_date, CAST(h.value AS TEXT) producer_run_id
        FROM json_each(?) h
       WHERE h.key BETWEEN ? AND ?
    ),
    formal_runs AS (
      SELECT producer_run_id, signal_date, expected_cell_count, labeler_version,
             reference_contract_version,
             ${ELIGIBILITY_SUMMARY_USABLE} summary_usable, summary_matrix_rows, summary_evaluable_rows,
             summary_matched_rows, summary_threshold_evidence_rows
        FROM strategy_label_matrix_runs_v4 mr
       WHERE status='ready' AND ${formalMatureCompatibility.sql}
    ),
    matrix_counts AS (
      -- Summarised runs (strategyLabelMatrixRunSummary.ts) answer from the header.
      SELECT mr.signal_date, mr.producer_run_id,
             mr.summary_matrix_rows matrix_rows,
             mr.summary_evaluable_rows evaluable_matrix_rows,
             mr.summary_matched_rows matched_matrix_rows,
             mr.summary_threshold_evidence_rows threshold_margin_rows
        FROM formal_runs mr
       WHERE mr.summary_usable=1
         AND (mr.signal_date, mr.producer_run_id) IN (SELECT signal_date, producer_run_id FROM canonical_heads)
      UNION ALL
      SELECT mr.signal_date, mr.producer_run_id,
             COUNT(*) matrix_rows,
             SUM(CASE WHEN m.evaluable=1 THEN 1 ELSE 0 END) evaluable_matrix_rows,
             SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 THEN 1 ELSE 0 END) matched_matrix_rows,
             SUM(CASE WHEN m.evaluable=1 AND m.strategy_hit=1 AND m.affinity_evidence_count>0
                      THEN 1 ELSE 0 END) threshold_margin_rows
        FROM formal_runs mr
        JOIN strategy_label_matrix_v4 m
          ON m.signal_date=mr.signal_date AND m.producer_run_id=mr.producer_run_id
         AND m.labeler_version=mr.labeler_version
         AND m.reference_contract_version=mr.reference_contract_version
       WHERE mr.summary_usable IS NOT 1
         AND (mr.signal_date, mr.producer_run_id) IN (SELECT signal_date, producer_run_id FROM canonical_heads)
       GROUP BY mr.signal_date, mr.producer_run_id
    )
    SELECT h.signal_date, h.producer_run_id,
           COUNT(r.symbol) reference_rows,
           SUM(CASE WHEN r.symbol IS NOT NULL AND EXISTS (
             SELECT 1 FROM canonical_selection_labels_v4 l
              WHERE l.signal_date=h.signal_date AND l.symbol=r.symbol
                AND l.producer_run_id=h.producer_run_id
                AND l.label_schema_version=? AND l.reference_contract_version=mr.reference_contract_version
                AND l.outcome_known_date<=?
           ) THEN 1 ELSE 0 END) mature_label_rows,
           SUM(CASE WHEN r.symbol IS NOT NULL AND EXISTS (
             SELECT 1 FROM canonical_selection_label_rejections_v4 q
              WHERE q.signal_date=h.signal_date
                AND q.symbol=r.symbol
                AND q.producer_run_id=h.producer_run_id
           ) THEN 1 ELSE 0 END) rejected_label_rows,
           COALESCE(MAX(c.matrix_rows), 0) matrix_rows,
           COALESCE(mr.expected_cell_count, 0) expected_matrix_rows,
           COALESCE(MAX(c.evaluable_matrix_rows), 0) evaluable_matrix_rows,
           COALESCE(MAX(c.matched_matrix_rows), 0) matched_matrix_rows,
           SUM(CASE WHEN r.strategy_challenger_affinity_version=?
                    THEN 1 ELSE 0 END) challenger_affinity_rows,
           COALESCE(MAX(c.threshold_margin_rows), 0) threshold_margin_rows,
           SUM(CASE WHEN COALESCE(
                     e.route_score,
                     CASE WHEN r.strategy_challenger_route_version=?
                          THEN r.strategy_challenger_route_score END
                   ) IS NOT NULL THEN 1 ELSE 0 END) challenger_route_rows
      FROM canonical_heads h
      LEFT JOIN formal_runs mr
        ON mr.signal_date=h.signal_date AND mr.producer_run_id=h.producer_run_id
      LEFT JOIN matrix_counts c
        ON c.signal_date=h.signal_date AND c.producer_run_id=h.producer_run_id
      LEFT JOIN selection_reference_snapshots_v1 r
        ON r.signal_date=h.signal_date
       AND r.producer_run_id=h.producer_run_id
       AND r.hard_gate_passed=1
       AND r.feature_contract_version=mr.reference_contract_version
       AND mr.labeler_version=r.strategy_labeler_version
      LEFT JOIN strategy_route_versioned_evidence_v1 e
        ON e.signal_date=r.signal_date AND e.symbol=r.symbol
       AND e.producer_run_id=r.producer_run_id AND e.route_version=?
     GROUP BY h.signal_date, h.producer_run_id
     ORDER BY h.signal_date
  `
  const heads = Object.entries(canonicalRunIds)
  const rows: EligibilityRow[] = []
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'route_backfill_eligibility',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  let completed = false
  try {
    for (let offset = 0; offset < heads.length; offset += ROUTE_ELIGIBILITY_HEADS_PER_STATEMENT) {
      const page = Object.fromEntries(heads.slice(offset, offset + ROUTE_ELIGIBILITY_HEADS_PER_STATEMENT))
      const result = await pacer.runPage(() => db.prepare(sql).bind(
        JSON.stringify(page),
        startDate,
        asOfDate,
        ...formalMatureCompatibility.binds,
        CANONICAL_SELECTION_LABEL_SCHEMA_VERSION,
        asOfDate,
        STRATEGY_ROUTE_AFFINITY_VERSION,
        STRATEGY_ROUTE_CHALLENGER_VERSION,
        STRATEGY_ROUTE_CHALLENGER_VERSION,
      ).all<EligibilityRow>())
      rows.push(...(result.results ?? []))
    }

    const output = rows.map((row): StrategyRouteBackfillEligibility => {
      const referenceRows = count(row.reference_rows)
      const matureLabelRows = count(row.mature_label_rows)
      const rejectedLabelRows = count(row.rejected_label_rows)
      const matrixRows = count(row.matrix_rows)
      const expectedMatrixRows = count(row.expected_matrix_rows)
      const evaluableMatrixRows = count(row.evaluable_matrix_rows)
      const matchedMatrixRows = count(row.matched_matrix_rows)
      const challengerAffinityRows = count(row.challenger_affinity_rows)
      const thresholdMarginRows = count(row.threshold_margin_rows)
      const challengerRouteRows = count(row.challenger_route_rows)
      const blockers: string[] = []
      if (referenceRows <= 0) {
        blockers.push('canonical_reference_empty')
        blockers.push('canonical_reference_carrier_missing')
        blockers.push('full_route_pit_inputs_not_persisted')
      } else {
        if (matureLabelRows + rejectedLabelRows < referenceRows) blockers.push('outcome_not_mature')
        if (matureLabelRows + rejectedLabelRows > referenceRows) blockers.push('outcome_resolution_overlap')
        if (challengerAffinityRows !== referenceRows) blockers.push('challenger_affinity_version_missing')
        if (evaluableMatrixRows <= 0) blockers.push('strategy_matrix_no_evaluable_cells')
        if (matchedMatrixRows <= 0) blockers.push('strategy_matrix_no_strategy_hits')
        if (thresholdMarginRows !== matchedMatrixRows) blockers.push('threshold_margin_evidence_incomplete')
        if (challengerRouteRows !== referenceRows) {
          blockers.push('full_route_pit_inputs_not_persisted')
          blockers.push('challenger_route_score_missing')
        }
      }
      if (expectedMatrixRows <= 0 || matrixRows !== expectedMatrixRows) blockers.push('canonical_strategy_matrix_missing')
      const status = blockers.length === 1 && blockers[0] === 'outcome_not_mature'
        ? 'pending_maturity'
        : blockers.length
          ? 'unavailable'
          : 'eligible'
      return {
        signalDate: row.signal_date,
        producerRunId: row.producer_run_id,
        status,
        referenceRows,
        matureLabelRows,
        rejectedLabelRows,
        matrixRows,
        evaluableMatrixRows,
        matchedMatrixRows,
        challengerAffinityRows,
        thresholdMarginRows,
        challengerRouteRows,
        blockers,
      }
    })

    if (options.persist !== false) {
      await options.assertLease?.()
      await pacer.runPage(() => db.prepare(`
        UPDATE strategy_route_backfill_eligibility_v1
           SET status='unavailable',
               blocker_json='["superseded_noncanonical_run"]',
               audited_as_of_date=?,
               updated_at=CURRENT_TIMESTAMP
         WHERE signal_date BETWEEN ? AND ?
           AND NOT EXISTS (
             SELECT 1 FROM json_each(?) h
              WHERE h.key=strategy_route_backfill_eligibility_v1.signal_date
                AND CAST(h.value AS TEXT)=strategy_route_backfill_eligibility_v1.producer_run_id
           )
      `).bind(asOfDate, startDate, asOfDate, canonicalRunIdsJson).run())
      for (let offset = 0; offset < output.length; offset += 100) {
        const chunk = output.slice(offset, offset + 100).map((row) => db.prepare(`
          INSERT INTO strategy_route_backfill_eligibility_v1 (
            signal_date, producer_run_id, route_version, affinity_version,
            status, reference_rows, mature_label_rows,
            rejected_label_rows,
            matrix_rows, evaluable_matrix_rows, matched_matrix_rows, challenger_affinity_rows,
            threshold_margin_rows, challenger_route_rows, blocker_json, audited_as_of_date
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(signal_date, producer_run_id) DO UPDATE SET
            status=excluded.status,
            route_version=excluded.route_version,
            affinity_version=excluded.affinity_version,
            reference_rows=excluded.reference_rows,
            mature_label_rows=excluded.mature_label_rows,
            rejected_label_rows=excluded.rejected_label_rows,
            matrix_rows=excluded.matrix_rows,
            evaluable_matrix_rows=excluded.evaluable_matrix_rows,
            matched_matrix_rows=excluded.matched_matrix_rows,
            challenger_affinity_rows=excluded.challenger_affinity_rows,
            threshold_margin_rows=excluded.threshold_margin_rows,
            challenger_route_rows=excluded.challenger_route_rows,
            blocker_json=excluded.blocker_json,
            audited_as_of_date=excluded.audited_as_of_date,
            updated_at=CURRENT_TIMESTAMP
        `).bind(
          row.signalDate,
          row.producerRunId,
          STRATEGY_ROUTE_CHALLENGER_VERSION,
          STRATEGY_ROUTE_AFFINITY_VERSION,
          row.status,
          row.referenceRows,
          row.matureLabelRows,
          row.rejectedLabelRows,
          row.matrixRows,
          row.evaluableMatrixRows,
          row.matchedMatrixRows,
          row.challengerAffinityRows,
          row.thresholdMarginRows,
          row.challengerRouteRows,
          JSON.stringify(row.blockers),
          asOfDate,
        ))
        await pacer.runPage(() => db.batch(chunk))
      }
    }
    completed = true
    return output
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

// ── Card #954 (P1 learning Batch 6): PG-native SQL & locks (additive; D1 unchanged) ──
//
// `auditStrategyRouteBackfillEligibility` marks superseded non-canonical rows unavailable across
// a date range (`NOT EXISTS jsonb_each_text`) and upserts canonical rows on
// `learning.strategy_route_backfill_eligibility_v1`. Under PG READ COMMITTED, callers execute
// inside the transaction BEFORE mutating eligibility rows:
//   1. STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_LOCK_PG_SQL (`learning:strategy_route_backfill_eligibility`)
//   3. STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_ROW_LOCK_PG_SQL (`FOR UPDATE` in ascending PK order)
//   4. STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_MARK_SUPERSEDED_PG_SQL + UPSERT

const STRATEGY_ROUTE_ELIGIBILITY_PG_NOW_UTC_EXPR =
  "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_route_backfill_eligibility', 0))"

export const STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_ROW_LOCK_PG_SQL = `
SELECT signal_date, producer_run_id
  FROM learning.strategy_route_backfill_eligibility_v1
 WHERE signal_date BETWEEN $1 AND $2
 ORDER BY signal_date ASC, producer_run_id ASC
 FOR UPDATE
`.trim()

export function buildStrategyRouteBackfillEligibilityAuditPgSql(): string {
  const compat = buildStrategyFormalMatureCompatibilitySql('mr')
  let idx = 4
  const compatPgSql = compat.sql.replace(/\?/g, () => `$${idx++}`)
  const labelSchemaParam = `$${idx++}`
  const asOfParam = `$${idx++}`
  const affinityParam = `$${idx++}`
  const routeVersionParam1 = `$${idx++}`
  const routeVersionParam2 = `$${idx++}`
  return `
WITH canonical_heads AS (
  SELECT h.key AS signal_date, h.value AS producer_run_id
    FROM jsonb_each_text($1::text::jsonb) AS h(key, value)
   WHERE h.key BETWEEN $2 AND $3
),
formal_runs AS (
  SELECT producer_run_id, signal_date, expected_cell_count, labeler_version,
         reference_contract_version,
         CASE WHEN ${ELIGIBILITY_SUMMARY_USABLE} THEN 1 ELSE 0 END AS summary_usable,
         summary_matrix_rows, summary_evaluable_rows,
         summary_matched_rows, summary_threshold_evidence_rows
    FROM learning.strategy_label_matrix_runs_v4 mr
   WHERE status = 'ready' AND ${compatPgSql}
),
matrix_counts AS (
  SELECT mr.signal_date, mr.producer_run_id,
         mr.summary_matrix_rows AS matrix_rows,
         mr.summary_evaluable_rows AS evaluable_matrix_rows,
         mr.summary_matched_rows AS matched_matrix_rows,
         mr.summary_threshold_evidence_rows AS threshold_margin_rows
    FROM formal_runs mr
   WHERE mr.summary_usable = 1
     AND (mr.signal_date, mr.producer_run_id) IN (SELECT signal_date, producer_run_id FROM canonical_heads)
  UNION ALL
  SELECT mr.signal_date, mr.producer_run_id,
         COUNT(*) AS matrix_rows,
         SUM(CASE WHEN m.evaluable = 1 THEN 1 ELSE 0 END) AS evaluable_matrix_rows,
         SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 THEN 1 ELSE 0 END) AS matched_matrix_rows,
         SUM(CASE WHEN m.evaluable = 1 AND m.strategy_hit = 1 AND m.affinity_evidence_count > 0
                  THEN 1 ELSE 0 END) AS threshold_margin_rows
    FROM formal_runs mr
    JOIN learning.strategy_label_matrix_v4 m
      ON m.signal_date = mr.signal_date AND m.producer_run_id = mr.producer_run_id
     AND m.labeler_version = mr.labeler_version
     AND m.reference_contract_version = mr.reference_contract_version
   WHERE mr.summary_usable IS DISTINCT FROM 1
     AND (mr.signal_date, mr.producer_run_id) IN (SELECT signal_date, producer_run_id FROM canonical_heads)
   GROUP BY mr.signal_date, mr.producer_run_id
)
SELECT h.signal_date, h.producer_run_id,
       COUNT(r.symbol) AS reference_rows,
       SUM(CASE WHEN r.symbol IS NOT NULL AND EXISTS (
         SELECT 1 FROM learning.canonical_selection_labels_v4 l
          WHERE l.signal_date = h.signal_date AND l.symbol = r.symbol
            AND l.producer_run_id = h.producer_run_id
            AND l.label_schema_version = ${labelSchemaParam}
            AND l.reference_contract_version = mr.reference_contract_version
            AND l.outcome_known_date <= ${asOfParam}
       ) THEN 1 ELSE 0 END) AS mature_label_rows,
       SUM(CASE WHEN r.symbol IS NOT NULL AND EXISTS (
         SELECT 1 FROM learning.canonical_selection_label_rejections_v4 q
          WHERE q.signal_date = h.signal_date
            AND q.symbol = r.symbol
            AND q.producer_run_id = h.producer_run_id
       ) THEN 1 ELSE 0 END) AS rejected_label_rows,
       COALESCE(MAX(c.matrix_rows), 0) AS matrix_rows,
       COALESCE(MAX(mr.expected_cell_count), 0) AS expected_matrix_rows,
       COALESCE(MAX(c.evaluable_matrix_rows), 0) AS evaluable_matrix_rows,
       COALESCE(MAX(c.matched_matrix_rows), 0) AS matched_matrix_rows,
       SUM(CASE WHEN r.strategy_challenger_affinity_version = ${affinityParam}
                THEN 1 ELSE 0 END) AS challenger_affinity_rows,
       COALESCE(MAX(c.threshold_margin_rows), 0) AS threshold_margin_rows,
       SUM(CASE WHEN COALESCE(
                 e.route_score,
                 CASE WHEN r.strategy_challenger_route_version = ${routeVersionParam1}
                      THEN r.strategy_challenger_route_score END
               ) IS NOT NULL THEN 1 ELSE 0 END) AS challenger_route_rows
  FROM canonical_heads h
  LEFT JOIN formal_runs mr
    ON mr.signal_date = h.signal_date AND mr.producer_run_id = h.producer_run_id
  LEFT JOIN matrix_counts c
    ON c.signal_date = h.signal_date AND c.producer_run_id = h.producer_run_id
  LEFT JOIN learning.selection_reference_snapshots_v1 r
    ON r.signal_date = h.signal_date
   AND r.producer_run_id = h.producer_run_id
   AND r.hard_gate_passed = 1
   AND r.feature_contract_version = mr.reference_contract_version
   AND mr.labeler_version = r.strategy_labeler_version
  LEFT JOIN learning.strategy_route_versioned_evidence_v1 e
    ON e.signal_date = r.signal_date AND e.symbol = r.symbol
   AND e.producer_run_id = r.producer_run_id AND e.route_version = ${routeVersionParam2}
 GROUP BY h.signal_date, h.producer_run_id
 ORDER BY h.signal_date ASC, h.producer_run_id ASC
`.trim()
}

export const STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_MARK_SUPERSEDED_PG_SQL = `
UPDATE learning.strategy_route_backfill_eligibility_v1
   SET status = 'unavailable',
       blocker_json = '["superseded_noncanonical_run"]',
       audited_as_of_date = $1,
       updated_at = ${STRATEGY_ROUTE_ELIGIBILITY_PG_NOW_UTC_EXPR}
 WHERE signal_date BETWEEN $2 AND $3
   AND NOT EXISTS (
     SELECT 1 FROM jsonb_each_text($4::text::jsonb) AS h(key, value)
      WHERE h.key = learning.strategy_route_backfill_eligibility_v1.signal_date
        AND h.value = learning.strategy_route_backfill_eligibility_v1.producer_run_id
   )
`.trim()

export const STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_UPSERT_PG_SQL = `
INSERT INTO learning.strategy_route_backfill_eligibility_v1 (
  signal_date, producer_run_id, route_version, affinity_version,
  status, reference_rows, mature_label_rows,
  rejected_label_rows,
  matrix_rows, evaluable_matrix_rows, matched_matrix_rows, challenger_affinity_rows,
  threshold_margin_rows, challenger_route_rows, blocker_json, audited_as_of_date
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
ON CONFLICT (signal_date, producer_run_id) DO UPDATE SET
  status = EXCLUDED.status,
  route_version = EXCLUDED.route_version,
  affinity_version = EXCLUDED.affinity_version,
  reference_rows = EXCLUDED.reference_rows,
  mature_label_rows = EXCLUDED.mature_label_rows,
  rejected_label_rows = EXCLUDED.rejected_label_rows,
  matrix_rows = EXCLUDED.matrix_rows,
  evaluable_matrix_rows = EXCLUDED.evaluable_matrix_rows,
  matched_matrix_rows = EXCLUDED.matched_matrix_rows,
  challenger_affinity_rows = EXCLUDED.challenger_affinity_rows,
  threshold_margin_rows = EXCLUDED.threshold_margin_rows,
  challenger_route_rows = EXCLUDED.challenger_route_rows,
  blocker_json = EXCLUDED.blocker_json,
  audited_as_of_date = EXCLUDED.audited_as_of_date,
  updated_at = ${STRATEGY_ROUTE_ELIGIBILITY_PG_NOW_UTC_EXPR}
`.trim()
