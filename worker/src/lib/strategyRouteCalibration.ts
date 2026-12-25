import { SELECTION_ROUTE_SEMANTIC_VERSION } from './evidenceContracts'
import {
  createLearningReadPacer,
  createPacedLearningD1,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'
import { ROUTE_NAV_ARTIFACT_VERSION, readRouteNavReceipt } from './strategyRouteNavReceipt'
import { navOwnsStrategyReplacement } from './strategyAtomicNavReceipt'

export type StrategyRouteCalibrationPacingOptions = Omit<
  LearningReadPacingOptions,
  'stage' | 'pagePauseMs' | 'assertLease'
>

export const STRATEGY_ROUTE_CALIBRATION_ARTIFACT_VERSION = 'strategy-route-calibration-v2'
export const STRATEGY_ROUTE_CHALLENGER_VERSION = SELECTION_ROUTE_SEMANTIC_VERSION
export const STRATEGY_ROUTE_AFFINITY_VERSION = 'strategy-threshold-margin-affinity-v2'

const MIN_TRAIN_DATES = 3
const MIN_OOS_DATES = 3
const PURGE_DATES = 5
const MIN_TOTAL_DATES = MIN_TRAIN_DATES + PURGE_DATES + MIN_OOS_DATES
export const STRATEGY_ROUTE_MIN_TRAIN_DATES = MIN_TRAIN_DATES
export const STRATEGY_ROUTE_MIN_OOS_DATES = MIN_OOS_DATES
export const STRATEGY_ROUTE_PURGE_DATES = PURGE_DATES
export const STRATEGY_ROUTE_MIN_TOTAL_DATES = MIN_TOTAL_DATES
const LOOKBACK_CALENDAR_DAYS = 540
const PAGE_SIZE = 5000

export interface StrategyRouteObservation {
  signal_date: string
  symbol: string
  route_score: number | string
  incumbent_route_score: number | string | null
  absolute_return_net: number | string
  residual_return_net: number | string
}

interface DateSummary {
  date: string
  absolute: number
  absoluteSpread: number
  spread: number
  incumbentDelta: number | null
  selected: number
  total: number
  paired: number
}

export interface StrategyRouteCalibrationResult {
  status: 'pass' | 'fail' | 'pending_maturity'
  routeFloor: number | null
  sampleCount: number
  dateCount: number
  trainDates: string[]
  purgeDates: string[]
  oosDates: string[]
  topBucketNetReturn: number | null
  topBucketNetReturnLcb90: number | null
  absoluteSpread: number | null
  absoluteSpreadLcb90: number | null
  residualSpread: number | null
  residualSpreadLcb90: number | null
  incumbentSampleCount: number
  pairedSampleCount: number
  pairedDateCount: number
  challengerIncumbentDelta: number | null
  challengerIncumbentDeltaLcb90: number | null
  brierScore: number | null
  climatologyBrierScore: number | null
  logLoss: number | null
  gates: Record<string, boolean>
}

export interface StrategyRouteCurrentCoverage {
  referenceRows: number
  thresholdAffinityRows: number
  challengerRouteRows: number
  incumbentRouteRows: number
  thresholdAffinityComplete: boolean
  challengerRouteComplete: boolean
  incumbentRouteComplete: boolean
}

function finite(value: unknown): number | null {
  if (value == null || typeof value === 'boolean' || (typeof value === 'string' && !value.trim())) return null
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function mean(values: number[]): number | null {
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null
}

function continuousRouteWeight(score: number): number {
  return Math.min(1.25, Math.max(0.75, 0.75 + score / 200))
}

function lcb90(values: number[]): number | null {
  const average = mean(values)
  if (average == null || values.length < 2) return null
  const variance = values.reduce((sum, value) => sum + (value - average) ** 2, 0) / (values.length - 1)
  const criticalByDf = [
    0, 3.077684, 1.885618, 1.637744, 1.533206, 1.475884,
    1.439756, 1.414924, 1.396815, 1.383029, 1.372184,
  ]
  const df = values.length - 1
  const critical = df < criticalByDf.length ? criticalByDf[df] : 1.281552
  return average - critical * Math.sqrt(variance) / Math.sqrt(values.length)
}

function quantile(values: number[], q: number): number | null {
  const sorted = [...values].sort((left, right) => left - right)
  if (!sorted.length) return null
  const index = Math.min(sorted.length - 1, Math.max(0, Math.round((sorted.length - 1) * q)))
  return sorted[index]
}

function summarizeDates(rows: StrategyRouteObservation[], dates: Set<string>, floor: number): DateSummary[] {
  const byDate = new Map<string, StrategyRouteObservation[]>()
  for (const row of rows) {
    if (!dates.has(row.signal_date)) continue
    const bucket = byDate.get(row.signal_date) ?? []
    bucket.push(row)
    byDate.set(row.signal_date, bucket)
  }
  const output: DateSummary[] = []
  for (const [date, dateRows] of byDate.entries()) {
    const valid = dateRows
      .map((row) => ({
        score: finite(row.route_score),
        incumbentScore: finite(row.incumbent_route_score),
        absolute: finite(row.absolute_return_net),
        residual: finite(row.residual_return_net),
      }))
      .filter((row): row is { score: number; incumbentScore: number | null; absolute: number; residual: number } => (
        row.score != null && row.absolute != null && row.residual != null
      ))
    const selected = valid.filter((row) => row.score >= floor)
    const rejected = valid.filter((row) => row.score < floor)
    if (!selected.length || !rejected.length) continue
    const paired = valid.filter((row): row is typeof row & { incumbentScore: number } => row.incumbentScore != null)
    const challengerWeightTotal = paired.reduce((sum, row) => sum + continuousRouteWeight(row.score), 0)
    const incumbentWeightTotal = paired.reduce((sum, row) => sum + continuousRouteWeight(row.incumbentScore), 0)
    const challengerWeightedReturn = challengerWeightTotal > 0
      ? paired.reduce((sum, row) => sum + row.absolute * continuousRouteWeight(row.score), 0) / challengerWeightTotal
      : null
    const incumbentWeightedReturn = incumbentWeightTotal > 0
      ? paired.reduce((sum, row) => sum + row.absolute * continuousRouteWeight(row.incumbentScore), 0) / incumbentWeightTotal
      : null
    const incumbentDelta = paired.length === valid.length && challengerWeightedReturn != null && incumbentWeightedReturn != null
      ? challengerWeightedReturn - incumbentWeightedReturn
      : null
    output.push({
      date,
      absolute: mean(selected.map((row) => row.absolute))!,
      absoluteSpread: mean(selected.map((row) => row.absolute))! - mean(rejected.map((row) => row.absolute))!,
      spread: mean(selected.map((row) => row.residual))! - mean(rejected.map((row) => row.residual))!,
      incumbentDelta,
      selected: selected.length,
      total: valid.length,
      paired: paired.length,
    })
  }
  return output.sort((left, right) => left.date.localeCompare(right.date))
}

function calibrationMetrics(
  rows: StrategyRouteObservation[],
  trainDates: Set<string>,
  oosDates: Set<string>,
): { brier: number | null; climatologyBrier: number | null; logLoss: number | null } {
  const bins = Array.from({ length: 5 }, () => ({ positive: 1, total: 2 }))
  const trainOutcomes: number[] = []
  for (const row of rows) {
    if (!trainDates.has(row.signal_date)) continue
    const score = finite(row.route_score)
    const absolute = finite(row.absolute_return_net)
    if (score == null || absolute == null) continue
    const outcome = absolute > 0 ? 1 : 0
    const index = Math.min(4, Math.max(0, Math.floor(score / 20)))
    bins[index].positive += outcome
    bins[index].total += 1
    trainOutcomes.push(outcome)
  }
  if (!trainOutcomes.length) return { brier: null, climatologyBrier: null, logLoss: null }
  const baseRate = mean(trainOutcomes)!
  const squared: number[] = []
  const baselineSquared: number[] = []
  const losses: number[] = []
  for (const row of rows) {
    if (!oosDates.has(row.signal_date)) continue
    const score = finite(row.route_score)
    const absolute = finite(row.absolute_return_net)
    if (score == null || absolute == null) continue
    const outcome = absolute > 0 ? 1 : 0
    const index = Math.min(4, Math.max(0, Math.floor(score / 20)))
    const probability = Math.min(1 - 1e-6, Math.max(1e-6, bins[index].positive / bins[index].total))
    squared.push((probability - outcome) ** 2)
    baselineSquared.push((baseRate - outcome) ** 2)
    losses.push(-(outcome * Math.log(probability) + (1 - outcome) * Math.log(1 - probability)))
  }
  return {
    brier: mean(squared),
    climatologyBrier: mean(baselineSquared),
    logLoss: mean(losses),
  }
}

export function evaluateStrategyRouteCalibration(
  observations: StrategyRouteObservation[],
): StrategyRouteCalibrationResult {
  const valid = observations.filter((row) => (
    finite(row.route_score) != null
    && finite(row.absolute_return_net) != null
    && finite(row.residual_return_net) != null
  ))
  const dates = [...new Set(valid.map((row) => row.signal_date))].sort()
  const oosCount = Math.max(STRATEGY_ROUTE_MIN_OOS_DATES, Math.floor(dates.length * 0.3))
  const trainEnd = Math.max(0, dates.length - oosCount - STRATEGY_ROUTE_PURGE_DATES)
  const trainDates = dates.slice(0, trainEnd)
  const purgeDates = dates.slice(trainEnd, Math.max(trainEnd, dates.length - oosCount))
  const oosDates = dates.slice(Math.max(trainEnd, dates.length - oosCount))
  const trainSet = new Set(trainDates)
  const oosSet = new Set(oosDates)
  const trainScores = valid.filter((row) => trainSet.has(row.signal_date)).map((row) => Number(row.route_score))
  const thresholds = [...new Set([0.2, 0.35, 0.5, 0.65, 0.8]
    .map((q) => quantile(trainScores, q))
    .filter((value): value is number => value != null))]
  let routeFloor: number | null = null
  let bestObjective = Number.NEGATIVE_INFINITY
  for (const threshold of thresholds) {
    const summary = summarizeDates(valid, trainSet, threshold)
    const selected = summary.reduce((sum, row) => sum + row.selected, 0)
    const total = summary.reduce((sum, row) => sum + row.total, 0)
    const coverage = total > 0 ? selected / total : 0
    if (summary.length < 3 || coverage < 0.05 || coverage > 0.60) continue
    const objective = (mean(summary.map((row) => row.spread)) ?? -1)
      + (mean(summary.map((row) => row.absolute)) ?? -1) * 0.25
    if (objective > bestObjective) {
      bestObjective = objective
      routeFloor = threshold
    }
  }
  const oos = routeFloor == null ? [] : summarizeDates(valid, oosSet, routeFloor)
  const topBucket = oos.map((row) => row.absolute)
  const absoluteSpreads = oos.map((row) => row.absoluteSpread)
  const spreads = oos.map((row) => row.spread)
  const incumbentDeltas = oos
    .map((row) => row.incumbentDelta)
    .filter((value): value is number => value != null)
  const incumbentSampleCount = valid.filter((row) => finite(row.incumbent_route_score) != null).length
  const pairedDates = new Set(
    valid.filter((row) => finite(row.incumbent_route_score) != null).map((row) => row.signal_date),
  )
  const calibration = calibrationMetrics(valid, trainSet, oosSet)
  const gates = {
    enough_total_dates: dates.length >= STRATEGY_ROUTE_MIN_TOTAL_DATES,
    enough_train_dates: trainDates.length >= STRATEGY_ROUTE_MIN_TRAIN_DATES,
    enough_oos_dates: oos.length >= STRATEGY_ROUTE_MIN_OOS_DATES,
    route_floor_selected_on_train_only: routeFloor != null,
    incumbent_route_lineage_complete: valid.length > 0 && incumbentSampleCount === valid.length
      && pairedDates.size === dates.length,
    top_bucket_cost_net_return_lcb90_positive: (lcb90(topBucket) ?? Number.NEGATIVE_INFINITY) > 0,
    absolute_spread_lcb90_positive: (lcb90(absoluteSpreads) ?? Number.NEGATIVE_INFINITY) > 0,
    residual_spread_lcb90_positive: (lcb90(spreads) ?? Number.NEGATIVE_INFINITY) > 0,
    challenger_continuous_weight_beats_incumbent_lcb90_positive: incumbentDeltas.length === oos.length
      && (lcb90(incumbentDeltas) ?? Number.NEGATIVE_INFINITY) > 0,
    calibrated_probability_beats_climatology: calibration.brier != null
      && calibration.climatologyBrier != null
      && calibration.brier < calibration.climatologyBrier,
  }
  return {
    status: !gates.enough_total_dates
      ? 'pending_maturity'
      : Object.values(gates).every(Boolean) ? 'pass' : 'fail',
    routeFloor,
    sampleCount: valid.length,
    dateCount: dates.length,
    trainDates,
    purgeDates,
    oosDates,
    topBucketNetReturn: mean(topBucket),
    topBucketNetReturnLcb90: lcb90(topBucket),
    absoluteSpread: mean(absoluteSpreads),
    absoluteSpreadLcb90: lcb90(absoluteSpreads),
    residualSpread: mean(spreads),
    residualSpreadLcb90: lcb90(spreads),
    incumbentSampleCount,
    pairedSampleCount: incumbentSampleCount,
    pairedDateCount: pairedDates.size,
    challengerIncumbentDelta: mean(incumbentDeltas),
    challengerIncumbentDeltaLcb90: lcb90(incumbentDeltas),
    brierScore: calibration.brier,
    climatologyBrierScore: calibration.climatologyBrier,
    logLoss: calibration.logLoss,
    gates,
  }
}

async function fingerprint(rows: StrategyRouteObservation[]): Promise<string> {
  const payload = JSON.stringify(rows.map((row) => [
    row.signal_date, row.symbol, Number(row.route_score),
    finite(row.incumbent_route_score),
    Number(row.absolute_return_net), Number(row.residual_return_net),
  ]))
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(payload))
  return [...new Uint8Array(digest)].slice(0, 10).map((value) => value.toString(16).padStart(2, '0')).join('')
}

export async function inspectStrategyRouteCurrentCoverage(
  db: D1Database,
  asOfDate: string,
  canonicalRunIds?: Record<string, string>,
): Promise<StrategyRouteCurrentCoverage> {
  const canonicalOwnerClause = 'EXISTS (SELECT 1 FROM json_each(?) h WHERE h.key=r.signal_date AND h.value=r.producer_run_id)'
  const row = await db.prepare(`
    SELECT COUNT(*) reference_rows,
           SUM(CASE WHEN r.strategy_challenger_affinity_version=? THEN 1 ELSE 0 END) threshold_affinity_rows,
           SUM(CASE WHEN COALESCE(
                     e.route_score,
                     CASE WHEN r.strategy_challenger_route_version=?
                          THEN r.strategy_challenger_route_score END
                   ) IS NOT NULL THEN 1 ELSE 0 END) challenger_route_rows,
           SUM(CASE WHEN COALESCE(e.incumbent_route_score, r.strategy_router_score) IS NOT NULL
                     AND r.strategy_router_version IS NOT NULL THEN 1 ELSE 0 END) incumbent_route_rows
      FROM selection_reference_snapshots_v1 r
      LEFT JOIN strategy_route_versioned_evidence_v1 e
        ON e.signal_date=r.signal_date AND e.symbol=r.symbol
       AND e.producer_run_id=r.producer_run_id AND e.route_version=?
     WHERE r.signal_date=?
       AND r.hard_gate_passed=1
       AND ${canonicalOwnerClause}
  `).bind(
    STRATEGY_ROUTE_AFFINITY_VERSION,
    STRATEGY_ROUTE_CHALLENGER_VERSION,
    STRATEGY_ROUTE_CHALLENGER_VERSION,
    asOfDate,
    JSON.stringify(canonicalRunIds ?? {}),
  ).first<{
    reference_rows?: number | string
    threshold_affinity_rows?: number | string
    challenger_route_rows?: number | string
    incumbent_route_rows?: number | string
  }>()
  const referenceRows = Math.max(0, Number(row?.reference_rows ?? 0))
  const thresholdAffinityRows = Math.max(0, Number(row?.threshold_affinity_rows ?? 0))
  const challengerRouteRows = Math.max(0, Number(row?.challenger_route_rows ?? 0))
  const incumbentRouteRows = Math.max(0, Number(row?.incumbent_route_rows ?? 0))
  return {
    referenceRows,
    thresholdAffinityRows,
    challengerRouteRows,
    incumbentRouteRows,
    thresholdAffinityComplete: referenceRows > 0 && thresholdAffinityRows === referenceRows,
    challengerRouteComplete: referenceRows > 0 && challengerRouteRows === referenceRows,
    incumbentRouteComplete: referenceRows > 0 && incumbentRouteRows === referenceRows,
  }
}

export async function refreshStrategyRouteCalibration(
  db: D1Database,
  asOfDate: string,
  options: {
    allowPromotion?: boolean
    canonicalRunIds?: Record<string, string>
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: StrategyRouteCalibrationPacingOptions
    pacer?: LearningReadPacer
  } = {},
): Promise<{ runId: string; status: 'pass' | 'fail' | 'pending_maturity' | 'promoted'; result: StrategyRouteCalibrationResult;
  publication: { requested: boolean; pointerChanged: boolean; servingRunId: string | null } }> {
  const endMs = Date.parse(asOfDate + 'T00:00:00Z')
  if (!Number.isFinite(endMs)) throw new Error('invalid_strategy_route_calibration_date:' + asOfDate)
  const startDate = new Date(endMs - LOOKBACK_CALENDAR_DAYS * 86_400_000).toISOString().slice(0, 10)
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'route_calibration',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  let completed = false
  try {
    const rows: StrategyRouteObservation[] = []
    const canonicalOwners = Object.entries(options.canonicalRunIds ?? {})
      .filter(([signalDate, producerRunId]) => (
        signalDate >= startDate && signalDate <= asOfDate && producerRunId.trim().length > 0
      ))
      .sort(([left], [right]) => left.localeCompare(right))
    for (const [signalDate, producerRunId] of canonicalOwners) {
      let cursorSymbol = ''
      for (;;) {
        const page = await pacer.runPage(() => db.prepare(`
          WITH candidate_routes AS (
            SELECT r.signal_date, r.symbol, r.producer_run_id,
                   r.strategy_challenger_route_score route_score,
                   r.strategy_router_score incumbent_route_score
              FROM selection_reference_snapshots_v1 r
             WHERE r.strategy_challenger_route_version=?
               AND r.strategy_challenger_route_score IS NOT NULL
               AND r.signal_date=? AND r.producer_run_id=?
            UNION ALL
            SELECT e.signal_date, e.symbol, e.producer_run_id,
                   e.route_score, e.incumbent_route_score
              FROM strategy_route_versioned_evidence_v1 e
             WHERE e.route_version=?
               AND e.signal_date=? AND e.producer_run_id=?
               AND NOT EXISTS (
                 SELECT 1
                   FROM selection_reference_snapshots_v1 r
                  WHERE r.signal_date=e.signal_date AND r.symbol=e.symbol
                    AND r.producer_run_id=e.producer_run_id
                    AND r.strategy_challenger_route_version=?
                    AND r.strategy_challenger_route_score IS NOT NULL
               )
          )
          SELECT c.signal_date, c.symbol, c.route_score, c.incumbent_route_score,
                 l.absolute_return_net, l.residual_return_net
            FROM candidate_routes c
            JOIN canonical_selection_labels_v4 l
              ON l.signal_date=c.signal_date AND l.symbol=c.symbol AND l.producer_run_id=c.producer_run_id
           WHERE l.label_schema_version='canonical-strategy-selection-label-v4'
             AND l.outcome_known_date <= ?
             AND c.symbol > ?
           ORDER BY c.symbol
           LIMIT ?
        `).bind(
          STRATEGY_ROUTE_CHALLENGER_VERSION,
          signalDate, producerRunId,
          STRATEGY_ROUTE_CHALLENGER_VERSION,
          signalDate, producerRunId,
          STRATEGY_ROUTE_CHALLENGER_VERSION,
          asOfDate, cursorSymbol, PAGE_SIZE,
        ).all<StrategyRouteObservation>())
        const pageRows = page.results ?? []
        rows.push(...pageRows)
        if (pageRows.length < PAGE_SIZE) break
        cursorSymbol = pageRows.at(-1)!.symbol
      }
    }
    const evaluated = evaluateStrategyRouteCalibration(rows)
    const currentCoverage = await pacer.runPage(() =>
      inspectStrategyRouteCurrentCoverage(db, asOfDate, options.canonicalRunIds))
    const currentCoverageReady = currentCoverage.thresholdAffinityComplete
      && currentCoverage.challengerRouteComplete
      && currentCoverage.incumbentRouteComplete
    const result: StrategyRouteCalibrationResult = {
      ...evaluated,
      gates: {
        ...evaluated.gates,
        current_day_threshold_affinity_complete: currentCoverage.thresholdAffinityComplete,
        current_day_challenger_route_complete: currentCoverage.challengerRouteComplete,
        current_day_incumbent_route_complete: currentCoverage.incumbentRouteComplete,
      },
    }
    const runId = `${STRATEGY_ROUTE_CALIBRATION_ARTIFACT_VERSION}-${asOfDate}-${await fingerprint(rows)}`
    const navGovernance = await navOwnsStrategyReplacement(createPacedLearningD1(db, pacer))
    const navHead = await pacer.runPage(() => db.prepare(
      'SELECT run_id, artifact_version FROM strategy_route_calibration_head_v1 WHERE singleton_id=1',
    ).first<{ run_id?: string | null; artifact_version: string }>())
    const priorHeadRunId = navHead?.run_id ?? null
    // Legacy LCB calibration remains diagnostic. Only original paired NAV may
    // publish the route head during Paper trading.
    const promoted = !navGovernance && navHead?.artifact_version !== ROUTE_NAV_ARTIFACT_VERSION
      && result.status === 'pass' && currentCoverageReady && options.allowPromotion === true && result.routeFloor != null
    const status: 'pass' | 'fail' | 'pending_maturity' | 'promoted' = promoted ? 'promoted' : result.status
    const gateJson = JSON.stringify({
      ...result.gates,
      _metadata: {
        train_dates: result.trainDates,
        purge_dates: result.purgeDates,
        oos_dates: result.oosDates,
        no_top_k: true,
        incumbent_comparison: 'full_universe_continuous_positive_weight_0_75_to_1_25',
        point_in_time: true,
        current_day_reference_rows: currentCoverage.referenceRows,
        current_day_threshold_affinity_rows: currentCoverage.thresholdAffinityRows,
        current_day_challenger_route_rows: currentCoverage.challengerRouteRows,
        current_day_incumbent_route_rows: currentCoverage.incumbentRouteRows,
      },
    })
    const statements = [db.prepare(`
      INSERT INTO strategy_route_calibration_runs_v1 (
        run_id, artifact_version, as_of_date, status, candidate_route_version, route_floor,
        sample_count, date_count, train_start_date, train_end_date, oos_start_date, oos_end_date,
        top_bucket_net_return, top_bucket_net_return_lcb90, absolute_spread, absolute_spread_lcb90,
        residual_spread, residual_spread_lcb90, incumbent_sample_count, paired_sample_count,
        paired_date_count, challenger_incumbent_delta, challenger_incumbent_delta_lcb90,
        brier_score, climatology_brier_score, log_loss, gate_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(run_id) DO UPDATE SET
        status=excluded.status, route_floor=excluded.route_floor, sample_count=excluded.sample_count,
        date_count=excluded.date_count, top_bucket_net_return=excluded.top_bucket_net_return,
        top_bucket_net_return_lcb90=excluded.top_bucket_net_return_lcb90,
        absolute_spread=excluded.absolute_spread, absolute_spread_lcb90=excluded.absolute_spread_lcb90,
        residual_spread=excluded.residual_spread, residual_spread_lcb90=excluded.residual_spread_lcb90,
        incumbent_sample_count=excluded.incumbent_sample_count, paired_sample_count=excluded.paired_sample_count,
        paired_date_count=excluded.paired_date_count,
        challenger_incumbent_delta=excluded.challenger_incumbent_delta,
        challenger_incumbent_delta_lcb90=excluded.challenger_incumbent_delta_lcb90,
        brier_score=excluded.brier_score, climatology_brier_score=excluded.climatology_brier_score,
        log_loss=excluded.log_loss, gate_json=excluded.gate_json
      WHERE strategy_route_calibration_runs_v1.status <> 'promoted'
    `).bind(
      runId, STRATEGY_ROUTE_CALIBRATION_ARTIFACT_VERSION, asOfDate, status,
      STRATEGY_ROUTE_CHALLENGER_VERSION, result.routeFloor, result.sampleCount, result.dateCount,
      result.trainDates[0] ?? null, result.trainDates.at(-1) ?? null,
      result.oosDates[0] ?? null, result.oosDates.at(-1) ?? null,
      result.topBucketNetReturn, result.topBucketNetReturnLcb90,
      result.absoluteSpread, result.absoluteSpreadLcb90,
      result.residualSpread, result.residualSpreadLcb90,
      result.incumbentSampleCount, result.pairedSampleCount, result.pairedDateCount,
      result.challengerIncumbentDelta, result.challengerIncumbentDeltaLcb90,
      result.brierScore, result.climatologyBrierScore, result.logLoss,
      gateJson,
    )]
    if (promoted) {
      // A legacy diagnostic refresh cannot replace a NAV adoption that committed
      // after the read above. Abort the batch rather than overwrite that owner.
      statements.push(db.prepare(`SELECT CASE WHEN NOT EXISTS(
        SELECT 1 FROM strategy_route_calibration_head_v1 WHERE singleton_id=1 AND artifact_version=?
      ) THEN 1 ELSE json('strategy_route_nav_owner_changed') END`).bind(ROUTE_NAV_ARTIFACT_VERSION))
      statements.push(db.prepare(`
        INSERT INTO strategy_route_calibration_head_v1 (
          singleton_id, run_id, artifact_version, candidate_route_version, route_floor
        ) SELECT 1, run_id, artifact_version, candidate_route_version, route_floor
            FROM strategy_route_calibration_runs_v1 WHERE run_id=? AND status='promoted'
        ON CONFLICT(singleton_id) DO UPDATE SET
          run_id=excluded.run_id, artifact_version=excluded.artifact_version,
          candidate_route_version=excluded.candidate_route_version,
          route_floor=excluded.route_floor, promoted_at=CURRENT_TIMESTAMP
        WHERE strategy_route_calibration_head_v1.run_id IS NOT excluded.run_id
           OR strategy_route_calibration_head_v1.artifact_version IS NOT excluded.artifact_version
           OR strategy_route_calibration_head_v1.candidate_route_version IS NOT excluded.candidate_route_version
           OR strategy_route_calibration_head_v1.route_floor IS NOT excluded.route_floor
      `).bind(runId))
    }
    await options.assertLease?.()
    // A receipt and its serving head are one atomic transaction (never split). On retry after an
    // ambiguous overload/connection error, read back first to check whether the batch already committed.
    let batchAttempt = 0
    let pointerChanged = false
    let committedReadback: { status: typeof status; servingRunId: string | null } | null = null
    await pacer.runPage(async () => {
      batchAttempt += 1
      if (batchAttempt > 1) {
        const existing = await db.prepare(
          'SELECT status, gate_json FROM strategy_route_calibration_runs_v1 WHERE run_id=?',
        ).bind(runId).first<{ status: typeof status; gate_json?: string | null }>()
        if (existing) {
          if (promoted) {
            const servingAfter = await loadPromotedStrategyRouteCalibration(db)
            if (existing.status === 'promoted' && servingAfter?.runId === runId) {
              pointerChanged = priorHeadRunId !== runId
              committedReadback = { status: existing.status, servingRunId: servingAfter.runId }
              return existing
            }
          } else if (existing.status === 'promoted' || (existing.status === status && existing.gate_json === gateJson)) {
            const servingAfter = await loadPromotedStrategyRouteCalibration(db)
            pointerChanged = false
            committedReadback = { status: existing.status, servingRunId: servingAfter?.runId ?? null }
            return existing
          }
        }
      }
      const writes = await db.batch(statements)
      if (writes.length !== statements.length || writes.some(write => !write.success)) {
        throw new Error('strategy_route_publication_incomplete')
      }
      pointerChanged = promoted && Number(writes.at(-1)?.meta.changes ?? 0) > 0
      return writes
    })
    if (committedReadback) {
      const readback = committedReadback as { status: typeof status; servingRunId: string | null }
      completed = true
      return {
        runId,
        status: readback.status,
        result,
        publication: {
          requested: options.allowPromotion === true,
          pointerChanged,
          servingRunId: readback.servingRunId,
        },
      }
    }
    const persisted = await pacer.runPage(() => db.prepare('SELECT status FROM strategy_route_calibration_runs_v1 WHERE run_id=?')
      .bind(runId).first<{ status: typeof status }>())
    const serving = await pacer.runPage(() => loadPromotedStrategyRouteCalibration(db))
    if (!persisted || promoted && (persisted.status !== 'promoted' || serving?.runId !== runId)) {
      throw new Error('strategy_route_publication_readback_failed')
    }
    completed = true
    return {
      runId,
      status: persisted.status,
      result,
      publication: {
        requested: options.allowPromotion === true,
        pointerChanged,
        servingRunId: serving?.runId ?? null,
      },
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

export async function loadPromotedStrategyRouteCalibration(
  db: D1Database,
): Promise<{ runId: string; routeVersion: string; routeFloor: number | null } | null> {
  const row = await db.prepare(`
    SELECT h.run_id, h.candidate_route_version, h.route_floor, h.artifact_version, r.status, r.gate_json
      FROM strategy_route_calibration_head_v1 h
      JOIN strategy_route_calibration_runs_v1 r ON r.run_id=h.run_id
     WHERE h.singleton_id=1 AND r.status='promoted'
       AND h.artifact_version=r.artifact_version AND h.candidate_route_version=r.candidate_route_version
       AND h.route_floor IS r.route_floor
  `).first<Record<string, any>>()
  if (row?.artifact_version === ROUTE_NAV_ARTIFACT_VERSION) {
    const receipt = await readRouteNavReceipt(row)
    if (receipt.policy_definition.challenger_version !== STRATEGY_ROUTE_CHALLENGER_VERSION) return null
    return { runId: row.run_id, routeVersion: row.candidate_route_version, routeFloor: null }
  }
  const floor = finite(row?.route_floor)
  if (!row?.run_id || row.candidate_route_version !== STRATEGY_ROUTE_CHALLENGER_VERSION || floor == null) return null
  return { runId: row.run_id, routeVersion: row.candidate_route_version, routeFloor: floor }
}

// Card #954 (P1 learning Phase 1 Batch 1): PG-native SQL constants (unwired; D1 SQL above unchanged)
// Phase 2 wiring notes:
// - Concurrency (SPEC 12/25 + CR r2 F6): execute STRATEGY_ROUTE_CALIBRATION_LOCK_TIMEOUT_PG_SQL
//   followed by STRATEGY_ROUTE_CALIBRATION_LOCK_HEAD_PG_SQL (`learning:nav_adoption`, 64-bit
//   hashtextextended) as the standalone first lock of the READ COMMITTED promotion transaction.
//   Shared with strategyAtomicNavAdoption.ts and strategyRouteNavAdoption.ts.
// - Future batches: ANY future writer modifying `strategy_spec_registry` or
//   `strategy_route_calibration_head_v1` MUST acquire this exact same `learning:nav_adoption` lock
//   (preceded by `SET LOCAL lock_timeout = '5s'`) as the first statement of its transaction.
// - Node `pg` driver returns COUNT(*)/SUM(...) int8 as strings; existing `Number(...)` coercions handle it.
export const STRATEGY_ROUTE_CALIBRATION_LOCK_TIMEOUT_PG_SQL = `SET LOCAL lock_timeout = '5s'`

export const STRATEGY_ROUTE_CALIBRATION_LOCK_HEAD_PG_SQL = `
  SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))
`

export const STRATEGY_ROUTE_CURRENT_COVERAGE_PG_SQL = `
  SELECT COUNT(*) AS reference_rows,
         SUM(CASE WHEN r.strategy_challenger_affinity_version = $1 THEN 1 ELSE 0 END) AS threshold_affinity_rows,
         SUM(CASE WHEN COALESCE(
                   e.route_score,
                   CASE WHEN r.strategy_challenger_route_version = $2
                        THEN r.strategy_challenger_route_score END
                 ) IS NOT NULL THEN 1 ELSE 0 END) AS challenger_route_rows,
         SUM(CASE WHEN COALESCE(e.incumbent_route_score, r.strategy_router_score) IS NOT NULL
                   AND r.strategy_router_version IS NOT NULL THEN 1 ELSE 0 END) AS incumbent_route_rows
    FROM learning.selection_reference_snapshots_v1 r
    LEFT JOIN learning.strategy_route_versioned_evidence_v1 e
      ON e.signal_date = r.signal_date
     AND e.symbol = r.symbol
     AND e.producer_run_id = r.producer_run_id
     AND e.route_version = $3
   WHERE r.signal_date = $4
     AND r.hard_gate_passed = 1
     AND EXISTS (
       SELECT 1
         FROM jsonb_each_text($5::jsonb) AS h(key, value)
        WHERE h.key = r.signal_date
          AND h.value = r.producer_run_id
     )
`

export const STRATEGY_ROUTE_OBSERVATIONS_PAGE_PG_SQL = `
  WITH candidate_routes AS (
    SELECT r.signal_date, r.symbol, r.producer_run_id,
           r.strategy_challenger_route_score AS route_score,
           r.strategy_router_score AS incumbent_route_score
      FROM learning.selection_reference_snapshots_v1 r
     WHERE r.strategy_challenger_route_version = $1
       AND r.strategy_challenger_route_score IS NOT NULL
       AND r.signal_date = $2
       AND r.producer_run_id = $3
    UNION ALL
    SELECT e.signal_date, e.symbol, e.producer_run_id,
           e.route_score, e.incumbent_route_score
      FROM learning.strategy_route_versioned_evidence_v1 e
     WHERE e.route_version = $4
       AND e.signal_date = $5
       AND e.producer_run_id = $6
       AND NOT EXISTS (
         SELECT 1
           FROM learning.selection_reference_snapshots_v1 r
          WHERE r.signal_date = e.signal_date
            AND r.symbol = e.symbol
            AND r.producer_run_id = e.producer_run_id
            AND r.strategy_challenger_route_version = $7
            AND r.strategy_challenger_route_score IS NOT NULL
       )
  )
  SELECT c.signal_date, c.symbol, c.route_score, c.incumbent_route_score,
         l.absolute_return_net, l.residual_return_net
    FROM candidate_routes c
    JOIN learning.canonical_selection_labels_v4 l
      ON l.signal_date = c.signal_date
     AND l.symbol = c.symbol
     AND l.producer_run_id = c.producer_run_id
   WHERE l.label_schema_version = 'canonical-strategy-selection-label-v4'
     AND l.outcome_known_date <= $8
     AND c.symbol > $9
   ORDER BY c.symbol ASC
   LIMIT $10
`

export const STRATEGY_ROUTE_HEAD_META_PG_SQL = `
  SELECT run_id, artifact_version
    FROM learning.strategy_route_calibration_head_v1
   WHERE singleton_id = 1
`

export const STRATEGY_ROUTE_UPSERT_RUN_PG_SQL = `
  INSERT INTO learning.strategy_route_calibration_runs_v1 (
    run_id, artifact_version, as_of_date, status, candidate_route_version, route_floor,
    sample_count, date_count, train_start_date, train_end_date, oos_start_date, oos_end_date,
    top_bucket_net_return, top_bucket_net_return_lcb90, absolute_spread, absolute_spread_lcb90,
    residual_spread, residual_spread_lcb90, incumbent_sample_count, paired_sample_count,
    paired_date_count, challenger_incumbent_delta, challenger_incumbent_delta_lcb90,
    brier_score, climatology_brier_score, log_loss, gate_json
  ) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
    $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27
  )
  ON CONFLICT (run_id) DO UPDATE SET
    status = EXCLUDED.status,
    route_floor = EXCLUDED.route_floor,
    sample_count = EXCLUDED.sample_count,
    date_count = EXCLUDED.date_count,
    top_bucket_net_return = EXCLUDED.top_bucket_net_return,
    top_bucket_net_return_lcb90 = EXCLUDED.top_bucket_net_return_lcb90,
    absolute_spread = EXCLUDED.absolute_spread,
    absolute_spread_lcb90 = EXCLUDED.absolute_spread_lcb90,
    residual_spread = EXCLUDED.residual_spread,
    residual_spread_lcb90 = EXCLUDED.residual_spread_lcb90,
    incumbent_sample_count = EXCLUDED.incumbent_sample_count,
    paired_sample_count = EXCLUDED.paired_sample_count,
    paired_date_count = EXCLUDED.paired_date_count,
    challenger_incumbent_delta = EXCLUDED.challenger_incumbent_delta,
    challenger_incumbent_delta_lcb90 = EXCLUDED.challenger_incumbent_delta_lcb90,
    brier_score = EXCLUDED.brier_score,
    climatology_brier_score = EXCLUDED.climatology_brier_score,
    log_loss = EXCLUDED.log_loss,
    gate_json = EXCLUDED.gate_json
  WHERE learning.strategy_route_calibration_runs_v1.status <> 'promoted'
`

export const STRATEGY_ROUTE_GUARD_NOT_NAV_OWNER_PG_SQL = `
  SELECT CASE WHEN NOT EXISTS(
    SELECT 1 FROM learning.strategy_route_calibration_head_v1
     WHERE singleton_id = 1
       AND artifact_version = $1::TEXT
  ) THEN 1 ELSE CAST(('strategy_route_nav_owner_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const STRATEGY_ROUTE_UPSERT_HEAD_FROM_RUN_PG_SQL = `
  INSERT INTO learning.strategy_route_calibration_head_v1 (
    singleton_id, run_id, artifact_version, candidate_route_version, route_floor
  )
  SELECT 1, run_id, artifact_version, candidate_route_version, route_floor
    FROM learning.strategy_route_calibration_runs_v1
   WHERE run_id = $1
     AND status = 'promoted'
  ON CONFLICT (singleton_id) DO UPDATE SET
    run_id = EXCLUDED.run_id,
    artifact_version = EXCLUDED.artifact_version,
    candidate_route_version = EXCLUDED.candidate_route_version,
    route_floor = EXCLUDED.route_floor,
    promoted_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE learning.strategy_route_calibration_head_v1.run_id IS DISTINCT FROM EXCLUDED.run_id
     OR learning.strategy_route_calibration_head_v1.artifact_version IS DISTINCT FROM EXCLUDED.artifact_version
     OR learning.strategy_route_calibration_head_v1.candidate_route_version IS DISTINCT FROM EXCLUDED.candidate_route_version
     OR learning.strategy_route_calibration_head_v1.route_floor IS DISTINCT FROM EXCLUDED.route_floor
`

export const STRATEGY_ROUTE_RUN_STATUS_GATE_PG_SQL = `
  SELECT status, gate_json
    FROM learning.strategy_route_calibration_runs_v1
   WHERE run_id = $1
`

export const STRATEGY_ROUTE_RUN_STATUS_PG_SQL = `
  SELECT status
    FROM learning.strategy_route_calibration_runs_v1
   WHERE run_id = $1
`

export const STRATEGY_ROUTE_LOAD_PROMOTED_PG_SQL = `
  SELECT h.run_id, h.candidate_route_version, h.route_floor, h.artifact_version, r.status, r.gate_json
    FROM learning.strategy_route_calibration_head_v1 h
    JOIN learning.strategy_route_calibration_runs_v1 r ON r.run_id = h.run_id
   WHERE h.singleton_id = 1
     AND r.status = 'promoted'
     AND h.artifact_version = r.artifact_version
     AND h.candidate_route_version = r.candidate_route_version
     AND h.route_floor IS NOT DISTINCT FROM r.route_floor
`
