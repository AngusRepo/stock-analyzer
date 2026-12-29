import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  createLearningReadPacer,
  type LearningReadPacer,
  type LearningReadPacingOptions,
} from './learningReadPacing'
import { hydratePredictionRows } from './predictionsRunContract'

export const SIGNAL_STRENGTH_BUCKET_SCHEME = 'ehat-over-cost-v1' as const

export const SIGNAL_STRENGTH_BUCKETS = [
  'unscored',
  'k<=0',
  '0-0.5',
  '0.5-1',
  '1-1.5',
  '1.5-2',
  '>2',
] as const

export type SignalStrengthBucket = (typeof SIGNAL_STRENGTH_BUCKETS)[number]

export const SIGNAL_STRENGTH_BUCKETS_MAX_CATCHUP_PER_RUN = 3
export const SIGNAL_STRENGTH_BUCKETS_MAX_DATES_PER_RUN = 1 + SIGNAL_STRENGTH_BUCKETS_MAX_CATCHUP_PER_RUN
export const SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS = 15
export const SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES = 10
export const SIGNAL_STRENGTH_BUCKETS_FAILED_DATES_KV_KEY = 'signal_strength_buckets:failed_dates_v1'
// Worst-case budget for up to 10 paced learning-db queries (stored + pred summary + 4×(read+write))
// plus cost-based pauses and 3×12s overload retries (Card #930).
export const SIGNAL_STRENGTH_BUCKETS_TIMEOUT_MS = 180_000
export const R33_CUTOVER_DATE = '2026-11-20'

export const EXPECTED_R33_BUY_RULE = 'ehat_gt_round_trip_cost'
export const EXPECTED_LABEL_SCHEMA_SUFFIX = 'close-net-v4'

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/
const COST_EPSILON = 1e-12

export const READ_ENSEMBLE_PREDICTIONS_FOR_DATE_SQL = `
  SELECT stock_id, forecast_data, actual_return_pct, verification_label_schema_version
    FROM predictions
   WHERE prediction_date = ?
     AND model_name = 'ensemble'
`

export const UPSERT_SIGNAL_STRENGTH_BUCKET_DAILY_SQL = `
  INSERT INTO signal_strength_bucket_daily_v1 (
    prediction_date, bucket_scheme, bucket,
    n_rows, n_matured,
    sum_ehat_over_cost,
    sum_net_return, sum_net_return_sq,
    sum_excess_return, sum_excess_return_sq,
    day_rows, round_trip_cost, label_schema_version, computed_at
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(prediction_date, bucket_scheme, bucket) DO UPDATE SET
    n_rows = excluded.n_rows,
    n_matured = excluded.n_matured,
    sum_ehat_over_cost = excluded.sum_ehat_over_cost,
    sum_net_return = excluded.sum_net_return,
    sum_net_return_sq = excluded.sum_net_return_sq,
    sum_excess_return = excluded.sum_excess_return,
    sum_excess_return_sq = excluded.sum_excess_return_sq,
    day_rows = excluded.day_rows,
    round_trip_cost = excluded.round_trip_cost,
    label_schema_version = excluded.label_schema_version,
    computed_at = excluded.computed_at
`

export interface PredictionBucketInputRow {
  stock_id: number | string
  forecast_data: string | null
  actual_return_pct: number | string | null
  verification_label_schema_version: string | null
}

export interface SignalStrengthBucketDailyRow {
  prediction_date: string
  bucket_scheme: typeof SIGNAL_STRENGTH_BUCKET_SCHEME
  bucket: SignalStrengthBucket
  n_rows: number
  n_matured: number
  sum_ehat_over_cost: number | null
  sum_net_return: number | null
  sum_net_return_sq: number | null
  sum_excess_return: number | null
  sum_excess_return_sq: number | null
  day_rows: number
  round_trip_cost: number
  label_schema_version: string | null
  computed_at: string
}

export interface SignalStrengthBucketDayResult {
  ok: boolean
  status: 'ok' | 'skipped' | 'failed'
  reason: string | null
  predictionDate: string
  dayRows: number
  maturedRows: number
  writtenRows: number
  roundTripCost: number | null
  labelSchemaVersion: string | null
  rows: SignalStrengthBucketDailyRow[]
}

export type SignalStrengthBucketsPacingOptions = Omit<
  LearningReadPacingOptions,
  'stage' | 'pagePauseMs' | 'assertLease'
>

export function buildStoredSummaryForDatesSql(dateCount: number): string {
  const placeholders = Array.from({ length: Math.max(1, dateCount) }, () => '?').join(', ')
  return `
    SELECT prediction_date,
           COUNT(*) AS bucket_rows,
           COALESCE(SUM(n_matured), 0) AS stored_matured_rows,
           MAX(day_rows) AS day_rows
      FROM signal_strength_bucket_daily_v1
     WHERE bucket_scheme = ?
       AND prediction_date IN (${placeholders})
     GROUP BY prediction_date
  `
}

export function isStoredSignalStrengthBucketDayComplete(
  stored: { bucketRows: number; storedMatured: number; dayRows: number } | undefined,
): boolean {
  return stored !== undefined
    && stored.bucketRows >= SIGNAL_STRENGTH_BUCKETS.length
    && stored.dayRows > 0
    && stored.storedMatured === stored.dayRows
}

export function buildPredSummaryForDatesSql(dateCount: number): string {
  const placeholders = Array.from({ length: Math.max(1, dateCount) }, () => '?').join(', ')
  return `
    SELECT prediction_date,
           COUNT(*) AS total_rows,
           SUM(CASE
             WHEN actual_return_pct IS NOT NULL
              AND verification_label_known_date IS NOT NULL
              AND verification_label_known_date <= ?
             THEN 1 ELSE 0
           END) AS known_matured_rows
      FROM predictions
     WHERE prediction_date IN (${placeholders})
       AND model_name = 'ensemble'
     GROUP BY prediction_date
  `
}

export function buildBackfillDateDiscoverySql(dateCount: number): string {
  const placeholders = Array.from({ length: Math.max(1, dateCount) }, () => '?').join(', ')
  return `
    SELECT prediction_date
      FROM predictions
     WHERE prediction_date IN (${placeholders})
       AND model_name = 'ensemble'
     GROUP BY prediction_date
  `
}

export interface SignalStrengthBucketsRefreshResult {
  runDate: string
  sessionSource: 'market_trading_sessions' | 'weekday_fallback'
  sessionLookupError: string | null
  windowDates: string[]
  candidateDates: string[]
  processedDates: string[]
  writtenDates: string[]
  skippedDates: string[]
  failedDates: Array<{ date: string; reason: string }>
  deprioritizedFailedDates: string[]
  totalWrittenRows: number
  dryRun: boolean
  summary: string
}

type SignalBucketEnv = Pick<Bindings, 'DB' | 'ARTIFACTS'> & Partial<Bindings>

function addCalendarDays(isoDate: string, deltaDays: number): string {
  const ms = Date.parse(`${isoDate}T00:00:00Z`) + deltaDays * 86_400_000
  return new Date(ms).toISOString().slice(0, 10)
}

function finiteOrNull(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null
  const num = Number(value)
  return Number.isFinite(num) ? num : null
}

/**
 * Classify a single R33 prediction into an `ehat-over-cost-v1` bucket.
 * Intervals are left-open, right-closed to match `r33_ensemble.py:187`:
 * - k <= 0   -> SELL (`k<=0`)
 * - 0 < k <= 1 -> HOLD (`0-0.5`, `0.5-1`; k = 1 is HOLD)
 * - k > 1    -> BUY (`1-1.5`, `1.5-2`, `>2`)
 */
export function classifySignalStrengthBucket(
  ehat: number | null | undefined,
  roundTripCost: number,
): SignalStrengthBucket {
  if (ehat === null || ehat === undefined || !Number.isFinite(ehat)) return 'unscored'
  if (!Number.isFinite(roundTripCost) || roundTripCost <= 0) {
    throw new Error(`invalid_round_trip_cost:${String(roundTripCost)}`)
  }
  const k = ehat / roundTripCost
  if (k <= 0) return 'k<=0'
  if (k <= 0.5) return '0-0.5'
  if (k <= 1) return '0.5-1'
  if (k <= 1.5) return '1-1.5'
  if (k <= 2) return '1.5-2'
  return '>2'
}

/**
 * Pure aggregation of hydrated `predictions` rows for a single `prediction_date`.
 * Fail-closed on: unparseable forecast_data, missing/non-positive/multiple round_trip_cost,
 * or matured rows whose `verification_label_schema_version` does not end with `close-net-v4`
 * (or mixes multiple versions).
 */
export function aggregateSignalStrengthBucketsForDate(
  predictionDate: string,
  hydratedRows: readonly PredictionBucketInputRow[],
  computedAt: string = new Date().toISOString(),
): SignalStrengthBucketDayResult {
  if (!ISO_DATE_RE.test(predictionDate)) {
    return {
      ok: false,
      status: 'failed',
      reason: `invalid_prediction_date:${predictionDate}`,
      predictionDate,
      dayRows: 0,
      maturedRows: 0,
      writtenRows: 0,
      roundTripCost: null,
      labelSchemaVersion: null,
      rows: [],
    }
  }

  interface ParsedR33Row {
    bucket: SignalStrengthBucket
    k: number | null
    actualReturn: number | null
  }

  let dayRoundTripCost: number | null = null
  let dayLabelSchemaVersion: string | null = null
  const r33Rows: ParsedR33Row[] = []

  for (const row of hydratedRows) {
    if (typeof row.forecast_data !== 'string' || !row.forecast_data.trim()) {
      return {
        ok: false,
        status: 'failed',
        reason: `forecast_data_missing_or_hydrate_null:stock=${String(row.stock_id)}`,
        predictionDate,
        dayRows: 0,
        maturedRows: 0,
        writtenRows: 0,
        roundTripCost: null,
        labelSchemaVersion: null,
        rows: [],
      }
    }
    let parsed: Record<string, any>
    try {
      const candidate = JSON.parse(row.forecast_data)
      if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate)) {
        throw new Error('not_an_object')
      }
      parsed = candidate as Record<string, any>
    } catch {
      return {
        ok: false,
        status: 'failed',
        reason: `forecast_data_parse_failed:stock=${String(row.stock_id)}`,
        predictionDate,
        dayRows: 0,
        maturedRows: 0,
        writtenRows: 0,
        roundTripCost: null,
        labelSchemaVersion: null,
        rows: [],
      }
    }

    // CR r2 F3: prod `forecast_data` stores `signal_policy` nested under `ensemble_v2`
    // (`ml-controller/services/r33_ensemble.py:211`, `observabilityEvents.ts:1200`, and
    // `predictions_run_contract.py` PINNED_PATHS `ensemble_v2.signal_policy`).
    const signalPolicy = parsed.ensemble_v2?.signal_policy
    const buyRule = typeof signalPolicy?.buy_rule === 'string'
      ? signalPolicy.buy_rule.trim()
      : ''
    if (buyRule !== EXPECTED_R33_BUY_RULE) {
      // Non-R33 row (e.g. legacy conformal_lower_bound_gt_zero) -> excluded per SPEC §1.2 & §2.
      continue
    }

    const cost = finiteOrNull(signalPolicy?.round_trip_cost)
    if (cost === null || cost <= 0) {
      return {
        ok: false,
        status: 'failed',
        reason: `round_trip_cost_invalid:stock=${String(row.stock_id)}`,
        predictionDate,
        dayRows: 0,
        maturedRows: 0,
        writtenRows: 0,
        roundTripCost: null,
        labelSchemaVersion: null,
        rows: [],
      }
    }
    if (dayRoundTripCost === null) {
      dayRoundTripCost = cost
    } else if (Math.abs(cost - dayRoundTripCost) > COST_EPSILON) {
      return {
        ok: false,
        status: 'failed',
        reason: `multiple_round_trip_costs:${dayRoundTripCost}:${cost}`,
        predictionDate,
        dayRows: 0,
        maturedRows: 0,
        writtenRows: 0,
        roundTripCost: null,
        labelSchemaVersion: null,
        rows: [],
      }
    }

    const actualReturn = finiteOrNull(row.actual_return_pct)
    if (actualReturn !== null) {
      const schemaVer = typeof row.verification_label_schema_version === 'string'
        ? row.verification_label_schema_version.trim()
        : ''
      if (!schemaVer || !schemaVer.endsWith(EXPECTED_LABEL_SCHEMA_SUFFIX)) {
        return {
          ok: false,
          status: 'failed',
          reason: `label_schema_version_mismatch:${schemaVer || 'null'}`,
          predictionDate,
          dayRows: 0,
          maturedRows: 0,
          writtenRows: 0,
          roundTripCost: null,
          labelSchemaVersion: null,
          rows: [],
        }
      }
      if (dayLabelSchemaVersion === null) {
        dayLabelSchemaVersion = schemaVer
      } else if (schemaVer !== dayLabelSchemaVersion) {
        return {
          ok: false,
          status: 'failed',
          reason: `multiple_label_schema_versions:${dayLabelSchemaVersion}:${schemaVer}`,
          predictionDate,
          dayRows: 0,
          maturedRows: 0,
          writtenRows: 0,
          roundTripCost: null,
          labelSchemaVersion: null,
          rows: [],
        }
      }
    }

    const ehat = finiteOrNull(parsed.ensemble_v2?.forecast_return_5bar)
    const bucket = classifySignalStrengthBucket(ehat, cost)
    const k = ehat !== null ? ehat / cost : null
    r33Rows.push({ bucket, k, actualReturn })
  }

  if (r33Rows.length === 0 || dayRoundTripCost === null) {
    return {
      ok: true,
      status: 'skipped',
      reason: predictionDate >= R33_CUTOVER_DATE ? 'no_r33_rows_in_r33_era' : 'no_r33_rows',
      predictionDate,
      dayRows: 0,
      maturedRows: 0,
      writtenRows: 0,
      roundTripCost: null,
      labelSchemaVersion: null,
      rows: [],
    }
  }

  let maturedCount = 0
  let maturedReturnSum = 0
  for (const row of r33Rows) {
    if (row.actualReturn !== null) {
      maturedCount += 1
      maturedReturnSum += row.actualReturn
    }
  }
  const dayMaturedMean = maturedCount > 0 ? maturedReturnSum / maturedCount : null

  const acc = new Map<SignalStrengthBucket, {
    n_rows: number
    n_matured: number
    n_scored: number
    sum_ehat_over_cost: number
    sum_net_return: number
    sum_net_return_sq: number
    sum_excess_return: number
    sum_excess_return_sq: number
  }>()
  for (const bucket of SIGNAL_STRENGTH_BUCKETS) {
    acc.set(bucket, {
      n_rows: 0,
      n_matured: 0,
      n_scored: 0,
      sum_ehat_over_cost: 0,
      sum_net_return: 0,
      sum_net_return_sq: 0,
      sum_excess_return: 0,
      sum_excess_return_sq: 0,
    })
  }

  for (const row of r33Rows) {
    const entry = acc.get(row.bucket)!
    entry.n_rows += 1
    if (row.k !== null) {
      entry.n_scored += 1
      entry.sum_ehat_over_cost += row.k
    }
    if (row.actualReturn !== null && dayMaturedMean !== null) {
      const excess = row.actualReturn - dayMaturedMean
      entry.n_matured += 1
      entry.sum_net_return += row.actualReturn
      entry.sum_net_return_sq += row.actualReturn * row.actualReturn
      entry.sum_excess_return += excess
      entry.sum_excess_return_sq += excess * excess
    }
  }

  const dayRows = r33Rows.length
  const outRows: SignalStrengthBucketDailyRow[] = SIGNAL_STRENGTH_BUCKETS.map((bucket) => {
    const e = acc.get(bucket)!
    return {
      prediction_date: predictionDate,
      bucket_scheme: SIGNAL_STRENGTH_BUCKET_SCHEME,
      bucket,
      n_rows: e.n_rows,
      n_matured: e.n_matured,
      sum_ehat_over_cost: e.n_scored > 0 ? e.sum_ehat_over_cost : null,
      sum_net_return: e.n_matured > 0 ? e.sum_net_return : null,
      sum_net_return_sq: e.n_matured > 0 ? e.sum_net_return_sq : null,
      sum_excess_return: e.n_matured > 0 ? e.sum_excess_return : null,
      sum_excess_return_sq: e.n_matured > 0 ? e.sum_excess_return_sq : null,
      day_rows: dayRows,
      round_trip_cost: dayRoundTripCost!,
      label_schema_version: dayLabelSchemaVersion,
      computed_at: computedAt,
    }
  })

  return {
    ok: true,
    status: 'ok',
    reason: null,
    predictionDate,
    dayRows,
    maturedRows: maturedCount,
    writtenRows: 0,
    roundTripCost: dayRoundTripCost,
    labelSchemaVersion: dayLabelSchemaVersion,
    rows: outRows,
  }
}

export async function materializeSignalStrengthBucketsForDate(
  env: SignalBucketEnv,
  predictionDate: string,
  options: {
    dryRun?: boolean
    nowIso?: string
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: SignalStrengthBucketsPacingOptions
    pacer?: LearningReadPacer
  } = {},
): Promise<SignalStrengthBucketDayResult> {
  const dryRun = Boolean(options.dryRun)
  const learningDb = databaseForDataDomain(env, 'learning')
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'signal_strength_buckets',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  let completed = false
  try {
    const { results } = await pacer.runPage(() => learningDb
      .prepare(READ_ENSEMBLE_PREDICTIONS_FOR_DATE_SQL)
      .bind(predictionDate)
      .all<PredictionBucketInputRow>())
    const rows = (results ?? []).map((row) => ({ ...row }))
    if (rows.length === 0) {
      completed = true
      return {
        ok: true,
        status: 'skipped',
        reason: 'no_ensemble_rows',
        predictionDate,
        dayRows: 0,
        maturedRows: 0,
        writtenRows: 0,
        roundTripCost: null,
        labelSchemaVersion: null,
        rows: [],
      }
    }

    const hydrateErrors: string[] = []
    await hydratePredictionRows(env, rows, 'forecast_data', {
      onError: (message) => hydrateErrors.push(message),
    })
    if (hydrateErrors.length > 0) {
      completed = true
      return {
        ok: false,
        status: 'failed',
        reason: `hydrate_failed:${hydrateErrors[0]}`,
        predictionDate,
        dayRows: 0,
        maturedRows: 0,
        writtenRows: 0,
        roundTripCost: null,
        labelSchemaVersion: null,
        rows: [],
      }
    }

    const computedAt = options.nowIso ?? new Date().toISOString()
    const aggregated = aggregateSignalStrengthBucketsForDate(predictionDate, rows, computedAt)
    if (!aggregated.ok || aggregated.status !== 'ok') {
      completed = true
      return aggregated
    }
    if (dryRun) {
      completed = true
      return aggregated
    }

    await options.assertLease?.()
    const stmts = aggregated.rows.map((r) =>
      learningDb.prepare(UPSERT_SIGNAL_STRENGTH_BUCKET_DAILY_SQL).bind(
        r.prediction_date,
        r.bucket_scheme,
        r.bucket,
        r.n_rows,
        r.n_matured,
        r.sum_ehat_over_cost,
        r.sum_net_return,
        r.sum_net_return_sq,
        r.sum_excess_return,
        r.sum_excess_return_sq,
        r.day_rows,
        r.round_trip_cost,
        r.label_schema_version,
        r.computed_at,
      ),
    )
    await pacer.runPage(() => learningDb.batch(stmts))
    completed = true
    return {
      ...aggregated,
      writtenRows: aggregated.rows.length,
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

function isWeekdayIsoDate(isoDate: string): boolean {
  const day = new Date(`${isoDate}T00:00:00Z`).getUTCDay()
  return day !== 0 && day !== 6
}

function buildWeekdayFallbackDates(runDate: string, count: number): string[] {
  const out: string[] = [runDate]
  let offset = -1
  while (out.length < count && offset > -count * 3 - 7) {
    const d = addCalendarDays(runDate, offset)
    if (isWeekdayIsoDate(d)) out.push(d)
    offset -= 1
  }
  return out
}

async function resolveLookbackSessionDates(
  env: SignalBucketEnv,
  runDate: string,
  lookbackSessions: number,
): Promise<{
  dates: string[]
  source: 'market_trading_sessions' | 'weekday_fallback'
  error: string | null
}> {
  const priorLimit = Math.max(0, lookbackSessions - 1)
  if (priorLimit === 0) {
    return { dates: [runDate], source: 'market_trading_sessions', error: null }
  }
  try {
    const marketDb = databaseForDataDomain(env, 'market')
    const { results } = await marketDb.prepare(`
      SELECT session_date
        FROM market_trading_sessions
       WHERE session_date < ?
       ORDER BY session_date DESC
       LIMIT ?
    `).bind(runDate, priorLimit).all<{ session_date: string }>()
    const priorDates = (results ?? [])
      .map((r) => String(r.session_date ?? '').trim())
      .filter((d) => ISO_DATE_RE.test(d))
    if (priorDates.length > 0) {
      const merged = Array.from(new Set([runDate, ...priorDates]))
        .sort((a, b) => b.localeCompare(a))
        .slice(0, lookbackSessions)
      return { dates: merged, source: 'market_trading_sessions', error: null }
    }
    return {
      dates: buildWeekdayFallbackDates(runDate, lookbackSessions),
      source: 'weekday_fallback',
      error: null,
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err)
    return {
      dates: buildWeekdayFallbackDates(runDate, lookbackSessions),
      source: 'weekday_fallback',
      error: msg.slice(0, 120),
    }
  }
}

async function loadFailedDatesMap(env: SignalBucketEnv, runDate: string): Promise<Record<string, string>> {
  if (!env.KV) return {}
  try {
    const raw = await env.KV.get(SIGNAL_STRENGTH_BUCKETS_FAILED_DATES_KV_KEY, 'json') as Record<string, unknown> | null
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
    const cutoff = addCalendarDays(runDate, -30)
    const out: Record<string, string> = {}
    for (const [date, lastFailed] of Object.entries(raw)) {
      if (ISO_DATE_RE.test(date) && typeof lastFailed === 'string' && ISO_DATE_RE.test(lastFailed) && date >= cutoff) {
        out[date] = lastFailed
      }
    }
    return out
  } catch {
    return {}
  }
}

async function saveFailedDatesMap(
  env: SignalBucketEnv,
  runDate: string,
  prev: Record<string, string>,
  writtenDates: readonly string[],
  skippedDates: readonly string[],
  failedDates: readonly { date: string; reason: string }[],
): Promise<void> {
  if (!env.KV) return
  const next: Record<string, string> = { ...prev }
  for (const d of writtenDates) delete next[d]
  for (const d of skippedDates) delete next[d]
  for (const f of failedDates) next[f.date] = runDate
  const cutoff = addCalendarDays(runDate, -30)
  for (const d of Object.keys(next)) {
    if (d < cutoff) delete next[d]
  }
  const prevJson = JSON.stringify(prev)
  const nextJson = JSON.stringify(next)
  if (prevJson === nextJson) return
  try {
    await env.KV.put(SIGNAL_STRENGTH_BUCKETS_FAILED_DATES_KV_KEY, nextJson, { expirationTtl: 30 * 86_400 })
  } catch {
    // Best-effort deprioritization state; never fails the non-critical post-verify task.
  }
}

/**
 * Post-verify daily refresh (SPEC §1.2, §1.3 & Wei 2026-12-15 AQ):
 * - Resolves up to `lookbackSessions` (<= 15) trading sessions via `market_trading_sessions`
 *   (session_date < runDate + runDate) and queries `predictions` with `prediction_date IN (...)`
 *   on `idx_pred_date_model_stock` (0 SCAN, 0 TEMP B-TREE).
 * - Nightly budget (Wei 12/15 AQ): 1 slot for `runDate` + up to 3 catch-up dates (`maxCatchup <= 3`).
 * - Persistently failing dates are tracked in KV and sorted to the back so they never starve
 *   healthy matured catch-up dates.
 */
export async function runSignalStrengthBucketsRefresh(
  env: SignalBucketEnv,
  runDate: string,
  options: {
    maxCatchup?: number
    lookbackSessions?: number
    dryRun?: boolean
    nowIso?: string
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: SignalStrengthBucketsPacingOptions
    pacer?: LearningReadPacer
  } = {},
): Promise<SignalStrengthBucketsRefreshResult> {
  if (!ISO_DATE_RE.test(runDate)) {
    throw new Error(`signal_strength_buckets_invalid_run_date:${runDate}`)
  }
  const maxCatchup = Math.max(
    0,
    Math.min(options.maxCatchup ?? SIGNAL_STRENGTH_BUCKETS_MAX_CATCHUP_PER_RUN, SIGNAL_STRENGTH_BUCKETS_MAX_CATCHUP_PER_RUN),
  )
  const lookbackSessions = Math.max(
    1,
    Math.min(options.lookbackSessions ?? SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS, SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS),
  )
  const dryRun = Boolean(options.dryRun)
  const learningDb = databaseForDataDomain(env, 'learning')
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'signal_strength_buckets',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  let completed = false
  try {
    const { dates: windowDates, source: sessionSource, error: sessionLookupError } =
      await resolveLookbackSessionDates(env, runDate, lookbackSessions)

    // Read stored bucket summaries first so already-complete dates (7 buckets and all day_rows matured)
    // never scan `predictions`. Only remaining dates are queried against `predictions`.
    const storedSummary = await pacer.runPage(() => learningDb
      .prepare(buildStoredSummaryForDatesSql(windowDates.length))
      .bind(SIGNAL_STRENGTH_BUCKET_SCHEME, ...windowDates)
      .all<{
        prediction_date: string
        bucket_rows: number
        stored_matured_rows: number
        day_rows: number
      }>())

    const storedByDate = new Map(
      (storedSummary.results ?? []).map((row) => [
        row.prediction_date,
        {
          bucketRows: Number(row.bucket_rows ?? 0),
          storedMatured: Number(row.stored_matured_rows ?? 0),
          dayRows: Number(row.day_rows ?? 0),
        },
      ]),
    )

    const remainingDates = windowDates.filter(
      (date) => !isStoredSignalStrengthBucketDayComplete(storedByDate.get(date)),
    )

    const predSummary = remainingDates.length > 0
      ? await pacer.runPage(() => learningDb
          .prepare(buildPredSummaryForDatesSql(remainingDates.length))
          .bind(runDate, ...remainingDates)
          .all<{
            prediction_date: string
            total_rows: number
            known_matured_rows: number
          }>())
      : { results: [] }

    const previouslyFailedMap = await loadFailedDatesMap(env, runDate)
    const previouslyFailedSet = new Set(Object.keys(previouslyFailedMap))

    let todayCandidate: string | null = null
    const healthyMaturedCatchup: string[] = []
    const healthyInitialCatchup: string[] = []
    const deprioritizedFailedCatchup: string[] = []

    for (const row of predSummary.results ?? []) {
      const date = String(row.prediction_date ?? '').trim()
      if (!ISO_DATE_RE.test(date)) continue
      const knownMatured = Number(row.known_matured_rows ?? 0)
      const stored = storedByDate.get(date)
      const needsMaturedRefresh = knownMatured > 0
        && (!stored || stored.bucketRows < SIGNAL_STRENGTH_BUCKETS.length || stored.storedMatured !== knownMatured)
      const needsInitialCounts = !stored || stored.bucketRows < SIGNAL_STRENGTH_BUCKETS.length
      if (!needsMaturedRefresh && !needsInitialCounts) continue

      if (date === runDate) {
        todayCandidate = date
        continue
      }
      if (previouslyFailedSet.has(date)) {
        deprioritizedFailedCatchup.push(date)
      } else if (needsMaturedRefresh) {
        healthyMaturedCatchup.push(date)
      } else {
        healthyInitialCatchup.push(date)
      }
    }

    healthyMaturedCatchup.sort()
    healthyInitialCatchup.sort()
    deprioritizedFailedCatchup.sort()

    const catchupOrdered = [...healthyMaturedCatchup, ...healthyInitialCatchup, ...deprioritizedFailedCatchup]
    const orderedCandidates = todayCandidate ? [todayCandidate, ...catchupOrdered] : catchupOrdered

    const processedDates: string[] = []
    const writtenDates: string[] = []
    const skippedDates: string[] = []
    const r33EraSkippedDates: string[] = []
    const failedDates: Array<{ date: string; reason: string }> = []
    let totalWrittenRows = 0

    // Slot 1: today (`runDate`), 1 dedicated slot.
    if (todayCandidate) {
      processedDates.push(todayCandidate)
      const res = await materializeSignalStrengthBucketsForDate(env, todayCandidate, {
        dryRun,
        nowIso: options.nowIso,
        assertLease: options.assertLease,
        pacer,
      })
      if (res.status === 'ok') {
        writtenDates.push(todayCandidate)
        totalWrittenRows += res.writtenRows
      } else if (res.status === 'skipped') {
        skippedDates.push(todayCandidate)
        if (todayCandidate >= R33_CUTOVER_DATE) r33EraSkippedDates.push(todayCandidate)
      } else {
        failedDates.push({ date: todayCandidate, reason: res.reason ?? 'unknown_error' })
      }
    }

    // Slots 2..4 (Wei 12/15 AQ & CR r2 F4): strict cap of `maxCatchup` (3) catch-up attempts per run
    // regardless of outcome (ok / failed / skipped). Previously-failed dates sit at the back via KV
    // so healthy matured catch-up dates always go first and never starve.
    let catchupAttempts = 0
    for (const date of catchupOrdered) {
      if (catchupAttempts >= maxCatchup) break
      catchupAttempts += 1
      processedDates.push(date)
      const res = await materializeSignalStrengthBucketsForDate(env, date, {
        dryRun,
        nowIso: options.nowIso,
        assertLease: options.assertLease,
        pacer,
      })
      if (res.status === 'ok') {
        writtenDates.push(date)
        totalWrittenRows += res.writtenRows
      } else if (res.status === 'skipped') {
        skippedDates.push(date)
        if (date >= R33_CUTOVER_DATE) r33EraSkippedDates.push(date)
      } else {
        failedDates.push({ date, reason: res.reason ?? 'unknown_error' })
      }
    }

    if (!dryRun) {
      await options.assertLease?.()
      await saveFailedDatesMap(env, runDate, previouslyFailedMap, writtenDates, skippedDates, failedDates)
    }

    const summary = `signal_strength_buckets run_date=${runDate} scheme=${SIGNAL_STRENGTH_BUCKET_SCHEME} `
      + `dry_run=${dryRun ? 1 : 0} session_source=${sessionSource} candidates=${orderedCandidates.length} `
      + `written=${writtenDates.length}(${writtenDates.join(',') || 'none'}) `
      + `rows=${totalWrittenRows} skipped=${skippedDates.length} `
      + `failed=${failedDates.length}`
      + (r33EraSkippedDates.length > 0 ? ` attention=r33_era_skipped(${r33EraSkippedDates.join(',')})` : '')
      + (sessionLookupError ? ` session_lookup_error=${sessionLookupError}` : '')
      + (failedDates.length > 0 ? ` reasons=${failedDates.map((f) => `${f.date}:${f.reason}`).join(';')}` : '')

    completed = true
    return {
      runDate,
      sessionSource,
      sessionLookupError,
      windowDates,
      candidateDates: orderedCandidates,
      processedDates,
      writtenDates,
      skippedDates,
      failedDates,
      deprioritizedFailedDates: deprioritizedFailedCatchup,
      totalWrittenRows,
      dryRun,
      summary,
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}

async function resolveBackfillCandidateDates(
  env: SignalBucketEnv,
  startDate: string,
  endDate: string,
): Promise<string[]> {
  const spanDays = Math.round((Date.parse(`${endDate}T00:00:00Z`) - Date.parse(`${startDate}T00:00:00Z`)) / 86_400_000)
  if (spanDays > 45) {
    throw new Error(`signal_strength_buckets_range_too_wide:${startDate}..${endDate}:max_45_calendar_days`)
  }
  const calendarDates: string[] = []
  for (let d = 0; d <= spanDays; d += 1) {
    const iso = addCalendarDays(startDate, d)
    if (isWeekdayIsoDate(iso)) calendarDates.push(iso)
  }
  try {
    const marketDb = databaseForDataDomain(env, 'market')
    const { results } = await marketDb.prepare(`
      SELECT session_date
        FROM market_trading_sessions
       WHERE session_date >= ?
         AND session_date <= ?
       ORDER BY session_date ASC
       LIMIT 46
    `).bind(startDate, endDate).all<{ session_date: string }>()
    const sessions = (results ?? [])
      .map((r) => String(r.session_date ?? '').trim())
      .filter((d) => ISO_DATE_RE.test(d))
    if (sessions.length > 0) {
      const merged = new Set(sessions)
      if (isWeekdayIsoDate(endDate)) merged.add(endDate)
      return [...merged].sort()
    }
  } catch {
    // Fallback to weekday list in [startDate, endDate] (still bounded <= 35 dates for IN seek).
  }
  return calendarDates.length > 0 ? calendarDates : [startDate]
}

/**
 * Bounded admin trigger backfill (SPEC §1.4 & §4):
 * - Explicit `[startDate, endDate]` range, max 10 ensemble prediction dates per request.
 * - Uses indexed `prediction_date IN (...)` seek on `idx_pred_date_model_stock` (0 SCAN, 0 TEMP B-TREE).
 * - Supports `dryRun: true` (0 writes, returns per-date counts for operator inspection).
 */
export async function backfillSignalStrengthBuckets(
  env: SignalBucketEnv,
  options: {
    startDate: string
    endDate: string
    dryRun?: boolean
    nowIso?: string
    pagePauseMs?: number
    assertLease?: () => Promise<void>
    pacing?: SignalStrengthBucketsPacingOptions
    pacer?: LearningReadPacer
  },
): Promise<{
  startDate: string
  endDate: string
  dryRun: boolean
  dates: string[]
  results: SignalStrengthBucketDayResult[]
  totalWrittenRows: number
  summary: string
}> {
  const { startDate, endDate } = options
  if (!ISO_DATE_RE.test(startDate) || !ISO_DATE_RE.test(endDate) || startDate > endDate) {
    throw new Error(`signal_strength_buckets_invalid_range:${startDate}..${endDate}`)
  }
  const dryRun = Boolean(options.dryRun)
  const learningDb = databaseForDataDomain(env, 'learning')
  const ownsPacer = !options.pacer
  const pacer = options.pacer ?? createLearningReadPacer({
    ...options.pacing,
    stage: 'signal_strength_buckets',
    pagePauseMs: options.pagePauseMs,
    assertLease: options.assertLease,
  })
  let completed = false
  try {
    const probeDates = await resolveBackfillCandidateDates(env, startDate, endDate)
    const { results: dateRows } = await pacer.runPage(() => learningDb
      .prepare(buildBackfillDateDiscoverySql(probeDates.length))
      .bind(...probeDates)
      .all<{ prediction_date: string }>())

    const dates = (dateRows ?? [])
      .map((r) => String(r.prediction_date ?? '').trim())
      .filter((d) => ISO_DATE_RE.test(d))
      .sort()

    if (dates.length > SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES) {
      throw new Error(
        `signal_strength_buckets_max_dates_exceeded:found_gt_${SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES}:split_range_into_batches`,
      )
    }

    const results: SignalStrengthBucketDayResult[] = []
    let totalWrittenRows = 0
    for (const date of dates) {
      const res = await materializeSignalStrengthBucketsForDate(env, date, {
        dryRun,
        nowIso: options.nowIso,
        assertLease: options.assertLease,
        pacer,
      })
      results.push(res)
      totalWrittenRows += res.writtenRows
    }

    const okCount = results.filter((r) => r.status === 'ok').length
    const skipCount = results.filter((r) => r.status === 'skipped').length
    const r33SkippedDates = results
      .filter((r) => r.status === 'skipped' && r.predictionDate >= R33_CUTOVER_DATE)
      .map((r) => r.predictionDate)
    const failResults = results.filter((r) => r.status === 'failed')
    const dayStats = results
      .filter((r) => r.status === 'ok')
      .map((r) => `${r.predictionDate}:${r.dayRows}/${r.maturedRows}`)
      .join(',')

    const summary = `signal_strength_buckets_backfill range=${startDate}..${endDate} dry_run=${dryRun ? 1 : 0} `
      + `dates=${dates.length} ok=${okCount} written_rows=${totalWrittenRows} skipped=${skipCount} failed=${failResults.length}`
      + (r33SkippedDates.length > 0 ? ` attention=r33_era_skipped(${r33SkippedDates.join(',')})` : '')
      + (dayStats ? ` days=${dayStats}` : '')
      + (failResults.length > 0 ? ` reasons=${failResults.map((f) => `${f.predictionDate}:${f.reason}`).join(';')}` : '')

    completed = true
    return {
      startDate,
      endDate,
      dryRun,
      dates,
      results,
      totalWrittenRows,
      summary,
    }
  } finally {
    if (ownsPacer) pacer.finish(completed ? 'ok' : 'error')
  }
}


// ── Card #954 (P1 learning Batch 3): PG-native SQL (additive; D1 unchanged) ──
// Sole writer to `learning.signal_strength_bucket_daily_v1` (single-row PK upsert
// on `(prediction_date, bucket_scheme, bucket)`).

export const READ_ENSEMBLE_PREDICTIONS_FOR_DATE_PG_SQL = `
SELECT stock_id, forecast_data, actual_return_pct, verification_label_schema_version
  FROM learning.predictions
 WHERE prediction_date = $1
   AND model_name = 'ensemble'
`.trim()

export const UPSERT_SIGNAL_STRENGTH_BUCKET_DAILY_PG_SQL = `
INSERT INTO learning.signal_strength_bucket_daily_v1 (
  prediction_date, bucket_scheme, bucket,
  n_rows, n_matured,
  sum_ehat_over_cost,
  sum_net_return, sum_net_return_sq,
  sum_excess_return, sum_excess_return_sq,
  day_rows, round_trip_cost, label_schema_version, computed_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT (prediction_date, bucket_scheme, bucket) DO UPDATE SET
  n_rows = EXCLUDED.n_rows,
  n_matured = EXCLUDED.n_matured,
  sum_ehat_over_cost = EXCLUDED.sum_ehat_over_cost,
  sum_net_return = EXCLUDED.sum_net_return,
  sum_net_return_sq = EXCLUDED.sum_net_return_sq,
  sum_excess_return = EXCLUDED.sum_excess_return,
  sum_excess_return_sq = EXCLUDED.sum_excess_return_sq,
  day_rows = EXCLUDED.day_rows,
  round_trip_cost = EXCLUDED.round_trip_cost,
  label_schema_version = EXCLUDED.label_schema_version,
  computed_at = EXCLUDED.computed_at
`.trim()

export function buildStoredSummaryForDatesPgSql(dateCount: number): string {
  const count = Math.max(1, Math.floor(dateCount))
  const placeholders = Array.from({ length: count }, (_, i) => `$${i + 2}`).join(', ')
  return `
SELECT prediction_date,
       COUNT(*) AS bucket_rows,
       COALESCE(SUM(n_matured), 0)::bigint AS stored_matured_rows,
       MAX(day_rows) AS day_rows
  FROM learning.signal_strength_bucket_daily_v1
 WHERE bucket_scheme = $1
   AND prediction_date IN (${placeholders})
 GROUP BY prediction_date
`.trim()
}

export function buildPredSummaryForDatesPgSql(dateCount: number): string {
  const count = Math.max(1, Math.floor(dateCount))
  const placeholders = Array.from({ length: count }, (_, i) => `$${i + 2}`).join(', ')
  return `
SELECT prediction_date,
       COUNT(*) AS total_rows,
       SUM(CASE
         WHEN actual_return_pct IS NOT NULL
          AND verification_label_known_date IS NOT NULL
          AND verification_label_known_date <= $1
         THEN 1 ELSE 0
       END) AS known_matured_rows
  FROM learning.predictions
 WHERE prediction_date IN (${placeholders})
   AND model_name = 'ensemble'
 GROUP BY prediction_date
`.trim()
}

export function buildBackfillDateDiscoveryPgSql(dateCount: number): string {
  const count = Math.max(1, Math.floor(dateCount))
  const placeholders = Array.from({ length: count }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT prediction_date
  FROM learning.predictions
 WHERE prediction_date IN (${placeholders})
   AND model_name = 'ensemble'
 GROUP BY prediction_date
`.trim()
}

export const RESOLVE_LOOKBACK_SESSION_DATES_PG_SQL = `
SELECT session_date
  FROM market.market_trading_sessions
 WHERE session_date < $1
 ORDER BY session_date DESC
 LIMIT $2
`.trim()

export const RESOLVE_BACKFILL_CANDIDATE_DATES_PG_SQL = `
SELECT session_date
  FROM market.market_trading_sessions
 WHERE session_date >= $1
   AND session_date <= $2
 ORDER BY session_date ASC
 LIMIT 46
`.trim()
