import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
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

export const SIGNAL_STRENGTH_BUCKETS_MAX_DATES_PER_RUN = 2
export const SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS = 15
export const SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES = 10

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

export interface SignalStrengthBucketsRefreshResult {
  runDate: string
  candidateDates: string[]
  processedDates: string[]
  writtenDates: string[]
  skippedDates: string[]
  failedDates: Array<{ date: string; reason: string }>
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

    const buyRule = typeof parsed.signal_policy?.buy_rule === 'string'
      ? parsed.signal_policy.buy_rule.trim()
      : ''
    if (buyRule !== EXPECTED_R33_BUY_RULE) {
      // Non-R33 row (e.g. legacy conformal_lower_bound_gt_zero) -> excluded per SPEC §1.2 & §2.
      continue
    }

    const cost = finiteOrNull(parsed.signal_policy?.round_trip_cost)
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
      reason: 'no_r33_rows',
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
  options: { dryRun?: boolean; nowIso?: string } = {},
): Promise<SignalStrengthBucketDayResult> {
  const dryRun = Boolean(options.dryRun)
  const learningDb = databaseForDataDomain(env, 'learning')
  const { results } = await learningDb
    .prepare(READ_ENSEMBLE_PREDICTIONS_FOR_DATE_SQL)
    .bind(predictionDate)
    .all<PredictionBucketInputRow>()
  const rows = (results ?? []).map((row) => ({ ...row }))
  if (rows.length === 0) {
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
    return aggregated
  }
  if (dryRun) {
    return aggregated
  }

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
  await learningDb.batch(stmts)
  return {
    ...aggregated,
    writtenRows: aggregated.rows.length,
  }
}

async function resolveLookbackWindowStart(
  env: SignalBucketEnv,
  runDate: string,
  lookbackSessions: number,
): Promise<string> {
  try {
    const marketDb = databaseForDataDomain(env, 'market')
    const { results } = await marketDb.prepare(`
      SELECT session_date
        FROM market_trading_sessions
       WHERE session_date <= ?
         AND is_trading_day = 1
       ORDER BY session_date DESC
       LIMIT ?
    `).bind(runDate, lookbackSessions).all<{ session_date: string }>()
    const dates = (results ?? [])
      .map((r) => String(r.session_date ?? '').trim())
      .filter((d) => ISO_DATE_RE.test(d))
    if (dates.length > 0) {
      return dates[dates.length - 1]
    }
  } catch {
    // Fallback below when market_trading_sessions is unavailable in minimal fixtures.
  }
  // 15 trading sessions fits comfortably inside ~23 calendar days (allowing holidays).
  return addCalendarDays(runDate, -Math.max(lookbackSessions * 2, 23))
}

/**
 * Post-verify daily refresh (SPEC §1.2 & §1.3):
 * - Scans at most `lookbackSessions` (<= 15) trading sessions up to `runDate` via indexed seek on
 *   `idx_pred_date_model_stock` and PK seek on `signal_strength_bucket_daily_v1`.
 * - Picks dates where either (a) `verification_label_known_date <= runDate` has matured rows whose
 *   count does not yet match stored `SUM(n_matured)`, or (b) the date has < 7 stored bucket rows
 *   (so today's unmatured counts are recorded for Panel A).
 * - Processes at most `maxDates` (<= 2) dates per run.
 */
export async function runSignalStrengthBucketsRefresh(
  env: SignalBucketEnv,
  runDate: string,
  options: { maxDates?: number; lookbackSessions?: number; dryRun?: boolean; nowIso?: string } = {},
): Promise<SignalStrengthBucketsRefreshResult> {
  if (!ISO_DATE_RE.test(runDate)) {
    throw new Error(`signal_strength_buckets_invalid_run_date:${runDate}`)
  }
  const maxDates = Math.max(1, Math.min(options.maxDates ?? SIGNAL_STRENGTH_BUCKETS_MAX_DATES_PER_RUN, SIGNAL_STRENGTH_BUCKETS_MAX_DATES_PER_RUN))
  const lookbackSessions = Math.max(1, Math.min(options.lookbackSessions ?? SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS, SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS))
  const dryRun = Boolean(options.dryRun)
  const learningDb = databaseForDataDomain(env, 'learning')
  const windowStart = await resolveLookbackWindowStart(env, runDate, lookbackSessions)

  const predSummary = await learningDb.prepare(`
    SELECT prediction_date,
           COUNT(*) AS total_rows,
           SUM(CASE
             WHEN actual_return_pct IS NOT NULL
              AND verification_label_known_date IS NOT NULL
              AND verification_label_known_date <= ?
             THEN 1 ELSE 0
           END) AS known_matured_rows
      FROM predictions
     WHERE prediction_date >= ?
       AND prediction_date <= ?
       AND model_name = 'ensemble'
     GROUP BY prediction_date
     ORDER BY prediction_date DESC
     LIMIT ?
  `).bind(runDate, windowStart, runDate, lookbackSessions).all<{
    prediction_date: string
    total_rows: number
    known_matured_rows: number
  }>()

  const storedSummary = await learningDb.prepare(`
    SELECT prediction_date,
           COUNT(*) AS bucket_rows,
           COALESCE(SUM(n_matured), 0) AS stored_matured_rows
      FROM signal_strength_bucket_daily_v1
     WHERE bucket_scheme = ?
       AND prediction_date >= ?
       AND prediction_date <= ?
     GROUP BY prediction_date
  `).bind(SIGNAL_STRENGTH_BUCKET_SCHEME, windowStart, runDate).all<{
    prediction_date: string
    bucket_rows: number
    stored_matured_rows: number
  }>()

  const storedByDate = new Map(
    (storedSummary.results ?? []).map((row) => [
      row.prediction_date,
      { bucketRows: Number(row.bucket_rows ?? 0), storedMatured: Number(row.stored_matured_rows ?? 0) },
    ]),
  )

  const maturedCatchup: string[] = []
  const missingTodayOrRecent: string[] = []
  for (const row of predSummary.results ?? []) {
    const date = String(row.prediction_date ?? '').trim()
    if (!ISO_DATE_RE.test(date)) continue
    const knownMatured = Number(row.known_matured_rows ?? 0)
    const stored = storedByDate.get(date)
    const needsMaturedRefresh = knownMatured > 0 && (!stored || stored.bucketRows < SIGNAL_STRENGTH_BUCKETS.length || stored.storedMatured !== knownMatured)
    const needsInitialCounts = !stored || stored.bucketRows < SIGNAL_STRENGTH_BUCKETS.length
    if (needsMaturedRefresh) {
      maturedCatchup.push(date)
    } else if (needsInitialCounts) {
      missingTodayOrRecent.push(date)
    }
  }

  // Prioritize newly matured dates (oldest first) + newest unwritten date (e.g. runDate) within maxDates=2.
  maturedCatchup.sort()
  missingTodayOrRecent.sort((a, b) => b.localeCompare(a))
  const orderedCandidates: string[] = []
  if (missingTodayOrRecent.length > 0 && maturedCatchup.length > 0 && maxDates >= 2) {
    orderedCandidates.push(maturedCatchup[0], missingTodayOrRecent[0])
    orderedCandidates.push(...maturedCatchup.slice(1), ...missingTodayOrRecent.slice(1))
  } else {
    orderedCandidates.push(...maturedCatchup, ...missingTodayOrRecent)
  }

  const processedDates: string[] = []
  const writtenDates: string[] = []
  const skippedDates: string[] = []
  const failedDates: Array<{ date: string; reason: string }> = []
  let totalWrittenRows = 0

  for (const date of orderedCandidates) {
    if (writtenDates.length + failedDates.length >= maxDates) break
    processedDates.push(date)
    const res = await materializeSignalStrengthBucketsForDate(env, date, { dryRun, nowIso: options.nowIso })
    if (res.status === 'ok') {
      writtenDates.push(date)
      totalWrittenRows += res.writtenRows
    } else if (res.status === 'skipped') {
      skippedDates.push(date)
    } else {
      failedDates.push({ date, reason: res.reason ?? 'unknown_error' })
    }
  }

  const summary = `signal_strength_buckets run_date=${runDate} scheme=${SIGNAL_STRENGTH_BUCKET_SCHEME} `
    + `dry_run=${dryRun ? 1 : 0} candidates=${orderedCandidates.length} `
    + `written=${writtenDates.length}(${writtenDates.join(',') || 'none'}) `
    + `rows=${totalWrittenRows} skipped=${skippedDates.length} `
    + `failed=${failedDates.length}`
    + (failedDates.length > 0 ? ` reasons=${failedDates.map((f) => `${f.date}:${f.reason}`).join(';')}` : '')

  return {
    runDate,
    candidateDates: orderedCandidates,
    processedDates,
    writtenDates,
    skippedDates,
    failedDates,
    totalWrittenRows,
    dryRun,
    summary,
  }
}

/**
 * Bounded admin trigger backfill (SPEC §1.4 & §4):
 * - Explicit `[startDate, endDate]` range, max 10 ensemble prediction dates per request.
 * - Supports `dryRun: true` (0 writes, returns per-date counts for operator inspection).
 */
export async function backfillSignalStrengthBuckets(
  env: SignalBucketEnv,
  options: { startDate: string; endDate: string; dryRun?: boolean; nowIso?: string },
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
  const { results: dateRows } = await learningDb.prepare(`
    SELECT DISTINCT prediction_date
      FROM predictions
     WHERE prediction_date >= ?
       AND prediction_date <= ?
       AND model_name = 'ensemble'
     ORDER BY prediction_date ASC
     LIMIT ?
  `).bind(startDate, endDate, SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES + 1).all<{ prediction_date: string }>()

  const dates = (dateRows ?? [])
    .map((r) => String(r.prediction_date ?? '').trim())
    .filter((d) => ISO_DATE_RE.test(d))

  if (dates.length > SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES) {
    throw new Error(
      `signal_strength_buckets_max_dates_exceeded:found_gt_${SIGNAL_STRENGTH_BUCKETS_ADMIN_MAX_DATES}:split_range_into_batches`,
    )
  }

  const results: SignalStrengthBucketDayResult[] = []
  let totalWrittenRows = 0
  for (const date of dates) {
    const res = await materializeSignalStrengthBucketsForDate(env, date, { dryRun, nowIso: options.nowIso })
    results.push(res)
    totalWrittenRows += res.writtenRows
  }

  const okCount = results.filter((r) => r.status === 'ok').length
  const skipCount = results.filter((r) => r.status === 'skipped').length
  const failResults = results.filter((r) => r.status === 'failed')
  const dayStats = results
    .filter((r) => r.status === 'ok')
    .map((r) => `${r.predictionDate}:${r.dayRows}/${r.maturedRows}`)
    .join(',')

  const summary = `signal_strength_buckets_backfill range=${startDate}..${endDate} dry_run=${dryRun ? 1 : 0} `
    + `dates=${dates.length} ok=${okCount} written_rows=${totalWrittenRows} skipped=${skipCount} failed=${failResults.length}`
    + (dayStats ? ` days=${dayStats}` : '')
    + (failResults.length > 0 ? ` reasons=${failResults.map((f) => `${f.predictionDate}:${f.reason}`).join(';')}` : '')

  return {
    startDate,
    endDate,
    dryRun,
    dates,
    results,
    totalWrittenRows,
    summary,
  }
}
