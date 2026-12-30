/**
 * Trading-night D1 storage capacity runway and evening-chain drain annotation (Card #623 / A-4).
 *
 * Kept outside the native Paper bundle (storageCapacityTelemetry.ts and artifactLifecycle.ts are
 * native identity inputs, like notify.ts in operatorAlert.ts), so storage-health-check,
 * storage-capacity-report, and evening-chain can switch runway alerting to trading nights without
 * forcing a native re-pin.
 *
 * Trading-day determination reuses the existing TWSE holiday calendar (`isTwHoliday` in
 * schedulerPolicy.ts). Storage admission thresholds (65/75/90%, D1_MAX_BYTES) and the 2026-10-04
 * trading-path exemption are untouched: this module never blocks evening-chain or FinLab dispatch.
 */
import type { Bindings } from '../types'
import type { StorageHealthResult } from './artifactLifecycle'
import { databaseForDataDomain, shadowDatabaseForDataDomain, type DataDomain } from './dataDomainRegistry'
import { sendOperatorAlertOnce } from './operatorAlert'
import { isTwHoliday } from './schedulerPolicy'
import {
  loadStorageCapacityBackfillBaselines,
  type StorageCapacityHistoryPoint,
  type StorageCapacityRow,
  type StorageCapacityRunway,
} from './storageCapacityTelemetry'

const D1_MAX_BYTES = 10_000_000_000
const DRAIN_UTILIZATION_PCT = 75
const CRITICAL_RATIO = 0.9

/** Runway alert threshold in TW trading nights (to the 90% critical line; alerts strictly below). */
export const STORAGE_CAPACITY_RUNWAY_ALERT_TRADING_NIGHTS = 30
/** Minimum elapsed trading nights required before emitting a runway forecast (5 trading nights = 1 week). */
export const DEFAULT_REQUIRED_TRADING_NIGHTS = 5

export const STORAGE_CAPACITY_HISTORY_SQL = `
  SELECT binding_name, used_bytes, observed_date
    FROM storage_capacity_daily
   WHERE observed_date >= date(?, '-45 days')
     AND date(observed_at, '+8 hours') = observed_date
   ORDER BY observed_date ASC, observed_at ASC
`

export type TradingNightCapacityRunwayEstimate = {
  status: 'ready' | 'awaiting_post_cutover_observations'
  baseline_after: string | null
  observation_count: number
  trading_night_count: number
  required_trading_nights: number
  trading_night_growth_bytes: number | null
  median_trading_night_growth_bytes: number | null
  net_trading_night_growth_bytes: number | null
  projected_trading_nights_to_critical_90pct: number | null
  projected_trading_nights_to_max: number | null
}

export type TradingNightCapacityRunwayRow = StorageCapacityRunway & {
  runway_unit: 'trading_nights'
  trading_night_count: number
  trading_night_growth_bytes: number | null
  projected_trading_nights_to_critical_90pct: number | null
  projected_trading_nights_to_max: number | null
}

function median(values: number[]): number | null {
  if (!values.length) return null
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 === 0
    ? Math.round((sorted[middle - 1] + sorted[middle]) / 2)
    : Math.round(sorted[middle])
}

/**
 * Counts TW trading nights `d` in `[startDate, endDate)`.
 *
 * storage-health-check observes D1 bytes each morning at 06:45 TW, so the change from
 * `observed_date = D` to `D + 1` captures evening writes from date `D`. Weekends and dates where
 * `isHoliday(d)` is true contribute 0 trading nights.
 */
export function countTradingNightsBetween(
  startDate: string,
  endDate: string,
  isHoliday: (date: string) => boolean = () => false,
): number {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(startDate) || !/^\d{4}-\d{2}-\d{2}$/.test(endDate)) return 0
  const startMs = Date.parse(`${startDate}T00:00:00Z`)
  const endMs = Date.parse(`${endDate}T00:00:00Z`)
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return 0
  let nights = 0
  for (let t = startMs, steps = 0; t < endMs && steps < 400; t += 86_400_000, steps += 1) {
    const day = new Date(t)
    const dow = day.getUTCDay()
    if (dow === 0 || dow === 6) continue
    const iso = day.toISOString().slice(0, 10)
    if (!isHoliday(iso)) nights += 1
  }
  return nights
}

/**
 * Loads official TWSE / KV holidays across weekdays in `[startDate, endDate)` via `isTwHoliday`.
 * Fails safe to an empty holiday set (weekday-only) when KV is absent or unreadable.
 */
export async function loadTradingHolidaySet(
  kv: Pick<KVNamespace, 'get' | 'put'> | undefined,
  startDate: string,
  endDate: string,
): Promise<Set<string>> {
  const holidays = new Set<string>()
  if (!kv || !/^\d{4}-\d{2}-\d{2}$/.test(startDate) || !/^\d{4}-\d{2}-\d{2}$/.test(endDate)) return holidays
  const startMs = Date.parse(`${startDate}T00:00:00Z`)
  const endMs = Date.parse(`${endDate}T00:00:00Z`)
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return holidays
  for (let t = startMs, steps = 0; t < endMs && steps < 400; t += 86_400_000, steps += 1) {
    const day = new Date(t)
    const dow = day.getUTCDay()
    if (dow === 0 || dow === 6) continue
    const iso = day.toISOString().slice(0, 10)
    try {
      if (await isTwHoliday(kv as KVNamespace, iso)) holidays.add(iso)
    } catch {
      // Unreadable holiday calendar degrades to weekday-only rather than dropping capacity telemetry.
    }
  }
  return holidays
}

export function buildTradingNightCapacityRunway(input: {
  currentUsedBytes: number
  maxBytes?: number
  history: readonly StorageCapacityHistoryPoint[]
  baselineAfter?: string | null
  requiredTradingNights?: number
  isHoliday?: (date: string) => boolean
}): TradingNightCapacityRunwayEstimate {
  const maxBytes = input.maxBytes ?? D1_MAX_BYTES
  const requiredTradingNights = Math.max(2, input.requiredTradingNights ?? DEFAULT_REQUIRED_TRADING_NIGHTS)
  const baselineAfter = String(input.baselineAfter ?? '').slice(0, 10) || null
  const isHoliday = input.isHoliday ?? (() => false)

  const byDate = new Map<string, number>()
  for (const point of input.history) {
    const observedDate = String(point.observed_date ?? '').slice(0, 10)
    const usedBytes = Number(point.used_bytes)
    if (!/^\d{4}-\d{2}-\d{2}$/.test(observedDate) || !Number.isFinite(usedBytes)) continue
    if (baselineAfter && observedDate <= baselineAfter) continue
    byDate.set(observedDate, usedBytes)
  }
  const points = [...byDate.entries()]
    .map(([observed_date, used_bytes]) => ({ observed_date, used_bytes }))
    .sort((a, b) => a.observed_date.localeCompare(b.observed_date))

  const totalTradingNights = points.length >= 2
    ? countTradingNightsBetween(points[0].observed_date, points[points.length - 1].observed_date, isHoliday)
    : 0

  if (points.length < 2 || totalTradingNights < requiredTradingNights) {
    return {
      status: 'awaiting_post_cutover_observations',
      baseline_after: baselineAfter,
      observation_count: points.length,
      trading_night_count: totalTradingNights,
      required_trading_nights: requiredTradingNights,
      trading_night_growth_bytes: null,
      median_trading_night_growth_bytes: null,
      net_trading_night_growth_bytes: null,
      projected_trading_nights_to_critical_90pct: null,
      projected_trading_nights_to_max: null,
    }
  }

  const perNightDeltas: number[] = []
  for (let index = 1; index < points.length; index += 1) {
    const previous = points[index - 1]
    const current = points[index]
    const elapsedNights = countTradingNightsBetween(previous.observed_date, current.observed_date, isHoliday)
    if (elapsedNights > 0) {
      perNightDeltas.push((current.used_bytes - previous.used_bytes) / elapsedNights)
    }
  }
  const medianGrowthBytes = median(perNightDeltas)
  const first = points[0]
  const last = points[points.length - 1]
  const netGrowthBytes = Math.round((last.used_bytes - first.used_bytes) / totalTradingNights)
  // Quiet nights must not hide periodic batches (including weekend jobs): never forecast below net growth.
  const growthBytes = medianGrowthBytes == null
    ? netGrowthBytes
    : Math.max(medianGrowthBytes, netGrowthBytes)

  const projected = (limitBytes: number): number | null => {
    if (input.currentUsedBytes >= limitBytes) return 0
    if (growthBytes != null && growthBytes > 0) {
      return Math.floor((limitBytes - input.currentUsedBytes) / growthBytes)
    }
    return null
  }

  return {
    status: 'ready',
    baseline_after: baselineAfter,
    observation_count: points.length,
    trading_night_count: totalTradingNights,
    required_trading_nights: requiredTradingNights,
    trading_night_growth_bytes: growthBytes,
    median_trading_night_growth_bytes: medianGrowthBytes,
    net_trading_night_growth_bytes: netGrowthBytes,
    projected_trading_nights_to_critical_90pct: projected(maxBytes * CRITICAL_RATIO),
    projected_trading_nights_to_max: projected(maxBytes),
  }
}

export async function loadTradingNightCapacityRunway(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  rows: readonly Pick<StorageCapacityRow, 'domain' | 'binding_name' | 'used_bytes' | 'max_bytes' | 'utilization_pct'>[],
  observedDate: string,
  options: { requiredTradingNights?: number } = {},
): Promise<TradingNightCapacityRunwayRow[]> {
  if (!rows.length) return []
  const [history, baselines] = await Promise.all([
    databaseForDataDomain(env, 'ops').prepare(STORAGE_CAPACITY_HISTORY_SQL)
      .bind(observedDate)
      .all<{ binding_name: string; used_bytes: number; observed_date: string }>(),
    loadStorageCapacityBackfillBaselines(env).catch(() => ({ results: [] as Array<{ domain: string; baseline_after: string }> })),
  ])
  const historyRows = history.results ?? []
  let minDate = observedDate
  for (const point of historyRows) {
    const d = String(point.observed_date ?? '').slice(0, 10)
    if (/^\d{4}-\d{2}-\d{2}$/.test(d) && d < minDate) minDate = d
  }
  const holidays = await loadTradingHolidaySet(env.KV, minDate, observedDate)
  const isHoliday = (date: string) => holidays.has(date)
  const baselineByDomain = new Map(
    (baselines.results ?? []).map((row) => [row.domain, row.baseline_after] as const),
  )
  const legacyBaseline = [...baselineByDomain.values()].sort().at(-1) ?? null

  return rows.map((row) => {
    const points = historyRows
      .filter((point) => point.binding_name === row.binding_name)
      .map((point) => ({ observed_date: point.observed_date, used_bytes: Number(point.used_bytes) }))
    points.push({ observed_date: observedDate, used_bytes: row.used_bytes })
    const estimate = buildTradingNightCapacityRunway({
      currentUsedBytes: row.used_bytes,
      maxBytes: row.max_bytes,
      history: points,
      baselineAfter: row.domain === 'legacy' ? legacyBaseline : baselineByDomain.get(row.domain) ?? null,
      requiredTradingNights: options.requiredTradingNights,
      isHoliday,
    })
    return {
      domain: row.domain,
      binding_name: row.binding_name,
      utilization_pct: row.utilization_pct,
      forecast_status: estimate.status,
      daily_growth_bytes: estimate.trading_night_growth_bytes,
      projected_days_to_critical_90pct: estimate.projected_trading_nights_to_critical_90pct,
      runway_unit: 'trading_nights',
      trading_night_count: estimate.trading_night_count,
      trading_night_growth_bytes: estimate.trading_night_growth_bytes,
      projected_trading_nights_to_critical_90pct: estimate.projected_trading_nights_to_critical_90pct,
      projected_trading_nights_to_max: estimate.projected_trading_nights_to_max,
    }
  })
}

/**
 * Replaces the calendar-day runway alert judgement on a StorageHealthResult with the trading-night
 * runway judgement (A-4). Frozen legacy rollback sources remain reported and never alerted.
 */
export async function applyTradingNightCapacityRunway(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  health: StorageHealthResult,
  observedDate: string = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10),
): Promise<StorageHealthResult> {
  if (!health.capacity_domains.length) return health
  try {
    const rows = health.capacity_domains.map((row) => ({
      domain: row.domain as DataDomain | 'legacy',
      binding_name: row.binding_name,
      used_bytes: Math.round((row.utilization_pct / 100) * D1_MAX_BYTES),
      max_bytes: D1_MAX_BYTES,
      utilization_pct: row.utilization_pct,
    }))
    const tradingRunway = await loadTradingNightCapacityRunway(env, rows, observedDate)
    const legacyFrozen = health.legacy_capacity_role === 'frozen_rollback_source'
    const judgedDomain = (domain: string) => !(domain === 'legacy' && legacyFrozen)
    const alertDomains = tradingRunway
      .filter((row) => judgedDomain(row.domain)
        && row.projected_trading_nights_to_critical_90pct != null
        && row.projected_trading_nights_to_critical_90pct < STORAGE_CAPACITY_RUNWAY_ALERT_TRADING_NIGHTS)
      .map((row) => row.domain)
    return {
      ...health,
      capacity_runway: tradingRunway,
      capacity_runway_alert_days: STORAGE_CAPACITY_RUNWAY_ALERT_TRADING_NIGHTS,
      capacity_runway_alert_domains: alertDomains,
      capacity_runway_error: null,
    }
  } catch (error) {
    return {
      ...health,
      capacity_runway_error: error instanceof Error ? error.message : String(error),
    }
  }
}

export type MarketDrainRunwaySnapshot = {
  inDrain: boolean
  utilizationPct: number | null
  tradingNightsTo90Pct: number | null
  note: string
}

/**
 * Inspects MARKET_DB utilization via `SELECT 1` metadata (`size_after`, 0 rows read).
 * Only when MARKET_DB is in drain/critical (>= 75%) does it load trading-night runway from ops
 * `storage_capacity_daily`, emit a summary note for evening-chain, and push an operator alert if
 * remaining trading nights < 30. Never throws and never blocks FinLab / evening-chain dispatch.
 */
export async function inspectEveningMarketDrainRunway(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  observedDate: string,
  options: { requiredTradingNights?: number } = {},
): Promise<MarketDrainRunwaySnapshot> {
  try {
    const marketDb = databaseForDataDomain(env, 'market')
    if (!marketDb || typeof (marketDb as { prepare?: unknown }).prepare !== 'function') {
      return { inDrain: false, utilizationPct: null, tradingNightsTo90Pct: null, note: '' }
    }
    const probe = await marketDb.prepare('SELECT 1 AS storage_capacity_probe').all()
    const usedBytes = Number(probe?.meta?.size_after)
    if (!Number.isFinite(usedBytes) || usedBytes < 0) {
      return { inDrain: false, utilizationPct: null, tradingNightsTo90Pct: null, note: '' }
    }
    const utilizationPct = Number(((usedBytes / D1_MAX_BYTES) * 100).toFixed(4))
    if (utilizationPct < DRAIN_UTILIZATION_PCT) {
      return { inDrain: false, utilizationPct, tradingNightsTo90Pct: null, note: '' }
    }
    const marketShadowDb = shadowDatabaseForDataDomain(env, 'market')
    const bindingName = marketShadowDb && marketDb === marketShadowDb ? 'MARKET_DB' : 'DB'
    let nights: number | null = null
    try {
      const runway = await loadTradingNightCapacityRunway(env, [{
        domain: 'market',
        binding_name: bindingName,
        used_bytes: usedBytes,
        max_bytes: D1_MAX_BYTES,
        utilization_pct: utilizationPct,
      }], observedDate, options)
      nights = runway[0]?.projected_trading_nights_to_critical_90pct ?? null
    } catch {
      nights = null
    }
    const note = `; market_storage_drain=${utilizationPct.toFixed(2)}% market_runway_trading_nights_to_90pct=${nights ?? 'unknown'}`
    if (nights != null && nights < STORAGE_CAPACITY_RUNWAY_ALERT_TRADING_NIGHTS) {
      await sendOperatorAlertOnce(
        env,
        `market-capacity-runway:${observedDate}`,
        'evening-chain',
        `MARKET_DB capacity ${utilizationPct.toFixed(2)}% (drain), runway=${nights} trading nights to 90%`,
      )
    }
    return { inDrain: true, utilizationPct, tradingNightsTo90Pct: nights, note }
  } catch {
    return { inDrain: false, utilizationPct: null, tradingNightsTo90Pct: null, note: '' }
  }
}

export async function formatEveningMarketDrainRunwayNote(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  observedDate: string,
): Promise<string> {
  return (await inspectEveningMarketDrainRunway(env, observedDate)).note
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants (D1 runtime untouched).
// Tie-breaker matches SQLite PK index sqlite_autoindex_storage_capacity_daily_1 (observed_date, domain, binding_name)
// fed into temp B-tree for observed_at ASC -> deterministic (observed_date ASC NULLS FIRST,
// observed_at ASC NULLS FIRST, domain ASC, binding_name ASC).
export const STORAGE_CAPACITY_TRADING_RUNWAY_PG_SQL = {
  readStorageCapacityHistory: {
    statementKey: 'ops:read:884e4fb029322c51',
    pgSql: `SELECT binding_name, used_bytes, observed_date
  FROM ops.storage_capacity_daily
 WHERE observed_date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($1, '-45 days'))
   AND sv_compat.sqlite_date(sv_compat.sqlite_datetime(observed_at, '+8 hours')) = observed_date
 ORDER BY observed_date ASC NULLS FIRST, observed_at ASC NULLS FIRST, domain ASC, binding_name ASC`,
  },
} as const
