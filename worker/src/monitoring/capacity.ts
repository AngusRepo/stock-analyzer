/** /v1/capacity: live size per D1 binding (SELECT 1 → meta.size_after, 0 rows read), 70-day growth
 * runway from storage_capacity_daily (primary-key range on observed_date), and M-1 30-trading-night
 * steady-state acceptance (storageSteadyState.ts). */
import { buildStorageCapacityGrowthEstimate, inspectStorageCapacityTelemetry } from '../lib/storageCapacityTelemetry'
import {
  STEADY_STATE_SESSIONS_SQL,
  evaluateStorageSteadyState,
} from '../lib/storageSteadyState'
import { addDays, memoized, monitoringDomainDb, optionalMonitoringDomainDb, twDate, type MonitoringEnv } from './env'

export const CAPACITY_HISTORY_DAYS = 70
/** Runway alert threshold owned by monitoring/capacity.ts without modifying native constants. */
export const MONITORING_CAPACITY_RUNWAY_ALERT_DAYS = 30
/** storage_capacity_daily gets one row per binding per day: read once an hour. */
export const CAPACITY_HISTORY_TTL_S = 3600
type HistoryRow = {
  binding_name: string
  used_bytes: number
  max_bytes: number
  observed_date: string
  observed_at: string
}

export const CAPACITY_HISTORY_SQL = `SELECT binding_name, used_bytes, max_bytes, observed_date, observed_at
  FROM storage_capacity_daily
 WHERE observed_date >= ?
   AND date(observed_at, '+8 hours') = observed_date`
// No ORDER BY (a temp B-tree D1 bills as a second read of every row): sorted in JS, same order as the main Worker.

export async function capacityReport(env: MonitoringEnv, nowMs: number) {
  const observedDate = twDate(nowMs)
  const historyStart = addDays(observedDate, -CAPACITY_HISTORY_DAYS)
  const [rows, history, sessions] = await Promise.all([
    inspectStorageCapacityTelemetry(env as never),
    memoized(env.MEMO, `capacity-history|${observedDate}`, CAPACITY_HISTORY_TTL_S, async () =>
      (await monitoringDomainDb(env, 'ops').prepare(CAPACITY_HISTORY_SQL).bind(historyStart).all<HistoryRow>()).results ?? []),
    memoized(env.MEMO, `capacity-sessions|${observedDate}`, CAPACITY_HISTORY_TTL_S, async () => {
      const marketDb = optionalMonitoringDomainDb(env, 'market')
      if (!marketDb) return []
      try {
        const res = await marketDb.prepare(STEADY_STATE_SESSIONS_SQL)
          .bind(historyStart, observedDate)
          .all<{ session_date: string }>()
        return (res.results ?? []).map((r) => String(r.session_date))
      } catch {
        return []
      }
    }),
  ])
  const ordered = history.sort((a, b) => a.observed_date.localeCompare(b.observed_date) || a.observed_at.localeCompare(b.observed_at))
  const combinedHistory = [
    ...ordered.map((point) => ({
      binding_name: point.binding_name,
      observed_date: point.observed_date,
      observed_at: point.observed_at,
      used_bytes: Number(point.used_bytes),
      max_bytes: Number(point.max_bytes),
    })),
    ...rows.map((row) => ({
      binding_name: row.binding_name,
      observed_date: observedDate,
      observed_at: `${observedDate}T06:55:00+08:00`,
      used_bytes: Number(row.used_bytes),
      max_bytes: Number(row.max_bytes),
    })),
  ]
  const steadyState = evaluateStorageSteadyState({
    history: combinedHistory,
    sessions,
    observedDate,
  })
  return {
    observed_date: observedDate,
    // The main Worker also drops history before each domain's backfill cutover (data_domain_backfill_cursors,
    // a GROUP BY SCAN); every cutover is older than this 70-day window, so the filter is not applied here.
    baseline_filter: 'not_applied_cutovers_precede_window',
    runway_alert_days: MONITORING_CAPACITY_RUNWAY_ALERT_DAYS,
    steady_state: steadyState,
    rows: rows.map((row) => {
      const points = ordered
        .filter((point) => point.binding_name === row.binding_name)
        .map((point) => ({ observed_date: point.observed_date, used_bytes: Number(point.used_bytes) }))
      points.push({ observed_date: observedDate, used_bytes: row.used_bytes })
      const estimate = buildStorageCapacityGrowthEstimate({ currentUsedBytes: row.used_bytes, maxBytes: row.max_bytes, history: points })
      return {
        ...row,
        forecast_status: estimate.status,
        observation_count: estimate.observation_count,
        daily_growth_bytes: estimate.daily_growth_bytes,
        projected_days_to_warning_65pct: estimate.projected_days_to_warning_65pct,
        projected_days_to_critical_90pct: estimate.projected_days_to_critical_90pct,
      }
    }),
  }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
// Uses `substr(sv_compat.sqlite_datetime(observed_at, '+8 hours'), 1, 10)` for exact SQLite
// `date(observed_at, '+8 hours')` TW-midnight parity (Card #962 exact timestamp arithmetic).
export const MONITORING_CAPACITY_PG_SQL = {
  capacityHistory: {
    statementKey: 'ops:read:0d33d9389bc5c787',
    pgSql: `SELECT binding_name, used_bytes, max_bytes, observed_date, observed_at
  FROM ops.storage_capacity_daily
 WHERE observed_date >= $1
   AND substr(sv_compat.sqlite_datetime(observed_at, '+8 hours'), 1, 10) = observed_date`,
  },
} as const
