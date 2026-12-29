// Card #631 PR-1 (M-1, Wei 12/04 + Claude C-5): D1 30-trading-night steady-state acceptance monitor.
// IMPORTANT: Never import this file from any native identity input (e.g., storageCapacityTelemetry.ts).

export const STEADY_STATE_LIVE_BINDINGS = [
  'LEARNING_DB',
  'MARKET_DB',
  'OPS_DB',
  'CORE_DB',
  'PAPER_DB',
] as const

export type SteadyStateBindingName = typeof STEADY_STATE_LIVE_BINDINGS[number]

export const STEADY_STATE_REQUIRED_NIGHTS = 30
/** Average <= 0.8 MB/night over 30 counted trading nights (MB = 10^6 bytes). */
export const STEADY_STATE_MAX_SUM_30_BYTES = 24_000_000
export const STEADY_STATE_MAX_UTIL_PCT = 60
/** Alert threshold for any single unexempted trading night spike (10 MB). */
export const STEADY_STATE_NIGHTLY_SPIKE_ALERT_BYTES = 10_000_000
export const STEADY_STATE_PASS_STATUS_KV_KEY = 'storage:steady_state:pass_status:v1'

export const STEADY_STATE_SESSIONS_SQL = `SELECT session_date
  FROM market_trading_sessions
 WHERE session_date >= ?
   AND session_date <= ?`

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared table: market.market_trading_sessions (read-only).
export const STEADY_STATE_SESSIONS_PG_SQL = `SELECT session_date
  FROM market.market_trading_sessions
 WHERE session_date >= $1
   AND session_date <= $2`

export type StorageSteadyStateExemption = {
  readonly night_date: string
  readonly binding_name: string
  readonly reason: string
  readonly approved_ref: string
}

/**
 * Claude C-5: repo constant list of Wei-approved one-off write/delete nights (pilots, backlogs,
 * backfills). M1-c appends an entry alongside each Wei go so the night is excluded from
 * nights_counted without resetting the 30-night streak.
 */
export const STORAGE_STEADY_STATE_EXEMPTIONS: readonly StorageSteadyStateExemption[] = [
  {
    night_date: '2026-12-14',
    binding_name: 'LEARNING_DB',
    reason: 'wei_approved_one_time_backlog',
    approved_ref: 'board#631/board#815 (L-3a strategy_decision_log one-time backlog deletion)',
  },
  {
    night_date: '2026-12-15',
    binding_name: 'LEARNING_DB',
    reason: 'wei_approved_one_time_backlog',
    approved_ref: 'board#631/board#815 (L-3a strategy_decision_log one-time backlog deletion)',
  },
  {
    night_date: '2026-12-16',
    binding_name: 'LEARNING_DB',
    reason: 'wei_approved_one_time_backlog',
    approved_ref: 'board#631/board#815 (L-3a strategy_decision_log one-time backlog deletion)',
  },
]

export type StorageCapacityHistoryObservation = {
  binding_name: string
  observed_date: string
  observed_at?: string | null
  used_bytes: number
  max_bytes: number
}

export type StorageSteadyStateRow = {
  binding_name: string
  nights_counted: number
  sum_30_bytes: number | null
  avg_bytes: number | null
  nights_positive: number
  max_util_pct: number | null
  first_night: string | null
  last_night: string | null
  exempt_nights: string[]
  latest_night_delta_bytes: number | null
  pass: boolean
  reason:
    | 'ok'
    | 'missing_observation'
    | 'insufficient_nights'
    | 'utilization_above_60pct'
    | 'sum_30_bytes_above_24mb'
}

export type StorageSteadyStateAlert = {
  binding_name: string
  kind: 'pass_to_fail' | 'nightly_spike_gt_10mb'
  night_date: string | null
  delta_bytes: number | null
  reason: string
}

export function evaluateStorageSteadyState(input: {
  history: readonly StorageCapacityHistoryObservation[]
  sessions: readonly string[]
  observedDate: string
  exemptions?: readonly StorageSteadyStateExemption[]
  bindings?: readonly string[]
}): StorageSteadyStateRow[] {
  const bindings = input.bindings ?? STEADY_STATE_LIVE_BINDINGS
  const exemptions = input.exemptions ?? STORAGE_STEADY_STATE_EXEMPTIONS
  const exemptByBinding = new Map<string, Set<string>>()
  for (const ex of exemptions) {
    let set = exemptByBinding.get(ex.binding_name)
    if (!set) {
      set = new Set<string>()
      exemptByBinding.set(ex.binding_name, set)
    }
    set.add(ex.night_date)
  }

  // Only completed trading nights strictly before observedDate (weekends/holidays excluded per C-5).
  const completedSessions = [...new Set(input.sessions)]
    .filter((d) => /^\d{4}-\d{2}-\d{2}$/.test(d) && d < input.observedDate)
    .sort()

  // Group 06:55 readings by binding -> observed_date (keep latest observed_at on same day).
  const byBinding = new Map<string, Map<string, { used_bytes: number; max_bytes: number; observed_at: string }>>()
  for (const row of input.history) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(row.observed_date)) continue
    const used = Number(row.used_bytes)
    const max = Number(row.max_bytes)
    if (!Number.isFinite(used) || !Number.isFinite(max) || used < 0 || max <= 0) continue
    let dateMap = byBinding.get(row.binding_name)
    if (!dateMap) {
      dateMap = new Map()
      byBinding.set(row.binding_name, dateMap)
    }
    const obsAt = String(row.observed_at ?? '')
    const prev = dateMap.get(row.observed_date)
    if (!prev || obsAt >= prev.observed_at) {
      dateMap.set(row.observed_date, { used_bytes: used, max_bytes: max, observed_at: obsAt })
    }
  }

  return bindings.map((bindingName): StorageSteadyStateRow => {
    const dateMap = byBinding.get(bindingName) ?? new Map<string, { used_bytes: number; max_bytes: number; observed_at: string }>()
    const obsDates = [...dateMap.keys()].sort()
    const exemptSet = exemptByBinding.get(bindingName) ?? new Set<string>()

    const nonExemptNights: string[] = []
    const exemptNights: string[] = []
    for (const sessionDate of completedSessions) {
      if (exemptSet.has(sessionDate)) {
        exemptNights.push(sessionDate)
      } else {
        nonExemptNights.push(sessionDate)
      }
    }

    const windowNights = nonExemptNights.slice(-STEADY_STATE_REQUIRED_NIGHTS)
    let missingObservation = false
    let sumBytes = 0
    let nightsPositive = 0
    let maxUtilPct = 0
    let counted = 0
    let latestDelta: number | null = null

    for (const nightDate of windowNights) {
      const start = dateMap.get(nightDate)
      const nextObservedDate = obsDates.find((d) => d > nightDate)
      const end = nextObservedDate ? dateMap.get(nextObservedDate) : undefined
      if (!start || !end) {
        missingObservation = true
        continue
      }
      const delta = end.used_bytes - start.used_bytes
      const utilPct = (end.used_bytes / end.max_bytes) * 100
      sumBytes += delta
      if (delta > 0) nightsPositive += 1
      if (utilPct > maxUtilPct) maxUtilPct = utilPct
      counted += 1
      latestDelta = delta
    }

    const firstNight = windowNights[0] ?? null
    const lastNight = windowNights[windowNights.length - 1] ?? null
    const relevantExempt = firstNight
      ? exemptNights.filter((d) => d >= firstNight && (!lastNight || d <= lastNight))
      : exemptNights
    const roundedMaxUtil = counted > 0 ? Math.round(maxUtilPct * 100) / 100 : null
    const avgBytes = counted > 0 ? Math.round(sumBytes / counted) : null

    let reason: StorageSteadyStateRow['reason'] = 'ok'
    if (missingObservation) {
      reason = 'missing_observation'
    } else if (counted < STEADY_STATE_REQUIRED_NIGHTS) {
      reason = 'insufficient_nights'
    } else if (maxUtilPct > STEADY_STATE_MAX_UTIL_PCT) {
      reason = 'utilization_above_60pct'
    } else if (sumBytes > STEADY_STATE_MAX_SUM_30_BYTES) {
      reason = 'sum_30_bytes_above_24mb'
    }

    return {
      binding_name: bindingName,
      nights_counted: counted,
      sum_30_bytes: counted > 0 ? sumBytes : null,
      avg_bytes: avgBytes,
      nights_positive: nightsPositive,
      max_util_pct: roundedMaxUtil,
      first_night: firstNight,
      last_night: lastNight,
      exempt_nights: relevantExempt,
      latest_night_delta_bytes: latestDelta,
      pass: reason === 'ok',
      reason,
    }
  })
}

export function detectSteadyStateAlerts(
  rows: readonly StorageSteadyStateRow[],
  previousPassByBinding: Readonly<Record<string, boolean>> = {},
): StorageSteadyStateAlert[] {
  const alerts: StorageSteadyStateAlert[] = []
  for (const row of rows) {
    if (previousPassByBinding[row.binding_name] === true && !row.pass) {
      alerts.push({
        binding_name: row.binding_name,
        kind: 'pass_to_fail',
        night_date: row.last_night,
        delta_bytes: row.latest_night_delta_bytes,
        reason: row.reason,
      })
    }
    if (
      row.latest_night_delta_bytes != null
      && row.latest_night_delta_bytes > STEADY_STATE_NIGHTLY_SPIKE_ALERT_BYTES
    ) {
      alerts.push({
        binding_name: row.binding_name,
        kind: 'nightly_spike_gt_10mb',
        night_date: row.last_night,
        delta_bytes: row.latest_night_delta_bytes,
        reason: `delta_bytes=${row.latest_night_delta_bytes}>${STEADY_STATE_NIGHTLY_SPIKE_ALERT_BYTES}`,
      })
    }
  }
  return alerts
}
