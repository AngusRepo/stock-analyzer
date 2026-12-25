// /api/paper/gate-calibration: how the entry gate treated pending buys over a trading-date window.
//
// The previous version summed every paper_execution_events row (snapshot_audit, finlab, l5 and
// intraday_technical_decision included) into total_events, but only counted statuses named
// filled/deferred/skipped, which no entry gate writes, so the card showed total ~4,900 with
// filled = deferred = skipped = 0 (data-errors-findings.md item 2). One intraday check also
// writes 2-3 rows (intraday_technical_decision/defer, pending_buy/checked_waiting and, outside
// swing_waiting_*, a pending_buy/execution_blocked companion).
//
// Now: one outcome per pending_buy check, filled from paper_orders, and
// total = filled + deferred + blocked + skipped.
//   checked_waiting                                   -> deferred
//   checked_waiting + execution_blocked companion     -> blocked
//   quote_unavailable                                 -> blocked
//   cancelled, allocator_skip, skipped                -> skipped
// ('expired' is left out until it is decided whether an expired pending buy is a gate skip.)
// A check is its primary row (checked_waiting, quote_unavailable, cancelled, allocator_skip, skipped).
// execution_blocked is only ever written as the companion of a primary
// (paperEntryTasks recordActiveExecutionStatus): same symbol and reason, inserted right after it by
// the same sequential writer, so it marks that primary as blocked and is never counted on its own.
// Other pending_buy statuses (submitted, completed, ...) are lifecycle notes and are left out.
// submitted also gets a companion; a companion only belongs to p when no other pending_buy row of
// the same symbol sits between them, so a submitted note's companion is never paired with an
// earlier checked_waiting of the same symbol and reason.
// filled counts only gate-owned buys (source 'auto_ml', paperEntryTasks); manual
// POST /api/paper/buy orders (source defaults to 'manual') never passed the gate.

export type GateOutcome = 'deferred' | 'blocked' | 'skipped'

// The companion is looked up by rowid (the next few ids) instead of by time, so a pair that
// straddles a second or minute stays one check and two checks in the same minute stay two.
// NOT INDEXED keeps that lookup on the rowid range; otherwise the planner picks
// idx_paper_execution_events_account_created and walks every account event per check.
const COMPANION_ID_WINDOW = 5

// Display-only bucketing constants for the /bot intraday histogram (Asia/Taipei 09:00–13:30, 15-min bars).
// Not a trading decision parameter.
const INTRADAY_SCHEMA_VERSION = 'paper-gate-intraday-v1' as const
const INTRADAY_TIMEZONE = 'Asia/Taipei' as const
const INTRADAY_BUCKET_MINUTES = 15
const INTRADAY_SESSION_START_MINUTE = 9 * 60 // 09:00 (inclusive)
const INTRADAY_SESSION_END_MINUTE = 13 * 60 + 30 // 13:30 (exclusive)
const INTRADAY_BUCKET_COUNT = (INTRADAY_SESSION_END_MINUTE - INTRADAY_SESSION_START_MINUTE) / INTRADAY_BUCKET_MINUTES
const INTRADAY_SESSION_START_LABEL = '09:00'
const INTRADAY_SESSION_END_LABEL = '13:30'
const INTRADAY_TIME_BASIS = 'pending_buy: paper_execution_events.created_at; filled: paper_orders.created_at（皆換成台北時間）'

function sqlSlotExpr(minuteExpr: string): string {
  return `CASE WHEN ${minuteExpr} IS NULL THEN 'unknown'
               WHEN ${minuteExpr} < ${INTRADAY_SESSION_START_MINUTE} THEN 'before'
               WHEN ${minuteExpr} >= ${INTRADAY_SESSION_END_MINUTE} THEN 'after'
               ELSE CAST((${minuteExpr} - ${INTRADAY_SESSION_START_MINUTE}) / ${INTRADAY_BUCKET_MINUTES} AS TEXT) END`
}

// The pinned index keeps the trading-date range seek; idx_paper_execution_events_account_created
// would otherwise walk every account-1 event since the table began (prod EXPLAIN 2026-11-26).
export const PAPER_GATE_CHECKS_SQL = `
  WITH checks AS (
    SELECT CASE
             WHEN p.status IN ('cancelled', 'allocator_skip', 'skipped') THEN 'skipped'
             WHEN p.status = 'quote_unavailable' THEN 'blocked'
             WHEN EXISTS (
               SELECT 1 FROM paper_execution_events b NOT INDEXED
                WHERE b.id > p.id AND b.id <= p.id + ${COMPANION_ID_WINDOW}
                  AND b.event_type = 'pending_buy' AND b.status = 'execution_blocked'
                  AND b.symbol IS p.symbol AND b.reason IS p.reason AND b.account_id = p.account_id
                  AND NOT EXISTS (
                    SELECT 1 FROM paper_execution_events m NOT INDEXED
                     WHERE m.id > p.id AND m.id < b.id
                       AND m.event_type = 'pending_buy' AND m.symbol IS p.symbol AND m.account_id = p.account_id
                  )
             ) THEN 'blocked'
             ELSE 'deferred'
           END AS outcome,
           p.status, p.reason, p.source, p.created_at,
           CAST(strftime('%H', p.created_at, '+8 hours') AS INTEGER) * 60
             + CAST(strftime('%M', p.created_at, '+8 hours') AS INTEGER) AS tw_minute
      FROM paper_execution_events p INDEXED BY idx_paper_execution_events_date
     WHERE p.trade_date >= ? AND p.trade_date <= ?
       AND p.event_type = 'pending_buy'
       AND p.status IN ('checked_waiting', 'quote_unavailable', 'cancelled', 'allocator_skip', 'skipped')
       AND p.account_id = ?
  )
  SELECT outcome, status, reason, source,
         ${sqlSlotExpr('tw_minute')} AS slot,
         COUNT(*) AS count, MAX(created_at) AS last_seen
    FROM checks
   GROUP BY outcome, status, reason, source, slot
   ORDER BY count DESC, last_seen DESC`

// created_at mixes 'YYYY-MM-DD HH:MM:SS' and ISO 'YYYY-MM-DDTHH:MM:SSZ' (UTC). The plain string
// range (whole UTC days) keeps the (account_id, side, created_at) seek; datetime() applies the
// exact UTC bounds of the Taiwan trading-date window.
export const PAPER_GATE_FILLED_SQL = `
  SELECT ${sqlSlotExpr("(CAST(strftime('%H', created_at, '+8 hours') AS INTEGER) * 60 + CAST(strftime('%M', created_at, '+8 hours') AS INTEGER))")} AS slot,
         COUNT(*) AS filled
    FROM paper_orders
   WHERE account_id = ? AND side = 'buy'
     AND created_at >= ? AND created_at < ?
     AND source = 'auto_ml'
     AND datetime(created_at) >= ? AND datetime(created_at) < ?
   GROUP BY slot`

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow).
export const PAPER_GATE_CHECKS_PG_SQL = `
  WITH checks AS (
    SELECT CASE
             WHEN p.status IN ('cancelled', 'allocator_skip', 'skipped') THEN 'skipped'
             WHEN p.status = 'quote_unavailable' THEN 'blocked'
             WHEN EXISTS (
               SELECT 1 FROM paper.paper_execution_events b
                WHERE b.id > p.id AND b.id <= p.id + 5
                  AND b.event_type = 'pending_buy' AND b.status = 'execution_blocked'
                  AND b.symbol IS NOT DISTINCT FROM p.symbol
                  AND b.reason IS NOT DISTINCT FROM p.reason
                  AND b.account_id = p.account_id
                  AND NOT EXISTS (
                    SELECT 1 FROM paper.paper_execution_events m
                     WHERE m.id > p.id AND m.id < b.id
                       AND m.event_type = 'pending_buy'
                       AND m.symbol IS NOT DISTINCT FROM p.symbol
                       AND m.account_id = p.account_id
                  )
             ) THEN 'blocked'
             ELSE 'deferred'
           END AS outcome,
           p.status, p.reason, p.source, p.created_at,
           CAST(substr(sv_compat.sqlite_datetime(p.created_at, '+8 hours'), 12, 2) AS INTEGER) * 60
             + CAST(substr(sv_compat.sqlite_datetime(p.created_at, '+8 hours'), 15, 2) AS INTEGER) AS tw_minute
      FROM paper.paper_execution_events p
     WHERE p.trade_date >= $1 AND p.trade_date <= $2
       AND p.event_type = 'pending_buy'
       AND p.status IN ('checked_waiting', 'quote_unavailable', 'cancelled', 'allocator_skip', 'skipped')
       AND p.account_id = $3
  )
  SELECT outcome, status, reason, source,
         CASE WHEN tw_minute IS NULL THEN 'unknown'
              WHEN tw_minute < 540 THEN 'before'
              WHEN tw_minute >= 810 THEN 'after'
              ELSE CAST((tw_minute - 540) / 15 AS TEXT) END AS slot,
         COUNT(*) AS count, MAX(created_at) AS last_seen
    FROM checks
   GROUP BY outcome, status, reason, source, slot
   ORDER BY count DESC, last_seen DESC NULLS LAST`

export const PAPER_GATE_FILLED_PG_SQL = `
  WITH filled_orders AS (
    SELECT CAST(substr(sv_compat.sqlite_datetime(created_at, '+8 hours'), 12, 2) AS INTEGER) * 60
             + CAST(substr(sv_compat.sqlite_datetime(created_at, '+8 hours'), 15, 2) AS INTEGER) AS tw_minute
      FROM paper.paper_orders
     WHERE account_id = $1 AND side = 'buy'
       AND created_at >= $2 AND created_at < $3
       AND source = 'auto_ml'
       AND sv_compat.sqlite_datetime(created_at) >= $4
       AND sv_compat.sqlite_datetime(created_at) < $5
  )
  SELECT CASE WHEN tw_minute IS NULL THEN 'unknown'
              WHEN tw_minute < 540 THEN 'before'
              WHEN tw_minute >= 810 THEN 'after'
              ELSE CAST((tw_minute - 540) / 15 AS TEXT) END AS slot,
         COUNT(*) AS filled
    FROM filled_orders
   GROUP BY slot`

function shiftDate(date: string, days: number): string {
  return new Date(Date.parse(`${date}T00:00:00Z`) + days * 86_400_000).toISOString().slice(0, 10)
}

/** UTC bounds of [windowStart 00:00, windowEnd+1 00:00) Taiwan time (UTC+8). */
export function gateWindowUtcBounds(windowStart: string, windowEnd: string) {
  const startUtc = `${shiftDate(windowStart, -1)} 16:00:00`
  const endUtc = `${windowEnd} 16:00:00`
  return { coarseStart: shiftDate(windowStart, -1), coarseEnd: shiftDate(windowEnd, 1), startUtc, endUtc }
}

export type GateCalibrationRow = {
  outcome: GateOutcome
  event_type: 'pending_buy'
  status: string
  reason: string
  source: string | null
  count: number
  last_seen: string | null
}

export type GateIntradayCounts = {
  filled: number
  deferred: number
  blocked: number
  skipped: number
  total: number
}

export type GateIntradayBucket = GateIntradayCounts & {
  start: string
  end: string
}

export type PaperGateIntraday = {
  schema_version: typeof INTRADAY_SCHEMA_VERSION
  timezone: typeof INTRADAY_TIMEZONE
  bucket_minutes: number
  session_start: string
  session_end: string
  time_basis: string
  buckets: GateIntradayBucket[]
  outside_session: {
    before: GateIntradayCounts
    after: GateIntradayCounts
    unknown: GateIntradayCounts
  }
}

function emptyCounts(): GateIntradayCounts {
  return { filled: 0, deferred: 0, blocked: 0, skipped: 0, total: 0 }
}

function formatClockMinute(minuteOfDay: number): string {
  const hour = Math.floor(minuteOfDay / 60)
  const minute = minuteOfDay % 60
  return `${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')}`
}

function emptyIntraday(): PaperGateIntraday {
  const buckets: GateIntradayBucket[] = Array.from({ length: INTRADAY_BUCKET_COUNT }, (_, idx) => {
    const startMin = INTRADAY_SESSION_START_MINUTE + idx * INTRADAY_BUCKET_MINUTES
    return {
      start: formatClockMinute(startMin),
      end: formatClockMinute(startMin + INTRADAY_BUCKET_MINUTES),
      ...emptyCounts(),
    }
  })
  return {
    schema_version: INTRADAY_SCHEMA_VERSION,
    timezone: INTRADAY_TIMEZONE,
    bucket_minutes: INTRADAY_BUCKET_MINUTES,
    session_start: INTRADAY_SESSION_START_LABEL,
    session_end: INTRADAY_SESSION_END_LABEL,
    time_basis: INTRADAY_TIME_BASIS,
    buckets,
    outside_session: {
      before: emptyCounts(),
      after: emptyCounts(),
      unknown: emptyCounts(),
    },
  }
}

function resolveIntradayCounts(intraday: PaperGateIntraday, slot: unknown): GateIntradayCounts {
  if (slot === 'before') return intraday.outside_session.before
  if (slot === 'after') return intraday.outside_session.after
  if (slot === 'unknown' || slot == null) return intraday.outside_session.unknown
  const idx = Number(slot)
  if (Number.isInteger(idx) && idx >= 0 && idx < intraday.buckets.length) return intraday.buckets[idx]
  return intraday.outside_session.unknown
}

function compareDescNullable(a: string | null, b: string | null): number {
  if (a === b) return 0
  if (a == null) return 1
  if (b == null) return -1
  return a > b ? -1 : 1
}

export async function buildPaperGateCalibration(
  db: D1Database,
  input: { accountId: number; days: number; windowStart: string; windowEnd: string },
) {
  const bounds = gateWindowUtcBounds(input.windowStart, input.windowEnd)
  const [checks, filledRows] = await Promise.all([
    db.prepare(PAPER_GATE_CHECKS_SQL).bind(input.windowStart, input.windowEnd, input.accountId).all<any>(),
    db.prepare(PAPER_GATE_FILLED_SQL)
      .bind(input.accountId, bounds.coarseStart, bounds.coarseEnd, bounds.startUtc, bounds.endUtc)
      .all<{ slot: string | null; filled: number }>(),
  ])
  const intraday = emptyIntraday()
  const rowMap = new Map<string, GateCalibrationRow>()
  for (const row of checks.results ?? []) {
    const outcome = row.outcome as GateOutcome
    if (!['deferred', 'blocked', 'skipped'].includes(outcome)) continue
    const status = String(row.status ?? 'unknown')
    const reason = String(row.reason ?? 'unknown')
    const source: string | null = row.source ?? null
    const count = Number(row.count ?? 0)
    const lastSeen: string | null = row.last_seen ?? null

    const key = `${outcome}\0${status}\0${reason}\0${source ?? '\u0001'}`
    const existing = rowMap.get(key)
    if (existing) {
      existing.count += count
      if (lastSeen != null && (existing.last_seen == null || lastSeen > existing.last_seen)) {
        existing.last_seen = lastSeen
      }
    } else {
      rowMap.set(key, {
        outcome,
        event_type: 'pending_buy' as const,
        status,
        reason,
        source,
        count,
        last_seen: lastSeen,
      })
    }

    const bucket = resolveIntradayCounts(intraday, row.slot)
    bucket[outcome] += count
    bucket.total += count
  }
  const rows: GateCalibrationRow[] = [...rowMap.values()].sort(
    (a, b) => (b.count - a.count) || compareDescNullable(a.last_seen, b.last_seen),
  )

  let filled = 0
  for (const row of filledRows.results ?? []) {
    const count = Number(row.filled ?? 0)
    filled += count
    const bucket = resolveIntradayCounts(intraday, row.slot)
    bucket.filled += count
    bucket.total += count
  }

  const sum = (outcome: GateOutcome) => rows.filter((row) => row.outcome === outcome).reduce((total, row) => total + row.count, 0)
  const deferred = sum('deferred')
  const blocked = sum('blocked')
  const skipped = sum('skipped')
  return {
    status: 'success' as const,
    days: input.days,
    window_start: input.windowStart,
    window_end: input.windowEnd,
    denominator_definition: 'pending_buy checks (one primary row each; execution_blocked companions mark it blocked) + paper_orders buys; total = filled + deferred + blocked + skipped',
    total_events: filled + deferred + blocked + skipped,
    filled_events: filled,
    deferred_events: deferred,
    blocked_events: blocked,
    skipped_events: skipped,
    // Subset of skipped_events (kept for existing readers).
    cancelled_events: rows.filter((row) => row.status === 'cancelled').reduce((total, row) => total + row.count, 0),
    rows,
    intraday,
  }
}
