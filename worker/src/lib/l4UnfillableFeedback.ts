/**
 * board#802 (Wei 12/21 AQ, option B): EOD unfillable-buy feedback into L4 account context `forbidden_buys`.
 *
 * When a symbol is selected as a new-buy (or add-on) target in `l4_portfolio_plans_v1` for
 * `consecutiveSessions` consecutive trading days, receives zero buy fills on those execution days,
 * and records at least one market-structure `intraday_technical_decision` defer reason on each of
 * those days (excluding infra/book/proxy/pacing-only days and zero-event days), it is placed in
 * `forbidden_buys` for `blockSessions` trading days.
 *
 * Invariants:
 * - Currently held symbols (`heldSymbols`) are NEVER returned in `blocked`.
 * - A buy fill after the trigger run clears the block immediately.
 * - D1 read errors fail-open: return `blocked: []` and emit a best-effort warning event.
 * - Every SQL query hits a covering/leading index (0 table SCAN under EXPLAIN QUERY PLAN).
 */
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId } from './paperExecutionScope'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import type { ResolvedL4UnfillableFeedbackConfig } from './tradingConfig'

/**
 * Market-structure entry defer reasons (symbol price/trend/momentum/chase prevented entry).
 * Only days with >= 1 event in this explicit set count as an unfillable trading session.
 * Every reason below is pinned to its emitting source `path:line`:
 * - `swing_atr_waiting_first_signal`: worker/src/lib/paperAtrOnce.ts:48
 * - `swing_atr_day_veto`: worker/src/lib/paperAtrOnce.ts:46
 * - `swing_second_breakout_waiting`: worker/src/lib/paperSecondBreakout.ts:57
 * - `swing_waiting_or_touch`: worker/src/lib/paperSwingPolicy.ts:198
 * - `swing_waiting_vwap`: worker/src/lib/paperSwingPolicy.ts:199
 * - `swing_waiting_relative_strength`: worker/src/lib/paperSwingPolicy.ts:201
 * - `swing_opening_range_at_limit`: worker/src/lib/paperSwingPolicy.ts:197, paperSecondBreakout.ts:173
 * - `swing_buy_at_limit`: worker/src/lib/paperSwingPolicy.ts:204, paperSecondBreakout.ts:126,186,231
 * - `swing_chase_limit`: worker/src/lib/paperSwingPolicy.ts:205, paperSecondBreakout.ts:126,187,232, paperEntryTasks.ts:2270
 * - `swing_recovery_expired`: worker/src/lib/paperSecondBreakout.ts:125,229
 * - `swing_recovery_not_observed_live`: worker/src/lib/paperSwingAssessment.ts:115,258
 * - `or15_quote_below_breakout_or_vwap`: worker/src/lib/paperEntryTasks.ts:2124
 * - `or15_limit_above_structure_max_buy`: worker/src/lib/paperEntryTasks.ts:2275
 * - `or15_fill_below_structural_stop`: worker/src/lib/paperEntryTasks.ts:2507
 * - `or15_depth_fill_above_structure_max_buy`: worker/src/lib/paperEntryTasks.ts:2653
 * - `or15_depth_fill_below_structural_stop`: worker/src/lib/paperEntryTasks.ts:2658
 * - `or15_insufficient_net_reward_risk`: worker/src/lib/paperEntryTasks.ts:2886
 * - `or15_fill_below_breakout_or_vwap`: worker/src/lib/paperEntryTasks.ts:2891
 */
export const MARKET_STRUCTURE_UNFILLABLE_REASONS: ReadonlySet<string> = new Set([
  'swing_atr_waiting_first_signal',
  'swing_atr_day_veto',
  'swing_second_breakout_waiting',
  'swing_waiting_or_touch',
  'swing_waiting_vwap',
  'swing_waiting_relative_strength',
  'swing_opening_range_at_limit',
  'swing_buy_at_limit',
  'swing_chase_limit',
  'swing_recovery_expired',
  'swing_recovery_not_observed_live',
  'or15_quote_below_breakout_or_vwap',
  'or15_limit_above_structure_max_buy',
  'or15_fill_below_structural_stop',
  'or15_depth_fill_above_structure_max_buy',
  'or15_depth_fill_below_structural_stop',
  'or15_insufficient_net_reward_risk',
  'or15_fill_below_breakout_or_vwap',
])

/**
 * Infra, broker/book, data-gap, config, risk-guard, and clock-pacing reasons that MUST NOT
 * count as market-structure unfillability (documented explicitly alongside their emitting paths).
 * - `or15_market_data_unavailable`: paperSwingAssessment.ts:314, paperEntryTasks.ts:396,1632,1722
 * - `execution_book_unavailable`: paperEntryTasks.ts:1775,1788,3427
 * - `execution_book_stale_or_incomplete`: paperEntryTasks.ts:2318
 * - `l4_odd_lot_book_not_ready`: paperEntryTasks.ts:1860,3423
 * - `l4_board_lot_book_not_ready`: paperEntryTasks.ts:3423
 * - `market_in_call_auction`: paperEntryTasks.ts:830
 * - `swing_fresh_execution_quote_missing`: paperSwingPolicy.ts:203, paperSecondBreakout.ts:126,185,230
 * - `swing_opening_range_unverified`: paperSwingAssessment.ts:183
 * - `swing_minutes_missing`: paperSwingPolicy.ts:156,165
 * - `swing_volume_missing`: paperSwingPolicy.ts:170
 * - `swing_benchmark_previous_close_missing`: paperSwingPolicy.ts:145
 * - `swing_benchmark_reference_inconsistent`: paperSwingPolicy.ts:146
 * - `swing_benchmark_timestamp_missing`: paperSwingPolicy.ts:159
 * - `swing_price_contract_missing`: paperSwingPolicy.ts:147, paperSecondBreakout.ts:167
 * - `swing_turnover_volume_units_invalid`: paperSwingPolicy.ts:179
 * - `swing_beta_unavailable`: paperSwingPolicy.ts:200, paperAtrOnce.ts:20
 * - `swing_atr_first_signal_evidence_missing`: paperAtrOnce.ts:23,28, paperSecondBreakout.ts:64,67,70
 * - `swing_atr_warmup_missing`: paperAtrOnce.ts:40, paperSecondBreakout.ts:79
 * - `swing_entry_config_invalid`: paperSwingAssessment.ts:86
 * - `swing_invalid_time`: paperSwingPolicy.ts:113
 * - `swing_deadline_authorization_unavailable`: paperSwingAssessment.ts:296
 * - `swing_entry_window_not_open`: paperSwingPolicy.ts:126, paperSwingAssessment.ts:140
 * - `swing_entry_window_closed`: paperSwingPolicy.ts:127, paperSwingAssessment.ts:140
 * - `swing_waiting_next_bar`: paperSwingPolicy.ts:129, paperSwingAssessment.ts:140
 * - `swing_plan_not_authorized`: paperSwingPolicy.ts:114, paperSecondBreakout.ts:125,157,228
 * - `swing_existing_position_or_daily_fill`: paperSwingPolicy.ts:115, paperSecondBreakout.ts:158
 * - `or15_market_risk_guard`: paperEntryTasks.ts:2123
 * - `l4_hard_risk_veto`: paperEntryTasks.ts:1838
 * - `l4_original_entry_price_or_deadline`: paperEntryTasks.ts:2573
 * - `swing_next_bar_submission_missed`: paperEntryTasks.ts:2181
 * - `execution_shadow_guard_blocked`: paperEntryTasks.ts:2747
 * - `l4_in_plan_first_signal_backfill`: paperEntryTasks.ts:1261
 */
export const INFRA_OR_NON_MARKET_REASONS: ReadonlySet<string> = new Set([
  'or15_market_data_unavailable',
  'execution_book_unavailable',
  'execution_book_stale_or_incomplete',
  'l4_odd_lot_book_not_ready',
  'l4_board_lot_book_not_ready',
  'market_in_call_auction',
  'swing_fresh_execution_quote_missing',
  'swing_opening_range_unverified',
  'swing_minutes_missing',
  'swing_volume_missing',
  'swing_benchmark_previous_close_missing',
  'swing_benchmark_reference_inconsistent',
  'swing_benchmark_timestamp_missing',
  'swing_price_contract_missing',
  'swing_turnover_volume_units_invalid',
  'swing_beta_unavailable',
  'swing_atr_first_signal_evidence_missing',
  'swing_atr_warmup_missing',
  'swing_entry_config_invalid',
  'swing_invalid_time',
  'swing_deadline_authorization_unavailable',
  'swing_entry_window_not_open',
  'swing_entry_window_closed',
  'swing_waiting_next_bar',
  'swing_plan_not_authorized',
  'swing_existing_position_or_daily_fill',
  'or15_market_risk_guard',
  'l4_hard_risk_veto',
  'l4_original_entry_price_or_deadline',
  'swing_next_bar_submission_missed',
  'execution_shadow_guard_blocked',
  'l4_in_plan_first_signal_backfill',
])

export function isMarketStructureUnfillableReason(reason: string | null | undefined): boolean {
  return typeof reason === 'string' && MARKET_STRUCTURE_UNFILLABLE_REASONS.has(reason)
}

export interface UnfillableBuyDetail {
  symbol: string
  consecutiveUnfilled: number
  triggeredOnExecDate: string
  unfilledExecDates: string[]
  marketReasons: Record<string, number>
}

export interface UnfillableBuysResult {
  blocked: string[]
  details: UnfillableBuyDetail[]
  windowTradingDays: string[]
  heldSkipped: string[]
  warning?: string
}

/** SQL queries exported for EXPLAIN QUERY PLAN verification tests (must all be indexed SEARCH, 0 SCAN). */
export const UNFILLABLE_FEEDBACK_PLANS_SQL = `
  SELECT signal_date, plan_id, payload_json, created_at
  FROM l4_portfolio_plans_v1
  WHERE account_id = ? AND signal_date >= ? AND signal_date <= ? AND activated = 1
  ORDER BY signal_date ASC, created_at ASC
`.trim()

export const UNFILLABLE_FEEDBACK_ORDERS_SQL = `
  SELECT symbol, created_at
  FROM paper_orders
  WHERE account_id = ? AND side = 'buy' AND created_at >= ? AND created_at < ?
`.trim()

export const UNFILLABLE_FEEDBACK_EVENTS_SQL = `
  SELECT trade_date, symbol, reason, COUNT(*) AS cnt
  FROM paper_execution_events
  WHERE account_id = ? AND event_type = 'intraday_technical_decision' AND trade_date >= ? AND trade_date <= ?
  GROUP BY trade_date, symbol, reason
`.trim()

const TW_OFFSET_MS = 8 * 3600_000

function shiftCalendarDate(dateStr: string, deltaDays: number): string {
  const ms = Date.parse(`${dateStr}T00:00:00Z`) + deltaDays * 86_400_000
  return new Date(ms).toISOString().slice(0, 10)
}

/** Convert SQLite UTC timestamp (`YYYY-MM-DD HH:MM:SS` or ISO) to Taiwan YYYY-MM-DD (UTC+8). */
export function utcTimestampToTwDate(raw: string): string | null {
  if (!raw || typeof raw !== 'string') return null
  const normalized = raw.includes('T')
    ? (raw.endsWith('Z') || /[+-]\d{2}:\d{2}$/.test(raw) ? raw : `${raw}Z`)
    : `${raw.replace(' ', 'T')}Z`
  const ms = Date.parse(normalized)
  if (!Number.isFinite(ms)) return null
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(0, 10)
}

/**
 * Collect `count` Taiwan trading days <= `signalDate` (inclusive), ordered ASC, skipping weekends
 * and `holiday:{YYYY-MM-DD}` keys in KV (matching `dateUtils.ts:getSettlementDate`).
 */
export async function listRecentTradingDays(
  signalDate: string,
  count: number,
  kv: KVNamespace,
): Promise<string[]> {
  if (!Number.isSafeInteger(count) || count <= 0) return []
  const days: string[] = []
  let cursor = new Date(`${signalDate}T00:00:00Z`)
  const maxScanDays = count * 5 + 30
  for (let step = 0; step < maxScanDays && days.length < count; step += 1) {
    const dow = cursor.getUTCDay()
    if (dow !== 0 && dow !== 6) {
      const dateStr = cursor.toISOString().slice(0, 10)
      const holiday = await kv.get(`holiday:${dateStr}`).catch(() => null)
      if (!holiday) days.push(dateStr)
    }
    cursor = new Date(cursor.getTime() - 86_400_000)
  }
  return days.reverse()
}

export interface UnfillableFeedbackRecordsInput {
  /** ASC trading days ending at signalDate; length >= consecutiveSessions + blockSessions. */
  tradingDays: string[]
  /** Plan `signal_date` -> symbols targeted as new buys / add-ons (`weight > current_weight && weight > 0`). */
  newBuyTargetsByPlanDate: Map<string, Set<string>>
  /** Execution `trade_date` (TW) -> symbols with at least one confirmed buy fill. */
  filledByExecDate: Map<string, Set<string>>
  /** Execution `trade_date` -> symbol -> `{ [reason]: count }` from `intraday_technical_decision`. */
  reasonsByExecDateSymbol: Map<string, Map<string, Record<string, number>>>
  cfg: Pick<ResolvedL4UnfillableFeedbackConfig, 'consecutiveSessions' | 'blockSessions'>
  heldSymbols?: ReadonlySet<string>
}

/**
 * Pure deterministic evaluator of consecutive market-structure unfillable buys.
 *
 * Given `tradingDays = [d_0, d_1, ..., d_W]` (ASC, `W = consecutiveSessions + blockSessions - 1`,
 * `d_W = signalDate`), each session `j ∈ [1..W]` pairs `planDate = d_{j-1}` with `execDate = d_j`.
 * A symbol triggers on `execDate = d_j` when sessions `j - consecutiveSessions + 1 .. j` are all
 * targeted, unfilled, and have >= 1 market-structure defer reason. It stays blocked on `signalDate = d_W`
 * iff `W - j < blockSessions`, no subsequent buy fill occurred on `(j..W]`, and it is not currently held.
 */
export function computeUnfillableBuysFromRecords(input: UnfillableFeedbackRecordsInput): UnfillableBuysResult {
  const { tradingDays, newBuyTargetsByPlanDate, filledByExecDate, reasonsByExecDateSymbol, cfg } = input
  const held = input.heldSymbols ?? new Set<string>()
  const consecutive = Math.max(1, Math.floor(cfg.consecutiveSessions))
  const blockSessions = Math.max(1, Math.floor(cfg.blockSessions))
  if (tradingDays.length < 2) {
    return { blocked: [], details: [], windowTradingDays: [...tradingDays], heldSkipped: [] }
  }
  const W = tradingDays.length - 1
  const candidates = new Set<string>()
  for (let j = 1; j <= W; j += 1) {
    const targets = newBuyTargetsByPlanDate.get(tradingDays[j - 1])
    if (targets) for (const sym of targets) candidates.add(sym)
  }

  const details: UnfillableBuyDetail[] = []
  const heldSkipped: string[] = []

  const sortedCandidates = [...candidates].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
  for (const sym of sortedCandidates) {
    type DayState = 'filled' | 'unfilled_market' | 'other'
    const states: DayState[] = new Array(W + 1).fill('other')
    const marketReasonsByIdx = new Map<number, Record<string, number>>()

    for (let j = 1; j <= W; j += 1) {
      const planDate = tradingDays[j - 1]
      const execDate = tradingDays[j]
      if (filledByExecDate.get(execDate)?.has(sym)) {
        states[j] = 'filled'
        continue
      }
      if (!newBuyTargetsByPlanDate.get(planDate)?.has(sym)) {
        states[j] = 'other'
        continue
      }
      const rawReasons = reasonsByExecDateSymbol.get(execDate)?.get(sym)
      if (!rawReasons) {
        states[j] = 'other'
        continue
      }
      const marketCounts: Record<string, number> = {}
      let marketTotal = 0
      for (const [reason, count] of Object.entries(rawReasons)) {
        const n = Number(count)
        if (Number.isFinite(n) && n > 0 && isMarketStructureUnfillableReason(reason)) {
          marketCounts[reason] = (marketCounts[reason] ?? 0) + n
          marketTotal += n
        }
      }
      if (marketTotal > 0) {
        states[j] = 'unfilled_market'
        marketReasonsByIdx.set(j, marketCounts)
      } else {
        states[j] = 'other'
      }
    }

    // Find the latest trigger index j within the active block window (W - j < blockSessions)
    // that ends a consecutive run of >= `consecutive` unfilled_market sessions, with no later fill.
    let bestTriggerIdx = -1
    let bestRunLen = 0
    let runLen = 0
    for (let j = 1; j <= W; j += 1) {
      if (states[j] === 'unfilled_market') {
        runLen += 1
        if (runLen >= consecutive && (W - j) < blockSessions) {
          bestTriggerIdx = j
          bestRunLen = runLen
        }
      } else {
        runLen = 0
      }
    }
    if (bestTriggerIdx < 0) continue

    let filledAfterTrigger = false
    for (let k = bestTriggerIdx + 1; k <= W; k += 1) {
      if (states[k] === 'filled') {
        filledAfterTrigger = true
        break
      }
    }
    if (filledAfterTrigger) continue

    if (held.has(sym)) {
      heldSkipped.push(sym)
      continue
    }

    const startIdx = bestTriggerIdx - bestRunLen + 1
    const unfilledExecDates: string[] = []
    const combinedReasons: Record<string, number> = {}
    for (let idx = startIdx; idx <= bestTriggerIdx; idx += 1) {
      unfilledExecDates.push(tradingDays[idx])
      const dayReasons = marketReasonsByIdx.get(idx) ?? {}
      for (const [reason, count] of Object.entries(dayReasons)) {
        combinedReasons[reason] = (combinedReasons[reason] ?? 0) + count
      }
    }
    details.push({
      symbol: sym,
      consecutiveUnfilled: bestRunLen,
      triggeredOnExecDate: tradingDays[bestTriggerIdx],
      unfilledExecDates,
      marketReasons: combinedReasons,
    })
  }

  return {
    blocked: details.map((d) => d.symbol),
    details,
    windowTradingDays: [...tradingDays],
    heldSkipped,
  }
}

function extractNewBuyTargetsFromPlanPayload(payloadJson: string): Set<string> {
  const targets = new Set<string>()
  const parsed = JSON.parse(payloadJson) as {
    targets?: Record<string, { weight?: number; current_weight?: number }>
  }
  for (const [symbol, entry] of Object.entries(parsed?.targets ?? {})) {
    const w = Number(entry?.weight ?? 0)
    const cw = Number(entry?.current_weight ?? 0)
    if (Number.isFinite(w) && Number.isFinite(cw) && w > 0 && w > cw + 1e-12) {
      targets.add(symbol)
    }
  }
  return targets
}

/**
 * Query D1 (indexed reads only) to list symbols blocked by consecutive market-structure unfillable buys
 * for `signalDate`. Emits one `l4_unfillable_feedback` audit event per invocation.
 *
 * Fail-open on any D1 read failure: returns `{ blocked: [], ... }` and emits a warning event so the
 * daily L4 account capture / optimizer pipeline is never interrupted.
 */
export async function listUnfillableBuys(
  env: Bindings,
  signalDate: string,
  cfg: ResolvedL4UnfillableFeedbackConfig,
  heldSymbols?: ReadonlySet<string>,
): Promise<UnfillableBuysResult> {
  const execSessionCount = cfg.consecutiveSessions + cfg.blockSessions - 1
  const totalTradingDays = execSessionCount + 1
  try {
    const tradingDays = await listRecentTradingDays(signalDate, totalTradingDays, env.KV)
    if (tradingDays.length < 2) {
      return { blocked: [], details: [], windowTradingDays: tradingDays, heldSkipped: [] }
    }
    const minPlanDate = tradingDays[0]
    const maxPlanDate = tradingDays[tradingDays.length - 2]
    const minExecDate = tradingDays[1]
    const maxExecDate = tradingDays[tradingDays.length - 1]
    // Taiwan [minExecDate 00:00+08, nextDay(maxExecDate) 00:00+08) in SQLite UTC format.
    const ordersStartUtc = `${shiftCalendarDate(minExecDate, -1)} 16:00:00`
    const ordersEndUtc = `${maxExecDate} 16:00:00`

    const db = paperDomainDatabase(env)
    const accountId = paperAccountId()
    const [plansRes, ordersRes, eventsRes] = await Promise.all([
      db.prepare(UNFILLABLE_FEEDBACK_PLANS_SQL)
        .bind(accountId, minPlanDate, maxPlanDate)
        .all<{ signal_date: string; plan_id: string; payload_json: string; created_at: string }>(),
      db.prepare(UNFILLABLE_FEEDBACK_ORDERS_SQL)
        .bind(accountId, ordersStartUtc, ordersEndUtc)
        .all<{ symbol: string; created_at: string }>(),
      db.prepare(UNFILLABLE_FEEDBACK_EVENTS_SQL)
        .bind(accountId, minExecDate, maxExecDate)
        .all<{ trade_date: string; symbol: string | null; reason: string | null; cnt: number }>(),
    ])

    const newBuyTargetsByPlanDate = new Map<string, Set<string>>()
    for (const row of plansRes.results ?? []) {
      try {
        newBuyTargetsByPlanDate.set(row.signal_date, extractNewBuyTargetsFromPlanPayload(row.payload_json))
      } catch (err) {
        console.warn(`[L4UnfillableFeedback] malformed plan payload for ${row.signal_date}: ${String(err)}`)
      }
    }

    const filledByExecDate = new Map<string, Set<string>>()
    for (const row of ordersRes.results ?? []) {
      const twDate = utcTimestampToTwDate(row.created_at)
      if (!twDate) continue
      let set = filledByExecDate.get(twDate)
      if (!set) {
        set = new Set<string>()
        filledByExecDate.set(twDate, set)
      }
      set.add(row.symbol)
    }

    const reasonsByExecDateSymbol = new Map<string, Map<string, Record<string, number>>>()
    for (const row of eventsRes.results ?? []) {
      if (!row.symbol || !row.reason) continue
      let bySym = reasonsByExecDateSymbol.get(row.trade_date)
      if (!bySym) {
        bySym = new Map<string, Record<string, number>>()
        reasonsByExecDateSymbol.set(row.trade_date, bySym)
      }
      let counts = bySym.get(row.symbol)
      if (!counts) {
        counts = {}
        bySym.set(row.symbol, counts)
      }
      counts[row.reason] = (counts[row.reason] ?? 0) + Number(row.cnt ?? 0)
    }

    const result = computeUnfillableBuysFromRecords({
      tradingDays,
      newBuyTargetsByPlanDate,
      filledByExecDate,
      reasonsByExecDateSymbol,
      cfg,
      heldSymbols,
    })

    await recordPaperExecutionEvent(env, {
      tradeDate: signalDate,
      side: 'buy',
      eventType: 'l4_unfillable_feedback',
      status: result.blocked.length > 0 ? 'blocked' : 'clear',
      reason: result.blocked.length > 0 ? 'l4_unfillable_buys_blocked' : 'l4_unfillable_buys_none',
      source: 'l4_unfillable_feedback_v1',
      detail: {
        signal_date: signalDate,
        blocked: result.blocked,
        details: result.details,
        held_skipped: result.heldSkipped,
        window_trading_days: result.windowTradingDays,
        config: {
          enabled: cfg.enabled,
          consecutiveSessions: cfg.consecutiveSessions,
          blockSessions: cfg.blockSessions,
        },
      },
    }).catch((err) => {
      console.warn(`[L4UnfillableFeedback] audit event write failed: ${String(err)}`)
    })

    return result
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`[L4UnfillableFeedback] fail-open on D1/KV read error for ${signalDate}: ${message}`)
    await recordPaperExecutionEvent(env, {
      tradeDate: signalDate,
      side: 'buy',
      eventType: 'l4_unfillable_feedback',
      status: 'warning',
      reason: 'l4_unfillable_feedback_read_failed',
      source: 'l4_unfillable_feedback_v1',
      detail: {
        signal_date: signalDate,
        blocked: [],
        fail_open: true,
        error: message,
        config: {
          enabled: cfg.enabled,
          consecutiveSessions: cfg.consecutiveSessions,
          blockSessions: cfg.blockSessions,
        },
      },
    }).catch(() => {})
    return {
      blocked: [],
      details: [],
      windowTradingDays: [],
      heldSkipped: [],
      warning: message,
    }
  }
}
