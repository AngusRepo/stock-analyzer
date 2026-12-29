/**
 * board#802 (Wei 12/21 AQ, option B + v1.3 B expansion + CR F6/F8/S2):
 * EOD unfillable-buy feedback into L4 account context `forbidden_buys`.
 *
 * When a symbol is selected as a new-buy (or add-on) target in `l4_portfolio_plans_v1` for
 * `consecutiveSessions` consecutive trading days, receives zero buy fills on those execution days,
 * and on each execution day:
 * - Either its dominant (highest-count) non-pacing defer reason is in `NO_ROD_CANCELLED_REQUIRED_REASONS`
 *   (`market_in_call_auction`, `l4_hard_risk_veto`, `swing_fresh_execution_quote_missing` — v1.3,
 *   no `rod_cancelled` event required),
 * - Or it has a `pending_buy` `status='cancelled', reason='rod_cancelled'` event AND its dominant
 *   non-pacing defer reason belongs to `MARKET_STRUCTURE_UNFILLABLE_REASONS` (SPEC §3B / F8),
 * then it is placed in `forbidden_buys` for `blockSessions` trading days.
 *
 * Invariants:
 * - Currently held symbols (`heldSymbols`) are NEVER returned in `blocked`.
 * - A buy fill after the trigger run clears the block immediately.
 * - Infra-dominant days (e.g. 300x `or15_market_data_unavailable` vs 1x `swing_atr_waiting_first_signal`)
 *   and zero-event days NEVER count as unfillable.
 * - At most 1 `l4_unfillable_feedback` audit event is written per `(account_id, trade_date)` session (S2).
 * - D1 read errors fail-open: return `blocked: []` and emit a best-effort warning event.
 * - Every SQL query hits a covering/leading index (0 table SCAN under EXPLAIN QUERY PLAN).
 */
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId } from './paperExecutionScope'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import type { ResolvedL4UnfillableFeedbackConfig } from './tradingConfig'

/**
 * v1.3 B expansion (CR F6): call-auction / disposition / hard-veto / missing-fresh-quote reasons
 * that count as unfillable WITHOUT requiring a `rod_cancelled` event:
 * - `market_in_call_auction`: worker/src/lib/paperEntryTasks.ts:830
 * - `l4_hard_risk_veto`: worker/src/lib/paperEntryTasks.ts:1838
 * - `swing_fresh_execution_quote_missing`: worker/src/lib/paperSwingPolicy.ts:203, paperSecondBreakout.ts:126,185,230
 */
export const NO_ROD_CANCELLED_REQUIRED_REASONS: ReadonlySet<string> = new Set([
  'market_in_call_auction',
  'l4_hard_risk_veto',
  'swing_fresh_execution_quote_missing',
])

/**
 * Market-structure entry defer reasons (symbol price/trend/momentum/chase/call-auction/veto prevented entry).
 * Includes the 3 v1.3 no-rod-cancelled reasons above plus standard swing/OR15 market-structure reasons:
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
 * - `market_in_call_auction`: worker/src/lib/paperEntryTasks.ts:830 (v1.3, no rod_cancelled required)
 * - `l4_hard_risk_veto`: worker/src/lib/paperEntryTasks.ts:1838 (v1.3, no rod_cancelled required)
 * - `swing_fresh_execution_quote_missing`: worker/src/lib/paperSwingPolicy.ts:203 (v1.3, no rod_cancelled required)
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
  'market_in_call_auction',
  'l4_hard_risk_veto',
  'swing_fresh_execution_quote_missing',
  'or15_quote_below_breakout_or_vwap',
  'or15_limit_above_structure_max_buy',
  'or15_fill_below_structural_stop',
  'or15_depth_fill_above_structure_max_buy',
  'or15_depth_fill_below_structural_stop',
  'or15_insufficient_net_reward_risk',
  'or15_fill_below_breakout_or_vwap',
])

/**
 * Clock-pacing and non-defer informational reasons ignored when determining a day's dominant
 * defer reason (SPEC §3B: "當天出現最多的非節拍 defer 理由").
 */
export const PACING_AND_INFO_IGNORED_REASONS: ReadonlySet<string> = new Set([
  'swing_entry_window_not_open',
  'swing_entry_window_closed',
  'swing_waiting_next_bar',
  'intraday_technical_pass',
  'paper_order_created',
  'l4_target_remaining',
  'l4_in_plan_first_signal_backfill',
  'rod_cancelled',
])

/**
 * Infra, broker/book, data-gap, config, and account-level risk reasons that MUST NOT
 * count as market-structure unfillability (documented explicitly alongside their emitting paths).
 * - `or15_market_data_unavailable`: paperSwingAssessment.ts:314, paperEntryTasks.ts:396,1632,1722
 * - `execution_book_unavailable`: paperEntryTasks.ts:1775,1788,3427
 * - `execution_book_stale_or_incomplete`: paperEntryTasks.ts:2318
 * - `l4_odd_lot_book_not_ready`: paperEntryTasks.ts:1860,3423
 * - `l4_board_lot_book_not_ready`: paperEntryTasks.ts:3423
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
 * - `swing_plan_not_authorized`: paperSwingPolicy.ts:114, paperSecondBreakout.ts:125,157,228
 * - `swing_existing_position_or_daily_fill`: paperSwingPolicy.ts:115, paperSecondBreakout.ts:158
 * - `or15_market_risk_guard`: paperEntryTasks.ts:2123
 * - `l4_original_entry_price_or_deadline`: paperEntryTasks.ts:2573
 * - `swing_next_bar_submission_missed`: paperEntryTasks.ts:2181
 * - `execution_shadow_guard_blocked`: paperEntryTasks.ts:2747
 */
export const INFRA_OR_NON_MARKET_REASONS: ReadonlySet<string> = new Set([
  'or15_market_data_unavailable',
  'execution_book_unavailable',
  'execution_book_stale_or_incomplete',
  'l4_odd_lot_book_not_ready',
  'l4_board_lot_book_not_ready',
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
  'swing_plan_not_authorized',
  'swing_existing_position_or_daily_fill',
  'or15_market_risk_guard',
  'l4_original_entry_price_or_deadline',
  'swing_next_bar_submission_missed',
  'execution_shadow_guard_blocked',
])

export function isMarketStructureUnfillableReason(reason: string | null | undefined): boolean {
  return typeof reason === 'string' && MARKET_STRUCTURE_UNFILLABLE_REASONS.has(reason)
}

export interface UnfillableBuyDetail {
  symbol: string
  consecutiveUnfilled: number
  triggeredOnExecDate: string
  unfilledExecDates: string[]
  dominantReasonByDate: Record<string, string>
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

/** Indexed query for pending_buy rod_cancelled + l4_hard_risk_veto events (hits idx_paper_execution_events_account_type_date). */
export const UNFILLABLE_FEEDBACK_PENDING_EVENTS_SQL = `
  SELECT trade_date, symbol, status, reason, COUNT(*) AS cnt
  FROM paper_execution_events
  WHERE account_id = ? AND event_type = 'pending_buy' AND trade_date >= ? AND trade_date <= ?
    AND ((status = 'cancelled' AND reason = 'rod_cancelled') OR reason = 'l4_hard_risk_veto')
  GROUP BY trade_date, symbol, status, reason
`.trim()

/** Indexed per-session dedupe probe (S2/S5: at most 1 non-warning l4_unfillable_feedback event per trade_date). */
export const UNFILLABLE_FEEDBACK_EXISTING_EVENT_SQL = `
  SELECT id
  FROM paper_execution_events
  WHERE account_id = ? AND event_type = 'l4_unfillable_feedback' AND trade_date = ? AND status != 'warning'
  LIMIT 1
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

/**
 * Pick the dominant (highest-count) non-pacing defer reason for a symbol on one execution day.
 * Ties conservatively prefer non-market-structure reasons over market-structure reasons,
 * then ASCII ascending for determinism.
 */
export function dominantNonPacingDeferReason(rawReasons: Record<string, number> | undefined): {
  reason: string
  count: number
} | null {
  if (!rawReasons) return null
  let bestReason: string | null = null
  let bestCount = 0
  let bestIsMarket = false
  for (const [reason, rawCount] of Object.entries(rawReasons)) {
    const count = Number(rawCount)
    if (!Number.isFinite(count) || count <= 0) continue
    if (PACING_AND_INFO_IGNORED_REASONS.has(reason)) continue
    const isMarket = isMarketStructureUnfillableReason(reason)
    if (
      bestReason == null
      || count > bestCount
      || (count === bestCount && bestIsMarket && !isMarket)
      || (count === bestCount && bestIsMarket === isMarket && reason < bestReason)
    ) {
      bestReason = reason
      bestCount = count
      bestIsMarket = isMarket
    }
  }
  return bestReason == null ? null : { reason: bestReason, count: bestCount }
}

export interface UnfillableFeedbackRecordsInput {
  /** ASC trading days ending at signalDate; length >= consecutiveSessions + blockSessions. */
  tradingDays: string[]
  /** Plan `signal_date` -> symbols targeted as new buys / add-ons (`weight > current_weight && weight > 0`). */
  newBuyTargetsByPlanDate: Map<string, Set<string>>
  /** Execution `trade_date` (TW) -> symbols with at least one confirmed buy fill. */
  filledByExecDate: Map<string, Set<string>>
  /** Execution `trade_date` -> symbol -> `{ [reason]: count }` from `intraday_technical_decision` (+ `l4_hard_risk_veto`). */
  reasonsByExecDateSymbol: Map<string, Map<string, Record<string, number>>>
  /**
   * Execution `trade_date` -> symbols with `pending_buy` `status='cancelled', reason='rod_cancelled'`.
   * Required by SPEC §3B / F8 for standard market-structure reasons; NOT required for v1.3
   * `NO_ROD_CANCELLED_REQUIRED_REASONS` (`market_in_call_auction`, `l4_hard_risk_veto`,
   * `swing_fresh_execution_quote_missing`).
   */
  rodCancelledByExecDate: Map<string, Set<string>>
  cfg: Pick<ResolvedL4UnfillableFeedbackConfig, 'consecutiveSessions' | 'blockSessions'>
  heldSymbols?: ReadonlySet<string>
}

/**
 * Pure deterministic evaluator of consecutive market-structure unfillable buys.
 *
 * Given `tradingDays = [d_0, d_1, ..., d_W]` (ASC, `W = consecutiveSessions + blockSessions - 1`,
 * `d_W = signalDate`), each session `j ∈ [1..W]` pairs `planDate = d_{j-1}` with `execDate = d_j`.
 * A symbol triggers on `execDate = d_j` when sessions `j - consecutiveSessions + 1 .. j` are all
 * targeted, unfilled, and satisfy the dominant-reason + rod_cancelled rule (SPEC §3B + v1.3 F6/F8).
 * It stays blocked on `signalDate = d_W` iff `W - j < blockSessions`, no subsequent buy fill
 * occurred on `(j..W]`, and it is not currently held.
 */
export function computeUnfillableBuysFromRecords(input: UnfillableFeedbackRecordsInput): UnfillableBuysResult {
  const {
    tradingDays,
    newBuyTargetsByPlanDate,
    filledByExecDate,
    reasonsByExecDateSymbol,
    rodCancelledByExecDate,
    cfg,
  } = input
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
    const dominantByIdx = new Map<number, string>()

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
      const dominant = dominantNonPacingDeferReason(rawReasons)
      if (!dominant || !isMarketStructureUnfillableReason(dominant.reason)) {
        states[j] = 'other'
        continue
      }
      const exemptFromRod = NO_ROD_CANCELLED_REQUIRED_REASONS.has(dominant.reason)
      const hasRodCancelled = rodCancelledByExecDate.get(execDate)?.has(sym) === true
      if (!exemptFromRod && !hasRodCancelled) {
        states[j] = 'other'
        continue
      }
      const marketCounts: Record<string, number> = {}
      for (const [reason, count] of Object.entries(rawReasons ?? {})) {
        const n = Number(count)
        if (Number.isFinite(n) && n > 0 && isMarketStructureUnfillableReason(reason)) {
          marketCounts[reason] = (marketCounts[reason] ?? 0) + n
        }
      }
      states[j] = 'unfilled_market'
      marketReasonsByIdx.set(j, marketCounts)
      dominantByIdx.set(j, dominant.reason)
    }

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
    const dominantReasonByDate: Record<string, string> = {}
    const combinedReasons: Record<string, number> = {}
    for (let idx = startIdx; idx <= bestTriggerIdx; idx += 1) {
      const execDate = tradingDays[idx]
      unfilledExecDates.push(execDate)
      const dom = dominantByIdx.get(idx)
      if (dom) dominantReasonByDate[execDate] = dom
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
      dominantReasonByDate,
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
 * for `signalDate`. Emits at most one `l4_unfillable_feedback` audit event per session (S2).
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
    const ordersStartUtc = `${shiftCalendarDate(minExecDate, -1)} 16:00:00`
    const ordersEndUtc = `${maxExecDate} 16:00:00`

    const db = paperDomainDatabase(env)
    const accountId = paperAccountId()
    const [plansRes, ordersRes, eventsRes, pendingEventsRes, existingEvent] = await Promise.all([
      db.prepare(UNFILLABLE_FEEDBACK_PLANS_SQL)
        .bind(accountId, minPlanDate, maxPlanDate)
        .all<{ signal_date: string; plan_id: string; payload_json: string; created_at: string }>(),
      db.prepare(UNFILLABLE_FEEDBACK_ORDERS_SQL)
        .bind(accountId, ordersStartUtc, ordersEndUtc)
        .all<{ symbol: string; created_at: string }>(),
      db.prepare(UNFILLABLE_FEEDBACK_EVENTS_SQL)
        .bind(accountId, minExecDate, maxExecDate)
        .all<{ trade_date: string; symbol: string | null; reason: string | null; cnt: number }>(),
      db.prepare(UNFILLABLE_FEEDBACK_PENDING_EVENTS_SQL)
        .bind(accountId, minExecDate, maxExecDate)
        .all<{ trade_date: string; symbol: string | null; status: string | null; reason: string | null; cnt: number }>(),
      db.prepare(UNFILLABLE_FEEDBACK_EXISTING_EVENT_SQL)
        .bind(accountId, signalDate)
        .first<{ id: number }>(),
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
    const addReasonCount = (tradeDate: string, symbol: string, reason: string, cnt: number) => {
      let bySym = reasonsByExecDateSymbol.get(tradeDate)
      if (!bySym) {
        bySym = new Map<string, Record<string, number>>()
        reasonsByExecDateSymbol.set(tradeDate, bySym)
      }
      let counts = bySym.get(symbol)
      if (!counts) {
        counts = {}
        bySym.set(symbol, counts)
      }
      counts[reason] = (counts[reason] ?? 0) + cnt
    }

    for (const row of eventsRes.results ?? []) {
      if (!row.symbol || !row.reason) continue
      addReasonCount(row.trade_date, row.symbol, row.reason, Number(row.cnt ?? 0))
    }

    const rodCancelledByExecDate = new Map<string, Set<string>>()
    for (const row of pendingEventsRes.results ?? []) {
      if (!row.symbol || !row.reason) continue
      if (row.status === 'cancelled' && row.reason === 'rod_cancelled') {
        let set = rodCancelledByExecDate.get(row.trade_date)
        if (!set) {
          set = new Set<string>()
          rodCancelledByExecDate.set(row.trade_date, set)
        }
        set.add(row.symbol)
      } else if (row.reason === 'l4_hard_risk_veto') {
        addReasonCount(row.trade_date, row.symbol, 'l4_hard_risk_veto', Number(row.cnt ?? 0))
      }
    }

    const result = computeUnfillableBuysFromRecords({
      tradingDays,
      newBuyTargetsByPlanDate,
      filledByExecDate,
      reasonsByExecDateSymbol,
      rodCancelledByExecDate,
      cfg,
      heldSymbols,
    })

    if (!existingEvent) {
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
    }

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

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
export const L4_UNFILLABLE_ACTIVATED_PLANS_PG_SQL =
  'SELECT signal_date, plan_id, payload_json, created_at FROM paper.l4_portfolio_plans_v1 ' +
  'WHERE account_id = $1 AND signal_date >= $2 AND signal_date <= $3 AND activated = 1 ' +
  'ORDER BY signal_date ASC, created_at ASC, legacy_rowid ASC, plan_id ASC'

export const L4_UNFILLABLE_BUY_ORDERS_PG_SQL =
  "SELECT symbol, created_at FROM paper.paper_orders WHERE account_id = $1 AND side = 'buy' " +
  'AND created_at >= $2 AND created_at < $3'

export const L4_UNFILLABLE_TECH_DECISION_COUNTS_PG_SQL =
  'SELECT trade_date, symbol, reason, COUNT(*) AS cnt FROM paper.paper_execution_events ' +
  "WHERE account_id = $1 AND event_type = 'intraday_technical_decision' " +
  'AND trade_date >= $2 AND trade_date <= $3 GROUP BY trade_date, symbol, reason'

export const L4_UNFILLABLE_PENDING_BUY_COUNTS_PG_SQL =
  'SELECT trade_date, symbol, status, reason, COUNT(*) AS cnt FROM paper.paper_execution_events ' +
  "WHERE account_id = $1 AND event_type = 'pending_buy' AND trade_date >= $2 AND trade_date <= $3 " +
  "AND ((status = 'cancelled' AND reason = 'rod_cancelled') OR reason = 'l4_hard_risk_veto') " +
  'GROUP BY trade_date, symbol, status, reason'

export const L4_UNFILLABLE_FEEDBACK_RECORDED_PG_SQL =
  'SELECT id FROM paper.paper_execution_events ' +
  "WHERE account_id = $1 AND event_type = 'l4_unfillable_feedback' AND trade_date = $2 AND status <> 'warning' " +
  'ORDER BY id ASC LIMIT 1'
