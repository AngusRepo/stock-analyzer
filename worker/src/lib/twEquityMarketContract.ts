import { paperExecutionDate } from './paperExecutionScope'
import { getTwTickSize, snapToTwPriceTick, type TwOrderLotType } from './twMarketRules'

export type TwEquitySessionPhase =
  | 'closed'
  | 'pre_open'
  | 'continuous'
  | 'odd_lot_first_match'
  | 'close_window'
  | 'delayed_close'

export interface TwEquityTradingStatus {
  holiday?: boolean
  suspended?: boolean
  halted?: boolean
  disposition?: boolean
  fullCashDelivery?: boolean
  newlyListedNoLimit?: boolean
  corporateActionAdjusted?: boolean
  delayedClose?: boolean
}

export interface TwEquityPriceBand {
  referencePrice: number
  limitUp: number | null
  limitDown: number | null
  limitPct: number
  unrestricted: boolean
}

export interface TwEquityExecutionGate {
  allowed: boolean
  phase: TwEquitySessionPhase
  reason: string
  requiresDedicatedOddLotBook: boolean
}

const TW_OFFSET_MS = 8 * 60 * 60_000
const TW_DAY_MS = 24 * 60 * 60_000
// Intraday odd-lot first match, dated by TW trading day. From 2026-12-07 the odd-lot session
// accepts orders from 08:30 (5-second indicative matching only) and opens at 09:00 with the board lot.
// Sources: TWSE press release 2026-08-20 (交易部「盤中零股交易新制12月7日上路，上午9時與整股交易同步開盤」);
// TPEx 2026-08-24 amendment of 零股交易辦法 art. 4/7/8, effective 2026-12-07.
const TW_ODD_LOT_FIRST_MATCH_SCHEDULE: ReadonlyArray<{ effectiveFrom: string; minuteOfDay: number }> = [
  { effectiveFrom: '2026-12-07', minuteOfDay: 9 * 60 },
  { effectiveFrom: '0000-01-01', minuteOfDay: 9 * 60 + 10 },
]
const TW_BOARD_LOT_OPEN_MINUTE = 9 * 60
// A depth snapshot unchanged since before the first match is only trusted once the stream has
// re-confirmed it after the first match plus the exchange's 2-minute deferred-opening (暫緩開盤) window.
const TW_FIRST_MATCH_CARRYOVER_SETTLE_MS = 2 * 60_000

function twDateOf(ms: number): string {
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(0, 10)
}

/** First match minute-of-day (TW) for the lot on the TW trading day containing `atMs`. */
export function twLotFirstMatchMinute(lotType: TwOrderLotType, atMs: number): number {
  if (lotType === 'board_lot') return TW_BOARD_LOT_OPEN_MINUTE
  // An invalid clock keeps the later (legacy 09:10) first match: the stricter gate.
  if (!Number.isFinite(atMs)) return TW_ODD_LOT_FIRST_MATCH_SCHEDULE[TW_ODD_LOT_FIRST_MATCH_SCHEDULE.length - 1].minuteOfDay
  const day = twDateOf(atMs)
  return TW_ODD_LOT_FIRST_MATCH_SCHEDULE.find((row) => day >= row.effectiveFrom)!.minuteOfDay
}

function twParts(now: Date): { weekday: number; minuteOfDay: number } {
  const shifted = new Date(now.getTime() + TW_OFFSET_MS)
  return {
    weekday: shifted.getUTCDay(),
    minuteOfDay: shifted.getUTCHours() * 60 + shifted.getUTCMinutes(),
  }
}

export function resolveTwEquitySessionPhase(
  now = paperExecutionDate(),
  status: Pick<TwEquityTradingStatus, 'holiday' | 'delayedClose'> = {},
): TwEquitySessionPhase {
  const { weekday, minuteOfDay } = twParts(now)
  if (weekday === 0 || weekday === 6 || status.holiday) return 'closed'
  if (minuteOfDay < 9 * 60) return minuteOfDay >= 8 * 60 + 30 ? 'pre_open' : 'closed'
  if (minuteOfDay === twLotFirstMatchMinute('odd_lot', now.getTime())) return 'odd_lot_first_match'
  if (minuteOfDay < 13 * 60) return 'continuous'
  if (minuteOfDay <= 13 * 60 + 30) return 'close_window'
  if (status.delayedClose && minuteOfDay <= 13 * 60 + 33) return 'delayed_close'
  return 'closed'
}

export function resolveTwEquityPriceBand(
  referencePrice: number,
  options: { limitPct?: number; unrestricted?: boolean } = {},
): TwEquityPriceBand {
  const reference = Number(referencePrice)
  const limitPct = Math.max(0, Math.min(0.2, Number(options.limitPct ?? 0.1)))
  const unrestricted = options.unrestricted === true
  if (!Number.isFinite(reference) || reference <= 0) {
    return { referencePrice: 0, limitUp: null, limitDown: null, limitPct, unrestricted }
  }
  if (unrestricted) {
    return { referencePrice: reference, limitUp: null, limitDown: null, limitPct, unrestricted }
  }
  return {
    referencePrice: reference,
    limitUp: snapToTwPriceTick(reference * (1 + limitPct), 'floor'),
    limitDown: snapToTwPriceTick(reference * (1 - limitPct), 'ceil'),
    limitPct,
    unrestricted,
  }
}

/** Closed at or below the session's down-limit price (reference band, ceil to tick). */
export function isTwEquityLimitDownClose(
  close: number,
  referencePrice: number,
  options: { limitPct?: number; unrestricted?: boolean } = {},
): boolean {
  const price = Number(close)
  const limitDown = resolveTwEquityPriceBand(referencePrice, options).limitDown
  return limitDown != null && Number.isFinite(price) && price > 0 && price <= limitDown
}

export function normalizeTwEquityStopPrice(price: number, band?: TwEquityPriceBand | null): number {
  const normalized = snapToTwPriceTick(price, 'floor')
  if (!band || band.unrestricted) return normalized
  return Math.max(band.limitDown ?? normalized, Math.min(band.limitUp ?? normalized, normalized))
}

export function normalizeTwEquityTargetPrice(price: number, band?: TwEquityPriceBand | null): number {
  const normalized = snapToTwPriceTick(price, 'ceil')
  if (!band || band.unrestricted) return normalized
  return Math.max(band.limitDown ?? normalized, Math.min(band.limitUp ?? normalized, normalized))
}

/**
 * Before a lot's first match of the day the visible depth is a call-auction queue (no trade has
 * happened), not executable depth. After it, a book is executable when its source time is after the
 * first match, or when it is a carried-over static book (quote_session_static_book: unchanged depth,
 * live stream) that the proxy confirmed after the first match plus the deferred-opening window.
 */
export function resolveTwLotFirstMatchGate(input: {
  lotType: TwOrderLotType
  nowMs: number
  bookSourceTime: string | null | undefined
  bookConfirmationMode?: string | null
  bookConfirmedAt?: string | null
}): { allowed: boolean; reason: string } {
  if (!Number.isFinite(input.nowMs)) return { allowed: false, reason: 'tw_equity_execution_clock_invalid' }
  const firstMatch = twLotFirstMatchMinute(input.lotType, input.nowMs) * 60_000
  const nowShifted = input.nowMs + TW_OFFSET_MS
  const nowDay = Math.floor(nowShifted / TW_DAY_MS)
  if (nowShifted - nowDay * TW_DAY_MS < firstMatch) {
    return {
      allowed: false,
      reason: input.lotType === 'odd_lot' ? 'tw_equity_odd_lot_waiting_first_match' : 'tw_equity_board_lot_waiting_open_match',
    }
  }
  const sourceMs = input.bookSourceTime ? Date.parse(input.bookSourceTime) : NaN
  if (!Number.isFinite(sourceMs)) return { allowed: false, reason: 'tw_equity_book_source_time_missing' }
  const sourceShifted = sourceMs + TW_OFFSET_MS
  const sourceDay = Math.floor(sourceShifted / TW_DAY_MS)
  if (sourceDay !== nowDay) return { allowed: false, reason: 'tw_equity_book_predates_first_match' }
  if (sourceShifted - sourceDay * TW_DAY_MS >= firstMatch) return { allowed: true, reason: 'tw_equity_book_after_first_match' }
  const confirmedMs = input.bookConfirmedAt ? Date.parse(input.bookConfirmedAt) : NaN
  const confirmedShifted = confirmedMs + TW_OFFSET_MS
  if (input.bookConfirmationMode === 'quote_session_static_book' && Number.isFinite(confirmedMs)
    && confirmedMs <= input.nowMs && Math.floor(confirmedShifted / TW_DAY_MS) === nowDay
    && confirmedShifted - nowDay * TW_DAY_MS >= firstMatch + TW_FIRST_MATCH_CARRYOVER_SETTLE_MS) {
    return { allowed: true, reason: 'tw_equity_static_book_confirmed_after_first_match' }
  }
  return { allowed: false, reason: 'tw_equity_book_predates_first_match' }
}

export function resolveTwEquityExecutionGate(params: {
  now?: Date
  lotType: TwOrderLotType
  marketDataLotType?: TwOrderLotType | null
  status?: TwEquityTradingStatus
  // Book that will price the fill; when given it must be executable after the lot's first match.
  bookSourceTime?: string | null
  bookConfirmationMode?: string | null
  bookConfirmedAt?: string | null
}): TwEquityExecutionGate {
  const status = params.status ?? {}
  const now = params.now ?? paperExecutionDate()
  const phase = resolveTwEquitySessionPhase(now, status)
  const requiresDedicatedOddLotBook = params.lotType === 'odd_lot'
  if (status.suspended || status.halted) {
    return { allowed: false, phase, reason: 'tw_equity_suspended_or_halted', requiresDedicatedOddLotBook }
  }
  if (status.disposition) {
    return { allowed: false, phase, reason: 'tw_equity_disposition_execution_block', requiresDedicatedOddLotBook }
  }
  if (status.fullCashDelivery) {
    return { allowed: false, phase, reason: 'tw_equity_full_cash_delivery_execution_block', requiresDedicatedOddLotBook }
  }
  if (!['continuous', 'odd_lot_first_match', 'close_window', 'delayed_close'].includes(phase)) {
    return { allowed: false, phase, reason: 'tw_equity_market_closed', requiresDedicatedOddLotBook }
  }
  if (requiresDedicatedOddLotBook && twParts(now).minuteOfDay < twLotFirstMatchMinute('odd_lot', now.getTime())) {
    return { allowed: false, phase, reason: 'tw_equity_odd_lot_waiting_first_match', requiresDedicatedOddLotBook }
  }
  if (requiresDedicatedOddLotBook && params.marketDataLotType !== 'odd_lot') {
    return { allowed: false, phase, reason: 'tw_equity_odd_lot_book_required', requiresDedicatedOddLotBook }
  }
  if (params.bookSourceTime !== undefined) {
    const firstMatch = resolveTwLotFirstMatchGate({
      lotType: params.lotType, nowMs: now.getTime(), bookSourceTime: params.bookSourceTime,
      bookConfirmationMode: params.bookConfirmationMode, bookConfirmedAt: params.bookConfirmedAt,
    })
    if (!firstMatch.allowed) return { allowed: false, phase, reason: firstMatch.reason, requiresDedicatedOddLotBook }
  }
  return { allowed: true, phase, reason: 'tw_equity_execution_allowed', requiresDedicatedOddLotBook }
}

export function twEquityRiskTicks(entryPrice: number, stopPrice: number): number | null {
  const entry = Number(entryPrice)
  const stop = Number(stopPrice)
  if (!Number.isFinite(entry) || !Number.isFinite(stop) || entry <= stop || stop <= 0) return null
  return Math.max(1, Math.round((entry - stop) / getTwTickSize(stop)))
}
