/** Minted by the Worker transport, never copied from the broker payload. */
export interface ExecutionBookTimingReceipt {
  requestStartedAtMs: number
  responseReceivedAtMs: number
  quoteAgeMs: number
  sourceAgeMs: number
}

export function nonNegativeAge(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : undefined
}

/** Broker ages use its clock; all elapsed/transport time uses the Worker clock.
 * Charging the entire round trip gives a conservative upper bound on age.
 */
export function executionBookTimingAges(receipt: ExecutionBookTimingReceipt, nowMs: number): {
  quoteAgeMs: number; sourceAgeMs: number; elapsedUpperBoundMs: number
} | null {
  if (![receipt.requestStartedAtMs, receipt.responseReceivedAtMs, nowMs].every(Number.isFinite)
    || receipt.responseReceivedAtMs < receipt.requestStartedAtMs || nowMs < receipt.responseReceivedAtMs
    || nonNegativeAge(receipt.quoteAgeMs) == null || nonNegativeAge(receipt.sourceAgeMs) == null) return null
  const elapsedUpperBoundMs = nowMs - receipt.requestStartedAtMs
  return {
    quoteAgeMs: receipt.quoteAgeMs + elapsedUpperBoundMs,
    sourceAgeMs: receipt.sourceAgeMs + elapsedUpperBoundMs,
    elapsedUpperBoundMs,
  }
}

export function twDateAt(ms: number): string {
  return new Date(ms + 8 * 3600_000).toISOString().slice(0, 10)
}

export type ExecutionBookSource = 'board' | 'odd_lot'

export function executionBookSourceFromLotType(
  lotType: 'board_lot' | 'odd_lot' | null | undefined,
): ExecutionBookSource | null {
  if (lotType === 'odd_lot') return 'odd_lot'
  if (lotType === 'board_lot') return 'board'
  return null
}

/**
 * Quote age in ms for an orderbook observation without inventing or backfilling values.
 * Returns null when the book or its age/timestamps are missing or invalid.
 */
export function executionBookQuoteAgeMs(
  book: {
    timingReceipt?: ExecutionBookTimingReceipt
    quoteAgeMs?: number
    confirmationTime?: string
    quoteTime?: string
  } | null | undefined,
  nowMs: number,
): number | null {
  if (!book || !Number.isFinite(nowMs)) return null
  if (book.timingReceipt) {
    return executionBookTimingAges(book.timingReceipt, nowMs)?.quoteAgeMs ?? null
  }
  if (nonNegativeAge(book.quoteAgeMs) != null) return book.quoteAgeMs!
  const tsText = book.confirmationTime ?? book.quoteTime
  if (typeof tsText === 'string' && tsText.length > 0) {
    const ts = Date.parse(tsText)
    if (Number.isFinite(ts) && nowMs >= ts) return nowMs - ts
  }
  return null
}

/**
 * When a quote was observed, on the Worker clock: from the transport receipt when present (quote age for a static
 * session book, source age otherwise), else from the quote's own timestamp. NaN when it cannot be established.
 */
export function intradayQuoteObservedAtMs(quote: {
  timingReceipt?: ExecutionBookTimingReceipt; confirmationMode?: string; confirmationTime?: string; quoteTime?: string
} | null | undefined, nowMs: number): number {
  const staticBook = quote?.confirmationMode === 'quote_session_static_book'
  if (quote?.timingReceipt) {
    const timing = executionBookTimingAges(quote.timingReceipt, nowMs)
    return nowMs - ((staticBook ? timing?.quoteAgeMs : timing?.sourceAgeMs) ?? NaN)
  }
  return Date.parse(staticBook ? quote?.confirmationTime ?? '' : quote?.quoteTime ?? '')
}
