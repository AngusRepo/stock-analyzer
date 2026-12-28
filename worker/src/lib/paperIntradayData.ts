import { paperExecutionFetch, paperExecutionNow } from './paperExecutionScope'
import { isValidTwTickPrice } from './twMarketRules'
import { nonNegativeAge, twDateAt, type ExecutionBookTimingReceipt } from './executionBookTiming'

export interface IntradayOHLC {
  last: number
  low?: number
  high?: number
  open?: number
  referencePrice?: number
  bid?: number
  ask?: number
  bidVolume?: number
  askVolume?: number
  bidPrices?: number[]
  askPrices?: number[]
  bidVolumes?: number[]
  askVolumes?: number[]
  volumeUnit?: 'lots' | 'shares'
  sessionEpoch?: number
  streamHeartbeatAgeMs?: number
  oddLotConnectionAlive?: boolean
  /** False when a read-only fallback quote came from a dead market-data connection (e.g. proxy_disconnected / stream_heartbeat_stale). */
  connectionAlive?: boolean
  boardTradePrice?: number
  boardTradeSourceTime?: string
  boardTradeAgeMs?: number
  /** False when synthesized from an odd-lot 503 board_trade_price (read-only for stop-loss/TP/P9/NAV; never executable). */
  bookUsable?: boolean
  totalVolume?: number
  quoteTime?: string
  lastTradeTime?: string
  confirmationTime?: string
  confirmationMode?: string
  quoteAgeMs?: number
  sourceAgeMs?: number
  timingReceipt?: ExecutionBookTimingReceipt
  source?: 'shioaji' | 'yahoo'
  lotType?: 'board_lot' | 'odd_lot'
}

export type YahooQuoteFailureReason = 'http_404' | 'http_429' | 'timeout' | 'malformed' | `http_${number}` | 'network_error'

export type YahooQuoteFailure = {
  symbol: string
  yahooSymbol: string
  reason: YahooQuoteFailureReason
  status?: number
}

export type YahooFetchOptions = {
  requestTimeoutMs?: number
  retryDelayMs?: number
  totalBudgetMs?: number
}

type IntradayEnv = {
  SHIOAJI_PROXY_URL?: string
  PROXY_SERVICE_TOKEN?: string
  requireBrokerQuote?: boolean
  marketDataLotType?: 'board_lot' | 'odd_lot'
  oddLotBookMaxAgeMs?: number
  oddLotConnectionAliveMaxAgeMs?: number
  oddLotStaleBoardPriceMaxTicks?: number
  symbolMarkets?: ReadonlyMap<string, string | null> | Readonly<Record<string, string | null | undefined>>
  onYahooQuoteFailure?: (failure: YahooQuoteFailure) => void
  yahooOptions?: YahooFetchOptions
  onOrderbookDiagnostic?: (symbol: string, diagnostic: string) => void
  /** Why the monitoring tick fallback (/snapshots, /quotes) had no quote for a symbol. Diagnostics only. */
  onMonitoringQuoteDiagnostic?: (symbol: string, diagnostic: string) => void
}

export type ExecutionOrderbookEnv = Pick<IntradayEnv, 'SHIOAJI_PROXY_URL' | 'PROXY_SERVICE_TOKEN' | 'marketDataLotType' | 'oddLotBookMaxAgeMs' | 'oddLotConnectionAliveMaxAgeMs' | 'oddLotStaleBoardPriceMaxTicks' | 'onOrderbookDiagnostic'>
type NormalizeSnapshotOptions = { includeExecutableBook?: boolean }

function proxyHeaders(env?: IntradayEnv, json = false): Record<string, string> {
  const headers: Record<string, string> = {}
  if (json) headers['Content-Type'] = 'application/json'
  if (env?.PROXY_SERVICE_TOKEN) headers.Authorization = `Bearer ${env.PROXY_SERVICE_TOKEN}`
  return headers
}

function compactOrderbookDiagnostic(symbol: string, payload: any, fallbackStatus?: string, lotType?: string): string {
  const detail = payload?.detail ?? payload?.data ?? payload ?? {}
  const status = String(detail?.status ?? payload?.status ?? fallbackStatus ?? 'unknown').trim()
  const bookLotType = detail?.lot_type ?? lotType
  const parts = [
    `${symbol}:${status}`,
    // HOLDING-ODDLOT-503-DIAG-1130: lot type and confirmation mode separate a stale odd-lot book from one the proxy
    // refused because a board-lot trade tick fell outside it (stream_book_price_disagrees_with_tick).
    bookLotType ? `lot_type=${String(bookLotType).slice(0, 16)}` : null,
    detail?.confirmation_mode ? `confirmation_mode=${String(detail.confirmation_mode).slice(0, 48)}` : null,
    detail?.bidask_subscribed != null ? `bidask_subscribed=${Boolean(detail.bidask_subscribed)}` : null,
    detail?.message ? `message=${String(detail.message).slice(0, 80).replace(/[\s;]+/g, '_')}` : null,
    detail?.quote_age_ms != null ? `age=${detail.quote_age_ms}` : null,
    detail?.symbol_confirmation_age_ms != null ? `symbol_confirmation_age=${detail.symbol_confirmation_age_ms}` : null,
    detail?.source_age_ms != null ? `source_age=${detail.source_age_ms}` : null,
    detail?.stream_heartbeat_age_ms != null ? `stream_heartbeat_age=${detail.stream_heartbeat_age_ms}` : null,
    detail?.odd_lot_connection_alive != null ? `odd_lot_connection_alive=${Boolean(detail.odd_lot_connection_alive)}` : null,
    detail?.odd_lot_book_max_age_ms != null ? `odd_lot_book_max_age=${detail.odd_lot_book_max_age_ms}` : null,
    detail?.board_trade_price != null ? `board_trade_price=${detail.board_trade_price}` : null,
    detail?.board_trade_age_ms != null ? `board_trade_age=${detail.board_trade_age_ms}` : null,
    detail?.max_quote_age_ms != null ? `max=${detail.max_quote_age_ms}` : null,
    detail?.refresh_wait_seconds != null ? `wait=${detail.refresh_wait_seconds}s` : null,
    detail?.source_time ? `source_time=${String(detail.source_time)}` : null,
    detail?.confirmed_at ? `confirmed_at=${String(detail.confirmed_at)}` : null,
    detail?.bid_levels != null ? `bid_levels=${detail.bid_levels}` : null,
    detail?.ask_levels != null ? `ask_levels=${detail.ask_levels}` : null,
    detail?.bidask_event_count != null ? `events=${detail.bidask_event_count}` : null,
    detail?.last_bidask_event_at ? `last_event=${String(detail.last_bidask_event_at)}` : null,
  ].filter(Boolean)
  return parts.join(';')
}

async function readOrderbookDiagnostic(symbol: string, res: Response, lotType?: string): Promise<string> {
  const lot = lotType ? `;lot_type=${lotType}` : ''
  try {
    const text = await res.text()
    if (!text) return `${symbol}:http_${res.status}${lot}`
    try {
      return compactOrderbookDiagnostic(symbol, JSON.parse(text), `http_${res.status}`, lotType)
    } catch {
      return `${symbol}:http_${res.status}${lot};body=${text.slice(0, 120).replace(/[\s;]+/g, '_')}`
    }
  } catch {
    return `${symbol}:http_${res.status}${lot};body_unavailable`
  }
}

/** The fields of a compact diagnostic above: `status`, then each `key=value` part. */
export function orderbookDiagnosticFields(diagnostic: string): Record<string, string> {
  const [head, ...parts] = String(diagnostic ?? '').split(';')
  const fields: Record<string, string> = { status: head.slice(head.indexOf(':') + 1) }
  for (const part of parts) {
    const at = part.indexOf('=')
    if (at > 0) fields[part.slice(0, at)] = part.slice(at + 1)
  }
  return fields
}

/** Proxy orderbook statuses representing a call-auction / stabilization trial match (no real executable book). */
const CALL_AUCTION_ORDERBOOK_STATUSES = ['simtrade_active', 'simtrade_only'] as const
const CALL_AUCTION_ORDERBOOK_STATUS_SET = new Set<string>(CALL_AUCTION_ORDERBOOK_STATUSES)

/** Single source of truth for whether a proxy orderbook status is a call-auction / simtrade state. */
export function isCallAuctionOrderbookStatus(status: string): boolean {
  return CALL_AUCTION_ORDERBOOK_STATUS_SET.has(String(status ?? '').trim().toLowerCase())
}

/**
 * True when a compact orderbook diagnostic (`symbol:status;...`) or serialized event `detail_json`
 * carries a call-auction / simtrade status. Delegates strictly to `CALL_AUCTION_ORDERBOOK_STATUSES`
 * and `isCallAuctionOrderbookStatus`.
 */
export function isCallAuctionDiagnosticText(value: unknown): boolean {
  if (typeof value !== 'string' || !value) return false
  if (isCallAuctionOrderbookStatus(value)) return true
  if (isCallAuctionOrderbookStatus(orderbookDiagnosticFields(value).status)) return true
  const trimmed = value.trimStart()
  if (trimmed.startsWith('{')) {
    try {
      const parsed = JSON.parse(trimmed) as Record<string, unknown> | null
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        if (parsed.simtrade_active === true) return true
        for (const field of [parsed.simtrade_status, parsed.status]) {
          if (typeof field === 'string' && isCallAuctionOrderbookStatus(field)) return true
        }
        if (
          typeof parsed.orderbook_diagnostic === 'string'
          && isCallAuctionOrderbookStatus(orderbookDiagnosticFields(parsed.orderbook_diagnostic).status)
        ) {
          return true
        }
        for (const entry of Object.values(parsed)) {
          if (typeof entry !== 'string') continue
          if (isCallAuctionOrderbookStatus(entry) || isCallAuctionOrderbookStatus(orderbookDiagnosticFields(entry).status)) {
            return true
          }
          const lowerEntry = entry.toLowerCase()
          if (CALL_AUCTION_ORDERBOOK_STATUSES.some((s) => lowerEntry.includes(s))) return true
        }
        return false
      }
    } catch {
      // fall through to substring check on non-JSON text
    }
  }
  const lower = value.toLowerCase()
  return CALL_AUCTION_ORDERBOOK_STATUSES.some((s) => lower.includes(s))
}

/** The proxy's tick-cache error (stale_tick / no_tick and its ages) for each symbol the monitoring read left unquoted. */
function reportMonitoringMisses(symbols: string[], map: Map<string, IntradayOHLC>, json: any, env?: IntradayEnv): void {
  if (!env?.onMonitoringQuoteDiagnostic) return
  const errors = json?.errors && typeof json.errors === 'object' ? json.errors : {}
  for (const symbol of symbols) {
    if (map.has(symbol)) continue
    const error = errors[symbol] ?? { status: json?.data ? 'missing_from_response' : json?.status ?? 'unknown' }
    env.onMonitoringQuoteDiagnostic(symbol,
      compactOrderbookDiagnostic(symbol, { ...error, status: `monitoring_${String(error?.status ?? 'unknown')}` }))
  }
}

function finiteNumber(value: unknown): number | undefined {
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : undefined
}

function finiteTwTickPrice(value: unknown): number | undefined {
  const n = finiteNumber(value)
  return n != null && isValidTwTickPrice(n) ? n : undefined
}

function firstFiniteTwTickPrice(...values: unknown[]): number | undefined {
  for (const value of values) {
    if (Array.isArray(value)) {
      const first = firstFiniteTwTickPrice(...value)
      if (first != null) return first
      continue
    }
    if (value && typeof value === 'object') {
      const obj = value as Record<string, unknown>
      const n = firstFiniteTwTickPrice(obj.price, obj.p, obj.value)
      if (n != null) return n
      continue
    }
    const n = finiteTwTickPrice(value)
    if (n != null) return n
  }
  return undefined
}

function firstFiniteNumber(...values: unknown[]): number | undefined {
  for (const value of values) {
    if (Array.isArray(value)) {
      const first = firstFiniteNumber(...value)
      if (first != null) return first
      continue
    }
    if (value && typeof value === 'object') {
      const obj = value as Record<string, unknown>
      const n = firstFiniteNumber(obj.price, obj.p, obj.value, obj.volume, obj.v)
      if (n != null) return n
      continue
    }
    const n = finiteNumber(value)
    if (n != null) return n
  }
  return undefined
}

export function normalizeShioajiSnapshot(snapshot: any, options: NormalizeSnapshotOptions = {}): IntradayOHLC | null {
  const includeExecutableBook = options.includeExecutableBook !== false
  const low = finiteTwTickPrice(snapshot?.low)
  const high = finiteTwTickPrice(snapshot?.high)
  const open = finiteTwTickPrice(snapshot?.open)
  const referencePrice = firstFiniteTwTickPrice(
    snapshot?.reference_price,
    snapshot?.referencePrice,
    snapshot?.ref_price,
    snapshot?.yesterday_close,
  )
  const bid = includeExecutableBook
    ? firstFiniteTwTickPrice(snapshot?.bid, snapshot?.bid_price, snapshot?.bidPrice, snapshot?.best_bid, snapshot?.bestBid, snapshot?.bid_prices, snapshot?.bids)
    : undefined
  const ask = includeExecutableBook
    ? firstFiniteTwTickPrice(snapshot?.ask, snapshot?.ask_price, snapshot?.askPrice, snapshot?.best_ask, snapshot?.bestAsk, snapshot?.ask_prices, snapshot?.asks)
    : undefined
  const bidVolume = includeExecutableBook
    ? firstFiniteNumber(snapshot?.bid_volume, snapshot?.bidVolume, snapshot?.best_bid_volume, snapshot?.bestBidVolume, snapshot?.bid_volumes)
    : undefined
  const askVolume = includeExecutableBook
    ? firstFiniteNumber(snapshot?.ask_volume, snapshot?.askVolume, snapshot?.best_ask_volume, snapshot?.bestAskVolume, snapshot?.ask_volumes)
    : undefined
  const totalVolume = firstFiniteNumber(snapshot?.total_volume, snapshot?.totalVolume, snapshot?.volume, snapshot?.totalVol)
  const quoteTime = typeof snapshot?.ts === 'string'
    ? snapshot.ts
    : typeof snapshot?.time === 'string'
      ? snapshot.time
      : typeof snapshot?.datetime === 'string'
        ? snapshot.datetime
        : typeof snapshot?.source_time === 'string'
          ? snapshot.source_time
          : typeof snapshot?.updated_at === 'string'
            ? snapshot.updated_at
            : undefined
  let last = firstFiniteTwTickPrice(
    snapshot?.last,
    snapshot?.price,
    snapshot?.last_price,
    snapshot?.trade_price,
    snapshot?.close,
  )
  if (last == null) return null

  if (low != null && last < low) last = low
  if (high != null && last > high) last = high
  if (!isValidTwTickPrice(last)) return null

  return { last, low, high, open, referencePrice, bid, ask, bidVolume, askVolume, totalVolume, quoteTime, source: 'shioaji' }
}

function finitePriceList(value: unknown): number[] {
  if (!Array.isArray(value)) return []
  return value.map((item) => firstFiniteTwTickPrice(item)).filter((item): item is number => item != null).slice(0, 5)
}

function finiteVolumeList(value: unknown): number[] {
  if (!Array.isArray(value)) return []
  return value.map((item) => firstFiniteNumber(item)).filter((item): item is number => item != null).slice(0, 5)
}

function normalizeShioajiOrderbook(payload: any, transport?: Pick<ExecutionBookTimingReceipt, 'requestStartedAtMs' | 'responseReceivedAtMs'>): IntradayOHLC | null {
  const status = String(payload?.status ?? 'ok').trim().toLowerCase()
  if (
    status.startsWith('stale') ||
    isCallAuctionOrderbookStatus(status) ||
    status === 'no_depth' ||
    status === 'empty_depth' ||
    status === 'waiting_callback' ||
    status === 'proxy_disconnected' ||
    status === 'no_contract' ||
    status === 'error'
  ) return null

  const bid = firstFiniteTwTickPrice(payload?.bid, payload?.bid_price, payload?.best_bid, payload?.bestBid, payload?.bid_prices, payload?.bids)
  const ask = firstFiniteTwTickPrice(payload?.ask, payload?.ask_price, payload?.best_ask, payload?.bestAsk, payload?.ask_prices, payload?.asks)
  if (bid == null && ask == null) return null

  const last = firstFiniteTwTickPrice(
    payload?.last,
    payload?.last_price,
    payload?.trade_price,
    payload?.close,
    payload?.price,
    ask,
    bid,
  )
  if (last == null) return null

  const bidVolume = firstFiniteNumber(payload?.bid_volume, payload?.bidVolume, payload?.best_bid_volume, payload?.bestBidVolume, payload?.bid_volumes)
  const askVolume = firstFiniteNumber(payload?.ask_volume, payload?.askVolume, payload?.best_ask_volume, payload?.bestAskVolume, payload?.ask_volumes)
  const bidPrices = finitePriceList(payload?.bid_prices ?? payload?.bids)
  const askPrices = finitePriceList(payload?.ask_prices ?? payload?.asks)
  const bidVolumes = finiteVolumeList(payload?.bid_volumes)
  const askVolumes = finiteVolumeList(payload?.ask_volumes)
  const referencePrice = firstFiniteTwTickPrice(payload?.reference_price, payload?.referencePrice, payload?.ref_price, payload?.yesterday_close)
  const quoteTime = typeof payload?.source_time === 'string'
    ? payload.source_time
    : typeof payload?.quote_time === 'string'
      ? payload.quote_time
      : typeof payload?.timestamp === 'string'
        ? payload.timestamp
        : typeof payload?.updated_at === 'string'
          ? payload.updated_at
          : undefined
  const confirmationTime = typeof payload?.confirmed_at === 'string'
    ? payload.confirmed_at
    : typeof payload?.received_at === 'string'
      ? payload.received_at
      : typeof payload?.updated_at === 'string'
        ? payload.updated_at
          : undefined
  const confirmationMode = typeof payload?.confirmation_mode === 'string' ? payload.confirmation_mode : undefined
  const lastTradeTime = typeof payload?.last_trade_source_time === 'string'
    ? payload.last_trade_source_time : undefined
  const quoteAgeMs = nonNegativeAge(payload?.quote_age_ms)
  const sourceAgeMs = nonNegativeAge(payload?.source_age_ms)
  const timingReceipt = transport && quoteAgeMs != null && sourceAgeMs != null
    ? { ...transport, quoteAgeMs, sourceAgeMs } : undefined

  const lotType = String(payload?.lot_type ?? '').toLowerCase() === 'odd_lot' ? 'odd_lot' : 'board_lot'
  const sessionEpoch = Number.isFinite(Number(payload?.session_epoch)) ? Number(payload.session_epoch) : undefined
  const rawHeartbeatAge = payload?.stream_heartbeat_age_ms ?? payload?.stream_activity_age_ms
  const streamHeartbeatAgeMs = typeof rawHeartbeatAge === 'number'
    && Number.isFinite(rawHeartbeatAge) ? rawHeartbeatAge : undefined
  const oddLotConnectionAlive = typeof payload?.odd_lot_connection_alive === 'boolean'
    ? payload.odd_lot_connection_alive : undefined
  const rawBoardTradePrice = Number(payload?.board_trade_price)
  const boardTradePrice = Number.isFinite(rawBoardTradePrice) && rawBoardTradePrice > 0 ? rawBoardTradePrice : undefined
  const boardTradeSourceTime = typeof payload?.board_trade_source_time === 'string' && payload.board_trade_source_time.trim()
    ? payload.board_trade_source_time.trim() : undefined
  const boardTradeAgeMs = nonNegativeAge(payload?.board_trade_age_ms)
  return {
    last, referencePrice, bid, ask, bidVolume, askVolume,
    bidPrices: bidPrices.length > 0 ? bidPrices : bid == null ? [] : [bid],
    askPrices: askPrices.length > 0 ? askPrices : ask == null ? [] : [ask],
    bidVolumes: bidVolumes.length > 0 ? bidVolumes : bidVolume == null ? [] : [bidVolume],
    askVolumes: askVolumes.length > 0 ? askVolumes : askVolume == null ? [] : [askVolume],
    volumeUnit: lotType === 'board_lot' ? 'lots' : 'shares',
    quoteTime, lastTradeTime, confirmationTime, confirmationMode, quoteAgeMs, sourceAgeMs, timingReceipt,
    source: 'shioaji', lotType, sessionEpoch, streamHeartbeatAgeMs, oddLotConnectionAlive,
    boardTradePrice, boardTradeSourceTime, boardTradeAgeMs, bookUsable: true,
  }
}

/**
 * board#816 SPEC Supplement #3: when an odd-lot orderbook returns 503 (e.g., stale book deviates
 * from board price, >600s cap, connection dead, one-sided book) AND carries a same-TW-day
 * board_trade_price + board_trade_source_time, preserve it as a read-only reference quote for
 * stop-loss / TP / P9 / NAV evaluation only. Bid/ask are intentionally omitted and bookUsable is
 * false so execution paths can never fill against the blocked book.
 */
function extractOddLotReadOnlyReferenceQuote(payload: any, lotType: string): IntradayOHLC | null {
  if (lotType !== 'odd_lot') return null
  const detail = payload?.detail ?? payload?.data ?? payload ?? {}
  const status = String(detail?.status ?? payload?.status ?? '').trim().toLowerCase()
  if (status === 'simtrade_only' || status === 'simtrade_active') return null
  const boardTradePrice = finiteTwTickPrice(detail?.board_trade_price)
  if (boardTradePrice == null) return null
  const boardTradeSourceTime = typeof detail?.board_trade_source_time === 'string' && detail.board_trade_source_time.trim()
    ? detail.board_trade_source_time.trim()
    : undefined
  if (!boardTradeSourceTime) return null
  const parsedMs = Date.parse(boardTradeSourceTime)
  const nowMs = paperExecutionNow()
  if (!Number.isFinite(parsedMs) || parsedMs > nowMs + 5_000) return null
  if (twDateAt(parsedMs) !== twDateAt(nowMs)) return null
  const boardTradeAgeMs = nonNegativeAge(detail?.board_trade_age_ms) ?? Math.max(0, Math.round(nowMs - parsedMs))
  const confirmationMode = String(detail?.confirmation_mode ?? payload?.confirmation_mode ?? '').trim().toLowerCase()
  const connectionDead = (
    detail?.odd_lot_connection_alive === false
    || status === 'proxy_disconnected'
    || status === 'stream_heartbeat_stale'
    || confirmationMode === 'proxy_disconnected'
    || confirmationMode === 'stream_heartbeat_stale'
  )
  return {
    last: boardTradePrice,
    source: 'shioaji',
    lotType: 'odd_lot',
    boardTradePrice,
    boardTradeSourceTime,
    boardTradeAgeMs,
    quoteTime: boardTradeSourceTime,
    lastTradeTime: boardTradeSourceTime,
    bookUsable: false,
    ...(connectionDead ? { connectionAlive: false } : {}),
  }
}

function mergeSnapshotContext(current: IntradayOHLC, snapshot: any): IntradayOHLC {
  const normalized = normalizeShioajiSnapshot(snapshot, { includeExecutableBook: false })
  if (!normalized) return current
  return {
    ...current,
    low: normalized.low ?? current.low,
    high: normalized.high ?? current.high,
    open: normalized.open ?? current.open,
    referencePrice: normalized.referencePrice ?? current.referencePrice,
    totalVolume: normalized.totalVolume ?? current.totalVolume,
  }
}

async function enrichSnapshotContext(
  map: Map<string, IntradayOHLC>,
  symbols: string[],
  env?: IntradayEnv,
): Promise<void> {
  const proxyUrl = env?.SHIOAJI_PROXY_URL
  if (!proxyUrl || map.size === 0) return
  try {
    const res = await paperExecutionFetch(`${proxyUrl}/snapshots`, {
      method: 'POST',
      headers: proxyHeaders(env, true),
      body: JSON.stringify({ symbols }),
      signal: AbortSignal.timeout(10000),
    })
    if (!res.ok) return
    const json = await res.json() as any
    const data = json?.data ?? {}
    for (const [symbol, snapshot] of Object.entries(data)) {
      const current = map.get(symbol)
      if (current) map.set(symbol, mergeSnapshotContext(current, snapshot))
    }
  } catch (e) {
    console.warn(`[Price] snapshot context enrichment failed: ${e}`)
  }
}

async function fetchShioajiMonitoringQuotes(
  symbols: string[],
  env?: IntradayEnv,
): Promise<Map<string, IntradayOHLC>> {
  const map = new Map<string, IntradayOHLC>()
  const proxyUrl = env?.SHIOAJI_PROXY_URL
  if (!proxyUrl || symbols.length === 0) return map

  try {
    const res = await paperExecutionFetch(`${proxyUrl}/snapshots`, {
      method: 'POST',
      headers: proxyHeaders(env, true),
      body: JSON.stringify({ symbols }),
      signal: AbortSignal.timeout(10000),
    })
    if (res.ok) {
      const json = await res.json() as any
      const data = json?.data ?? {}
      for (const [symbol, snapshot] of Object.entries(data)) {
        const normalized = normalizeShioajiSnapshot(snapshot, { includeExecutableBook: false })
        if (normalized) map.set(symbol, normalized)
      }
      reportMonitoringMisses(symbols, map, json, env)
      if (map.size > 0) return map
    } else reportMonitoringMisses(symbols, map, { status: `snapshots_http_${res.status}` }, env)
  } catch (e) {
    reportMonitoringMisses(symbols, map, { status: 'snapshots_fetch_failed' }, env)
    console.warn(`[Price] monitoring /snapshots failed: ${e}`)
  }

  try {
    const res = await paperExecutionFetch(`${proxyUrl}/quotes`, {
      method: 'POST',
      headers: proxyHeaders(env, true),
      body: JSON.stringify({ symbols }),
      signal: AbortSignal.timeout(10000),
    })
    if (res.ok) {
      const json = await res.json() as any
      const data = json?.data ?? {}
      for (const [symbol, quote] of Object.entries(data)) {
        const normalized = normalizeShioajiSnapshot(quote, { includeExecutableBook: false })
        if (normalized) map.set(symbol, normalized)
      }
      reportMonitoringMisses(symbols, map, json, env)
    } else reportMonitoringMisses(symbols, map, { status: `quotes_http_${res.status}` }, env)
  } catch (e) {
    reportMonitoringMisses(symbols, map, { status: 'quotes_fetch_failed' }, env)
    console.warn(`[Price] monitoring /quotes failed: ${e}`)
  }

  return map
}

export async function batchGetIntradayMonitoringOHLC(
  symbols: string[],
  env?: IntradayEnv,
): Promise<Map<string, IntradayOHLC>> {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol ?? '').trim()).filter(Boolean))]
  return fetchShioajiMonitoringQuotes(uniqueSymbols, env)
}

async function fetchSingleOrderbookQuotes(
  symbols: string[],
  env?: IntradayEnv,
  readOnlyFallbacks?: Map<string, IntradayOHLC>,
): Promise<Map<string, IntradayOHLC>> {
  const map = new Map<string, IntradayOHLC>()
  const proxyUrl = env?.SHIOAJI_PROXY_URL
  if (!proxyUrl) return map
  const lotType = env?.marketDataLotType ?? 'board_lot'

  const results = await Promise.allSettled(symbols.map(async (symbol) => {
    const requestStartedAtMs = paperExecutionNow()
    const params = new URLSearchParams({ lot_type: lotType })
    if (lotType === 'odd_lot') {
      if (env?.oddLotBookMaxAgeMs != null) params.set('odd_lot_book_max_age_ms', String(env.oddLotBookMaxAgeMs))
      if (env?.oddLotConnectionAliveMaxAgeMs != null) params.set('odd_lot_connection_alive_max_age_ms', String(env.oddLotConnectionAliveMaxAgeMs))
      if (env?.oddLotStaleBoardPriceMaxTicks != null) params.set('odd_lot_stale_board_price_max_ticks', String(env.oddLotStaleBoardPriceMaxTicks))
    }
    const res = await paperExecutionFetch(`${proxyUrl}/orderbook/${symbol}?${params.toString()}`, {
      headers: proxyHeaders(env),
      signal: AbortSignal.timeout(3000),
    })
    if (!res.ok) {
      let diagnostic: string
      const lot = lotType ? `;lot_type=${lotType}` : ''
      try {
        const text = await res.text()
        if (!text) {
          diagnostic = `${symbol}:http_${res.status}${lot}`
        } else {
          try {
            const parsed = JSON.parse(text)
            diagnostic = compactOrderbookDiagnostic(symbol, parsed, `http_${res.status}`, lotType)
            if (readOnlyFallbacks) {
              const ref = extractOddLotReadOnlyReferenceQuote(parsed, lotType)
              if (ref) readOnlyFallbacks.set(symbol, ref)
            }
          } catch {
            diagnostic = `${symbol}:http_${res.status}${lot};body=${text.slice(0, 120).replace(/[\s;]+/g, '_')}`
          }
        }
      } catch {
        diagnostic = `${symbol}:http_${res.status}${lot};body_unavailable`
      }
      env?.onOrderbookDiagnostic?.(symbol, diagnostic)
      console.warn(`[Price] orderbook unavailable: ${diagnostic}`)
      return
    }
    const json = await res.json() as any
    const payload = json?.data ?? json
    const normalized = normalizeShioajiOrderbook(payload, { requestStartedAtMs, responseReceivedAtMs: paperExecutionNow() })
    if (!normalized) {
      const diagnostic = compactOrderbookDiagnostic(symbol, payload, undefined, lotType)
      env?.onOrderbookDiagnostic?.(symbol, diagnostic)
      console.warn(`[Price] orderbook unavailable: ${diagnostic}`)
      if (readOnlyFallbacks) {
        const ref = extractOddLotReadOnlyReferenceQuote(payload, lotType)
        if (ref) readOnlyFallbacks.set(symbol, ref)
      }
      return
    }
    map.set(symbol, normalized)
  }))

  const failed = results.filter((result) => result.status === 'rejected').length
  if (failed > 0) console.warn(`[Price] orderbook fetch rejected for ${failed}/${symbols.length} symbols`)
  return map
}

async function fetchFreshOrderbookQuotes(
  symbols: string[],
  env?: IntradayEnv,
  readOnlyFallbacks?: Map<string, IntradayOHLC>,
): Promise<Map<string, IntradayOHLC>> {
  const map = new Map<string, IntradayOHLC>()
  const proxyUrl = env?.SHIOAJI_PROXY_URL
  if (!proxyUrl || symbols.length === 0) return map
  const lotType = env?.marketDataLotType ?? 'board_lot'

  try {
    const requestStartedAtMs = paperExecutionNow()
    const bodyPayload: Record<string, unknown> = { symbols, lot_type: lotType }
    if (lotType === 'odd_lot') {
      if (env?.oddLotBookMaxAgeMs != null) bodyPayload.odd_lot_book_max_age_ms = env.oddLotBookMaxAgeMs
      if (env?.oddLotConnectionAliveMaxAgeMs != null) bodyPayload.odd_lot_connection_alive_max_age_ms = env.oddLotConnectionAliveMaxAgeMs
      if (env?.oddLotStaleBoardPriceMaxTicks != null) bodyPayload.odd_lot_stale_board_price_max_ticks = env.oddLotStaleBoardPriceMaxTicks
    }
    const res = await paperExecutionFetch(`${proxyUrl}/orderbooks`, {
      method: 'POST',
      headers: proxyHeaders(env, true),
      body: JSON.stringify(bodyPayload),
      signal: AbortSignal.timeout(10000),
    })
    if (res.ok) {
      const json = await res.json() as any
      const responseReceivedAtMs = paperExecutionNow()
      const data = json?.data ?? {}
      for (const [symbol, payload] of Object.entries(data)) {
        const normalized = normalizeShioajiOrderbook(payload, { requestStartedAtMs, responseReceivedAtMs })
        if (normalized) map.set(symbol, normalized)
        else {
          env?.onOrderbookDiagnostic?.(symbol, compactOrderbookDiagnostic(symbol, payload, 'invalid_book', lotType))
          if (readOnlyFallbacks) {
            const ref = extractOddLotReadOnlyReferenceQuote(payload, lotType)
            if (ref) readOnlyFallbacks.set(symbol, ref)
          }
        }
      }
      const errors = json?.errors && typeof json.errors === 'object' ? Object.entries(json.errors) : []
      for (const [symbol, error] of errors.slice(0, 8)) {
        const diagnostic = compactOrderbookDiagnostic(symbol, error, undefined, lotType)
        env?.onOrderbookDiagnostic?.(symbol, diagnostic)
        console.warn(`[Price] orderbook unavailable: ${diagnostic}`)
      }
      for (const [symbol, error] of errors.slice(8)) env?.onOrderbookDiagnostic?.(symbol, compactOrderbookDiagnostic(symbol, error, undefined, lotType))
      if (readOnlyFallbacks) {
        for (const [symbol, error] of errors) {
          const ref = extractOddLotReadOnlyReferenceQuote(error, lotType)
          if (ref) readOnlyFallbacks.set(symbol, ref)
        }
      }
      if (errors.length > 8) console.warn(`[Price] orderbook unavailable: ${errors.length - 8} additional symbols omitted`)
      return map
    }
    if (res.status !== 404 && res.status !== 405) {
      const body = await res.text().catch(() => '')
      let payload: any = null
      try { payload = JSON.parse(body) } catch { /* Keep the HTTP status if the body is not JSON. */ }
      const detail = payload?.detail ?? payload
      const hasStructuredErrors = detail?.errors != null && typeof detail.errors === 'object' && !Array.isArray(detail.errors)
      const errors = hasStructuredErrors ? Object.entries(detail.errors) : []
      for (const [symbol, error] of errors) {
        env?.onOrderbookDiagnostic?.(symbol, compactOrderbookDiagnostic(symbol, error, undefined, lotType))
        if (readOnlyFallbacks) {
          const ref = extractOddLotReadOnlyReferenceQuote(error, lotType)
          if (ref) readOnlyFallbacks.set(symbol, ref)
        }
      }
      const diagnostic = compactOrderbookDiagnostic('batch', detail, `http_${res.status}`, lotType)
      if (errors.length === 0) for (const symbol of symbols) env?.onOrderbookDiagnostic?.(symbol, diagnostic)
      console.warn(`[Price] batch orderbook unavailable: ${diagnostic}`)
      if (res.status === 503 && errors.length > 0) {
        const erroredSymbols = new Set(errors.map(([symbol]) => symbol))
        const fallbackSymbols = symbols.filter((symbol) => !erroredSymbols.has(symbol))
        if (fallbackSymbols.length === 0) return map
        return fetchSingleOrderbookQuotes(fallbackSymbols, env, readOnlyFallbacks)
      }
    }
  } catch (e) {
    for (const symbol of symbols) env?.onOrderbookDiagnostic?.(symbol, `${symbol}:batch_fetch_failed;lot_type=${lotType}`)
    console.warn(`[Price] batch orderbook failed, fallback single orderbook: ${e}`)
  }

  return fetchSingleOrderbookQuotes(symbols, env, readOnlyFallbacks)
}

/**
 * Execution-only market-data path.
 *
 * This intentionally returns immediately after the streaming orderbook read.
 * Do not add monitoring snapshot fallback or OHLC enrichment here: both can
 * make an otherwise fresh execution book expire before order matching.
 */
export async function batchGetExecutionOrderbooks(
  symbols: string[],
  env?: ExecutionOrderbookEnv,
): Promise<Map<string, IntradayOHLC>> {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol ?? '').trim()).filter(Boolean))]
  return fetchFreshOrderbookQuotes(uniqueSymbols, env)
}

export type OrderbookWatchlistReceipt = {
  status: 'ok' | 'partial' | 'skipped' | 'failed'; lotType: 'board_lot' | 'odd_lot'; requested: number; accepted: number | null
  attempts?: number; ttlSeconds?: number | null; detail?: string
}
/** Registers proxy stream watches; never throws, the receipt says what happened. */
export async function prewarmOrderbookWatchlist(symbols: string[], env: ExecutionOrderbookEnv, lotType: 'board_lot' | 'odd_lot',
  options: { timeoutMs?: number; attempts?: number } = {}): Promise<OrderbookWatchlistReceipt> {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol ?? '').trim()).filter(Boolean))]
  const base = { lotType, requested: uniqueSymbols.length, accepted: null }
  if (!env.SHIOAJI_PROXY_URL) return { ...base, status: 'skipped', detail: 'missing_proxy_url' }
  if (uniqueSymbols.length === 0) return { ...base, status: 'skipped', detail: 'no_symbols' }
  const label = lotType === 'odd_lot' ? 'odd-lot' : 'board-lot'
  const attempts = Math.max(1, options.attempts ?? 1)
  let failure: OrderbookWatchlistReceipt = { ...base, status: 'failed' }
  for (let attempt = 1; attempt <= attempts; attempt++) {
    try {
      const res = await paperExecutionFetch(`${env.SHIOAJI_PROXY_URL.replace(/\/$/, '')}/orderbook/watchlist`, {
        method: 'POST',
        headers: proxyHeaders(env, true),
        body: JSON.stringify({ symbols: uniqueSymbols, lot_type: lotType }),
        signal: AbortSignal.timeout(options.timeoutMs ?? 3000),
      })
      if (!res.ok) {
        console.warn(`[Price] ${label} stream prewarm HTTP ${res.status} attempt=${attempt}/${attempts}`)
        failure = { ...base, status: 'failed', attempts: attempt, detail: `http_${res.status}` }
        continue
      }
      // The proxy echoes the symbols it admitted (watch capacity can reject some).
      let json: { count?: unknown; watch_ttl_seconds?: unknown } | null = null
      try { json = await res.json() as { count?: unknown; watch_ttl_seconds?: unknown } } catch { json = null }
      const accepted = json != null && Number.isFinite(Number(json.count)) ? Number(json.count) : null
      const rawTtl = json?.watch_ttl_seconds
      const ttlSeconds = typeof rawTtl === 'number' && Number.isFinite(rawTtl)
        ? rawTtl
        : typeof rawTtl === 'string' && rawTtl.trim() !== '' && Number.isFinite(Number(rawTtl))
          ? Number(rawTtl)
          : null
      return { ...base, status: accepted != null && accepted < uniqueSymbols.length ? 'partial' : 'ok', accepted, attempts: attempt, ttlSeconds }
    } catch (error) {
      console.warn(`[Price] ${label} stream prewarm failed attempt=${attempt}/${attempts}: ${error}`)
      failure = { ...base, status: 'failed', attempts: attempt, detail: String(error).slice(0, 160) }
    }
  }
  return failure
}

export async function prewarmOddLotOrderbooks(
  symbols: string[],
  env: ExecutionOrderbookEnv,
  options: { timeoutMs?: number; attempts?: number } = {},
): Promise<OrderbookWatchlistReceipt> {
  return prewarmOrderbookWatchlist(symbols, env, 'odd_lot', options)
}

/**
 * Board-lot watches let the proxy subscribe Ticks at its 08:55 watchdog, before the opening auction.
 * The proxy may still be initialising its broker session at 08:30 (cold start), hence 15 s and one retry.
 */
export async function prewarmBoardLotOrderbooks(symbols: string[], env: ExecutionOrderbookEnv): Promise<OrderbookWatchlistReceipt> {
  return prewarmOrderbookWatchlist(symbols, env, 'board_lot', { timeoutMs: 15_000, attempts: 2 })
}

async function enrichMissingOrderbookQuotes(
  map: Map<string, IntradayOHLC>,
  symbols: string[],
  env?: IntradayEnv,
): Promise<void> {
  const proxyUrl = env?.SHIOAJI_PROXY_URL
  if (!proxyUrl) return

  const missingExecutable = symbols.filter((symbol) => {
    const quote = map.get(symbol)
    return quote?.source === 'shioaji' && (quote.bid == null || quote.ask == null)
  })
  if (missingExecutable.length === 0) return

  const results = await Promise.allSettled(missingExecutable.map(async (symbol) => {
    const res = await paperExecutionFetch(`${proxyUrl}/orderbook/${symbol}`, {
      headers: proxyHeaders(env),
      signal: AbortSignal.timeout(3000),
    })
    if (!res.ok) {
      console.warn(`[Price] orderbook enrichment unavailable: ${await readOrderbookDiagnostic(symbol, res)}`)
      return
    }
    const json = await res.json() as any
    const payload = json?.data ?? json
    const status = String(payload?.status ?? 'ok').trim().toLowerCase()
    if (status.startsWith('stale') || status === 'no_depth' || status === 'error') {
      console.warn(`[Price] orderbook enrichment unavailable: ${compactOrderbookDiagnostic(symbol, payload)}`)
      return
    }
    const current = map.get(symbol)
    const normalized = normalizeShioajiSnapshot({
      ...payload,
      last: payload?.last ?? payload?.price ?? current?.last,
      low: payload?.low ?? current?.low,
      high: payload?.high ?? current?.high,
      open: payload?.open ?? current?.open,
      total_volume: payload?.total_volume ?? current?.totalVolume,
    })
    if (!normalized || !current) return
    map.set(symbol, {
      ...current,
      bid: normalized.bid ?? current.bid,
      ask: normalized.ask ?? current.ask,
      bidVolume: normalized.bidVolume ?? current.bidVolume,
      askVolume: normalized.askVolume ?? current.askVolume,
      quoteTime: normalized.quoteTime ?? current.quoteTime,
    })
  }))

  const failed = results.filter((result) => result.status === 'rejected').length
  if (failed > 0) console.warn(`[Price] orderbook enrichment failed for ${failed}/${missingExecutable.length} symbols`)
}

type YahooQuote = { price: number; quoteTime?: string }

const DEFAULT_YAHOO_REQUEST_TIMEOUT_MS = 4_000
const DEFAULT_YAHOO_RETRY_DELAY_MS = 150
const DEFAULT_YAHOO_TOTAL_BUDGET_MS = 12_000
const MAX_YAHOO_TRANSIENT_RETRIES = 1

export function resolveYahooSymbolSuffixes(market?: string | null): readonly ('.TW' | '.TWO')[] {
  const normalized = String(market ?? '').trim().toUpperCase()
  if (normalized === 'TWSE') return ['.TW']
  if (normalized === 'OTC') return ['.TWO']
  return ['.TW', '.TWO']
}

function lookupSymbolMarket(
  symbolMarkets: IntradayEnv['symbolMarkets'],
  symbol: string,
): string | null | undefined {
  if (!symbolMarkets) return undefined
  if (typeof (symbolMarkets as ReadonlyMap<string, string | null | undefined>).get === 'function') {
    return (symbolMarkets as ReadonlyMap<string, string | null | undefined>).get(symbol)
  }
  return (symbolMarkets as Readonly<Record<string, string | null | undefined>>)[symbol]
}

function isYahooTimeoutError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const name = String((error as { name?: unknown }).name ?? '')
  return name === 'TimeoutError' || name === 'AbortError'
}

function isRetryableYahooStatus(status: number): boolean {
  return status === 429 || (status >= 500 && status <= 599)
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return Promise.resolve()
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer)
      resolve()
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * Yahoo chart meta quote. `regularMarketTime` (epoch seconds) is the quote's own time and is the only
 * date evidence kept; without it the quote stays undated so the O04 mark-date guard still refuses it.
 */
export function parseYahooChartQuote(json: any): YahooQuote | null {
  const meta = json?.chart?.result?.[0]?.meta
  const price = Number(meta?.regularMarketPrice)
  if (!Number.isFinite(price) || price <= 0) return null
  const seconds = meta?.regularMarketTime
  const stamp = typeof seconds === 'number' && seconds > 0 ? new Date(seconds * 1000) : null
  const quoteTime = stamp && Number.isFinite(stamp.getTime()) ? stamp.toISOString() : undefined
  return quoteTime ? { price, quoteTime } : { price }
}

type YahooSingleAttemptResult =
  | { ok: true; quote: YahooQuote }
  | { ok: false; reason: YahooQuoteFailureReason; status?: number; retryable: boolean }

async function fetchYahooChartOnce(
  yahooSymbol: string,
  requestTimeoutMs: number,
  budgetSignal: AbortSignal,
): Promise<YahooSingleAttemptResult> {
  if (budgetSignal.aborted) return { ok: false, reason: 'timeout', retryable: false }
  const controller = new AbortController()
  let timer: ReturnType<typeof setTimeout> | undefined
  let onBudgetAbort: (() => void) | undefined
  const timeoutError = Object.assign(new Error(`yahoo_fetch_timeout_${requestTimeoutMs}ms`), { name: 'TimeoutError' })
  const timeoutPromise = new Promise<never>((_, reject) => {
    const triggerTimeout = () => {
      controller.abort(timeoutError)
      reject(timeoutError)
    }
    onBudgetAbort = triggerTimeout
    budgetSignal.addEventListener('abort', triggerTimeout, { once: true })
    timer = setTimeout(triggerTimeout, Math.max(1, requestTimeoutMs))
  })
  timeoutPromise.catch(() => {})

  try {
    const fetchPromise = paperExecutionFetch(
      `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooSymbol)}?interval=1m&range=1d`,
      { headers: { 'User-Agent': 'Mozilla/5.0' }, signal: controller.signal },
    )
    fetchPromise.catch(() => {})
    const res = await Promise.race([fetchPromise, timeoutPromise])
    if (res.status === 404) {
      return { ok: false, reason: 'http_404', status: 404, retryable: false }
    }
    if (res.status === 429) {
      return { ok: false, reason: 'http_429', status: 429, retryable: true }
    }
    if (!res.ok) {
      return {
        ok: false,
        reason: `http_${res.status}`,
        status: res.status,
        retryable: isRetryableYahooStatus(res.status),
      }
    }
    try {
      const jsonPromise = res.json()
      jsonPromise.catch(() => {})
      const json = await Promise.race([jsonPromise, timeoutPromise])
      const quote = parseYahooChartQuote(json)
      if (!quote) return { ok: false, reason: 'malformed', retryable: false }
      return { ok: true, quote }
    } catch (error) {
      if (isYahooTimeoutError(error)) return { ok: false, reason: 'timeout', retryable: true }
      return { ok: false, reason: 'malformed', retryable: false }
    }
  } catch (error) {
    if (isYahooTimeoutError(error)) return { ok: false, reason: 'timeout', retryable: true }
    return { ok: false, reason: 'network_error', retryable: false }
  } finally {
    if (timer !== undefined) clearTimeout(timer)
    if (onBudgetAbort) budgetSignal.removeEventListener('abort', onBudgetAbort)
  }
}

type YahooSymbolResult =
  | { ok: true; quote: YahooQuote }
  | { ok: false; failure: YahooQuoteFailure }

async function fetchYahooQuote(
  symbol: string,
  market: string | null | undefined,
  budgetSignal: AbortSignal,
  options?: YahooFetchOptions,
): Promise<YahooSymbolResult> {
  const requestTimeoutMs = Math.max(1, options?.requestTimeoutMs ?? DEFAULT_YAHOO_REQUEST_TIMEOUT_MS)
  const retryDelayMs = Math.max(0, options?.retryDelayMs ?? DEFAULT_YAHOO_RETRY_DELAY_MS)
  const suffixes = resolveYahooSymbolSuffixes(market)
  let retriesUsed = 0
  let lastFailure: YahooQuoteFailure = {
    symbol,
    yahooSymbol: `${symbol}${suffixes[0]}`,
    reason: 'timeout',
  }

  for (let suffixIndex = 0; suffixIndex < suffixes.length; suffixIndex += 1) {
    const yahooSymbol = `${symbol}${suffixes[suffixIndex]}`
    while (true) {
      if (budgetSignal.aborted) {
        return { ok: false, failure: { symbol, yahooSymbol, reason: 'timeout' } }
      }
      const attempt = await fetchYahooChartOnce(yahooSymbol, requestTimeoutMs, budgetSignal)
      if ('quote' in attempt) return { ok: true, quote: attempt.quote }

      lastFailure = {
        symbol,
        yahooSymbol,
        reason: attempt.reason,
        ...(attempt.status != null ? { status: attempt.status } : {}),
      }
      if (attempt.retryable && retriesUsed < MAX_YAHOO_TRANSIENT_RETRIES && !budgetSignal.aborted) {
        retriesUsed += 1
        if (retryDelayMs > 0) await sleepWithAbort(retryDelayMs, budgetSignal)
        if (!budgetSignal.aborted) continue
      }
      break
    }

    // Only try .TWO fallback when listing market was unknown and .TW returned 404.
    if (lastFailure.reason !== 'http_404') break
  }

  return { ok: false, failure: lastFailure }
}

async function batchFetchYahooQuotes(symbols: string[], env?: IntradayEnv): Promise<Map<string, YahooQuote>> {
  const map = new Map<string, YahooQuote>()
  if (!symbols.length) return map
  console.log(`[Price] Shioaji unavailable, using Yahoo fallback for ${symbols.length} symbols`)
  const totalBudgetMs = Math.max(1, env?.yahooOptions?.totalBudgetMs ?? DEFAULT_YAHOO_TOTAL_BUDGET_MS)
  const budgetController = new AbortController()
  const budgetTimer = setTimeout(() => {
    budgetController.abort(Object.assign(new Error(`yahoo_batch_timeout_${totalBudgetMs}ms`), { name: 'TimeoutError' }))
  }, totalBudgetMs)
  const failures: YahooQuoteFailure[] = []
  const batchSize = 5
  try {
    for (let i = 0; i < symbols.length; i += batchSize) {
      const chunk = symbols.slice(i, i + batchSize)
      const results = await Promise.allSettled(
        chunk.map(async (symbol) => ({
          symbol,
          outcome: await fetchYahooQuote(
            symbol,
            lookupSymbolMarket(env?.symbolMarkets, symbol),
            budgetController.signal,
            env?.yahooOptions,
          ),
        })),
      )
      for (const result of results) {
        if (result.status !== 'fulfilled') continue
        const outcome = result.value.outcome
        if ('quote' in outcome) {
          map.set(result.value.symbol, outcome.quote)
        } else {
          failures.push(outcome.failure)
          env?.onYahooQuoteFailure?.(outcome.failure)
        }
      }
    }
  } finally {
    clearTimeout(budgetTimer)
  }
  if (failures.length > 0) {
    console.warn(
      `[Price] Yahoo fallback failed for ${failures.length}/${symbols.length} symbols: ` +
      failures.map((f) => `${f.symbol}(${f.yahooSymbol}):${f.reason}`).join(', '),
    )
  }
  return map
}

function yahooOHLC(quote: YahooQuote): IntradayOHLC {
  const ohlc: IntradayOHLC = { last: quote.price, low: quote.price, source: 'yahoo' }
  if (quote.quoteTime) ohlc.quoteTime = quote.quoteTime
  return ohlc
}

export async function batchGetIntradayOHLC(
  symbols: string[],
  env?: IntradayEnv,
): Promise<Map<string, IntradayOHLC>> {
  const map = new Map<string, IntradayOHLC>()
  const proxyUrl = env?.SHIOAJI_PROXY_URL
  if (!proxyUrl) {
    if (env?.requireBrokerQuote) {
      console.warn(`[Price] broker quote required; skip Yahoo fallback for ${symbols.length} symbols`)
      return map
    }
    for (const [symbol, quote] of await batchFetchYahooQuotes(symbols, env)) map.set(symbol, yahooOHLC(quote))
    return map
  }

  if (env?.requireBrokerQuote) {
    const readOnlyFallbacks = new Map<string, IntradayOHLC>()
    const orderbookMap = await fetchFreshOrderbookQuotes(symbols, env, readOnlyFallbacks)
    const missingSymbols = symbols.filter((symbol) => !orderbookMap.has(symbol))
    if (missingSymbols.length > 0) {
      const monitoringMap = await fetchShioajiMonitoringQuotes(missingSymbols, env)
      for (const [symbol, quote] of monitoringMap) orderbookMap.set(symbol, quote)
      if (monitoringMap.size > 0) {
        console.warn(
          `[Price] broker quote degraded: ${monitoringMap.size}/${symbols.length} symbols using Shioaji monitoring snapshots without executable book`,
        )
      }
      const stillMissing = missingSymbols.filter((symbol) => !orderbookMap.has(symbol))
      let oddLotReadOnlyCount = 0
      for (const symbol of stillMissing) {
        const refQuote = readOnlyFallbacks.get(symbol)
        if (refQuote) {
          orderbookMap.set(symbol, refQuote)
          oddLotReadOnlyCount += 1
        }
      }
      if (oddLotReadOnlyCount > 0) {
        console.warn(
          `[Price] broker quote degraded: ${oddLotReadOnlyCount}/${symbols.length} odd-lot symbols using 503 board_trade_price read-only reference without executable book`,
        )
      }
    }
    if (orderbookMap.size === 0) {
      console.warn(`[Price] broker quote required; no Shioaji orderbook or monitoring quotes for ${symbols.length} symbols`)
      return orderbookMap
    }
    await enrichSnapshotContext(orderbookMap, symbols, env)
    const sample = [...orderbookMap.entries()].slice(0, 3)
      .map(([symbol, ohlc]) => `${symbol}=bid${ohlc.bid ?? '-'} ask${ohlc.ask ?? '-'} t${ohlc.quoteTime ?? '-'}`)
      .join(', ')
    console.log(`[Price] Shioaji broker quotes: ${orderbookMap.size}/${symbols.length} quotes (${sample})`)
    return orderbookMap
  }

  try {
    const res = await paperExecutionFetch(`${proxyUrl}/snapshots`, {
      method: 'POST',
      headers: proxyHeaders(env, true),
      body: JSON.stringify({ symbols }),
      signal: AbortSignal.timeout(10000),
    })
    if (res.ok) {
      const json = await res.json() as any
      const data = json?.data ?? {}
      for (const [symbol, snapshot] of Object.entries(data)) {
        const normalized = normalizeShioajiSnapshot(snapshot)
        if (normalized) map.set(symbol, normalized)
      }
      if (map.size > 0) {
        await enrichMissingOrderbookQuotes(map, symbols, env)
        const sample = [...map.entries()].slice(0, 3)
          .map(([symbol, ohlc]) => `${symbol}=${ohlc.last}(L${ohlc.low ?? '-'}H${ohlc.high ?? '-'})`)
          .join(', ')
        console.log(`[Price] Shioaji /snapshots OK: ${map.size} quotes (${sample})`)
        return map
      }
    }
  } catch (e) {
    console.warn(`[Price] /snapshots failed, fallback /quotes: ${e}`)
  }

  if (proxyUrl) {
    try {
      const res = await paperExecutionFetch(`${proxyUrl}/quotes`, {
        method: 'POST',
        headers: proxyHeaders(env, true),
        body: JSON.stringify({ symbols }),
        signal: AbortSignal.timeout(10000),
      })
      if (res.ok) {
        const json = await res.json() as any
        const data = json?.data ?? {}
        for (const [symbol, quote] of Object.entries(data)) {
          const normalized = normalizeShioajiSnapshot(quote)
          if (normalized) map.set(symbol, normalized)
        }
        if (map.size > 0) {
          await enrichMissingOrderbookQuotes(map, symbols, env)
          return map
        }
      }
    } catch (e) {
      console.warn(`[Price] /quotes failed, fallback Yahoo: ${e}`)
    }
  }

  if (env?.requireBrokerQuote) {
    console.warn(`[Price] broker quote required; skip Yahoo fallback for ${symbols.length} symbols`)
    return map
  }

  for (const [symbol, quote] of await batchFetchYahooQuotes(symbols, env)) map.set(symbol, yahooOHLC(quote))
  return map
}

export async function batchGetIntradayPrices(
  symbols: string[],
  env?: IntradayEnv,
): Promise<Map<string, number>> {
  const map = new Map<string, number>()
  const proxyUrl = env?.SHIOAJI_PROXY_URL

  if (proxyUrl) {
    try {
      const res = await paperExecutionFetch(`${proxyUrl}/quotes`, {
        method: 'POST',
        headers: proxyHeaders(env, true),
        body: JSON.stringify({ symbols }),
        signal: AbortSignal.timeout(10000),
      })
      if (res.ok) {
        const json = await res.json() as any
        const data = json?.data ?? {}
        for (const [symbol, quote] of Object.entries(data)) {
          const normalized = normalizeShioajiSnapshot(quote)
          if (normalized) map.set(symbol, normalized.last)
        }
        if (map.size > 0) {
          console.log(`[Price] Shioaji OK: ${map.size} quotes (${[...map.entries()].map(([symbol, price]) => `${symbol}=$${price}`).join(', ')})`)
          return map
        }
      }
    } catch (e) {
      console.warn(`[Price] Shioaji failed, fallback Yahoo: ${e}`)
    }
  }

  if (env?.requireBrokerQuote) {
    console.warn(`[Price] broker quote required; skip Yahoo fallback for ${symbols.length} symbols`)
    return map
  }

  for (const [symbol, quote] of await batchFetchYahooQuotes(symbols, env)) map.set(symbol, quote.price)
  return map
}
