import type { IntradayOHLC } from './paperIntradayData'
import {
  resolveAuthoritativeBuyExecutionSnapshot,
  type AuthoritativeSourceMaxAgeMs,
  type ExecutionBookObservation,
} from './authoritativeExecutionSnapshot'
import { normalizeFinLabL5Quote, type FinLabL5Quote } from './finlabL5MarketData'

export type ValidatedBookL5Result =
  | { quote: FinLabL5Quote; reason: 'ok' }
  | { quote: null; reason: 'no_book' | 'non_shioaji_source' | 'normalize_failed' | string }

/** The same observation and timing contract feeds pre-allocation L5 and final execution. */
export function shioajiBookObservation(book: IntradayOHLC): ExecutionBookObservation {
  return {
    source:'shioaji_hub',lotType:book.lotType??'board_lot',bid:book.bid??null,ask:book.ask??null,
    bidVolume:book.bidVolume,askVolume:book.askVolume,bidPrices:book.bidPrices,askPrices:book.askPrices,
    bidVolumes:book.bidVolumes,askVolumes:book.askVolumes,volumeUnit:book.volumeUnit,
    sourceTime:book.quoteTime,receivedAt:book.confirmationTime,ageMs:book.quoteAgeMs,
    sessionEpoch:book.sessionEpoch,streamHeartbeatAgeMs:book.streamHeartbeatAgeMs,
    oddLotConnectionAlive:book.oddLotConnectionAlive,
    boardTradePrice:book.boardTradePrice,
    boardTradeSourceTime:book.boardTradeSourceTime,
    confirmationMode:book.confirmationMode,timingReceipt:book.timingReceipt,
  }
}

export function validatedBookL5(
  symbol: string,
  book: IntradayOHLC | undefined,
  maxAgeMs: number,
  sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs,
): ValidatedBookL5Result {
  if (!book) return { quote: null, reason: 'no_book' }
  if (book.source !== 'shioaji') return { quote: null, reason: 'non_shioaji_source' }
  const snapshot = resolveAuthoritativeBuyExecutionSnapshot({
    limitPrice: book.ask ?? NaN,
    lotType: book.lotType ?? 'board_lot',
    maxAgeMs,
    sourceMaxAgeMs,
    observations: [shioajiBookObservation(book)],
  })
  if (snapshot.status !== 'ready') return { quote: null, reason: snapshot.reason }
  const quote = normalizeFinLabL5Quote(symbol, {
    provider: 'shioaji_proxy_live_stream_book',
    lot_type: book.lotType ?? 'board_lot',
    last_price: book.last,
    bid_prices: book.bidPrices,
    ask_prices: book.askPrices,
    bid_volumes: book.bidVolumes,
    ask_volumes: book.askVolumes,
    source_time: book.quoteTime,
    received_at: book.confirmationTime,
  })
  return quote ? { quote: { ...quote, quoteAgeMs: snapshot.ageMs }, reason: 'ok' } : { quote: null, reason: 'normalize_failed' }
}
