import { normalizeShioajiSnapshot } from './paperIntradayData'

export function displayQuoteSymbols(value: string): string[] {
  const symbols = [...new Set(value.split(',').filter(Boolean))].sort()
  if (symbols.length > 20 || symbols.some(s => !/^[0-9]{4,6}[A-Z]?$/.test(s))) throw new Error('invalid_display_symbols')
  return symbols
}

/** Read-only display projection. Never write execution KV, confirm a quote or create an order. */
export function projectDisplayQuotes(data: Record<string, unknown>, symbols: string[], nowMs: number) {
  const prices: Record<string, {price:number;reference_price:number|null;as_of:string;source:string}> = {}
  for (const symbol of symbols) {
    const quote = normalizeShioajiSnapshot(data[symbol], {includeExecutableBook:false})
    const observed = Date.parse(quote?.quoteTime ?? '')
    if (!quote || !Number.isFinite(observed) || observed>nowMs || nowMs-observed>90_000) continue
    // TickSTKv1 reports price_chg rather than an explicit reference_price.
    const raw = data[symbol] as Record<string, unknown>
    const change = raw.price_chg
    const derived = typeof change === 'number' && Number.isFinite(change) ? quote.last - change : null
    const reference = quote.referencePrice ?? (derived != null && derived > 0 ? Number(derived.toFixed(6)) : null)
    prices[symbol] = {price:quote.last,reference_price:reference,as_of:new Date(observed).toISOString(),source:'shioaji_streaming_display'}
  }
  return prices
}

export const DISPLAY_MARKET_KEYS = ['taiex', 'otc', 'txf'] as const
export type DisplayMarketKey = typeof DISPLAY_MARKET_KEYS[number]
export interface DisplayMarketTicker { price: number; change: number | null; change_pct: number | null; as_of: string; code: string | null }
export type DisplayMarket = Record<DisplayMarketKey, DisplayMarketTicker | null>

const DISPLAY_MARKET_MAX_AGE_MS = 15 * 60_000

function finiteOrNull(value: unknown): number | null {
  const n = typeof value === 'string' && value.trim() !== '' ? Number(value) : value
  return typeof n === 'number' && Number.isFinite(n) ? n : null
}

/**
 * Read-only projection of the proxy's TAIEX / OTC / TXF tickers. A missing or old-proxy
 * `market` field, or any malformed entry, becomes null (the UI shows「—」). Entries up to
 * 15 minutes old pass through so the UI can mark them stale; the 90-second rule lives in the UI.
 */
export function projectDisplayMarket(raw: unknown, nowMs: number): DisplayMarket {
  const market: DisplayMarket = { taiex: null, otc: null, txf: null }
  if (!raw || typeof raw !== 'object') return market
  for (const key of DISPLAY_MARKET_KEYS) {
    const entry = (raw as Record<string, unknown>)[key]
    if (!entry || typeof entry !== 'object') continue
    const item = entry as Record<string, unknown>
    const price = finiteOrNull(item.price)
    const observed = Date.parse(typeof item.source_time === 'string' ? item.source_time : '')
    if (price == null || price <= 0 || !Number.isFinite(observed)) continue
    if (observed - nowMs > 5_000 || nowMs - observed > DISPLAY_MARKET_MAX_AGE_MS) continue
    const change = finiteOrNull(item.price_chg)
    const reference = change != null ? price - change : null
    const pct = finiteOrNull(item.change_rate) ?? (change != null && reference != null && reference > 0 ? change / reference * 100 : null)
    market[key] = {
      price,
      change,
      change_pct: pct,
      as_of: new Date(observed).toISOString(),
      code: typeof item.code === 'string' && item.code ? item.code : null,
    }
  }
  return market
}
