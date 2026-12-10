import { quoteBelongsToSession } from './paperValuationDate'
import { paperExecutionNow, paperExecutionDate, paperAccountId } from './paperExecutionScope'
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { batchGetIntradayOHLC } from './paperIntradayData'
import { brokerQuoteWindow } from './twMarketSession'

export const INTRADAY_PRICE_PREFIX = 'intraday:price:'
// Storage lifetime for the last observed intraday trade. Execution callers
// still enforce their short freshness window through getFreshIntradayPriceMap.
export const INTRADAY_PRICE_TTL_SECONDS = 18 * 60 * 60
export const INTRADAY_PRICE_DISPLAY_MAX_AGE_MS = 90_000
export const POST_CLOSE_PRICE_PREFIX = 'postclose:price:'
export const POST_CLOSE_PRICE_TTL_SECONDS = 18 * 60 * 60

export type PostClosePriceSnapshot = {
  symbol: string
  price: number
  source: string
  trade_date: string
  quote_time?: string
  updated_at: string
}

export type IntradayPriceSnapshot = {
  symbol: string
  price: number
  reference_price?: number | null
  source: string
  quote_time: string | null
  updated_at: string
  as_of: string
}

export type PostClosePriceRefreshResult = {
  tradeDate: string
  requested: number
  refreshed: number
  failed: number
  prices: Map<string, PostClosePriceSnapshot>
  /** O04: quotes that came back with a price but do not belong to tradeDate; never used as marks. */
  rejected: Map<string, { price: number; source: string; quote_time: string | null }>
  summary: string
}

function twToday(): string {
  return new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
}

function finitePositive(value: unknown): number | null {
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) && n > 0 ? n : null
}

function snapshotAsOfMs(snapshot: Pick<IntradayPriceSnapshot, 'quote_time' | 'updated_at'>): number {
  const sourceTimeMs = snapshot.quote_time ? Date.parse(snapshot.quote_time) : Number.NaN
  if (Number.isFinite(sourceTimeMs)) return sourceTimeMs
  return Date.parse(snapshot.updated_at)
}

function parsePostCloseSnapshot(raw: unknown): PostClosePriceSnapshot | null {
  if (!raw || typeof raw !== 'string') return null
  try {
    const parsed = JSON.parse(raw) as Partial<PostClosePriceSnapshot>
    const symbol = String(parsed.symbol ?? '').trim()
    const price = finitePositive(parsed.price)
    const tradeDate = String(parsed.trade_date ?? '').slice(0, 10)
    if (!symbol || price == null || !/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) return null
    return {
      symbol,
      price,
      source: String(parsed.source ?? 'post_close_quote'),
      trade_date: tradeDate,
      updated_at: String(parsed.updated_at ?? ''),
    }
  } catch {
    return null
  }
}

export async function putIntradayPrice(
  kv: KVNamespace,
  symbol: string,
  price: number,
  ttlSeconds = INTRADAY_PRICE_TTL_SECONDS,
  metadata: { source?: string; quoteTime?: string | null; updatedAt?: string; referencePrice?: number | null } = {},
): Promise<void> {
  const updatedAt = metadata.updatedAt ?? paperExecutionDate().toISOString()
  const quoteTime = metadata.quoteTime ?? null
  const asOfMs = snapshotAsOfMs({ quote_time: quoteTime, updated_at: updatedAt })
  const snapshot: IntradayPriceSnapshot = {
    symbol,
    price,
    reference_price: finitePositive(metadata.referencePrice),
    source: metadata.source ?? 'shioaji',
    quote_time: quoteTime,
    updated_at: updatedAt,
    as_of: new Date(asOfMs).toISOString(),
  }
  await kv.put(`${INTRADAY_PRICE_PREFIX}${symbol}`, JSON.stringify(snapshot), { expirationTtl: ttlSeconds })
}

export async function getFreshIntradayPriceMap(
  kv: KVNamespace,
  symbols: string[],
  maxAgeMs = INTRADAY_PRICE_DISPLAY_MAX_AGE_MS,
  nowMs = paperExecutionNow(),
): Promise<Map<string, IntradayPriceSnapshot>> {
  return getIntradayPriceMap(kv, symbols, maxAgeMs, nowMs)
}

export async function getIntradayPriceMap(
  kv: KVNamespace,
  symbols: string[],
  maxAgeMs = INTRADAY_PRICE_TTL_SECONDS * 1000,
  nowMs = paperExecutionNow(),
): Promise<Map<string, IntradayPriceSnapshot>> {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol ?? '').trim()).filter(Boolean))]
  const rows = await Promise.all(uniqueSymbols.map((symbol) => kv.get(`${INTRADAY_PRICE_PREFIX}${symbol}`)))
  const out = new Map<string, IntradayPriceSnapshot>()
  for (let i = 0; i < uniqueSymbols.length; i += 1) {
    const raw = rows[i]
    if (!raw) continue
    try {
      const parsed = JSON.parse(raw) as Partial<IntradayPriceSnapshot>
      const price = finitePositive(parsed.price)
      const updatedAtMs = Date.parse(String(parsed.updated_at ?? ''))
      const quoteTime = parsed.quote_time ? String(parsed.quote_time) : null
      const asOfMs = snapshotAsOfMs({ quote_time: quoteTime, updated_at: String(parsed.updated_at ?? '') })
      if (price == null || !Number.isFinite(updatedAtMs) || !Number.isFinite(asOfMs) || nowMs - asOfMs > maxAgeMs || asOfMs > nowMs + 5_000) continue
      out.set(uniqueSymbols[i], {
        symbol: uniqueSymbols[i],
        price,
        reference_price: finitePositive(parsed.reference_price),
        source: String(parsed.source ?? 'shioaji'),
        quote_time: quoteTime,
        updated_at: new Date(updatedAtMs).toISOString(),
        as_of: new Date(asOfMs).toISOString(),
      })
    } catch {
      // Legacy scalar values have no as-of timestamp and are never realtime-authoritative.
    }
  }
  return out
}

export async function putPostClosePrice(
  kv: KVNamespace,
  snapshot: PostClosePriceSnapshot,
  ttlSeconds = POST_CLOSE_PRICE_TTL_SECONDS,
): Promise<void> {
  await kv.put(`${POST_CLOSE_PRICE_PREFIX}${snapshot.symbol}`, JSON.stringify(snapshot), { expirationTtl: ttlSeconds })
}

export async function getPostClosePriceMap(
  kv: KVNamespace,
  symbols: string[],
  tradeDate = twToday(),
): Promise<Map<string, PostClosePriceSnapshot>> {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol ?? '').trim()).filter(Boolean))]
  const rows = await Promise.all(uniqueSymbols.map((symbol) => kv.get(`${POST_CLOSE_PRICE_PREFIX}${symbol}`)))
  const out = new Map<string, PostClosePriceSnapshot>()
  for (let i = 0; i < uniqueSymbols.length; i += 1) {
    const parsed = parsePostCloseSnapshot(rows[i])
    if (!parsed || parsed.trade_date !== tradeDate) continue
    out.set(uniqueSymbols[i], parsed)
  }
  return out
}

export async function refreshOpenPositionPostClosePriceCache(
  env: Pick<Bindings, 'DB' | 'KV' | 'SHIOAJI_PROXY_URL' | 'PROXY_SERVICE_TOKEN'>,
  options: { tradeDate?: string; additionalSymbols?: string[] } = {},
): Promise<PostClosePriceRefreshResult> {
  const tradeDate = options.tradeDate ?? twToday()
  const { results } = await paperDomainDatabase(env).prepare(
    'SELECT symbol FROM paper_positions WHERE account_id=? AND shares>0',
  ).bind(paperAccountId()).all<{ symbol: string }>()
  const symbols = [...new Set([...(results ?? []).map((row) => String(row.symbol ?? '').trim()).filter(Boolean),
    ...(options.additionalSymbols ?? [])])]
  if (!symbols.length) {
    return {
      tradeDate,
      requested: 0,
      refreshed: 0,
      failed: 0,
      prices: new Map(),
      rejected: new Map(),
      summary: `post_close_price_cache_refreshed=0/0 date=${tradeDate}`,
    }
  }

  const brokerWindow = await brokerQuoteWindow(env.KV, tradeDate)
  const quoteMap = await batchGetIntradayOHLC(symbols, {
    SHIOAJI_PROXY_URL: brokerWindow.open ? env.SHIOAJI_PROXY_URL : undefined,
    PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
  })
  const updatedAt = paperExecutionDate().toISOString()
  const rejected = new Map<string, { price: number; source: string; quote_time: string | null }>()
  for (const symbol of symbols) {
    const quote = quoteMap.get(symbol)
    const price = finitePositive(quote?.last)
    if (price != null && !quoteBelongsToSession(quote?.quoteTime, tradeDate)) {
      rejected.set(symbol, { price, source: quote?.source ?? 'unknown', quote_time: quote?.quoteTime ?? null })
    }
  }
  const snapshots = symbols
    .map((symbol): PostClosePriceSnapshot | null => {
      const quote = quoteMap.get(symbol)
      const price = finitePositive(quote?.last)
      if (price == null || !quoteBelongsToSession(quote?.quoteTime, tradeDate)) return null
      return {
        symbol,
        price,
        source: quote?.source ? `post_close_${quote.source}` : 'post_close_quote',
        trade_date: tradeDate,
        quote_time: quote!.quoteTime,
        updated_at: updatedAt,
      } satisfies PostClosePriceSnapshot
    })
    .filter((snapshot): snapshot is PostClosePriceSnapshot => Boolean(snapshot))
  const writes = await Promise.allSettled(snapshots.map((snapshot) => putPostClosePrice(env.KV, snapshot)))
  const prices = new Map<string, PostClosePriceSnapshot>()
  let refreshed = 0
  for (let i = 0; i < snapshots.length; i += 1) {
    if (writes[i]?.status !== 'fulfilled') continue
    refreshed += 1
    prices.set(snapshots[i].symbol, snapshots[i])
  }
  const failed = symbols.length - refreshed
  const sourceCounts = [...prices.values()].reduce<Record<string, number>>((acc, snapshot) => {
    acc[snapshot.source] = (acc[snapshot.source] ?? 0) + 1
    return acc
  }, {})
  const sourceSummary = Object.entries(sourceCounts)
    .map(([source, count]) => `${source}:${count}`)
    .join(',')
  const brokerQuoteToken = brokerWindow.open ? 'used' : `skipped:${brokerWindow.reason}`
  return {
    tradeDate,
    requested: symbols.length,
    refreshed,
    failed,
    prices,
    rejected,
    summary: `post_close_price_cache_refreshed=${refreshed}/${symbols.length} date=${tradeDate}${failed ? ` failed=${failed}` : ''}${sourceSummary ? ` sources=${sourceSummary}` : ''} broker_quote=${brokerQuoteToken}`,
  }
}

export async function clearOpenPositionIntradayPriceCache(
  env: Pick<Bindings, 'DB' | 'KV'>,
  accountId = paperAccountId(),
): Promise<string> {
  const { results } = await paperDomainDatabase(env).prepare(
    'SELECT symbol FROM paper_positions WHERE account_id=? AND shares>0',
  ).bind(accountId).all<{ symbol: string }>()

  const symbols = [...new Set((results ?? []).map((row) => String(row.symbol ?? '').trim()).filter(Boolean))]
  const deletes = await Promise.allSettled(
    symbols.map((symbol) => env.KV.delete(`${INTRADAY_PRICE_PREFIX}${symbol}`)),
  )
  const cleared = deletes.filter((result) => result.status === 'fulfilled').length
  const failed = deletes.length - cleared
  return `intraday_price_cache_cleared=${cleared}/${symbols.length}${failed ? ` failed=${failed}` : ''}`
}
