import { quoteBelongsToSession, quoteSessionDate } from './paperValuationDate'
import { paperExecutionNow, paperExecutionDate, paperAccountId } from './paperExecutionScope'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { batchGetIntradayOHLC, type YahooFetchOptions, type YahooQuoteFailure } from './paperIntradayData'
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

export type PostClosePriceFailure = {
  reason: string
  yahoo_symbol?: string
  status?: number
}

export type PostClosePriceRefreshResult = {
  tradeDate: string
  requested: number
  refreshed: number
  failed: number
  prices: Map<string, PostClosePriceSnapshot>
  /** O04: quotes that came back with a price but do not belong to tradeDate; never used as marks. */
  rejected: Map<string, { price: number; source: string; quote_time: string | null }>
  failures: Map<string, PostClosePriceFailure>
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
    const quoteTime = typeof parsed.quote_time === 'string' && parsed.quote_time.trim()
      ? parsed.quote_time.trim()
      : undefined
    return {
      symbol,
      price,
      source: String(parsed.source ?? 'post_close_quote'),
      trade_date: tradeDate,
      ...(quoteTime ? { quote_time: quoteTime } : {}),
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

const SYMBOL_MARKET_CHUNK_SIZE = 36

async function loadSymbolMarkets(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  symbols: readonly string[],
): Promise<Map<string, string>> {
  const markets = new Map<string, string>()
  if (!symbols.length) return markets
  try {
    const coreDb = databaseForDataDomain(env, 'core')
    for (let offset = 0; offset < symbols.length; offset += SYMBOL_MARKET_CHUNK_SIZE) {
      const chunk = symbols.slice(offset, offset + SYMBOL_MARKET_CHUNK_SIZE)
      const marks = chunk.map(() => '?').join(',')
      const { results } = await coreDb.prepare(`
        SELECT symbol, COALESCE(listing_market, market) AS market
          FROM stocks
         WHERE symbol IN (${marks})
      `).bind(...chunk).all<{ symbol: string; market: string | null }>()
      for (const row of results ?? []) {
        const symbol = String(row.symbol ?? '').trim()
        const market = String(row.market ?? '').trim().toUpperCase()
        if (symbol && market) markets.set(symbol, market)
      }
    }
  } catch (error) {
    console.warn(`[Price] failed to load stock listing_market from core-db; falling back to .TW->.TWO on 404: ${error}`)
  }
  return markets
}

export async function refreshOpenPositionPostClosePriceCache(
  env: Pick<Bindings, 'DB' | 'KV' | 'SHIOAJI_PROXY_URL' | 'PROXY_SERVICE_TOKEN'> & Partial<Bindings>,
  options: { tradeDate?: string; additionalSymbols?: string[]; yahooOptions?: YahooFetchOptions } = {},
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
      failures: new Map(),
      summary: `post_close_price_cache_refreshed=0/0 date=${tradeDate}`,
    }
  }

  const brokerWindow = await brokerQuoteWindow(env.KV, tradeDate)
  const symbolMarkets = await loadSymbolMarkets(env, symbols)
  const yahooFailures = new Map<string, YahooQuoteFailure>()
  const quoteMap = await batchGetIntradayOHLC(symbols, {
    SHIOAJI_PROXY_URL: brokerWindow.open ? env.SHIOAJI_PROXY_URL : undefined,
    PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
    symbolMarkets,
    onYahooQuoteFailure: (failure) => { yahooFailures.set(failure.symbol, failure) },
    yahooOptions: options.yahooOptions,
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
  const kvWriteFailed = new Set<string>()
  let refreshed = 0
  for (let i = 0; i < snapshots.length; i += 1) {
    if (writes[i]?.status !== 'fulfilled') {
      kvWriteFailed.add(snapshots[i].symbol)
      continue
    }
    refreshed += 1
    prices.set(snapshots[i].symbol, snapshots[i])
  }
  const failures = new Map<string, PostClosePriceFailure>()
  for (const symbol of symbols) {
    if (prices.has(symbol)) continue
    const refused = rejected.get(symbol)
    if (refused) {
      failures.set(symbol, { reason: quoteSessionDate(refused.quote_time) ? 'stale_quote' : 'undated_quote' })
      continue
    }
    const yahooFailure = yahooFailures.get(symbol)
    if (yahooFailure) {
      failures.set(symbol, {
        reason: yahooFailure.reason,
        yahoo_symbol: yahooFailure.yahooSymbol,
        ...(yahooFailure.status != null ? { status: yahooFailure.status } : {}),
      })
      continue
    }
    if (kvWriteFailed.has(symbol)) {
      failures.set(symbol, { reason: 'kv_write_failed' })
      continue
    }
    failures.set(symbol, { reason: 'missing_quote' })
  }
  const failed = symbols.length - refreshed
  const failedSummary = [...failures.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([symbol, detail]) => `${symbol}:${detail.reason}`)
    .join(',')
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
    failures,
    summary: `post_close_price_cache_refreshed=${refreshed}/${symbols.length} date=${tradeDate}${failed ? ` failed=${failed}` : ''}${failedSummary ? ` failures=${failedSummary}` : ''}${sourceSummary ? ` sources=${sourceSummary}` : ''} broker_quote=${brokerQuoteToken}`,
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

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & builder (additive only; D1 runtime untouched).
export function buildPaperIntradaySymbolMarketsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT symbol, COALESCE(listing_market, market) AS market FROM core.stocks WHERE symbol IN (${params})`
}

export const PAPER_INTRADAY_CACHE_OPEN_POSITIONS_PG_SQL =
  'SELECT symbol FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'
