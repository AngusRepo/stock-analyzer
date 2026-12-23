import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { getPrevTradingDay } from './paperMarketData'
import { loadCoreStockIdentitiesBySymbols, resolveVenue } from './stockIdentityMarketBridge'
import {
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
  type OfficialRestrictionRefreshStatus,
} from './tradingRestrictions'

/** Card #208 §2.5: reminder threshold (trading days) in daily healthcheck. Reminder only; never blocks trading. */
export const HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS = 20

/** Card #208 §2.2: canonical mark source for confirmed halted holdings valued at prior last traded close. */
export const HALTED_HOLDING_MARK_SOURCE = 'halted_last_close' as const

/** Card #208 §2.3: daily-deduped paper_execution_events reason for skipped orders on a halted holding. */
export const HALTED_HOLDING_NO_ORDER_EVENT_REASON = 'halted_holding_no_order' as const

/** Card #208 §4: KV prefix for intraday same-day reuse of halted-holding D1 checks. */
export const HALTED_HOLDING_INTRADAY_CACHE_PREFIX = 'paper:halted-holdings:v1:'
const HALTED_NO_ORDER_DEDUP_PREFIX = 'paper:halted-no-order:v1:'
const HALTED_INTRADAY_CACHE_TTL_SECONDS = 18 * 60 * 60
const HALTED_NO_ORDER_DEDUP_TTL_SECONDS = 24 * 60 * 60
const HALT_QUERY_CHUNK_SIZE = 80
const MAX_CLOCK_SKEW_MS = 5 * 60_000

export type OfficialHaltSource = 'official.twse_halt' | 'official.tpex_halt'

export interface HaltedHoldingRecord {
  symbol: string
  halt_start_date: string
  official_source: OfficialHaltSource
  /** Real last traded close date (< sessionDate). NEVER overwritten to sessionDate. */
  price_date: string
  last_close: number
  source: typeof HALTED_HOLDING_MARK_SOURCE
  halted_trading_days: number
}

export interface HaltedHoldingEvidence {
  symbol: string
  price: number
  price_date: string
  source: typeof HALTED_HOLDING_MARK_SOURCE
  halt_start_date: string
  official_source: OfficialHaltSource
  halted_trading_days: number
}

export type HaltedHoldingBlockerReason =
  | 'official_halt_source_stale'
  | 'official_halt_source_unreadable'
  | 'halt_market_unknown'
  | 'halt_last_close_missing'
  | 'halt_missing_prior_trading_day'
  | 'halt_corporate_action_during_suspension'
  | 'halt_corporate_action_check_failed'
  | 'halt_price_check_failed'

export interface HaltedHoldingBlocker {
  symbol: string
  reason: HaltedHoldingBlockerReason
  detail: Record<string, unknown>
}

export interface ConfirmedHaltedHoldingsResult {
  sessionDate: string
  halted: Map<string, HaltedHoldingRecord>
  blockers: HaltedHoldingBlocker[]
  cacheHit: boolean
}

export interface HaltedHoldingLiveQuoteLike {
  price?: number | null
  last?: number | null
  lastPrice?: number | null
  volume?: number | null
  totalVolume?: number | null
  quote_time?: string | null
  quoteTime?: string | null
}

export interface ResolveConfirmedHaltedHoldingsInput {
  sessionDate: string
  symbols: readonly string[]
  mode: 'eod' | 'intraday'
  liveQuotes?: ReadonlyMap<string, HaltedHoldingLiveQuoteLike>
  eodCloseMarks?: ReadonlyMap<string, { price: number; date: string }>
  /** Reuse D1 halt/prior-close/corporate-action verification within the same trading session (intraday). */
  reuseIntradayCache?: boolean
  refreshTtlMs?: number
}

interface ActiveHaltDbRow {
  symbol: string
  restriction_type: string
  market_segment: string | null
  start_date: string | null
  end_date: string | null
  source: string
  source_date: string
}

interface IntradayCachedHaltPayload {
  schema_version: 'halted-holdings-cache-v1'
  session_date: string
  symbols_key: string
  refresh_fingerprint: string
  records: HaltedHoldingRecord[]
  blockers: HaltedHoldingBlocker[]
}

const isolateIntradayCache = new WeakMap<KVNamespace, Map<string, IntradayCachedHaltPayload>>()

function isIsoDate(value: unknown): value is string {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value)
}

function positiveFinite(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : null
}

function isMissingTableError(error: unknown): boolean {
  return /no such table/i.test(String(error))
}

/**
 * Map a stock's canonical listing venue to its official exchange halt source.
 * Returns null for unknown/unsupported venues (fail-closed).
 */
export function officialHaltSourceForVenue(venue: string | null | undefined): OfficialHaltSource | null {
  const normalized = String(venue ?? '').trim().toUpperCase()
  if (normalized === 'TWSE' || normalized === 'LISTED') return 'official.twse_halt'
  if (normalized === 'OTC' || normalized === 'TPEX') return 'official.tpex_halt'
  return null
}

/**
 * Reuses the existing per-source official restriction freshness semantics from
 * `tradingRestrictions.ts` (`market:trading_restrictions:refresh_status`,
 * `market:trading_restrictions:checked_at`, default 12h refresh TTL).
 */
export function isOfficialHaltSourceFresh(
  refreshStatus: OfficialRestrictionRefreshStatus | null,
  checkedAt: string | null,
  source: OfficialHaltSource,
  sessionDate: string,
  nowMs: number,
  refreshTtlMs = OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS,
): { fresh: boolean; reason: string | null; statusDate: string | null; checkedAt: string | null } {
  if (!refreshStatus || typeof refreshStatus !== 'object') {
    return { fresh: false, reason: 'refresh_status_missing', statusDate: null, checkedAt }
  }
  const hasUnresolvedFailure = refreshStatus.trade_date === sessionDate
    && Boolean(refreshStatus.source_failed_at?.[source])
  if (hasUnresolvedFailure) {
    return {
      fresh: false,
      reason: 'official_halt_source_failed_today',
      statusDate: refreshStatus.source_dates?.[source] ?? null,
      checkedAt: refreshStatus.checked_at ?? checkedAt,
    }
  }
  const statusDate = refreshStatus.source_dates?.[source]
    ?? (refreshStatus.status === 'success' ? (refreshStatus.trade_date ?? null) : null)
  if (!isIsoDate(statusDate) || statusDate < sessionDate) {
    return {
      fresh: false,
      reason: 'official_halt_source_date_stale',
      statusDate: statusDate ?? null,
      checkedAt: refreshStatus.checked_at ?? checkedAt,
    }
  }
  const effectiveCheckedAt = refreshStatus.checked_at ?? checkedAt ?? null
  const checkedAtMs = effectiveCheckedAt ? Date.parse(effectiveCheckedAt) : Number.NaN
  if (!Number.isFinite(checkedAtMs)) {
    return { fresh: false, reason: 'official_halt_checked_at_missing', statusDate, checkedAt: effectiveCheckedAt }
  }
  if (checkedAtMs > nowMs + MAX_CLOCK_SKEW_MS || nowMs - checkedAtMs > refreshTtlMs) {
    return { fresh: false, reason: 'official_halt_refresh_ttl_expired', statusDate, checkedAt: effectiveCheckedAt }
  }
  return { fresh: true, reason: null, statusDate, checkedAt: effectiveCheckedAt }
}

/**
 * Indexed lookup against `canonical_trading_restrictions` restricted strictly to held symbols.
 * Uses PRIMARY KEY `(symbol, restriction_type, source, source_date)` / `idx_canonical_trading_restrictions_symbol`
 * (0 table SCAN; verified by EXPLAIN QUERY PLAN unit test).
 */
export function buildActiveHaltLookupSql(symbolCount: number): string {
  if (!Number.isSafeInteger(symbolCount) || symbolCount < 1 || symbolCount > HALT_QUERY_CHUNK_SIZE) {
    throw new RangeError(`invalid_halt_lookup_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, () => '?').join(', ')
  return `
    SELECT symbol, restriction_type, market_segment, start_date, end_date, source, source_date
      FROM canonical_trading_restrictions
     WHERE symbol IN (${placeholders})
       AND restriction_type = 'halted'
       AND source IN ('official.twse_halt', 'official.tpex_halt')
       AND active = 1
       AND start_date IS NOT NULL
       AND start_date <= ?
       AND (end_date IS NULL OR end_date >= ?)
     ORDER BY symbol, source_date DESC
  `
}

/**
 * Count Taiwan trading days inclusive in `[startDate, endDate]`, skipping weekends and `holiday:{date}` KV keys.
 */
export async function countTradingDaysInclusive(
  startDate: string,
  endDate: string,
  kv?: KVNamespace,
): Promise<number> {
  if (!isIsoDate(startDate) || !isIsoDate(endDate) || startDate > endDate) return 0
  let cursor = new Date(`${startDate}T00:00:00.000Z`)
  const endMs = Date.parse(`${endDate}T00:00:00.000Z`)
  let count = 0
  // Guard against unbounded loops for multi-year halts (cap at 5 calendar years ~ 1830 days).
  for (let step = 0; step < 1830 && cursor.getTime() <= endMs; step += 1) {
    const dow = cursor.getUTCDay()
    if (dow !== 0 && dow !== 6) {
      const iso = cursor.toISOString().slice(0, 10)
      const isHoliday = kv ? Boolean(await kv.get(`holiday:${iso}`).catch(() => null)) : false
      if (!isHoliday) count += 1
    }
    cursor = new Date(cursor.getTime() + 86_400_000)
  }
  return count
}

export function toHaltedHoldingEvidence(record: HaltedHoldingRecord): HaltedHoldingEvidence {
  return {
    symbol: record.symbol,
    price: record.last_close,
    price_date: record.price_date,
    source: record.source,
    halt_start_date: record.halt_start_date,
    official_source: record.official_source,
    halted_trading_days: record.halted_trading_days,
  }
}

function hasLiveTradeOrPriceOnSession(
  symbol: string,
  input: ResolveConfirmedHaltedHoldingsInput,
): boolean {
  const eod = input.eodCloseMarks?.get(symbol)
  if (eod && eod.date === input.sessionDate && positiveFinite(eod.price) != null) return true
  const live = input.liveQuotes?.get(symbol)
  if (live) {
    const livePrice = positiveFinite(live.last) ?? positiveFinite(live.price) ?? positiveFinite(live.lastPrice)
    const liveVol = positiveFinite(live.totalVolume) ?? positiveFinite(live.volume)
    if (livePrice != null || liveVol != null) return true
  }
  return false
}

async function hasSessionPriceOrVolumeInMarketDb(
  marketDb: D1Database,
  stockId: number,
  symbol: string,
  sessionDate: string,
): Promise<{ traded: boolean; source: string | null }> {
  const spRow = await marketDb.prepare(`
    SELECT close, volume
      FROM stock_prices
     WHERE stock_id = ?
       AND date = ?
     LIMIT 1
  `).bind(stockId, sessionDate).first<{ close: number | null; volume: number | null }>()
  if (spRow && (positiveFinite(spRow.close) != null || positiveFinite(spRow.volume) != null)) {
    return { traded: true, source: 'stock_prices' }
  }
  try {
    const canonicalRow = await marketDb.prepare(`
      SELECT close, volume
        FROM canonical_market_daily
       WHERE stock_id = ?
         AND date = ?
         AND ((close IS NOT NULL AND close > 0) OR (volume IS NOT NULL AND volume > 0))
       LIMIT 1
    `).bind(symbol, sessionDate).first<{ close: number | null; volume: number | null }>()
    if (canonicalRow) {
      return { traded: true, source: 'canonical_market_daily' }
    }
  } catch (error) {
    if (!isMissingTableError(error)) throw error
  }
  return { traded: false, source: null }
}

async function detectCorporateActionsDuringSuspension(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  symbol: string,
  priceDate: string,
  sessionDate: string,
): Promise<Array<{ source: string; kind: string; ex_date: string; action_id?: string | null }>> {
  const findings: Array<{ source: string; kind: string; ex_date: string; action_id?: string | null }> = []
  const paperDb = paperDomainDatabase(env)
  const accountId = paperAccountId()

  // 1. paper_corporate_entitlements_v1 (cash/stock dividends, subscription rights)
  try {
    const ent = await paperDb.prepare(`
      SELECT action_id, kind, ex_date
        FROM paper_corporate_entitlements_v1
       WHERE account_id = ?
         AND symbol = ?
         AND ex_date > ?
         AND ex_date <= ?
       ORDER BY ex_date ASC
    `).bind(accountId, symbol, priceDate, sessionDate).all<{ action_id: string; kind: string; ex_date: string }>()
    if (!ent.success || !Array.isArray(ent.results)) throw new Error('corporate_entitlements_query_failed')
    for (const row of ent.results) {
      findings.push({ source: 'paper_corporate_entitlements_v1', kind: row.kind, ex_date: row.ex_date, action_id: row.action_id })
    }
  } catch (error) {
    if (!isMissingTableError(error)) throw error
  }

  // 2. paper_execution_events corporate_share_conversion (capital reduction / share exchange)
  try {
    const conv = await paperDb.prepare(`
      SELECT trade_date, reason
        FROM paper_execution_events
       WHERE +account_id = CAST(? AS INTEGER)
         AND symbol = ?
         AND event_type = 'corporate_share_conversion'
         AND trade_date > ?
         AND trade_date <= ?
       ORDER BY trade_date ASC
    `).bind(accountId, symbol, priceDate, sessionDate).all<{ trade_date: string; reason: string | null }>()
    if (!conv.success || !Array.isArray(conv.results)) throw new Error('corporate_conversion_query_failed')
    for (const row of conv.results) {
      findings.push({ source: 'paper_execution_events', kind: row.reason ?? 'exchange', ex_date: row.trade_date })
    }
  } catch (error) {
    if (!isMissingTableError(error)) throw error
  }

  // 3. KV market:corporate_actions:v1:<sessionDate> (day's official corporate snapshot)
  if (env.KV) {
    const rawCorp = await env.KV.get(`market:corporate_actions:v1:${sessionDate}`)
    if (rawCorp) {
      const parsed = JSON.parse(rawCorp) as {
        actions?: Array<{ action_id?: string; symbol?: string; kind?: string; ex_date?: string }>
        blockers?: Record<string, string[]>
      }
      for (const action of parsed.actions ?? []) {
        if (action.symbol === symbol && isIsoDate(action.ex_date) && action.ex_date > priceDate && action.ex_date <= sessionDate) {
          findings.push({
            source: 'kv:market:corporate_actions',
            kind: String(action.kind ?? 'corporate_action'),
            ex_date: action.ex_date,
            action_id: action.action_id ?? null,
          })
        }
      }
      const symBlockers = parsed.blockers?.[symbol]
      if (Array.isArray(symBlockers) && symBlockers.length > 0) {
        findings.push({
          source: 'kv:market:corporate_actions:blockers',
          kind: symBlockers.join(','),
          ex_date: sessionDate,
        })
      }
    }

    // 4. KV market:ex_dividend_forecast (TWSE/TPEX ex-dividend/ex-rights forecast)
    const rawForecast = await env.KV.get('market:ex_dividend_forecast')
    if (rawForecast) {
      const rows = JSON.parse(rawForecast) as Array<{ symbol?: string; ex_date?: string; type?: string }>
      if (Array.isArray(rows)) {
        for (const row of rows) {
          if (row?.symbol === symbol && isIsoDate(row.ex_date) && row.ex_date > priceDate && row.ex_date <= sessionDate) {
            findings.push({
              source: 'kv:market:ex_dividend_forecast',
              kind: String(row.type ?? 'ex_dividend'),
              ex_date: row.ex_date,
            })
          }
        }
      }
    }
  }

  return findings
}

function cacheKeyFor(accountId: number, sessionDate: string): string {
  return `${HALTED_HOLDING_INTRADAY_CACHE_PREFIX}${accountId}:${sessionDate}`
}

function getIsolateCache(kv: KVNamespace): Map<string, IntradayCachedHaltPayload> {
  let map = isolateIntradayCache.get(kv)
  if (!map) {
    map = new Map()
    isolateIntradayCache.set(kv, map)
  }
  return map
}

function applyLiveTradeFilter(
  records: readonly HaltedHoldingRecord[],
  blockers: readonly HaltedHoldingBlocker[],
  input: ResolveConfirmedHaltedHoldingsInput,
): ConfirmedHaltedHoldingsResult {
  const halted = new Map<string, HaltedHoldingRecord>()
  const filteredBlockers: HaltedHoldingBlocker[] = []
  for (const record of records) {
    if (hasLiveTradeOrPriceOnSession(record.symbol, input)) continue
    halted.set(record.symbol, record)
  }
  for (const blocker of blockers) {
    if (hasLiveTradeOrPriceOnSession(blocker.symbol, input)) continue
    filteredBlockers.push(blocker)
  }
  return {
    sessionDate: input.sessionDate,
    halted,
    blockers: filteredBlockers,
    cacheHit: true,
  }
}

/**
 * Single authoritative owner (Card #208 §2.1 & §5 — shared by Paper and Live paths):
 * returns ONLY holdings confirmed halted on `sessionDate` when ALL three conditions hold:
 *   1. Active official halt row in `canonical_trading_restrictions` (`start_date <= date`, `end_date IS NULL OR >= date`, `active = 1`)
 *      from the stock's own exchange (`official.twse_halt` / `official.tpex_halt`).
 *   2. That exchange's official halt source refreshed successfully within the existing restriction freshness window.
 *   3. Zero close price AND zero volume on `sessionDate` (no live quote, no EOD close, no volume).
 * Plus §2.2 valuation invariants:
 *   - Prior last traded close (`close > 0 AND volume > 0`) exists with NO missing trading days before `halt_start_date`.
 *   - No corporate action (ex-dividend, stock dividend, capital reduction, exchange, subscription) occurred in `(price_date, sessionDate]`.
 *
 * Fail-closed: if any source is stale, unreadable, or an invariant fails, the symbol is NOT returned in `halted`,
 * leaving callers on their existing fail-closed halt path, with the exact blocker recorded in `blockers`.
 */
export async function resolveConfirmedHaltedHoldings(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  input: ResolveConfirmedHaltedHoldingsInput,
): Promise<ConfirmedHaltedHoldingsResult> {
  const sessionDate = String(input.sessionDate ?? '').trim()
  if (!isIsoDate(sessionDate)) {
    throw new Error(`halted_holdings_session_date_invalid:${sessionDate}`)
  }
  const uniqueSymbols = [...new Set(input.symbols.map((s) => String(s ?? '').trim()).filter(Boolean))].sort()
  if (uniqueSymbols.length === 0) {
    return { sessionDate, halted: new Map(), blockers: [], cacheHit: false }
  }

  const nowMs = paperExecutionNow()
  const refreshTtlMs = input.refreshTtlMs ?? OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS
  const symbolsKey = uniqueSymbols.join(',')
  const accountId = paperAccountId()
  const kvCacheKey = cacheKeyFor(accountId, sessionDate)

  // Step 0: Read official restriction refresh status from KV (fail-closed if KV read fails).
  let refreshStatus: OfficialRestrictionRefreshStatus | null = null
  let checkedAt: string | null = null
  try {
    const [rawRefresh, rawCheckedAt] = await Promise.all([
      env.KV.get(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY),
      env.KV.get(OFFICIAL_RESTRICTION_CHECKED_AT_KEY),
    ])
    refreshStatus = rawRefresh ? (JSON.parse(rawRefresh) as OfficialRestrictionRefreshStatus) : null
    checkedAt = rawCheckedAt ?? null
  } catch (error) {
    return {
      sessionDate,
      halted: new Map(),
      blockers: uniqueSymbols.map((symbol) => ({
        symbol,
        reason: 'official_halt_source_unreadable' as const,
        detail: { stage: 'kv_refresh_status', error: error instanceof Error ? error.message : String(error) },
      })),
      cacheHit: false,
    }
  }

  const refreshFingerprint = JSON.stringify({
    status: refreshStatus?.status ?? null,
    trade_date: refreshStatus?.trade_date ?? null,
    checked_at: refreshStatus?.checked_at ?? checkedAt ?? null,
    twse: refreshStatus?.source_dates?.['official.twse_halt'] ?? null,
    tpex: refreshStatus?.source_dates?.['official.tpex_halt'] ?? null,
    twse_fail: refreshStatus?.source_failed_at?.['official.twse_halt'] ?? null,
    tpex_fail: refreshStatus?.source_failed_at?.['official.tpex_halt'] ?? null,
  })

  // Step 0b: Intraday same-day cache reuse (SPEC §4: do not query canonical_trading_restrictions every minute).
  if (input.reuseIntradayCache) {
    const memMap = getIsolateCache(env.KV)
    const memHit = memMap.get(kvCacheKey)
    if (
      memHit
      && memHit.session_date === sessionDate
      && memHit.symbols_key === symbolsKey
      && memHit.refresh_fingerprint === refreshFingerprint
    ) {
      return applyLiveTradeFilter(memHit.records, memHit.blockers, input)
    }
    try {
      const rawCached = await env.KV.get(kvCacheKey)
      if (rawCached) {
        const parsed = JSON.parse(rawCached) as IntradayCachedHaltPayload
        if (
          parsed?.schema_version === 'halted-holdings-cache-v1'
          && parsed.session_date === sessionDate
          && parsed.symbols_key === symbolsKey
          && parsed.refresh_fingerprint === refreshFingerprint
          && Array.isArray(parsed.records)
          && Array.isArray(parsed.blockers)
        ) {
          memMap.set(kvCacheKey, parsed)
          return applyLiveTradeFilter(parsed.records, parsed.blockers, input)
        }
      }
    } catch {
      // Cache read failure falls through to authoritative D1 query.
    }
  }

  // Step 1: Indexed lookup in canonical_trading_restrictions limited strictly to held symbols.
  const marketDb = databaseForDataDomain(env, 'market')
  const coreDb = databaseForDataDomain(env, 'core')
  const rowsBySymbol = new Map<string, ActiveHaltDbRow[]>()
  try {
    for (let offset = 0; offset < uniqueSymbols.length; offset += HALT_QUERY_CHUNK_SIZE) {
      const chunk = uniqueSymbols.slice(offset, offset + HALT_QUERY_CHUNK_SIZE)
      const sql = buildActiveHaltLookupSql(chunk.length)
      const resp = await marketDb.prepare(sql).bind(...chunk, sessionDate, sessionDate).all<ActiveHaltDbRow>()
      if (!resp.success || !Array.isArray(resp.results)) {
        throw new Error('canonical_trading_restrictions_query_unsuccessful')
      }
      for (const row of resp.results) {
        const sym = String(row.symbol ?? '').trim()
        if (!sym) continue
        const list = rowsBySymbol.get(sym) ?? []
        list.push(row)
        rowsBySymbol.set(sym, list)
      }
    }
  } catch (error) {
    // Fail-closed: never treat unreadable source as halted, and never cache failure.
    return {
      sessionDate,
      halted: new Map(),
      blockers: uniqueSymbols.map((symbol) => ({
        symbol,
        reason: 'official_halt_source_unreadable' as const,
        detail: { stage: 'd1_canonical_trading_restrictions', error: error instanceof Error ? error.message : String(error) },
      })),
      cacheHit: false,
    }
  }

  const candidateSymbols = [...rowsBySymbol.keys()].sort()
  if (candidateSymbols.length === 0) {
    if (input.reuseIntradayCache) {
      const emptyPayload: IntradayCachedHaltPayload = {
        schema_version: 'halted-holdings-cache-v1',
        session_date: sessionDate,
        symbols_key: symbolsKey,
        refresh_fingerprint: refreshFingerprint,
        records: [],
        blockers: [],
      }
      getIsolateCache(env.KV).set(kvCacheKey, emptyPayload)
      await env.KV.put(kvCacheKey, JSON.stringify(emptyPayload), { expirationTtl: HALTED_INTRADAY_CACHE_TTL_SECONDS }).catch(() => {})
    }
    return { sessionDate, halted: new Map(), blockers: [], cacheHit: false }
  }

  // Step 2: Load stock identities for halted candidates to verify exact market -> official halt source.
  let identities: Awaited<ReturnType<typeof loadCoreStockIdentitiesBySymbols>>
  try {
    identities = await loadCoreStockIdentitiesBySymbols(env, candidateSymbols, { requireQuerySuccess: true })
  } catch (error) {
    return {
      sessionDate,
      halted: new Map(),
      blockers: candidateSymbols.map((symbol) => ({
        symbol,
        reason: 'official_halt_source_unreadable' as const,
        detail: { stage: 'core_stock_identities', error: error instanceof Error ? error.message : String(error) },
      })),
      cacheHit: false,
    }
  }

  const halted = new Map<string, HaltedHoldingRecord>()
  const blockers: HaltedHoldingBlocker[] = []
  let encounteredTransientError = false

  for (const symbol of candidateSymbols) {
    // Condition 3 (fast live/EOD check): if symbol already has a price or volume on sessionDate, it is NOT halted.
    if (hasLiveTradeOrPriceOnSession(symbol, input)) continue

    const identity = identities.get(symbol)
    const venue = identity ? resolveVenue(identity) : null
    const expectedSource = officialHaltSourceForVenue(venue)
    if (!identity || !expectedSource) {
      blockers.push({
        symbol,
        reason: 'halt_market_unknown',
        detail: { venue: venue ?? null, has_identity: Boolean(identity) },
      })
      continue
    }

    const matchingRows = (rowsBySymbol.get(symbol) ?? []).filter((row) => row.source === expectedSource && isIsoDate(row.start_date))
    if (matchingRows.length === 0) {
      blockers.push({
        symbol,
        reason: 'halt_market_unknown',
        detail: {
          venue,
          expected_source: expectedSource,
          observed_sources: [...new Set((rowsBySymbol.get(symbol) ?? []).map((r) => r.source))],
        },
      })
      continue
    }

    // Condition 2: That exchange's official halt source must be fresh (reusing existing restriction freshness check).
    const freshness = isOfficialHaltSourceFresh(refreshStatus, checkedAt, expectedSource, sessionDate, nowMs, refreshTtlMs)
    if (!freshness.fresh) {
      blockers.push({
        symbol,
        reason: 'official_halt_source_stale',
        detail: {
          official_source: expectedSource,
          freshness_reason: freshness.reason,
          status_date: freshness.statusDate,
          checked_at: freshness.checkedAt,
        },
      })
      continue
    }

    // Condition 3 (DB check): verify 0 close price and 0 volume on sessionDate in stock_prices / canonical_market_daily.
    try {
      const dbTrade = await hasSessionPriceOrVolumeInMarketDb(marketDb, identity.id, symbol, sessionDate)
      if (dbTrade.traded) {
        // Traded on sessionDate (e.g. intraday halt resumed before close) -> normal path!
        continue
      }
    } catch (error) {
      encounteredTransientError = true
      blockers.push({
        symbol,
        reason: 'halt_price_check_failed',
        detail: { stage: 'session_price_volume_check', error: error instanceof Error ? error.message : String(error) },
      })
      continue
    }

    // Pick earliest active halt start_date covering sessionDate (handles consecutive/extended halt notices cleanly).
    const haltStartDate = matchingRows
      .map((r) => r.start_date!)
      .sort()[0]

    // §2.2: Last traded close strictly before halt_start_date (close > 0 AND volume > 0), with NO missing trading days.
    let lastCloseRow: { date: string; close: number | null; volume: number | null } | null = null
    let expectedPrevTradingDay: string
    try {
      ;[lastCloseRow, expectedPrevTradingDay] = await Promise.all([
        marketDb.prepare(`
          SELECT date, close, volume
            FROM stock_prices
           WHERE stock_id = ?
             AND date < ?
             AND close IS NOT NULL
             AND close > 0
             AND volume IS NOT NULL
             AND volume > 0
           ORDER BY date DESC
           LIMIT 1
        `).bind(identity.id, haltStartDate).first<{ date: string; close: number | null; volume: number | null }>(),
        getPrevTradingDay(coreDb, env.KV, haltStartDate),
      ])
    } catch (error) {
      encounteredTransientError = true
      blockers.push({
        symbol,
        reason: 'halt_price_check_failed',
        detail: { stage: 'prior_last_close_lookup', error: error instanceof Error ? error.message : String(error) },
      })
      continue
    }

    const lastClosePrice = positiveFinite(lastCloseRow?.close)
    if (!lastCloseRow || !isIsoDate(lastCloseRow.date) || lastClosePrice == null) {
      blockers.push({
        symbol,
        reason: 'halt_last_close_missing',
        detail: { halt_start_date: haltStartDate, expected_prev_trading_day: expectedPrevTradingDay },
      })
      continue
    }

    if (lastCloseRow.date < expectedPrevTradingDay) {
      blockers.push({
        symbol,
        reason: 'halt_missing_prior_trading_day',
        detail: {
          halt_start_date: haltStartDate,
          last_close_date: lastCloseRow.date,
          expected_prev_trading_day: expectedPrevTradingDay,
        },
      })
      continue
    }

    // §2.2: Any corporate action during (price_date, sessionDate] that alters shares or reference price -> fail-closed.
    try {
      const corpActions = await detectCorporateActionsDuringSuspension(env, symbol, lastCloseRow.date, sessionDate)
      if (corpActions.length > 0) {
        blockers.push({
          symbol,
          reason: 'halt_corporate_action_during_suspension',
          detail: {
            halt_start_date: haltStartDate,
            last_close_date: lastCloseRow.date,
            actions: corpActions,
          },
        })
        continue
      }
    } catch (error) {
      encounteredTransientError = true
      blockers.push({
        symbol,
        reason: 'halt_corporate_action_check_failed',
        detail: { stage: 'corporate_action_check', error: error instanceof Error ? error.message : String(error) },
      })
      continue
    }

    const haltedTradingDays = await countTradingDaysInclusive(haltStartDate, sessionDate, env.KV)
    halted.set(symbol, {
      symbol,
      halt_start_date: haltStartDate,
      official_source: expectedSource,
      price_date: lastCloseRow.date,
      last_close: lastClosePrice,
      source: HALTED_HOLDING_MARK_SOURCE,
      halted_trading_days: Math.max(1, haltedTradingDays),
    })
  }

  if (input.reuseIntradayCache && !encounteredTransientError) {
    const payload: IntradayCachedHaltPayload = {
      schema_version: 'halted-holdings-cache-v1',
      session_date: sessionDate,
      symbols_key: symbolsKey,
      refresh_fingerprint: refreshFingerprint,
      records: [...halted.values()],
      blockers,
    }
    getIsolateCache(env.KV).set(kvCacheKey, payload)
    await env.KV.put(kvCacheKey, JSON.stringify(payload), { expirationTtl: HALTED_INTRADAY_CACHE_TTL_SECONDS }).catch(() => {})
  }

  return { sessionDate, halted, blockers, cacheHit: false }
}

/**
 * Card #208 §2.3: Emit at most ONE "halted, no order submitted" execution event per
 * `(account_id, tradeDate, symbol)` per trading day across buy/sell/stop-loss/P9/EOD paths.
 */
export async function recordHaltedHoldingNoOrderEventOnce(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  input: {
    tradeDate: string
    symbol: string
    haltedRecord: HaltedHoldingRecord
    source: string
    skippedPaths: string[]
  },
): Promise<boolean> {
  const accountId = paperAccountId()
  const dedupKey = `${HALTED_NO_ORDER_DEDUP_PREFIX}${accountId}:${input.tradeDate}:${input.symbol}`
  const alreadyKv = await env.KV.get(dedupKey).catch(() => null)
  if (alreadyKv) return false

  try {
    const existing = await paperDomainDatabase(env).prepare(`
      SELECT id
        FROM paper_execution_events
       WHERE +account_id = CAST(? AS INTEGER)
         AND trade_date = ?
         AND symbol = ?
         AND reason = ?
       LIMIT 1
    `).bind(accountId, input.tradeDate, input.symbol, HALTED_HOLDING_NO_ORDER_EVENT_REASON).first<{ id: number }>()
    if (existing?.id) {
      await env.KV.put(dedupKey, '1', { expirationTtl: HALTED_NO_ORDER_DEDUP_TTL_SECONDS }).catch(() => {})
      return false
    }
  } catch (error) {
    if (!isMissingTableError(error)) {
      console.warn(`[HaltedHoldings] dedup lookup failed for ${input.symbol}:`, error)
    }
  }

  await recordPaperExecutionEvent(env, {
    tradeDate: input.tradeDate,
    symbol: input.symbol,
    side: null,
    eventType: 'paper_order',
    status: 'skipped',
    reason: HALTED_HOLDING_NO_ORDER_EVENT_REASON,
    detail: {
      symbol: input.symbol,
      halt_start_date: input.haltedRecord.halt_start_date,
      official_source: input.haltedRecord.official_source,
      price_date: input.haltedRecord.price_date,
      last_close: input.haltedRecord.last_close,
      source: input.haltedRecord.source,
      halted_trading_days: input.haltedRecord.halted_trading_days,
      skipped_paths: input.skippedPaths,
    },
    source: input.source,
  })
  await env.KV.put(dedupKey, '1', { expirationTtl: HALTED_NO_ORDER_DEDUP_TTL_SECONDS }).catch(() => {})
  return true
}
