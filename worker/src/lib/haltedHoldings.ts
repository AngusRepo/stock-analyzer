import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { twToday } from './dateUtils'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId, paperExecutionNow, privateL4ResearchAllowed } from './paperExecutionScope'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { getPrevTradingDay } from './paperMarketData'
import { loadCoreStockIdentitiesBySymbols, resolveVenue } from './stockIdentityMarketBridge'
import {
  OFFICIAL_HALT_SOURCES,
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
  refreshOfficialSourcesIfStale,
  type OfficialRestrictionRefreshStatus,
} from './tradingRestrictions'

/** Card #208 §2.5: reminder threshold (trading days) in daily healthcheck. Reminder only; never blocks trading. */
export const HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS = 20

/** Card #208 §2.2: canonical mark source for confirmed halted holdings valued at prior last traded close. */
export const HALTED_HOLDING_MARK_SOURCE = 'halted_last_close' as const

/** Card #208 §2.3: daily-deduped paper_execution_events reason for skipped orders on a halted holding. */
export const HALTED_HOLDING_NO_ORDER_EVENT_REASON = 'halted_holding_no_order' as const

/** Card #208 §4 / r1 F5: per-symbol KV prefix for intraday same-day reuse of halted-holding D1 checks. */
export const HALTED_HOLDING_INTRADAY_CACHE_PREFIX = 'paper:halted-holdings:v2:'
const HALTED_NO_ORDER_DEDUP_PREFIX = 'paper:halted-no-order:v1:'
const HALTED_INTRADAY_CACHE_TTL_SECONDS = 18 * 60 * 60
const HALTED_NO_ORDER_DEDUP_TTL_SECONDS = 24 * 60 * 60
const HALT_QUERY_CHUNK_SIZE = 80
const MARKET_CLOSE_SAMPLE_LIMIT = 60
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

export interface ConfirmedHaltOrderBlockMeta {
  symbol: string
  halt_start_date: string
  official_source: OfficialHaltSource
  price_date?: string | null
  last_close?: number | null
  halted_trading_days?: number | null
}

export type HaltedHoldingBlockerReason =
  | 'official_halt_source_stale'
  | 'official_halt_source_unreadable'
  | 'halt_market_unknown'
  | 'halt_market_close_not_written'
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
  /** Strictly valuation-safe confirmed halted holdings (all §2.1 & §2.2 guards passed). */
  halted: Map<string, HaltedHoldingRecord>
  /** All symbols with a confirmed active/fresh official halt & 0 session trade (even if valuation failed). */
  confirmedHaltSymbols: Set<string>
  confirmedHaltMeta: Map<string, ConfirmedHaltOrderBlockMeta>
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
  /** Reuse D1 halt/prior-close/corporate-action verification per symbol within the same session. */
  reuseIntradayCache?: boolean
  /**
   * Card #208 (r1 F1 / SPEC Appendix #1 & #2): if true and official halt sources are not fresh
   * for `refreshTradeDate ?? twToday()`, trigger one stale-source refresh (honoring 5m backoff)
   * before evaluating freshness.
   */
  refreshIfStale?: boolean
  /** Trade date used when refreshing stale official halt sources (defaults to `twToday()`). */
  refreshTradeDate?: string
  /**
   * Card #208 (r1 F1 / SPEC Appendix #3): historical session checks (`sessionDate < twToday()`)
   * match by `[start_date, end_date]` without requiring `active = 1` so resume-day morning L4 context
   * still recognizes yesterday's closed halt row. Defaults to `sessionDate < twToday()`.
   */
  includeInactiveHistorical?: boolean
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

interface PerSymbolCachedHaltEntry {
  schema_version: 'halted-holdings-symbol-cache-v2'
  session_date: string
  mode: 'eod' | 'intraday'
  include_inactive: boolean
  symbol: string
  refresh_fingerprint: string
  record: HaltedHoldingRecord | null
  confirmed_meta: ConfirmedHaltOrderBlockMeta | null
  blocker: HaltedHoldingBlocker | null
}

const isolatePerSymbolCache = new WeakMap<KVNamespace, Map<string, PerSymbolCachedHaltEntry>>()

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

function isMissingColumnError(error: unknown): boolean {
  return /no such column/i.test(String(error))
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

function venueMarketsForOfficialHaltSource(source: OfficialHaltSource): readonly [string, string] {
  return source === 'official.twse_halt' ? ['TWSE', 'LISTED'] : ['OTC', 'TPEX']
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
 * Indexed lookup against `canonical_trading_restrictions` restricted strictly to requested symbols.
 * Uses PRIMARY KEY `(symbol, restriction_type, source, source_date)` / `idx_canonical_trading_restrictions_symbol`
 * / `idx_canonical_trading_restrictions_source_active` (0 table SCAN; verified by EXPLAIN QUERY PLAN).
 *
 * When `includeInactive` is true (historical session `< twToday()`), matches by `[start_date, end_date]`
 * without requiring `active = 1` so resume-day morning L4 context still recognizes yesterday's closed halt.
 */
export function buildActiveHaltLookupSql(
  symbolCount: number,
  options: { includeInactive?: boolean } = {},
): string {
  if (!Number.isSafeInteger(symbolCount) || symbolCount < 1 || symbolCount > HALT_QUERY_CHUNK_SIZE) {
    throw new RangeError(`invalid_halt_lookup_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, () => '?').join(', ')
  const activeClause = options.includeInactive ? '' : '\n       AND active = 1'
  return `
    SELECT symbol, restriction_type, market_segment, start_date, end_date, source, source_date
      FROM canonical_trading_restrictions
     WHERE symbol IN (${placeholders})
       AND restriction_type = 'halted'
       AND source IN ('official.twse_halt', 'official.tpex_halt')${activeClause}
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

export function hasLiveTradeOrPriceOnSession(
  symbol: string,
  input: Pick<ResolveConfirmedHaltedHoldingsInput, 'sessionDate' | 'eodCloseMarks' | 'liveQuotes'>,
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

/**
 * Card #208 (r1 F2 / SPEC Appendix #4 & r2 suggestion #1): in EOD mode, prove that a strict
 * majority (>50%) of sampled active stocks on the target exchange have written closing prices
 * for `sessionDate` in `stock_prices` before interpreting a missing row for a candidate symbol
 * as zero price & zero volume (prevents partial 50-row batch writes from faking a halt).
 *
 * Uses `idx_prices_date_stock(date, stock_id)` (0 table SCAN).
 */
async function hasMarketSessionCloseWritten(
  coreDb: D1Database,
  marketDb: D1Database,
  sessionDate: string,
  expectedSource: OfficialHaltSource,
  excludeStockIds: ReadonlySet<number>,
  memo: Map<OfficialHaltSource, boolean>,
): Promise<boolean> {
  const cached = memo.get(expectedSource)
  if (cached !== undefined) return cached

  // Fast exit: if no closing price has been written for sessionDate at all, market close is not ready.
  const anyOnDate = await marketDb.prepare(`
    SELECT 1 AS present
      FROM stock_prices
     WHERE date = ?
       AND close IS NOT NULL
       AND close > 0
       AND volume IS NOT NULL
       AND volume > 0
     LIMIT 1
  `).bind(sessionDate).first<{ present: number }>()
  if (!anyOnDate?.present) {
    memo.set(expectedSource, false)
    return false
  }

  const [m1, m2] = venueMarketsForOfficialHaltSource(expectedSource)
  let marketStockIds: number[] = []
  const coreQueries = [
    `SELECT id FROM stocks WHERE in_current_universe = 1 AND UPPER(COALESCE(listing_market, market, '')) IN (?, ?) ORDER BY id ASC LIMIT ${MARKET_CLOSE_SAMPLE_LIMIT}`,
    `SELECT id FROM stocks WHERE UPPER(COALESCE(listing_market, market, '')) IN (?, ?) ORDER BY id ASC LIMIT ${MARKET_CLOSE_SAMPLE_LIMIT}`,
    `SELECT id FROM stocks WHERE UPPER(COALESCE(market, '')) IN (?, ?) ORDER BY id ASC LIMIT ${MARKET_CLOSE_SAMPLE_LIMIT}`,
  ]
  let lastCoreError: unknown = null
  for (const sql of coreQueries) {
    try {
      const resp = await coreDb.prepare(sql).bind(m1, m2).all<{ id: number }>()
      if (!resp.success || !Array.isArray(resp.results)) {
        throw new Error('core_stocks_market_sample_query_unsuccessful')
      }
      marketStockIds = resp.results.map((r) => Number(r.id)).filter((id) => Number.isSafeInteger(id) && id > 0)
      lastCoreError = null
      break
    } catch (error) {
      if (isMissingColumnError(error)) {
        lastCoreError = error
        continue
      }
      throw error
    }
  }
  if (lastCoreError) throw lastCoreError
  const eligibleSampleIds = marketStockIds.filter((id) => !excludeStockIds.has(id))
  if (eligibleSampleIds.length === 0) {
    memo.set(expectedSource, false)
    return false
  }

  const placeholders = eligibleSampleIds.map(() => '?').join(', ')
  const marketRow = await marketDb.prepare(`
    SELECT COUNT(*) AS cnt
      FROM stock_prices
     WHERE date = ?
       AND stock_id IN (${placeholders})
       AND close IS NOT NULL
       AND close > 0
       AND volume IS NOT NULL
       AND volume > 0
  `).bind(sessionDate, ...eligibleSampleIds).first<{ cnt: number }>()
  const writtenCount = Number(marketRow?.cnt ?? 0)
  // Strict majority (>50%) of sampled non-halted stocks in this exchange must have session closes.
  const written = writtenCount * 2 > eligibleSampleIds.length
  memo.set(expectedSource, written)
  return written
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

  // 3. Card #208 (r1 F7 / SPEC Appendix #6): KV market:corporate_actions:v1:<sessionDate> MUST exist
  //    AND covered_symbols MUST include `symbol`. Missing snapshot or uncovered symbol fails closed
  //    with `halt_corporate_action_check_failed`.
  if (!env.KV) {
    throw new Error('corporate_actions_kv_unavailable')
  }
  const rawCorp = await env.KV.get(`market:corporate_actions:v1:${sessionDate}`)
  if (!rawCorp) {
    throw new Error(`corporate_actions_snapshot_missing:${sessionDate}`)
  }
  const parsed = JSON.parse(rawCorp) as {
    covered_symbols?: unknown
    actions?: Array<{ action_id?: string; symbol?: string; kind?: string; ex_date?: string }>
    blockers?: Record<string, string[]>
  }
  if (!parsed || typeof parsed !== 'object' || !Array.isArray(parsed.covered_symbols) || !parsed.covered_symbols.includes(symbol)) {
    throw new Error(`corporate_actions_symbol_uncovered:${sessionDate}:${symbol}`)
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

  return findings
}

function symbolCacheKeyFor(
  accountId: number,
  sessionDate: string,
  mode: 'eod' | 'intraday',
  includeInactive: boolean,
  symbol: string,
): string {
  return `${HALTED_HOLDING_INTRADAY_CACHE_PREFIX}${accountId}:${sessionDate}:${mode}:${includeInactive ? 'hist' : 'live'}:${symbol}`
}

function getIsolateSymbolCache(kv: KVNamespace): Map<string, PerSymbolCachedHaltEntry> {
  let map = isolatePerSymbolCache.get(kv)
  if (!map) {
    map = new Map()
    isolatePerSymbolCache.set(kv, map)
  }
  return map
}

function buildResultFromEntries(
  sessionDate: string,
  entries: Iterable<PerSymbolCachedHaltEntry>,
  input: ResolveConfirmedHaltedHoldingsInput,
  cacheHit: boolean,
): ConfirmedHaltedHoldingsResult {
  const halted = new Map<string, HaltedHoldingRecord>()
  const confirmedHaltSymbols = new Set<string>()
  const confirmedHaltMeta = new Map<string, ConfirmedHaltOrderBlockMeta>()
  const blockers: HaltedHoldingBlocker[] = []

  for (const entry of entries) {
    if (hasLiveTradeOrPriceOnSession(entry.symbol, input)) continue
    if (entry.record) {
      halted.set(entry.symbol, entry.record)
      confirmedHaltSymbols.add(entry.symbol)
      confirmedHaltMeta.set(entry.symbol, {
        symbol: entry.record.symbol,
        halt_start_date: entry.record.halt_start_date,
        official_source: entry.record.official_source,
        price_date: entry.record.price_date,
        last_close: entry.record.last_close,
        halted_trading_days: entry.record.halted_trading_days,
      })
    } else if (entry.confirmed_meta) {
      confirmedHaltSymbols.add(entry.symbol)
      confirmedHaltMeta.set(entry.symbol, entry.confirmed_meta)
    }
    if (entry.blocker) {
      blockers.push(entry.blocker)
    }
  }

  return {
    sessionDate,
    halted,
    confirmedHaltSymbols,
    confirmedHaltMeta,
    blockers,
    cacheHit,
  }
}

/**
 * Single authoritative owner (Card #208 §2.1 & §5 — shared by Paper and Live paths):
 * returns ONLY holdings confirmed halted on `sessionDate` when ALL conditions hold:
 *   1. Official halt row in `canonical_trading_restrictions` (`start_date <= date`, `end_date IS NULL OR >= date`,
 *      plus `active = 1` for live/current sessions; historical sessions `< twToday()` match by date range)
 *      from the stock's own exchange (`official.twse_halt` / `official.tpex_halt`).
 *   2. That exchange's official halt source refreshed successfully within the existing restriction freshness window.
 *   3. Zero close price AND zero volume on `sessionDate` (no live quote, no EOD close, no volume);
 *      in `eod` mode, also requires proof that the stock's market has written `sessionDate` closing prices.
 * Plus §2.2 valuation invariants:
 *   - Prior last traded close (`date < sessionDate`, `close > 0 AND volume > 0`) exists with NO missing trading
 *     days before `halt_start_date` (accepts intraday-started halt where `halt_start_date` itself traded).
 *   - `market:corporate_actions:v1:<sessionDate>` exists, covers the symbol, and no corporate action occurred in `(price_date, sessionDate]`.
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
  // Fast exit before any KV/D1 calls: symbols that already have a live trade or session close are never halted.
  const symbolsNeedingCheck = uniqueSymbols.filter((symbol) => !hasLiveTradeOrPriceOnSession(symbol, input))
  if (symbolsNeedingCheck.length === 0) {
    return {
      sessionDate,
      halted: new Map(),
      confirmedHaltSymbols: new Set(),
      confirmedHaltMeta: new Map(),
      blockers: [],
      cacheHit: false,
    }
  }

  const nowMs = paperExecutionNow()
  const todayTw = twToday()
  const refreshTtlMs = input.refreshTtlMs ?? OFFICIAL_RESTRICTION_DEFAULT_REFRESH_TTL_MS
  const includeInactive = input.includeInactiveHistorical ?? (sessionDate < todayTw)
  const accountId = paperAccountId()

  // Step 0a: Read official restriction refresh status from KV (fail-closed if KV read fails).
  const readRefreshState = async (): Promise<{
    refreshStatus: OfficialRestrictionRefreshStatus | null
    checkedAt: string | null
    fingerprint: string
  }> => {
    const [rawRefresh, rawCheckedAt] = await Promise.all([
      env.KV.get(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY),
      env.KV.get(OFFICIAL_RESTRICTION_CHECKED_AT_KEY),
    ])
    const parsed = rawRefresh ? (JSON.parse(rawRefresh) as OfficialRestrictionRefreshStatus) : null
    const ck = rawCheckedAt ?? null
    const fp = JSON.stringify({
      status: parsed?.status ?? null,
      trade_date: parsed?.trade_date ?? null,
      checked_at: parsed?.checked_at ?? ck ?? null,
      twse: parsed?.source_dates?.['official.twse_halt'] ?? null,
      tpex: parsed?.source_dates?.['official.tpex_halt'] ?? null,
      twse_fail: parsed?.source_failed_at?.['official.twse_halt'] ?? null,
      tpex_fail: parsed?.source_failed_at?.['official.tpex_halt'] ?? null,
    })
    return { refreshStatus: parsed, checkedAt: ck, fingerprint: fp }
  }

  let refreshStatus: OfficialRestrictionRefreshStatus | null = null
  let checkedAt: string | null = null
  let refreshFingerprint = ''
  try {
    const state = await readRefreshState()
    refreshStatus = state.refreshStatus
    checkedAt = state.checkedAt
    refreshFingerprint = state.fingerprint
  } catch (error) {
    return {
      sessionDate,
      halted: new Map(),
      confirmedHaltSymbols: new Set(),
      confirmedHaltMeta: new Map(),
      blockers: symbolsNeedingCheck.map((symbol) => ({
        symbol,
        reason: 'official_halt_source_unreadable' as const,
        detail: { stage: 'kv_refresh_status', error: error instanceof Error ? error.message : String(error) },
      })),
      cacheHit: false,
    }
  }

  // Step 0c: Card #208 (r1 F5 / SPEC Appendix #8): per-symbol cache lookup so exit, pending-buy,
  // NAV valuation, and manual order callers never overwrite each other's cached results.
  const resolvedEntries = new Map<string, PerSymbolCachedHaltEntry>()
  const uncachedSymbols: string[] = []
  if (input.reuseIntradayCache) {
    const memMap = getIsolateSymbolCache(env.KV)
    for (const symbol of symbolsNeedingCheck) {
      const key = symbolCacheKeyFor(accountId, sessionDate, input.mode, includeInactive, symbol)
      const memHit = memMap.get(key)
      if (
        memHit
        && memHit.schema_version === 'halted-holdings-symbol-cache-v2'
        && memHit.session_date === sessionDate
        && memHit.mode === input.mode
        && memHit.include_inactive === includeInactive
        && memHit.symbol === symbol
        && memHit.refresh_fingerprint === refreshFingerprint
      ) {
        resolvedEntries.set(symbol, memHit)
        continue
      }
      let kvMatched = false
      try {
        const rawCached = await env.KV.get(key)
        if (rawCached) {
          const parsed = JSON.parse(rawCached) as PerSymbolCachedHaltEntry
          if (
            parsed?.schema_version === 'halted-holdings-symbol-cache-v2'
            && parsed.session_date === sessionDate
            && parsed.mode === input.mode
            && parsed.include_inactive === includeInactive
            && parsed.symbol === symbol
            && parsed.refresh_fingerprint === refreshFingerprint
          ) {
            memMap.set(key, parsed)
            resolvedEntries.set(symbol, parsed)
            kvMatched = true
          }
        }
      } catch {
        // Cache read failure falls through to authoritative D1 query.
      }
      if (!kvMatched) {
        uncachedSymbols.push(symbol)
      }
    }
    if (uncachedSymbols.length === 0) {
      // If a cached symbol was previously marked official_halt_source_stale and refreshIfStale is enabled,
      // allow retrying once the 5-minute backoff has elapsed instead of returning the stale cached blocker forever.
      const hasStaleCachedBlocker = input.refreshIfStale
        && !privateL4ResearchAllowed(env.KV)
        && [...resolvedEntries.values()].some((e) => e.blocker?.reason === 'official_halt_source_stale')
      if (!hasStaleCachedBlocker) {
        return buildResultFromEntries(sessionDate, resolvedEntries.values(), input, true)
      }
      for (const [sym, entry] of resolvedEntries) {
        if (entry.blocker?.reason === 'official_halt_source_stale') {
          resolvedEntries.delete(sym)
          uncachedSymbols.push(sym)
        }
      }
    }
  } else {
    uncachedSymbols.push(...symbolsNeedingCheck)
  }

  // Step 1: Indexed lookup in canonical_trading_restrictions limited strictly to uncached symbols.
  const marketDb = databaseForDataDomain(env, 'market')
  const coreDb = databaseForDataDomain(env, 'core')
  const queryHaltRows = async (symbolsToQuery: readonly string[]): Promise<Map<string, ActiveHaltDbRow[]>> => {
    const map = new Map<string, ActiveHaltDbRow[]>()
    for (let offset = 0; offset < symbolsToQuery.length; offset += HALT_QUERY_CHUNK_SIZE) {
      const chunk = symbolsToQuery.slice(offset, offset + HALT_QUERY_CHUNK_SIZE)
      const sql = buildActiveHaltLookupSql(chunk.length, { includeInactive })
      const resp = await marketDb.prepare(sql).bind(...chunk, sessionDate, sessionDate).all<ActiveHaltDbRow>()
      if (!resp.success || !Array.isArray(resp.results)) {
        throw new Error('canonical_trading_restrictions_query_unsuccessful')
      }
      for (const row of resp.results) {
        const sym = String(row.symbol ?? '').trim()
        if (!sym) continue
        const list = map.get(sym) ?? []
        list.push(row)
        map.set(sym, list)
      }
    }
    return map
  }

  let rowsBySymbol: Map<string, ActiveHaltDbRow[]>
  try {
    rowsBySymbol = await queryHaltRows(uncachedSymbols)
  } catch (error) {
    // Fail-closed: never treat unreadable source as halted, and never cache D1 failure.
    for (const symbol of uncachedSymbols) {
      resolvedEntries.set(symbol, {
        schema_version: 'halted-holdings-symbol-cache-v2',
        session_date: sessionDate,
        mode: input.mode,
        include_inactive: includeInactive,
        symbol,
        refresh_fingerprint: refreshFingerprint,
        record: null,
        confirmed_meta: null,
        blocker: {
          symbol,
          reason: 'official_halt_source_unreadable',
          detail: { stage: 'd1_canonical_trading_restrictions', error: error instanceof Error ? error.message : String(error) },
        },
      })
    }
    return buildResultFromEntries(sessionDate, resolvedEntries.values(), input, false)
  }

  // Card #208 (r1 F1 / SPEC Appendix #1 & #2): if we found candidate halt rows AND their official
  // halt sources are not fresh yet, trigger a single stale-source refresh (honoring 5m backoff),
  // then re-read KV refresh status and re-query canonical_trading_restrictions so any same-day
  // resumption closure is respected immediately. Non-halted stocks with transient quote outages
  // never trigger unnecessary TWSE/TPEX HTTP traffic.
  if (rowsBySymbol.size > 0 && input.refreshIfStale && !privateL4ResearchAllowed(env.KV)) {
    const refreshDate = isIsoDate(input.refreshTradeDate) ? input.refreshTradeDate : todayTw
    const anyStale = OFFICIAL_HALT_SOURCES.some((src) =>
      !isOfficialHaltSourceFresh(refreshStatus, checkedAt, src as OfficialHaltSource, refreshDate, nowMs, refreshTtlMs).fresh,
    )
    if (anyStale) {
      const refreshAttempt = await refreshOfficialSourcesIfStale(env as Bindings, refreshDate, OFFICIAL_HALT_SOURCES, {
        refreshTtlMs,
      }).catch(() => ({ ok: false, refreshed: [] as string[], counts: {} }))
      try {
        const nextState = await readRefreshState()
        refreshStatus = nextState.refreshStatus
        checkedAt = nextState.checkedAt
        refreshFingerprint = nextState.fingerprint
      } catch {
        // Keep previously read refresh status if post-refresh KV read fails.
      }
      if (refreshAttempt.refreshed.length > 0) {
        try {
          rowsBySymbol = await queryHaltRows(uncachedSymbols)
        } catch {
          // Keep previously queried rows if post-refresh D1 re-read fails.
        }
      }
    }
  }

  const candidateSymbols = [...rowsBySymbol.keys()].sort()
  const nonCandidateSymbols = uncachedSymbols.filter((symbol) => !rowsBySymbol.has(symbol))
  const entriesToCache: PerSymbolCachedHaltEntry[] = []

  for (const symbol of nonCandidateSymbols) {
    const entry: PerSymbolCachedHaltEntry = {
      schema_version: 'halted-holdings-symbol-cache-v2',
      session_date: sessionDate,
      mode: input.mode,
      include_inactive: includeInactive,
      symbol,
      refresh_fingerprint: refreshFingerprint,
      record: null,
      confirmed_meta: null,
      blocker: null,
    }
    resolvedEntries.set(symbol, entry)
    entriesToCache.push(entry)
  }

  if (candidateSymbols.length > 0) {
    // Step 2: Load stock identities for halted candidates to verify exact market -> official halt source.
    let identities: Awaited<ReturnType<typeof loadCoreStockIdentitiesBySymbols>>
    try {
      identities = await loadCoreStockIdentitiesBySymbols(env, candidateSymbols, { requireQuerySuccess: true })
    } catch (error) {
      for (const symbol of candidateSymbols) {
        resolvedEntries.set(symbol, {
          schema_version: 'halted-holdings-symbol-cache-v2',
          session_date: sessionDate,
          mode: input.mode,
          include_inactive: includeInactive,
          symbol,
          refresh_fingerprint: refreshFingerprint,
          record: null,
          confirmed_meta: null,
          blocker: {
            symbol,
            reason: 'official_halt_source_unreadable',
            detail: { stage: 'core_stock_identities', error: error instanceof Error ? error.message : String(error) },
          },
        })
      }
      if (input.reuseIntradayCache && entriesToCache.length > 0) {
        await writePerSymbolCacheEntries(env.KV, accountId, entriesToCache)
      }
      return buildResultFromEntries(sessionDate, resolvedEntries.values(), input, false)
    }

    const marketCloseWrittenMemo = new Map<OfficialHaltSource, boolean>()
    const candidateStockIds = new Set<number>(
      [...identities.values()].map((ident) => Number(ident.id)).filter((id) => Number.isSafeInteger(id) && id > 0),
    )

    for (const symbol of candidateSymbols) {
      const makeEntry = (
        record: HaltedHoldingRecord | null,
        confirmedMeta: ConfirmedHaltOrderBlockMeta | null,
        blocker: HaltedHoldingBlocker | null,
      ): PerSymbolCachedHaltEntry => ({
        schema_version: 'halted-holdings-symbol-cache-v2',
        session_date: sessionDate,
        mode: input.mode,
        include_inactive: includeInactive,
        symbol,
        refresh_fingerprint: refreshFingerprint,
        record,
        confirmed_meta: confirmedMeta,
        blocker,
      })

      const identity = identities.get(symbol)
      const venue = identity ? resolveVenue(identity) : null
      const expectedSource = officialHaltSourceForVenue(venue)
      if (!identity || !expectedSource) {
        const entry = makeEntry(null, null, {
          symbol,
          reason: 'halt_market_unknown',
          detail: { venue: venue ?? null, has_identity: Boolean(identity) },
        })
        resolvedEntries.set(symbol, entry)
        entriesToCache.push(entry)
        continue
      }

      const matchingRows = (rowsBySymbol.get(symbol) ?? []).filter((row) => row.source === expectedSource && isIsoDate(row.start_date))
      if (matchingRows.length === 0) {
        const entry = makeEntry(null, null, {
          symbol,
          reason: 'halt_market_unknown',
          detail: {
            venue,
            expected_source: expectedSource,
            observed_sources: [...new Set((rowsBySymbol.get(symbol) ?? []).map((r) => r.source))],
          },
        })
        resolvedEntries.set(symbol, entry)
        entriesToCache.push(entry)
        continue
      }

      // Condition 2: That exchange's official halt source must be fresh (reusing existing restriction freshness check).
      const freshness = isOfficialHaltSourceFresh(refreshStatus, checkedAt, expectedSource, sessionDate, nowMs, refreshTtlMs)
      if (!freshness.fresh) {
        const entry = makeEntry(null, null, {
          symbol,
          reason: 'official_halt_source_stale',
          detail: {
            official_source: expectedSource,
            freshness_reason: freshness.reason,
            status_date: freshness.statusDate,
            checked_at: freshness.checkedAt,
          },
        })
        resolvedEntries.set(symbol, entry)
        entriesToCache.push(entry)
        continue
      }

      // Condition 3 (DB check): verify 0 close price and 0 volume on sessionDate in stock_prices / canonical_market_daily.
      try {
        const dbTrade = await hasSessionPriceOrVolumeInMarketDb(marketDb, identity.id, symbol, sessionDate)
        if (dbTrade.traded) {
          // Traded on sessionDate (e.g. intraday halt resumed before close) -> normal path!
          const entry = makeEntry(null, null, null)
          resolvedEntries.set(symbol, entry)
          entriesToCache.push(entry)
          continue
        }
      } catch (error) {
        resolvedEntries.set(symbol, makeEntry(null, null, {
          symbol,
          reason: 'halt_price_check_failed',
          detail: { stage: 'session_price_volume_check', error: error instanceof Error ? error.message : String(error) },
        }))
        continue
      }

      // Card #208 (r1 F2 / SPEC Appendix #4): in EOD mode, prove that this exchange's closing
      // prices for sessionDate have actually been written before treating a missing row as 0 volume.
      if (input.mode === 'eod') {
        try {
          const closeWritten = await hasMarketSessionCloseWritten(
            coreDb,
            marketDb,
            sessionDate,
            expectedSource,
            candidateStockIds,
            marketCloseWrittenMemo,
          )
          if (!closeWritten) {
            // Transient until evening close arrives: do not cache and do not confirm as halted.
            resolvedEntries.set(symbol, makeEntry(null, null, {
              symbol,
              reason: 'halt_market_close_not_written',
              detail: { official_source: expectedSource, session_date: sessionDate },
            }))
            continue
          }
        } catch (error) {
          resolvedEntries.set(symbol, makeEntry(null, null, {
            symbol,
            reason: 'halt_price_check_failed',
            detail: { stage: 'market_session_close_proof', error: error instanceof Error ? error.message : String(error) },
          }))
          continue
        }
      }

      // Pick earliest official halt start_date covering sessionDate (handles consecutive/extended halt notices).
      const haltStartDate = matchingRows
        .map((r) => r.start_date!)
        .sort()[0]

      const baseConfirmedMeta: ConfirmedHaltOrderBlockMeta = {
        symbol,
        halt_start_date: haltStartDate,
        official_source: expectedSource,
      }

      // Card #208 §2.2 & r1 F3 / SPEC Appendix #5:
      // Last traded close strictly before `sessionDate` (NOT `< haltStartDate`!) so an intraday-started
      // halt that traded in the morning of `halt_start_date` retains `halt_start_date`'s closing price.
      // Continuity check: must be >= previous trading day of `halt_start_date` (no missing trading days).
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
          `).bind(identity.id, sessionDate).first<{ date: string; close: number | null; volume: number | null }>(),
          getPrevTradingDay(coreDb, env.KV, haltStartDate),
        ])
      } catch (error) {
        resolvedEntries.set(symbol, makeEntry(null, baseConfirmedMeta, {
          symbol,
          reason: 'halt_price_check_failed',
          detail: { stage: 'prior_last_close_lookup', error: error instanceof Error ? error.message : String(error) },
        }))
        continue
      }

      const lastClosePrice = positiveFinite(lastCloseRow?.close)
      if (!lastCloseRow || !isIsoDate(lastCloseRow.date) || lastClosePrice == null) {
        const entry = makeEntry(null, baseConfirmedMeta, {
          symbol,
          reason: 'halt_last_close_missing',
          detail: { halt_start_date: haltStartDate, expected_prev_trading_day: expectedPrevTradingDay, official_halt_confirmed: true },
        })
        resolvedEntries.set(symbol, entry)
        entriesToCache.push(entry)
        continue
      }

      if (lastCloseRow.date < expectedPrevTradingDay) {
        const entry = makeEntry(null, { ...baseConfirmedMeta, price_date: lastCloseRow.date, last_close: lastClosePrice }, {
          symbol,
          reason: 'halt_missing_prior_trading_day',
          detail: {
            halt_start_date: haltStartDate,
            last_close_date: lastCloseRow.date,
            expected_prev_trading_day: expectedPrevTradingDay,
            official_halt_confirmed: true,
          },
        })
        resolvedEntries.set(symbol, entry)
        entriesToCache.push(entry)
        continue
      }

      const metaWithPrice: ConfirmedHaltOrderBlockMeta = {
        ...baseConfirmedMeta,
        price_date: lastCloseRow.date,
        last_close: lastClosePrice,
      }

      // §2.2 & r1 F7: Corporate action snapshot must exist, cover `symbol`, and have 0 actions in (price_date, sessionDate].
      try {
        const corpActions = await detectCorporateActionsDuringSuspension(env, symbol, lastCloseRow.date, sessionDate)
        if (corpActions.length > 0) {
          const entry = makeEntry(null, metaWithPrice, {
            symbol,
            reason: 'halt_corporate_action_during_suspension',
            detail: {
              halt_start_date: haltStartDate,
              last_close_date: lastCloseRow.date,
              actions: corpActions,
              official_halt_confirmed: true,
            },
          })
          resolvedEntries.set(symbol, entry)
          entriesToCache.push(entry)
          continue
        }
      } catch (error) {
        // Transient if corporate snapshot hasn't been published yet: do not cache, but keep confirmed_meta for order-blocking.
        resolvedEntries.set(symbol, makeEntry(null, metaWithPrice, {
          symbol,
          reason: 'halt_corporate_action_check_failed',
          detail: {
            stage: 'corporate_action_check',
            error: error instanceof Error ? error.message : String(error),
            official_halt_confirmed: true,
          },
        }))
        continue
      }

      const haltedTradingDays = await countTradingDaysInclusive(haltStartDate, sessionDate, env.KV)
      const record: HaltedHoldingRecord = {
        symbol,
        halt_start_date: haltStartDate,
        official_source: expectedSource,
        price_date: lastCloseRow.date,
        last_close: lastClosePrice,
        source: HALTED_HOLDING_MARK_SOURCE,
        halted_trading_days: Math.max(1, haltedTradingDays),
      }
      const entry = makeEntry(record, { ...metaWithPrice, halted_trading_days: record.halted_trading_days }, null)
      resolvedEntries.set(symbol, entry)
      entriesToCache.push(entry)
    }
  }

  if (input.reuseIntradayCache && entriesToCache.length > 0) {
    await writePerSymbolCacheEntries(env.KV, accountId, entriesToCache)
  }

  return buildResultFromEntries(sessionDate, resolvedEntries.values(), input, false)
}

async function writePerSymbolCacheEntries(
  kv: KVNamespace,
  accountId: number,
  entries: readonly PerSymbolCachedHaltEntry[],
): Promise<void> {
  const memMap = getIsolateSymbolCache(kv)
  await Promise.all(entries.map(async (entry) => {
    const key = symbolCacheKeyFor(accountId, entry.session_date, entry.mode, entry.include_inactive, entry.symbol)
    memMap.set(key, entry)
    await kv.put(key, JSON.stringify(entry), { expirationTtl: HALTED_INTRADAY_CACHE_TTL_SECONDS }).catch(() => {})
  }))
}

/**
 * Card #208 §2.3: Emit at most ONE "halted, no order submitted" execution event per
 * `(account_id, tradeDate, symbol)` per trading day across buy/sell/stop-loss/P9/EOD/manual paths.
 */
export async function recordHaltedHoldingNoOrderEventOnce(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  input: {
    tradeDate: string
    symbol: string
    haltedRecord: HaltedHoldingRecord | ConfirmedHaltOrderBlockMeta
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
    eventType: 'paper_order',
    status: 'skipped',
    reason: HALTED_HOLDING_NO_ORDER_EVENT_REASON,
    detail: {
      halt_start_date: input.haltedRecord.halt_start_date,
      official_source: input.haltedRecord.official_source,
      price_date: input.haltedRecord.price_date ?? null,
      last_close: input.haltedRecord.last_close ?? null,
      halted_trading_days: input.haltedRecord.halted_trading_days ?? null,
      skipped_paths: input.skippedPaths,
    },
    source: input.source,
  })
  await env.KV.put(dedupKey, '1', { expirationTtl: HALTED_NO_ORDER_DEDUP_TTL_SECONDS }).catch(() => {})
  return true
}

/**
 * Card #208 (r2 F2 & F3 / SPEC Appendix #12 & #13):
 * Re-evaluate confirmed halted status against `previousSession` (historical `[start_date, end_date]`
 * without requiring `active = 1`) for stocks that are NOT halted today yet lack a `previousSession`
 * close because they were still halted yesterday (e.g. resumption day before first live quote or
 * capital-reduction resumption morning corporate-action calculation).
 *
 * Returns valuation-safe `HaltedHoldingRecord` entries ONLY. Callers MUST NOT lock orders or emit
 * `halted_holding_no_order` from this fallback.
 */
export async function resolvePriorSessionHaltedValuationFallback(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  input: {
    previousSession: string
    symbols: readonly string[]
    refreshTradeDate?: string
  },
): Promise<Map<string, HaltedHoldingRecord>> {
  const unique = [...new Set(input.symbols.map((s) => String(s ?? '').trim()).filter(Boolean))]
  if (unique.length === 0 || !isIsoDate(input.previousSession)) return new Map()
  const resolved = await resolveConfirmedHaltedHoldings(env, {
    sessionDate: input.previousSession,
    symbols: unique,
    mode: 'eod',
    reuseIntradayCache: true,
    refreshIfStale: true,
    refreshTradeDate: input.refreshTradeDate ?? twToday(),
    includeInactiveHistorical: true,
  })
  return resolved.halted
}
