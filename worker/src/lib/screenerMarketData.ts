import { databaseForDataDomain } from './dataDomainRegistry'
import { writeSystemLog } from './notify'
import { sendOperatorAlertOnce } from './operatorAlert'
import { loadChipReconcileReceipts } from './chipInstitutionalReconcile'
import type { Bindings } from '../types'
import { classifyBoard } from './boardTradability'
import { loadCoreStockIdentitiesByIds, resolveVenue } from './stockIdentityMarketBridge'
import type { AdjustedGapBar } from './screenerPriceSignals'

export interface CanonicalScreenerPrice {
  date: string
  stock_id: string
  Trading_Volume: number
  Trading_money: number
  open: number
  max: number
  min: number
  close: number
  spread: number
  Trading_turnover: number
}

export interface CanonicalScreenerChip {
  date: string
  stock_id: string
  name: string
  buy: number
  sell: number
  source?: string
  market_segment?: string
  broker_count?: number | null
  estimated_amount?: number | null
  concentration?: number | null
  margin_balance?: number | null
  short_balance?: number | null
  margin_prev_balance?: number | null
  margin_limit?: number | null
  margin_usage_ratio?: number | null
  short_buy?: number | null
  short_sell?: number | null
  short_stock_repayment?: number | null
  short_prev_balance?: number | null
  short_limit?: number | null
  short_usage_ratio?: number | null
  security_lending_borrow?: number | null
  security_lending_return?: number | null
  security_lending_delta?: number | null
  security_lending_balance?: number | null
  security_lending_sell?: number | null
  security_lending_sell_return?: number | null
  security_lending_sell_balance?: number | null
  security_lending_sell_limit?: number | null
}

/** @deprecated Use CanonicalScreenerPrice. The FinMind fetcher is retired. */
export type FMStockPrice = CanonicalScreenerPrice

/** @deprecated Use CanonicalScreenerChip. The FinMind fetcher is retired. */
export type FMChip = CanonicalScreenerChip

export interface CanonicalChipRow {
  stock_id: string
  date: string
  market_segment: string | null
  foreign_net: number | null
  trust_net: number | null
  dealer_net: number | null
  margin_balance?: number | null
  short_balance?: number | null
  margin_prev_balance?: number | null
  margin_limit?: number | null
  margin_usage_ratio?: number | null
  short_buy?: number | null
  short_sell?: number | null
  short_stock_repayment?: number | null
  short_prev_balance?: number | null
  short_limit?: number | null
  short_usage_ratio?: number | null
  security_lending_borrow?: number | null
  security_lending_return?: number | null
  security_lending_delta?: number | null
  security_lending_balance?: number | null
  security_lending_sell?: number | null
  security_lending_sell_return?: number | null
  security_lending_sell_balance?: number | null
  security_lending_sell_limit?: number | null
  source: string | null
  as_of_date?: string | null
}

export interface CanonicalBrokerFlowRow {
  stock_id: string
  date: string
  market_segment: string | null
  net_shares: number | null
  estimated_amount: number | null
  broker_count: number | null
  concentration: number | null
  source: string | null
  as_of_date?: string | null
}

export interface ScreenerPriceRow {
  symbol: string
  market: string | null
  date: string
  open: number | null
  high: number | null
  low: number | null
  close: number | null
  volume: number | null
  avg_price: number | null
}

export function isAutoTradablePriceRow(row: {
  market: string | null
  open: number | null
  avg_price: number | null
}): boolean {
  return classifyBoard(row).eligibleForPendingBuy
}

function toCanonicalScreenerPrice(row: ScreenerPriceRow, researchOnly = false): CanonicalScreenerPrice | null {
  if (!row.close || row.close <= 0) return null
  const synthetic = row.close
  return {
    date: row.date,
    stock_id: row.symbol,
    Trading_Volume: row.volume ?? 0,
    Trading_money: Math.round((row.avg_price ?? row.close) * (row.volume ?? 0)),
    open: researchOnly ? synthetic : (row.open ?? synthetic),
    max: researchOnly ? synthetic : (row.high ?? synthetic),
    min: researchOnly ? synthetic : (row.low ?? synthetic),
    close: row.close,
    spread: 0,
    Trading_turnover: 0,
  }
}

export function splitPriceRowsByBoard(rows: ScreenerPriceRow[], requiredLatestDate?: string): {
  allPrices: CanonicalScreenerPrice[]
  emergingResearchPrices: CanonicalScreenerPrice[]
  tpexSymbols: Set<string>
  laneCounts: { tradable: number; emerging_watchlist: number; research_only: number; stale_excluded: number }
} {
  const allPrices: CanonicalScreenerPrice[] = []
  const emergingResearchPrices: CanonicalScreenerPrice[] = []
  const tpexSymbols = new Set<string>()
  const laneCounts = { tradable: 0, emerging_watchlist: 0, research_only: 0, stale_excluded: 0 }
  const rowsBySymbol = new Map<string, ScreenerPriceRow[]>()

  for (const row of rows) {
    const symbol = String(row.symbol || '').trim()
    if (!symbol) continue
    const list = rowsBySymbol.get(symbol) ?? []
    list.push(row)
    rowsBySymbol.set(symbol, list)
  }

  for (const symbolRows of rowsBySymbol.values()) {
    symbolRows.sort((a, b) => String(a.date).localeCompare(String(b.date)))
    const latest = symbolRows[symbolRows.length - 1]
    if (requiredLatestDate && latest.date !== requiredLatestDate) {
      laneCounts.stale_excluded += 1
      continue
    }
    const board = classifyBoard(latest)
    if (board.recommendationLane === 'tradable') {
      for (const row of symbolRows) {
        const price = toCanonicalScreenerPrice(row)
        if (price) allPrices.push(price)
      }
      laneCounts.tradable += 1
      if (board.boardType === 'OTC') tpexSymbols.add(latest.symbol)
      continue
    }
    if (board.recommendationLane === 'emerging_watchlist') {
      laneCounts.research_only += 1
      continue
    }
    laneCounts.research_only += 1
  }

  return { allPrices, emergingResearchPrices, tpexSymbols, laneCounts }
}

function netToChip(row: {
  stock_id: string
  date: string
  market_segment?: string | null
  source?: string | null
}, role: string, net: number | null | undefined, extras: Partial<CanonicalScreenerChip> = {}, options: { preserveZeroNet?: boolean } = {}): CanonicalScreenerChip | null {
  if (net == null && !options.preserveZeroNet) {
    const hasMetadata = extras.broker_count != null || extras.estimated_amount != null || extras.concentration != null
    if (!hasMetadata) return null
  }
  const value = Number(net ?? 0)
  const hasMetadata = extras.broker_count != null || extras.estimated_amount != null || extras.concentration != null
  if (!Number.isFinite(value) || (value === 0 && !options.preserveZeroNet && !hasMetadata)) return null
  return {
    date: row.date,
    stock_id: row.stock_id,
    name: role,
    buy: value > 0 ? value : 0,
    sell: value < 0 ? Math.abs(value) : 0,
    source: row.source ?? 'canonical',
    market_segment: row.market_segment ?? undefined,
    ...extras,
  }
}

export function chipIdentity(chip: CanonicalScreenerChip): string {
  return `${chip.stock_id}|${chip.date}|${chip.name}`
}

export function canonicalChipRowsToFmChips(
  rows: CanonicalChipRow[],
  brokerRows: CanonicalBrokerFlowRow[] = [],
): CanonicalScreenerChip[] {
  const chips: CanonicalScreenerChip[] = []
  for (const row of rows) {
    // #38: preserve genuine 0-net institutional rows so real 0 is distinguished from missing (null).
    const foreign = row.foreign_net != null ? netToChip(row, 'foreign', row.foreign_net, {}, { preserveZeroNet: true }) : null
    const trust = row.trust_net != null ? netToChip(row, 'trust', row.trust_net, {}, { preserveZeroNet: true }) : null
    // Only emit dealer when foreign/trust exist or dealer is non-zero (FinLab writes dealer_net=0 on margin-only rows).
    const hasCoreInst = row.foreign_net != null || row.trust_net != null
    const dealer = row.dealer_net != null && (hasCoreInst || row.dealer_net !== 0)
      ? netToChip(row, 'dealer', row.dealer_net, {}, { preserveZeroNet: hasCoreInst })
      : null
    if (foreign) chips.push(foreign)
    if (trust) chips.push(trust)
    if (dealer) chips.push(dealer)
    if (
      row.margin_balance != null ||
      row.short_balance != null ||
      row.margin_usage_ratio != null ||
      row.short_buy != null ||
      row.short_sell != null ||
      row.short_usage_ratio != null ||
      row.security_lending_sell != null ||
      row.security_lending_sell_return != null ||
      row.security_lending_sell_balance != null ||
      row.security_lending_balance != null
    ) {
      chips.push({
        date: row.date,
        stock_id: row.stock_id,
        name: 'margin_balance',
        buy: Number(row.margin_balance ?? 0),
        sell: 0,
        source: row.source ?? 'canonical',
        market_segment: row.market_segment ?? undefined,
        margin_balance: row.margin_balance ?? null,
        short_balance: row.short_balance ?? null,
        margin_prev_balance: row.margin_prev_balance ?? null,
        margin_limit: row.margin_limit ?? null,
        margin_usage_ratio: row.margin_usage_ratio ?? null,
        short_buy: row.short_buy ?? null,
        short_sell: row.short_sell ?? null,
        short_stock_repayment: row.short_stock_repayment ?? null,
        short_prev_balance: row.short_prev_balance ?? null,
        short_limit: row.short_limit ?? null,
        short_usage_ratio: row.short_usage_ratio ?? null,
        security_lending_borrow: row.security_lending_borrow ?? null,
        security_lending_return: row.security_lending_return ?? null,
        security_lending_delta: row.security_lending_delta ?? null,
        security_lending_balance: row.security_lending_balance ?? null,
        security_lending_sell: row.security_lending_sell ?? null,
        security_lending_sell_return: row.security_lending_sell_return ?? null,
        security_lending_sell_balance: row.security_lending_sell_balance ?? null,
        security_lending_sell_limit: row.security_lending_sell_limit ?? null,
      })
    }
  }
  for (const row of brokerRows) {
    const broker = netToChip(row, 'broker_flow', row.net_shares, {
      broker_count: row.broker_count ?? null,
      estimated_amount: row.estimated_amount ?? null,
      concentration: row.concentration ?? null,
    }, { preserveZeroNet: true })
    if (broker) chips.push(broker)
  }
  return chips
}

export interface LegacyChipDataRow {
  symbol: string
  date: string
  foreign_buy: number | null
  foreign_sell: number | null
  trust_buy: number | null
  trust_sell: number | null
  dealer_buy: number | null
  dealer_sell: number | null
}

export function chipStockDateKey(stockId: string, date: string): string {
  return `${stockId}|${date}`
}

/**
 * (stock,date) pairs canonical_chip_daily reports institutional flow for. Built from the query rows, not
 * from the converted chips: netToChip drops zero nets, and a zero-net canonical day is still covered.
 * Foreign/trust decide coverage: the FinLab materializer writes dealer_net as a non-null 0 on margin-only rows.
 */
export function canonicalInstitutionalKeys(rows: readonly CanonicalChipRow[]): Set<string> {
  const keys = new Set<string>()
  for (const row of rows) {
    if (row.foreign_net == null && row.trust_net == null) continue
    keys.add(chipStockDateKey(String(row.stock_id), String(row.date)))
  }
  return keys
}

/**
 * Legacy chip_data only fills (stock,date) pairs canonical lacks entirely, under the canonical English names
 * so the filled day counts in scoring. Dates before the canonical window were not queried there, so they are
 * not filled either while canonical has any date.
 */
export function legacyChipRowsToFallbackChips(
  rows: readonly LegacyChipDataRow[],
  canonicalKeys: ReadonlySet<string>,
  canonicalMinDate: string | null,
): CanonicalScreenerChip[] {
  const chips: CanonicalScreenerChip[] = []
  for (const row of rows) {
    if (canonicalMinDate && row.date < canonicalMinDate) continue
    if (canonicalKeys.has(chipStockDateKey(String(row.symbol), String(row.date)))) continue
    for (const [name, buy, sell] of [
      ['foreign', row.foreign_buy, row.foreign_sell],
      ['trust', row.trust_buy, row.trust_sell],
      ['dealer', row.dealer_buy, row.dealer_sell],
    ] as const) {
      if (buy == null && sell == null) continue
      chips.push({ date: row.date, stock_id: row.symbol, name, buy: buy ?? 0, sell: sell ?? 0, source: 'legacy.chip_data' })
    }
  }
  return chips
}

export function mergeCanonicalFirstChips(canonical: CanonicalScreenerChip[], fallback: CanonicalScreenerChip[]): CanonicalScreenerChip[] {
  const seen = new Set<string>()
  const merged: CanonicalScreenerChip[] = []
  for (const chip of canonical) {
    const key = chipIdentity(chip)
    if (seen.has(key)) continue
    seen.add(key)
    merged.push(chip)
  }
  for (const chip of fallback) {
    const key = chipIdentity(chip)
    if (seen.has(key)) continue
    seen.add(key)
    merged.push(chip)
  }
  return merged
}

export async function loadCanonicalChipsFromD1(
  db: D1Database,
  sessionDates: readonly string[],
  chipDays: number,
): Promise<{
  chips: CanonicalScreenerChip[]
  brokerChips: CanonicalScreenerChip[]
  sourceSummary: Record<string, number>
  institutionalKeys: Set<string>
  institutionalMinDate: string | null
}> {
  const chips: CanonicalScreenerChip[] = []
  const brokerChips: CanonicalScreenerChip[] = []
  const sourceSummary: Record<string, number> = {}
  let institutionalKeys = new Set<string>()
  let institutionalMinDate: string | null = null
  const sortedSessions = [...new Set(sessionDates)].sort()
  if (!sortedSessions.length) {
    return { chips, brokerChips, sourceSummary, institutionalKeys, institutionalMinDate }
  }
  const minSessionDate = sortedSessions[0]
  const maxSessionDate = sortedSessions[sortedSessions.length - 1]

  try {
    const { results: canonicalDates } = await db.prepare(
      `SELECT DISTINCT date FROM canonical_chip_daily
       WHERE date >= ? AND date <= ?
       ORDER BY date DESC LIMIT ?`,
    ).bind(minSessionDate, maxSessionDate, chipDays).all<{ date: string }>()
    const dates = (canonicalDates ?? []).map(row => row.date).sort()
    if (dates.length) {
      let results: CanonicalChipRow[] = []
      try {
        const response = await db.prepare(
          `SELECT stock_id, date, market_segment, foreign_net, trust_net, dealer_net,
                  margin_balance, short_balance,
                  margin_prev_balance, margin_limit, margin_usage_ratio,
                  short_buy, short_sell, short_stock_repayment, short_prev_balance, short_limit, short_usage_ratio,
                  security_lending_borrow, security_lending_return, security_lending_delta, security_lending_balance,
                  security_lending_sell, security_lending_sell_return, security_lending_sell_balance, security_lending_sell_limit,
                  source, as_of_date
           FROM canonical_chip_daily
           WHERE date >= ? AND date <= ?`,
        ).bind(dates[0], dates[dates.length - 1]).all<CanonicalChipRow>()
        results = response.results ?? []
      } catch {
        const response = await db.prepare(
          `SELECT stock_id, date, market_segment, foreign_net, trust_net, dealer_net,
                  margin_balance, short_balance, source, as_of_date
           FROM canonical_chip_daily
           WHERE date >= ? AND date <= ?`,
        ).bind(dates[0], dates[dates.length - 1]).all<CanonicalChipRow>()
        results = response.results ?? []
      }
      institutionalKeys = canonicalInstitutionalKeys(results)
      // Only a LIMIT-truncated window leaves older canonical dates unqueried.
      institutionalMinDate = dates.length >= chipDays ? dates[0] : null
      for (const chip of canonicalChipRowsToFmChips(results ?? [])) {
        chips.push(chip)
        const source = chip.source ?? 'canonical_chip_daily'
        sourceSummary[source] = (sourceSummary[source] ?? 0) + 1
      }
    }
  } catch {
    // V4.1 migration may not be present in older local/preview D1 snapshots.
  }

  try {
    const { results: brokerDates } = await db.prepare(
      `SELECT DISTINCT date FROM canonical_broker_flow_daily
       WHERE date >= ? AND date <= ?
       ORDER BY date DESC LIMIT ?`,
    ).bind(minSessionDate, maxSessionDate, chipDays).all<{ date: string }>()
    const dates = (brokerDates ?? []).map(row => row.date).sort()
    if (dates.length) {
      const { results } = await db.prepare(
        `SELECT stock_id, date, market_segment, net_shares, estimated_amount,
                broker_count, concentration, source, as_of_date
         FROM canonical_broker_flow_daily
         WHERE date >= ? AND date <= ?`,
      ).bind(dates[0], dates[dates.length - 1]).all<CanonicalBrokerFlowRow>()
      for (const chip of canonicalChipRowsToFmChips([], results ?? [])) {
        brokerChips.push(chip)
        const source = chip.source ?? 'canonical_broker_flow_daily'
        sourceSummary[source] = (sourceSummary[source] ?? 0) + 1
      }
    }
  } catch {
    // Optional broker lineage table. Missing table must not break listed/OTC scoring.
  }

  return { chips, brokerChips, sourceSummary, institutionalKeys, institutionalMinDate }
}

const SCREENER_PRICE_DATE_PAGE_SIZE = 5
const SCREENER_PRICE_PAGE_CONCURRENCY = 3
const SCREENER_PRICE_PAGE_MAX_ATTEMPTS = 3

function waitForPricePageRetry(delayMs: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, delayMs))
}

interface ScreenerPriceStorageRow {
  stock_id: number | string
  date: string
  open: number | null
  high: number | null
  low: number | null
  close: number | null
  volume: number | null
  avg_price: number | null
}

async function loadScreenerPriceDatePage(
  db: D1Database,
  minDate: string,
  maxDate: string,
): Promise<ScreenerPriceStorageRow[]> {
  let lastError: unknown
  for (let attempt = 1; attempt <= SCREENER_PRICE_PAGE_MAX_ATTEMPTS; attempt += 1) {
    try {
      const result = await db.prepare(
        `SELECT stock_id, date, open, high, low, close, volume, avg_price
           FROM stock_prices
          WHERE date >= ? AND date <= ?
          ORDER BY stock_id, date`,
      ).bind(minDate, maxDate).all<ScreenerPriceStorageRow>()
      return result.results ?? []
    } catch (error) {
      lastError = error
      if (attempt < SCREENER_PRICE_PAGE_MAX_ATTEMPTS) {
        await waitForPricePageRetry(250 * (2 ** (attempt - 1)))
      }
    }
  }
  throw lastError
}

export async function loadScreenerPriceRowsPaged(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  tradingDates: string[],
): Promise<ScreenerPriceRow[]> {
  const marketDb = databaseForDataDomain(env, 'market')
  const storageRows: ScreenerPriceStorageRow[] = []
  const pages: string[][] = []
  for (let offset = 0; offset < tradingDates.length; offset += SCREENER_PRICE_DATE_PAGE_SIZE) {
    pages.push(tradingDates.slice(offset, offset + SCREENER_PRICE_DATE_PAGE_SIZE))
  }
  for (let offset = 0; offset < pages.length; offset += SCREENER_PRICE_PAGE_CONCURRENCY) {
    const batch = pages.slice(offset, offset + SCREENER_PRICE_PAGE_CONCURRENCY)
    const batchRows = await Promise.all(batch.map((pageDates) =>
      loadScreenerPriceDatePage(marketDb, pageDates[0], pageDates[pageDates.length - 1])))
    for (const pageRows of batchRows) storageRows.push(...pageRows)
  }
  const identities = await loadCoreStockIdentitiesByIds(
    env,
    storageRows.map((row) => Number(row.stock_id)).filter(Number.isSafeInteger),
  )
  return storageRows.flatMap((row) => {
    const identity = identities.get(Number(row.stock_id))
    if (!identity?.symbol) return []
    return [{
      symbol: identity.symbol,
      market: resolveVenue(identity),
      date: row.date,
      open: row.open,
      high: row.high,
      low: row.low,
      close: row.close,
      volume: row.volume,
      avg_price: row.avg_price,
    }]
  })
}
export const ADJUSTED_GAP_BAR_SOURCE = 'market.canonical_market_daily:finlab.price'

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared tables: market.canonical_chip_daily, market.canonical_broker_flow_daily,
// market.stock_prices, market.canonical_market_daily, market.chip_data (all read-only).
export const SCREENER_CANONICAL_CHIP_DATES_PG_SQL =
  `SELECT DISTINCT date FROM market.canonical_chip_daily WHERE date >= $1 AND date <= $2 ORDER BY date DESC LIMIT $3`

export const SCREENER_CANONICAL_CHIP_FULL_PG_SQL = `SELECT stock_id, date, market_segment, foreign_net, trust_net, dealer_net,
       margin_balance, short_balance,
       margin_prev_balance, margin_limit, margin_usage_ratio,
       short_buy, short_sell, short_stock_repayment, short_prev_balance, short_limit, short_usage_ratio,
       security_lending_borrow, security_lending_return, security_lending_delta, security_lending_balance,
       security_lending_sell, security_lending_sell_return, security_lending_sell_balance, security_lending_sell_limit,
       source, as_of_date
  FROM market.canonical_chip_daily
 WHERE date >= $1 AND date <= $2
 ORDER BY date DESC, market_segment ASC NULLS FIRST, stock_id ASC, legacy_rowid ASC`

export const SCREENER_CANONICAL_CHIP_COMPAT_PG_SQL = `SELECT stock_id, date, market_segment, foreign_net, trust_net, dealer_net,
       margin_balance, short_balance, source, as_of_date
  FROM market.canonical_chip_daily
 WHERE date >= $1 AND date <= $2
 ORDER BY date DESC, market_segment ASC NULLS FIRST, stock_id ASC, legacy_rowid ASC`

export const SCREENER_CANONICAL_BROKER_DATES_PG_SQL =
  `SELECT DISTINCT date FROM market.canonical_broker_flow_daily WHERE date >= $1 AND date <= $2 ORDER BY date DESC LIMIT $3`

export const SCREENER_CANONICAL_BROKER_ROWS_PG_SQL = `SELECT stock_id, date, market_segment, net_shares, estimated_amount,
       broker_count, concentration, source, as_of_date
  FROM market.canonical_broker_flow_daily
 WHERE date >= $1 AND date <= $2
 ORDER BY date DESC, market_segment ASC, legacy_rowid ASC`

export const SCREENER_PRICE_DATE_PAGE_PG_SQL = `SELECT stock_id, date, open, high, low, close, volume, avg_price
  FROM market.stock_prices
 WHERE date >= $1 AND date <= $2
 ORDER BY stock_id ASC, date ASC`

export const SCREENER_ADJUSTED_GAP_BARS_PG_SQL = `SELECT stock_id, date, adj_high, adj_low
  FROM market.canonical_market_daily
 WHERE source = 'finlab.price' AND date >= $1 AND date <= $2`

export function buildScreenerTradingDatesPgSql(lookbackDays: number): string {
  if (!Number.isInteger(lookbackDays) || lookbackDays < 1) {
    throw new Error(`screener_trading_dates_invalid_lookback:${lookbackDays}`)
  }
  return `WITH RECURSIVE d(date, n) AS (
       SELECT (SELECT MAX(date) FROM market.stock_prices WHERE date <= $1 AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($1, '-${lookbackDays} days'))), 1
       UNION ALL
       SELECT (SELECT MAX(date) FROM market.stock_prices WHERE date < d.date AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($1, '-${lookbackDays} days'))), n + 1
         FROM d WHERE d.date IS NOT NULL AND n < $2
     )
     SELECT date FROM d WHERE date IS NOT NULL ORDER BY date DESC`
}

export const SCREENER_LEGACY_CHIP_DATES_PG_SQL =
  `SELECT DISTINCT date FROM market.chip_data WHERE date >= $1 AND date <= $2 ORDER BY date DESC LIMIT $3`

export const SCREENER_LEGACY_CHIP_ROWS_PG_SQL = `SELECT symbol, date, foreign_buy, foreign_sell, trust_buy, trust_sell, dealer_buy, dealer_sell
  FROM market.chip_data
 WHERE date >= $1 AND date <= $2`

export function buildScreenerExtraCanonicalChipsPgSql(dateCount: number, symbolCount: number): string {
  if (!Number.isInteger(dateCount) || dateCount < 1 || !Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`screener_extra_canonical_chips_invalid_counts:${dateCount}:${symbolCount}`)
  }
  const datePlaceholders = Array.from({ length: dateCount }, (_, i) => `$${i + 1}`).join(', ')
  const symPlaceholders = Array.from({ length: symbolCount }, (_, i) => `$${dateCount + 1 + i}`).join(', ')
  return `SELECT stock_id, date, market_segment, foreign_net, trust_net, dealer_net,
                 margin_balance, short_balance, source, as_of_date
            FROM market.canonical_chip_daily
           WHERE date IN (${datePlaceholders}) AND stock_id IN (${symPlaceholders})
           ORDER BY stock_id ASC, date ASC, source ASC`
}

export function buildScreenerExtraLegacyChipsPgSql(dateCount: number, symbolCount: number): string {
  if (!Number.isInteger(dateCount) || dateCount < 1 || !Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`screener_extra_legacy_chips_invalid_counts:${dateCount}:${symbolCount}`)
  }
  const datePlaceholders = Array.from({ length: dateCount }, (_, i) => `$${i + 1}`).join(', ')
  const symPlaceholders = Array.from({ length: symbolCount }, (_, i) => `$${dateCount + 1 + i}`).join(', ')
  return `SELECT symbol, date, foreign_buy, foreign_sell,
                 trust_buy, trust_sell, dealer_buy, dealer_sell
            FROM market.chip_data
           WHERE date IN (${datePlaceholders}) AND symbol IN (${symPlaceholders})`
}

export interface AdjustedGapBarLoad {
  /** symbol -> date -> adjusted bar */
  bars: Map<string, Map<string, AdjustedGapBar>>
  rows: number
  error: string | null
}

function positiveOrNull(value: unknown): number | null {
  if (value == null || value === '') return null
  const parsed = Number(value)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null
}

/**
 * FinLab adjusted high/low for the given sessions (the canonical adjusted owner; the stock_prices.adj_close
 * mirror is not used). canonical_market_daily is keyed by symbol. Never throws: a failed read returns no bars
 * and the error text, so tech_gap_down degrades to null instead of failing the screener run.
 */
export async function loadAdjustedGapBars(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  dates: readonly string[],
): Promise<AdjustedGapBarLoad> {
  const sessions = [...new Set(dates)].sort()
  const bars = new Map<string, Map<string, AdjustedGapBar>>()
  if (!sessions.length) return { bars, rows: 0, error: null }
  let lastError: unknown
  for (let attempt = 1; attempt <= SCREENER_PRICE_PAGE_MAX_ATTEMPTS; attempt += 1) {
    try {
      const result = await databaseForDataDomain(env, 'market').prepare(
        `SELECT stock_id, date, adj_high, adj_low
           FROM canonical_market_daily
          WHERE source = 'finlab.price' AND date >= ? AND date <= ?`,
      ).bind(sessions[0], sessions[sessions.length - 1])
        .all<{ stock_id: string; date: string; adj_high: number | null; adj_low: number | null }>()
      const rows = result.results ?? []
      for (const row of rows) {
        const symbol = String(row.stock_id)
        let byDate = bars.get(symbol)
        if (!byDate) bars.set(symbol, byDate = new Map())
        byDate.set(String(row.date), { adjHigh: positiveOrNull(row.adj_high), adjLow: positiveOrNull(row.adj_low) })
      }
      return { bars, rows: rows.length, error: null }
    } catch (error) {
      lastError = error
      bars.clear()
      if (attempt < SCREENER_PRICE_PAGE_MAX_ATTEMPTS) await waitForPricePageRetry(250 * (2 ** (attempt - 1)))
    }
  }
  return { bars, rows: 0, error: lastError instanceof Error ? lastError.message : String(lastError) }
}

export interface ScreenerChipFreshness {
  latestInstitutionalChipDate: string | null
  latestBrokerFlowDate: string | null
  priceMaxDate: string | null
  // Price sessions after the latest chip date (price dates are trading sessions; no holiday lookup).
  institutionalStaleSessions: number
  brokerFlowStaleSessions: number
  staleSessions: number
  stale: boolean
}

const INSTITUTIONAL_CHIP_NAMES = new Set(['foreign', 'trust', 'dealer'])

export function screenerChipFreshness(chips: readonly CanonicalScreenerChip[], tradingDates: readonly string[]): ScreenerChipFreshness {
  let latestInstitutionalChipDate: string | null = null
  let latestBrokerFlowDate: string | null = null
  for (const chip of chips) {
    if (INSTITUTIONAL_CHIP_NAMES.has(chip.name) && (!latestInstitutionalChipDate || chip.date > latestInstitutionalChipDate))
      latestInstitutionalChipDate = chip.date
    if (chip.name === 'broker_flow' && (!latestBrokerFlowDate || chip.date > latestBrokerFlowDate))
      latestBrokerFlowDate = chip.date
  }
  const sessions = [...tradingDates].sort()
  const priceMaxDate = sessions.at(-1) ?? null
  const lag = (latest: string | null) => sessions.filter((date) => !latest || date > latest).length
  const institutionalStaleSessions = lag(latestInstitutionalChipDate)
  const brokerFlowStaleSessions = lag(latestBrokerFlowDate)
  const staleSessions = Math.max(institutionalStaleSessions, brokerFlowStaleSessions)
  return {
    latestInstitutionalChipDate, latestBrokerFlowDate, priceMaxDate,
    institutionalStaleSessions, brokerFlowStaleSessions, staleSessions,
    stale: priceMaxDate != null && staleSessions > 0,
  }
}

/**
 * One ops system_logs warn and one console.warn per dedup key. The key is claimed before the write so a
 * failing insert does not re-log every tick. When the KV claim itself fails the row is still written,
 * marked dedup unavailable (so a KV outage logs once per tick until KV recovers). Never throws.
 */
export async function logScreenerAlertOnce(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  dedupKey: string,
  cron: string,
  message: string,
  meta: Record<string, unknown>,
): Promise<boolean> {
  let dedupError: string | null = null
  try {
    if (await env.KV.get(dedupKey)) {
      // Already logged: only an operator alert that failed to send is retried (ALERT-CH).
      await sendOperatorAlertOnce(env, dedupKey, cron, message, { retryOnly: true })
      return false
    }
    await env.KV.put(dedupKey, new Date().toISOString(), { expirationTtl: 2 * 86400 })
  } catch (error) {
    dedupError = error instanceof Error ? error.message : String(error)
  }
  const logged = dedupError == null ? message : `${message}; dedup unavailable: ${dedupError}`
  console.warn(`[${cron}] ${logged}`)
  let written = false
  try {
    await writeSystemLog(databaseForDataDomain(env, 'ops'), 'warn', cron, logged,
      dedupError == null ? meta : { ...meta, dedup_unavailable: dedupError })
    written = true
  } catch (error) {
    console.warn(`[${cron}] ${logged}; ops log failed: ${error instanceof Error ? error.message : String(error)}`)
  }
  // Only on a claimed key (a KV outage would otherwise page every tick); a failed ops log still alerts.
  if (dedupError == null) await sendOperatorAlertOnce(env, dedupKey, cron, message, { newEvent: true })
  return written
}

/** One ops warn per business date (screener attempts and manual reruns share the key); never blocks the run. */
export async function alertScreenerChipStale(
  env: Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings>,
  endDate: string,
  freshness: ScreenerChipFreshness,
): Promise<boolean> {
  if (!freshness.stale) return false
  const message = [
    `screener chip data stale for ${endDate}: price session ${freshness.priceMaxDate}`,
    `institutional chips ${freshness.latestInstitutionalChipDate ?? 'missing'} (${freshness.institutionalStaleSessions} sessions behind)`,
    `broker flow ${freshness.latestBrokerFlowDate ?? 'missing'} (${freshness.brokerFlowStaleSessions} sessions behind)`,
    'chip scores used the latest available dates; scoring is unchanged',
  ].join('; ')
  return logScreenerAlertOnce(env, `cron:alert:screener-chip-stale:${endDate}`, 'screener-chip-stale', message,
    { run_date: endDate, ...freshness })
}

export async function loadMarketDataFromD1(
  env: Bindings,
  priceDays: number = 20,
  chipDays: number = 5,
  asOfDate?: string,
): Promise<{
  allPrices: CanonicalScreenerPrice[]
  emergingResearchPrices: CanonicalScreenerPrice[]
  allChips: CanonicalScreenerChip[]
  tpexSymbols: Set<string>
  laneCounts: { tradable: number; emerging_watchlist: number; research_only: number; stale_excluded: number }
  chipSourceSummary: Record<string, number>
  chipFreshness: ScreenerChipFreshness
  chipReconcileExcludedSymbols: Set<string>
}> {
  const lookbackDays = Math.ceil(priceDays * 1.5) + 7

  const maxAllowedDate = asOfDate || new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)

  const marketDb = databaseForDataDomain(env, 'market')
  const { results: dateRows } = await marketDb.prepare(
    `WITH RECURSIVE d(date, n) AS (
       SELECT (SELECT MAX(date) FROM stock_prices WHERE date <= ?1 AND date >= date(?1, '-${lookbackDays} days')), 1
       UNION ALL
       SELECT (SELECT MAX(date) FROM stock_prices WHERE date < d.date AND date >= date(?1, '-${lookbackDays} days')), n + 1
         FROM d WHERE d.date IS NOT NULL AND n < ?2
     )
     SELECT date FROM d WHERE date IS NOT NULL ORDER BY date DESC`,
  ).bind(maxAllowedDate, priceDays).all<{ date: string }>()
  const tradingDates = (dateRows ?? []).map((r) => r.date).sort()
  if (!tradingDates.length) {
    console.warn('[Screener D1] No trading dates in D1 stock_prices')
    return {
      allPrices: [],
      emergingResearchPrices: [],
      allChips: [],
      tpexSymbols: new Set(),
      laneCounts: { tradable: 0, emerging_watchlist: 0, research_only: 0, stale_excluded: 0 },
      chipSourceSummary: {},
      chipFreshness: screenerChipFreshness([], []),
      chipReconcileExcludedSymbols: new Set(),
    }
  }
  const maxDate = tradingDates[tradingDates.length - 1]
  // #38: use exact trading sessions (tradingDates.slice(-chipDays)), never calendar-day lookback (-13d breaks after long holidays).
  const chipSessionDates = tradingDates.slice(-chipDays)
  const minChipSessionDate = chipSessionDates[0]
  const maxChipSessionDate = chipSessionDates[chipSessionDates.length - 1]

  const priceRows = await loadScreenerPriceRowsPaged(env, tradingDates)
  const { allPrices, tpexSymbols, laneCounts } = splitPriceRowsByBoard(priceRows ?? [], maxDate)

  // #38 Wei AQ Q2(b): collect each stock's OWN last `chipDays` active (volume > 0) price dates so resumed-after-suspension
  // stocks (e.g. 4174/3714/1808 with missing price rows during suspension) retain a complete 5-session chip window.
  const stockActiveWindowDates = new Map<string, string[]>()
  for (const p of allPrices) {
    if (!(Number(p.Trading_Volume) > 0)) continue
    let list = stockActiveWindowDates.get(p.stock_id)
    if (!list) stockActiveWindowDates.set(p.stock_id, list = [])
    list.push(p.date)
  }
  const extraChipSymbols = new Set<string>()
  const extraChipDates = new Set<string>()
  for (const [sym, dates] of stockActiveWindowDates.entries()) {
    const ownLast = [...new Set(dates)].sort().slice(-chipDays)
    stockActiveWindowDates.set(sym, ownLast)
    for (const d of ownLast) {
      if (d < minChipSessionDate) {
        extraChipSymbols.add(sym)
        extraChipDates.add(d)
      }
    }
  }

  const { results: chipDateRows } = await marketDb.prepare(
    `SELECT DISTINCT date FROM chip_data
     WHERE date >= ? AND date <= ?
     ORDER BY date DESC LIMIT ?`,
  ).bind(minChipSessionDate, maxChipSessionDate, chipDays).all<{ date: string }>()
  const chipDates = (chipDateRows ?? []).map((r) => r.date).sort()

  const {
    chips: canonicalChips,
    brokerChips: canonicalBrokerChips,
    sourceSummary: canonicalChipSources,
    institutionalKeys: canonicalInstitutional,
    institutionalMinDate: canonicalInstitutionalMinDate,
  } = await loadCanonicalChipsFromD1(
    marketDb,
    chipSessionDates,
    chipDays,
  )
  let fallbackChips: CanonicalScreenerChip[] = []
  if (chipDates.length) {
    const minChipDate = chipDates[0]
    const maxChipDate = chipDates[chipDates.length - 1]
    const { results: chipRows } = await marketDb.prepare(
      `SELECT symbol, date, foreign_buy, foreign_sell,
              trust_buy, trust_sell, dealer_buy, dealer_sell
       FROM chip_data
       WHERE date >= ? AND date <= ?`,
    ).bind(minChipDate, maxChipDate)
     .all<LegacyChipDataRow>()

    fallbackChips = legacyChipRowsToFallbackChips(chipRows ?? [], canonicalInstitutional, canonicalInstitutionalMinDate)
  }

  // Load targeted older institutional chips ONLY for stocks whose own last `chipDays` active price rows
  // predate `minChipSessionDate` (resumed-after-suspension stocks). Zero extra queries in normal sessions.
  // S2: bound D1 bind parameters to <= 90 per query (D1 hard cap is 100) by chunking both dates and symbols.
  const extraDatesSorted = [...extraChipDates].sort()
  if (extraChipSymbols.size > 0 && extraDatesSorted.length > 0) {
    const symList = [...extraChipSymbols]
    const MAX_D1_BIND_PARAMS = 90
    const dateChunkSize = Math.min(45, extraDatesSorted.length)
    for (let dIdx = 0; dIdx < extraDatesSorted.length; dIdx += dateChunkSize) {
      const dateChunk = extraDatesSorted.slice(dIdx, dIdx + dateChunkSize)
      const datePlaceholders = dateChunk.map(() => '?').join(',')
      const symChunkSize = Math.max(1, MAX_D1_BIND_PARAMS - dateChunk.length)
      for (let i = 0; i < symList.length; i += symChunkSize) {
        const symChunk = symList.slice(i, i + symChunkSize)
        const symPlaceholders = symChunk.map(() => '?').join(',')
        try {
          const { results: extraCanonicalRows } = await marketDb.prepare(
            `SELECT stock_id, date, market_segment, foreign_net, trust_net, dealer_net,
                    margin_balance, short_balance, source, as_of_date
             FROM canonical_chip_daily
             WHERE date IN (${datePlaceholders}) AND stock_id IN (${symPlaceholders})`,
          ).bind(...dateChunk, ...symChunk).all<CanonicalChipRow>()
          for (const key of canonicalInstitutionalKeys(extraCanonicalRows ?? [])) {
            canonicalInstitutional.add(key)
          }
          for (const chip of canonicalChipRowsToFmChips(extraCanonicalRows ?? [])) {
            canonicalChips.push(chip)
            const source = chip.source ?? 'canonical_chip_daily'
            canonicalChipSources[source] = (canonicalChipSources[source] ?? 0) + 1
          }
        } catch {
          // Older local D1 snapshots may not have canonical_chip_daily.
        }
        try {
          const { results: extraLegacyRows } = await marketDb.prepare(
            `SELECT symbol, date, foreign_buy, foreign_sell,
                    trust_buy, trust_sell, dealer_buy, dealer_sell
             FROM chip_data
             WHERE date IN (${datePlaceholders}) AND symbol IN (${symPlaceholders})`,
          ).bind(...dateChunk, ...symChunk).all<LegacyChipDataRow>()
          const extraFallback = legacyChipRowsToFallbackChips(extraLegacyRows ?? [], canonicalInstitutional, null)
          fallbackChips.push(...extraFallback)
        } catch {
          // Ignore if chip_data absent in minimal fixtures.
        }
      }
    }
  }

  // #38: apply daily official institutional reconcile receipts:
  // - Verified days (`ok` | `partial_excluded`): zero-trade traded stocks -> 0 (`source='official_absent'`).
  // - Unverified days (missing receipt / `unreconciled` / `retrying`, e.g. official outage or first 4 sessions after deploy):
  //   preserve original zero-trade = 0 semantics (`source='unverified'`) ONLY on dates where institutional data exists for the market.
  // - Exclusions: apply `excluded_symbols` ONLY when latest receipt `status === 'partial_excluded'`; alert if `status === 'retrying'`.
  const allReceiptDates = [...new Set([...chipSessionDates, ...extraDatesSorted])].sort()
  const reconcileReceipts = await loadChipReconcileReceipts(databaseForDataDomain(env, 'ops'), allReceiptDates)
  const officialAbsentChips: CanonicalScreenerChip[] = []
  const presentInstitutionalKeys = new Set<string>(canonicalInstitutional)
  const datesWithInstitutionalData = new Set<string>()
  for (const chip of canonicalChips) {
    if (INSTITUTIONAL_CHIP_NAMES.has(chip.name)) {
      datesWithInstitutionalData.add(chip.date)
      presentInstitutionalKeys.add(chipStockDateKey(chip.stock_id, chip.date))
    }
  }
  for (const chip of fallbackChips) {
    if (INSTITUTIONAL_CHIP_NAMES.has(chip.name)) {
      datesWithInstitutionalData.add(chip.date)
      presentInstitutionalKeys.add(chipStockDateKey(chip.stock_id, chip.date))
    }
  }

  for (const [d, rec] of reconcileReceipts.entries()) {
    if (rec.status !== 'ok' && rec.status !== 'partial_excluded') continue
    for (const sym of rec.officialAbsentSymbols) {
      const key = chipStockDateKey(sym, d)
      if (presentInstitutionalKeys.has(key)) continue
      presentInstitutionalKeys.add(key)
      for (const role of ['foreign', 'trust', 'dealer'] as const) {
        officialAbsentChips.push({
          date: d,
          stock_id: sym,
          name: role,
          buy: 0,
          sell: 0,
          source: 'official_absent',
        })
      }
    }
  }

  // N4: on dates with institutional market data that lack an `ok`/`partial_excluded` receipt, keep traded-without-row = 0 (`source='unverified'`).
  for (const [sym, ownDates] of stockActiveWindowDates.entries()) {
    for (const d of ownDates) {
      if (!datesWithInstitutionalData.has(d)) continue
      const rec = reconcileReceipts.get(d)
      if (rec && (rec.status === 'ok' || rec.status === 'partial_excluded')) continue
      const key = chipStockDateKey(sym, d)
      if (presentInstitutionalKeys.has(key)) continue
      presentInstitutionalKeys.add(key)
      for (const role of ['foreign', 'trust', 'dealer'] as const) {
        officialAbsentChips.push({
          date: d,
          stock_id: sym,
          name: role,
          buy: 0,
          sell: 0,
          source: 'unverified',
        })
      }
    }
  }

  // Wei 2026-12-17 AQ: exclude mismatched symbols immediately during BOTH `retrying` and `partial_excluded`,
  // so screener does not score or buy unverified symbols while background 10/20/40m re-reconcile runs.
  // Exclusion is lifted automatically once a subsequent reconcile overwrites the receipt with `ok`.
  const latestReconcile = reconcileReceipts.get(maxDate)
  const chipReconcileExcludedSymbols = (
    latestReconcile?.status === 'partial_excluded' || latestReconcile?.status === 'retrying'
  )
    ? new Set<string>(latestReconcile.excludedSymbols)
    : new Set<string>()
  if (latestReconcile?.status === 'retrying') {
    await logScreenerAlertOnce(
      env,
      `cron:alert:screener-chip-reconcile-retrying:${maxDate}`,
      'screener-chip-reconcile',
      `screener excluding ${latestReconcile.excludedSymbols.size} pending mismatch symbol(s) while chip reconcile is retrying for ${maxDate} (attempt=${latestReconcile.attempt}; background 10/20/40m retry in progress, exclusion lifts when confirmed ok)`,
      {
        run_date: maxDate,
        status: latestReconcile.status,
        attempt: latestReconcile.attempt,
        excluded_symbols: [...latestReconcile.excludedSymbols],
      },
    )
  }

  // Broker rows go last: buildStockData keeps the last source per day, and brokerEstimatedAmountTwd needs the
  // broker lineage even on a day legacy fills. Names differ, so the order does not change dedup.
  const allChips = mergeCanonicalFirstChips(canonicalChips, [...officialAbsentChips, ...fallbackChips, ...canonicalBrokerChips])
  const chipSourceSummary = { ...canonicalChipSources }
  for (const chip of [...officialAbsentChips, ...fallbackChips]) {
    const source = chip.source ?? 'legacy.chip_data'
    chipSourceSummary[source] = (chipSourceSummary[source] ?? 0) + 1
  }

  return {
    allPrices,
    emergingResearchPrices: [],
    allChips,
    tpexSymbols,
    laneCounts,
    chipSourceSummary,
    chipFreshness: screenerChipFreshness(allChips, tradingDates),
    chipReconcileExcludedSymbols,
  }
}
