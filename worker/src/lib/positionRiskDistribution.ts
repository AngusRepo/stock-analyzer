import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'

export const CORRELATION_CALENDAR_BENCHMARK_SYMBOL = '0050'
export const CANONICAL_CORRELATION_PRICE_SOURCE = 'finlab.price'
export const ADJUSTMENT_FACTOR_RELATIVE_TOLERANCE = 1e-6
const CORRELATION_BIND_CHUNK_SIZE = 36

export type CanonicalCorrelationDateBound = 'before' | 'on_or_before' | 'none'

export type CanonicalCorrelationPriceRow = {
  symbol: string
  date: string
  close: number | null
  adj_close: number | null
}

export type PositionPriceRow = {
  symbol: string
  date: string
  close: number | null
  /** Optional raw unadjusted close for adjustment-factor step-jump detection (Card #928). */
  raw_close?: number | null
}

export type AdjustedPriceBridgeRow = {
  symbol: string
  date: string
  adj_close: number | null
  close?: number | null
}

export type PositionCorrelationPeer = {
  symbol: string
  correlation: number
  overlapping_returns: number
}

export type PositionCorrelationAssessment = {
  status: 'pass' | 'blocked' | 'fallback_insufficient_data'
  candidate_symbol: string
  max_positive_correlation: number | null
  max_correlation_peer: string | null
  blocking_peers: PositionCorrelationPeer[]
  overlapping_returns: number
  threshold: number
  minimum_overlapping_returns: number
}

function finitePositive(value: unknown): number | null {
  if (value == null || value === '' || typeof value === 'boolean') return null
  const parsed = Number(value)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null
}

/**
 * Project canonical/market price rows into correlation price rows using adj_close ONLY as the return series.
 * Missing/non-positive adj_close stays null (never substituted with raw close) so the
 * trading date remains on the shared calendar and adjacent dates are never bridged.
 * Raw close (when present and positive) is carried separately as `raw_close` strictly for
 * adjustment-factor step-jump detection (Card #928), never as a price fallback.
 */
export function positionPriceRowsFromAdjustedClose(
  rows: readonly AdjustedPriceBridgeRow[],
): PositionPriceRow[] {
  return rows.map((row) => ({
    symbol: row.symbol,
    date: row.date,
    close: finitePositive(row.adj_close),
    raw_close: finitePositive(row.close),
  }))
}

/**
 * Latest `LIMIT ?` canonical_market_daily rows per symbol (source = 'finlab.price').
 * Mirrors paperPortfolioRisk.ts PORTFOLIO_PRICE_SQL: one backward covering-index seek per symbol
 * on PRIMARY KEY(stock_id, date, source), followed by INTEGER PRIMARY KEY rowid lookup (0 table scans).
 * Binds: JSON array of distinct symbols, [dateCutoff], limit.
 */
export function canonicalCorrelationPriceSql(bound: CanonicalCorrelationDateBound): string {
  const dateClause = bound === 'before'
    ? 'AND r.date < ?'
    : bound === 'on_or_before'
      ? 'AND r.date <= ?'
      : ''
  return `
    SELECT d.stock_id AS symbol, d.date, d.close, d.adj_close
      FROM json_each(?) AS ids
      CROSS JOIN canonical_market_daily AS d
     WHERE d.rowid IN (
             SELECT r.rowid
               FROM canonical_market_daily AS r
              WHERE r.stock_id = ids.value
                AND r.source = '${CANONICAL_CORRELATION_PRICE_SOURCE}'
                ${dateClause}
              ORDER BY r.date DESC
              LIMIT ?
           )
     ORDER BY d.stock_id, d.date`
}

/**
 * Load canonical_market_daily (finlab.price) adjusted-close history for correlation checks.
 * Always appends benchmark symbol 0050 by default so the shared trading calendar covers sessions
 * where both candidate and holding were simultaneously halted (Card #928).
 */
export async function loadCanonicalCorrelationPriceRows(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  symbols: readonly string[],
  options: {
    beforeDate?: string
    onOrBeforeDate?: string
    rowsPerSymbol?: number
    includeBenchmarkCalendar?: boolean
  } = {},
): Promise<PositionPriceRow[]> {
  const baseSymbols = [...new Set(symbols.map((value) => String(value ?? '').trim()).filter(Boolean))]
  if (!baseSymbols.length) return []
  const includeBenchmark = options.includeBenchmarkCalendar ?? true
  const querySymbols = includeBenchmark
    ? [...new Set([...baseSymbols, CORRELATION_CALENDAR_BENCHMARK_SYMBOL])]
    : baseSymbols
  const perSymbol = Math.max(1, Math.min(500, Math.floor(options.rowsPerSymbol ?? 61)))
  if (Number.isNaN(perSymbol)) return []
  const bound: CanonicalCorrelationDateBound = options.beforeDate
    ? 'before'
    : options.onOrBeforeDate
      ? 'on_or_before'
      : 'none'
  const dateBinds = options.beforeDate
    ? [options.beforeDate]
    : options.onOrBeforeDate
      ? [options.onOrBeforeDate]
      : []
  const sql = canonicalCorrelationPriceSql(bound)
  const rawRows: CanonicalCorrelationPriceRow[] = []
  const marketDb = databaseForDataDomain(env, 'market')
  for (let offset = 0; offset < querySymbols.length; offset += CORRELATION_BIND_CHUNK_SIZE) {
    const chunk = querySymbols.slice(offset, offset + CORRELATION_BIND_CHUNK_SIZE)
    const response = await marketDb.prepare(sql)
      .bind(JSON.stringify(chunk), ...dateBinds, perSymbol)
      .all<CanonicalCorrelationPriceRow>()
    for (const row of response.results ?? []) {
      rawRows.push({
        symbol: String(row.symbol),
        date: String(row.date),
        close: row.close,
        adj_close: row.adj_close,
      })
    }
  }
  return positionPriceRowsFromAdjustedClose(rawRows)
}

/**
 * Exclude provider bulk-restatement step-jumps (Card #928, SPEC Appendix II):
 * when the adjustment factor (adj_close / close) changed from the prior trading session
 * (relative diff > 1e-6) AND |r_adj| > |r_raw|, treat that interval as missing.
 * On real ex-dividends/splits/capital reductions, raw close jumps and adj_close smooths it
 * (|r_adj| < |r_raw|); on a restatement step-jump, raw close is unchanged while adj_close jumps
 * (|r_adj| > |r_raw|).
 */
export function isAdjustedPriceStepJump(
  prevAdj: number,
  curAdj: number,
  prevRaw: number | null | undefined,
  curRaw: number | null | undefined,
): boolean {
  if (prevRaw == null || curRaw == null) return false
  const prevFactor = prevAdj / prevRaw
  const curFactor = curAdj / curRaw
  if (!Number.isFinite(prevFactor) || !Number.isFinite(curFactor) || prevFactor <= 0) return false
  const relativeFactorDiff = Math.abs(curFactor - prevFactor) / prevFactor
  if (relativeFactorDiff <= ADJUSTMENT_FACTOR_RELATIVE_TOLERANCE) return false
  const adjustedReturn = curAdj / prevAdj - 1
  const rawReturn = curRaw / prevRaw - 1
  if (!Number.isFinite(adjustedReturn) || !Number.isFinite(rawReturn)) return false
  return Math.abs(adjustedReturn) > Math.abs(rawReturn)
}

function dailyReturnsBySymbol(
  rows: PositionPriceRow[],
  options: { window?: number } = {},
): Map<string, Map<string, number>> {
  const calendar = new Set<string>()
  const prices = new Map<string, Map<string, { adj: number | null; raw: number | null }>>()
  for (const row of rows) {
    const symbol = String(row.symbol ?? '').trim()
    const date = String(row.date ?? '').slice(0, 10)
    if (!symbol || !date) continue
    calendar.add(date)
    const adj = finitePositive(row.close)
    const raw = finitePositive(row.raw_close)
    const series = prices.get(symbol) ?? new Map<string, { adj: number | null; raw: number | null }>()
    series.set(date, { adj, raw })
    prices.set(symbol, series)
  }

  const sortedDays = [...calendar].sort((a, b) => a.localeCompare(b))
  const maxDays = options.window != null && Number.isInteger(options.window) && options.window > 0
    ? options.window + 1
    : null
  const days = maxDays != null && sortedDays.length > maxDays
    ? sortedDays.slice(-maxDays)
    : sortedDays

  const returns = new Map<string, Map<string, number>>()
  for (const [symbol, byDatePrice] of prices) {
    const byDate = new Map<string, number>()
    for (let index = 1; index < days.length; index += 1) {
      const previous = byDatePrice.get(days[index - 1])
      const current = byDatePrice.get(days[index])
      if (previous?.adj == null || current?.adj == null) continue
      if (isAdjustedPriceStepJump(previous.adj, current.adj, previous.raw, current.raw)) continue
      const value = current.adj / previous.adj - 1
      if (Number.isFinite(value) && value > -1) byDate.set(days[index], value)
    }
    returns.set(symbol, byDate)
  }
  return returns
}

function pairwiseCorrelationFromReturns(
  leftReturns: Map<string, number> | undefined,
  rightReturns: Map<string, number> | undefined,
  minimum: number,
): { correlation: number | null; overlapping_returns: number; meetsMinimum: boolean } {
  if (!leftReturns || !rightReturns) return { correlation: null, overlapping_returns: 0, meetsMinimum: false }
  const dates = [...leftReturns.keys()].filter((date) => rightReturns.has(date))
  if (dates.length < minimum) return { correlation: null, overlapping_returns: dates.length, meetsMinimum: false }
  const correlation = pearson(
    dates.map((date) => leftReturns.get(date) as number),
    dates.map((date) => rightReturns.get(date) as number),
  )
  return { correlation, overlapping_returns: dates.length, meetsMinimum: true }
}

/** Exact (unrounded) pairwise Pearson return correlation using the same shared-calendar rule as assessPositionCorrelation. */
export function computePairwiseReturnCorrelation(input: {
  leftSymbol: string
  rightSymbol: string
  priceRows: PositionPriceRow[]
  minimumOverlappingReturns: number
  window?: number
}): { correlation: number | null; overlapping_returns: number } {
  const left = String(input.leftSymbol ?? '').trim()
  const right = String(input.rightSymbol ?? '').trim()
  const minimum = input.minimumOverlappingReturns
  if (!left || !right || left === right || !Number.isInteger(minimum) || minimum < 3) {
    return { correlation: null, overlapping_returns: 0 }
  }
  const returns = dailyReturnsBySymbol(input.priceRows, { window: input.window })
  const { correlation, overlapping_returns } = pairwiseCorrelationFromReturns(
    returns.get(left),
    returns.get(right),
    minimum,
  )
  return { correlation, overlapping_returns }
}

function pearson(left: number[], right: number[]): number | null {
  if (left.length !== right.length || left.length < 2) return null
  const leftMean = left.reduce((sum, value) => sum + value, 0) / left.length
  const rightMean = right.reduce((sum, value) => sum + value, 0) / right.length
  let covariance = 0
  let leftVariance = 0
  let rightVariance = 0
  for (let index = 0; index < left.length; index += 1) {
    const leftDelta = left[index] - leftMean
    const rightDelta = right[index] - rightMean
    covariance += leftDelta * rightDelta
    leftVariance += leftDelta * leftDelta
    rightVariance += rightDelta * rightDelta
  }
  const denominator = Math.sqrt(leftVariance * rightVariance)
  if (!Number.isFinite(denominator) || denominator === 0) return null
  return Math.max(-1, Math.min(1, covariance / denominator))
}

export function assessPositionCorrelation(input: {
  candidateSymbol: string
  holdingSymbols: string[]
  priceRows: PositionPriceRow[]
  threshold: number
  /** trading:risk_config.position.minCorrelationOverlap (C28-01); an invalid value blocks. */
  minimumOverlappingReturns: number
  /** trading:risk_config.position.correlationWindow (Card #928); when set, caps shared calendar to last window + 1 sessions. */
  window?: number
}): PositionCorrelationAssessment {
  const threshold = Math.max(0, Math.min(1, Number(input.threshold) || 0.7))
  const minimum = input.minimumOverlappingReturns
  const candidate = String(input.candidateSymbol ?? '').trim()
  if (!Number.isInteger(minimum) || minimum < 3) {
    return {
      status: 'blocked', candidate_symbol: candidate, max_positive_correlation: null,
      max_correlation_peer: null, blocking_peers: [], overlapping_returns: 0, threshold,
      minimum_overlapping_returns: minimum,
    }
  }
  const peers = [...new Set(input.holdingSymbols.map((value) => String(value).trim()))]
    .filter((value) => value && value !== candidate)
  if (!peers.length) {
    return {
      status: 'pass', candidate_symbol: candidate, max_positive_correlation: null,
      max_correlation_peer: null, blocking_peers: [], overlapping_returns: 0, threshold,
      minimum_overlapping_returns: minimum,
    }
  }

  const returns = dailyReturnsBySymbol(input.priceRows, { window: input.window })
  const candidateReturns = returns.get(candidate)
  let assessedPeers = 0
  let maxCorrelation: number | null = null
  let maxPeer: string | null = null
  let maxOverlap = 0
  const blockingPeers: PositionCorrelationPeer[] = []
  for (const peer of peers) {
    const pair = pairwiseCorrelationFromReturns(candidateReturns, returns.get(peer), minimum)
    if (!pair.meetsMinimum) continue
    assessedPeers += 1
    if (pair.correlation == null) continue
    if (pair.correlation >= threshold) {
      blockingPeers.push({
        symbol: peer,
        correlation: Math.round(pair.correlation * 10_000) / 10_000,
        overlapping_returns: pair.overlapping_returns,
      })
    }
    if (maxCorrelation == null || pair.correlation > maxCorrelation) {
      maxCorrelation = pair.correlation
      maxPeer = peer
      maxOverlap = pair.overlapping_returns
    }
  }
  blockingPeers.sort((a, b) => (b.correlation - a.correlation) || a.symbol.localeCompare(b.symbol))

  const status = assessedPeers === 0
    ? 'fallback_insufficient_data'
    : maxCorrelation != null && maxCorrelation >= threshold
      ? 'blocked'
      : 'pass'
  return {
    status,
    candidate_symbol: candidate,
    max_positive_correlation: maxCorrelation == null ? null : Math.round(maxCorrelation * 10_000) / 10_000,
    max_correlation_peer: maxPeer,
    blocking_peers: blockingPeers,
    overlapping_returns: maxOverlap,
    threshold,
    minimum_overlapping_returns: minimum,
  }
}

export async function loadPositionPriceRows(
  db: D1Database,
  symbols: string[],
  window: number,
): Promise<PositionPriceRow[]> {
  const unique = [...new Set(symbols.map((value) => String(value).trim()))].filter(Boolean)
  if (!unique.length) return []
  const placeholders = unique.map(() => '?').join(',')
  const boundedWindow = Math.max(20, Math.min(260, Math.floor(window)))
  const { results } = await db.prepare(`
    SELECT symbol, date, close
      FROM (
        SELECT s.symbol, sp.date, sp.close,
               ROW_NUMBER() OVER (PARTITION BY s.symbol ORDER BY sp.date DESC) AS rn
          FROM stock_prices sp
          JOIN stocks s ON s.id=sp.stock_id
         WHERE s.symbol IN (${placeholders}) AND sp.close>0
      )
     WHERE rn<=?
     ORDER BY symbol ASC, date ASC
  `).bind(...unique, boundedWindow + 1).all<PositionPriceRow>()
  return results ?? []
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL (additive; D1 unchanged) ──

export function buildCanonicalCorrelationPricePgSql(bound: CanonicalCorrelationDateBound): string {
  const dateClause = bound === 'before'
    ? 'AND r.date < $2'
    : bound === 'on_or_before'
      ? 'AND r.date <= $2'
      : ''
  const limitParam = bound === 'none' ? '$2' : '$3'
  return `
    SELECT d.stock_id AS symbol, d.date, d.close, d.adj_close
      FROM jsonb_array_elements_text($1::text::jsonb) AS ids(value)
      CROSS JOIN LATERAL (
        SELECT r.stock_id, r.date, r.close, r.adj_close
          FROM market.canonical_market_daily AS r
         WHERE r.stock_id = ids.value
           AND r.source = '${CANONICAL_CORRELATION_PRICE_SOURCE}'
           ${dateClause}
         ORDER BY r.date DESC
         LIMIT ${limitParam}
      ) AS d
     ORDER BY d.stock_id ASC, d.date ASC
  `.trim()
}

export function buildLoadPositionPriceRowsPgSql(symbolCount: number): string {
  const n = Math.floor(symbolCount)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('symbolCount must be positive')
  const placeholders = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(',')
  return `
    SELECT symbol, date, close
      FROM (
        SELECT s.symbol, sp.date, sp.close,
               ROW_NUMBER() OVER (PARTITION BY s.symbol ORDER BY sp.date DESC) AS rn
          FROM market.stock_prices sp
          JOIN core.stocks s ON s.id = sp.stock_id
         WHERE s.symbol IN (${placeholders}) AND sp.close > 0
      ) AS ranked
     WHERE rn <= $${n + 1}
     ORDER BY symbol ASC, date ASC
  `.trim()
}
