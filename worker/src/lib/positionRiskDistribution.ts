export type PositionPriceRow = {
  symbol: string
  date: string
  close: number | null
}

export type AdjustedPriceBridgeRow = {
  symbol: string
  date: string
  adj_close: number | null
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
 * Project market bridge rows into correlation price rows using adj_close ONLY.
 * Missing/non-positive adj_close stays null (never substituted with raw close) so the
 * trading date remains on the shared calendar and adjacent dates are never bridged.
 */
export function positionPriceRowsFromAdjustedClose(
  rows: readonly AdjustedPriceBridgeRow[],
): PositionPriceRow[] {
  return rows.map((row) => ({
    symbol: row.symbol,
    date: row.date,
    close: finitePositive(row.adj_close),
  }))
}

function dailyReturnsBySymbol(rows: PositionPriceRow[]): Map<string, Map<string, number>> {
  const calendar = new Set<string>()
  const prices = new Map<string, Map<string, number | null>>()
  for (const row of rows) {
    const symbol = String(row.symbol ?? '').trim()
    const date = String(row.date ?? '').slice(0, 10)
    if (!symbol || !date) continue
    calendar.add(date)
    const close = finitePositive(row.close)
    const series = prices.get(symbol) ?? new Map<string, number | null>()
    series.set(date, close)
    prices.set(symbol, series)
  }

  const days = [...calendar].sort((a, b) => a.localeCompare(b))
  const returns = new Map<string, Map<string, number>>()
  for (const [symbol, byDatePrice] of prices) {
    const byDate = new Map<string, number>()
    for (let index = 1; index < days.length; index += 1) {
      const previous = byDatePrice.get(days[index - 1])
      const current = byDatePrice.get(days[index])
      if (previous == null || current == null) continue
      const value = current / previous - 1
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
}): { correlation: number | null; overlapping_returns: number } {
  const left = String(input.leftSymbol ?? '').trim()
  const right = String(input.rightSymbol ?? '').trim()
  const minimum = input.minimumOverlappingReturns
  if (!left || !right || left === right || !Number.isInteger(minimum) || minimum < 3) {
    return { correlation: null, overlapping_returns: 0 }
  }
  const returns = dailyReturnsBySymbol(input.priceRows)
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

  const returns = dailyReturnsBySymbol(input.priceRows)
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
