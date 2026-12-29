// /api/paper/portfolio-risk: five portfolio risk readings of the current holdings, each beside the limit the
// runtime already enforces for that concept when one exists. Limits are read from the KV configs the runtime
// reads (never a constant here):
//   exposure     runtime targetExposureCap = trading:risk_config.portfolio.<level>TargetExposure (marketRiskRuntime)
//   sector share trading:config.l4Distribution.constraints.sector_concentration_cap (L4 allocator sector weight cap,
//                ml-controller portfolio_allocation.apply_categorical_exposure_cap); the entry gate's
//                trading:risk_config.position.maxPerSector (names per sector, paperEntryTasks) shown beside it.
//                Both group by core stocks.sector, the column L4 (daily_recommendations.sector) and the gate read.
//   beta         no setting -> drawn without a limit
//   correlation  trading:risk_config.position.correlationThreshold / correlationWindow / minCorrelationOverlap
//                (the entry gate assessPositionCorrelation)
//   liquidity    trading:risk_config.order.maxVolumeParticipation (G14 order cap, share of 20d average volume),
//                trading:config.momentum.avgVolumeLookbackDays (the average-volume window the runtime uses)
// No setting defines a "watch" band below any limit, so every warn threshold is null (reported, not invented).
//
// Market data: canonical_market_daily (finlab.price lineage), one backward seek per symbol on its
// PRIMARY KEY (stock_id, date, source) limited to the rows needed. Sector: core stocks.sector on its symbol
// autoindex (PORTFOLIO_SECTOR_SQL).
import { assessPositionCorrelation, type PositionPriceRow } from './positionRiskDistribution'

/** β reference: the 0050 ETF (adjusted close, same lineage as the holdings). Display reference only. */
export const BETA_BENCHMARK_SYMBOL = '0050'
export const PRICE_SOURCE = 'finlab.price'

/** Latest `LIMIT ?` canonical rows per symbol on or before a date (binds: JSON symbols, date, limit). */
export const PORTFOLIO_PRICE_SQL = `
  SELECT d.stock_id AS symbol, d.date, d.close, d.adj_close, d.volume
    FROM json_each(?) AS ids
    CROSS JOIN canonical_market_daily AS d
   WHERE d.rowid IN (
           SELECT r.rowid FROM canonical_market_daily AS r
            WHERE r.stock_id = ids.value AND r.source = '${PRICE_SOURCE}' AND r.date <= ?
            ORDER BY r.date DESC
            LIMIT ?
         )
   ORDER BY d.stock_id, d.date`

/** core stocks.sector per held symbol (binds: JSON symbols): the column the entry gate's maxPerSector count reads
 * and the screener copies into daily_recommendations.sector, which L4's sector cap groups by. */
export const PORTFOLIO_SECTOR_SQL = `
  SELECT symbol, sector FROM stocks WHERE symbol IN (SELECT value FROM json_each(?)) ORDER BY symbol`

/** Latest positive paper NAV snapshot for an account: aligned with drawdownFromSnapshots (binds: account_id). */
export const LATEST_NAV_SNAPSHOT_SQL = `
  SELECT date, total_value FROM paper_daily_snapshots WHERE account_id = ? AND total_value > 0 ORDER BY date DESC LIMIT 1`

export interface NavSnapshot { date: string; total_value: number }

export type NavSourceBasis = 'same_session' | 'snapshot_newer' | 'snapshot_stale' | 'unknown'

export interface PortfolioRiskNavSource {
  kind: 'paper_daily_snapshot'
  date: string | null
  total_value: number | null
  basis: NavSourceBasis
}

/** Shared cache-key segment for /portfolio-risk and /drawdown-check so both invalidate together on snapshot writes. */
export function navSnapshotKeyPart(snap: NavSnapshot | null): string {
  return `${snap?.date ?? 'none'}:${snap?.total_value ?? 'none'}`
}

export function portfolioRiskCacheKeyPath(
  today: string,
  snap: NavSnapshot | null,
  positions: ReadonlyArray<{ symbol: string; shares: number }>,
): string {
  return `${today}/${navSnapshotKeyPart(snap)}/${positions.map((p) => `${p.symbol}:${p.shares}`).join(',')}`
}

export function drawdownCheckCacheKeyPath(
  today: string,
  snap: NavSnapshot | null,
  heldSymbols: Iterable<string>,
): string {
  return `${today}/${navSnapshotKeyPart(snap)}/${[...heldSymbols].sort().join(',')}`
}

/** L4 category key, as ml-controller portfolio_allocation.apply_categorical_exposure_cap normalizes it:
 * trimmed, upper-cased; '', UNKNOWN, UNCLASSIFIED, NONE, NULL are uncategorized and never capped.
 * Any other label (「其他」 included) is one category. */
const L4_UNCATEGORIZED = new Set(['', 'UNKNOWN', 'UNCLASSIFIED', 'NONE', 'NULL'])
export function l4SectorKey(sector: string | null | undefined): string | null {
  const key = String(sector ?? '').trim().toUpperCase()
  return L4_UNCATEGORIZED.has(key) ? null : key
}

/** Entry-gate sector key (paperEntryTasks sectorCountMap): `stocks.sector ?? 'UNKNOWN'`, only for symbols with a stocks row. */
export const entryGateSectorKey = (sector: string | null) => sector ?? 'UNKNOWN'

export interface PriceRow { symbol: string; date: string; close: number | null; adj_close: number | null; volume: number | null }

export interface RiskLimit { value: number; owner: string; context?: string }

export interface RiskLimits {
  exposure: RiskLimit | null
  exposure_unavailable_reason?: string | null
  sector_share: RiskLimit | null
  /** KV has a cap L4 does not apply (apply_categorical_exposure_cap only caps when 0 < cap < 1). */
  sector_share_inactive: number | null
  max_per_sector: RiskLimit | null
  correlation: RiskLimit | null
  correlation_window: number | null
  min_correlation_overlap: number | null
  participation: RiskLimit | null
  adv_lookback: number | null
}

export type MetricStatus = 'safe' | 'warn' | 'danger' | 'no_limit' | 'unavailable'

export interface RiskMetric {
  key: 'exposure' | 'sector' | 'beta' | 'correlation' | 'liquidity'
  value: number | null
  limit: RiskLimit | null
  /** Lower edge of the watch band; no KV setting defines one today, so always null. */
  warn: RiskLimit | null
  status: MetricStatus
  reason: string | null
  detail: Record<string, unknown>
}

export interface PortfolioRiskInput {
  positions: Array<{ symbol: string; shares: number }>
  prices: PriceRow[]
  /** core stocks.sector by symbol; a symbol absent from the map has no stocks row. */
  sectors: Map<string, string | null>
  nav: { snapshot: NavSnapshot | null }
  limits: RiskLimits
  /** Average volume uses sessions before this date, like G14 (marketVolumeContext beforeDate). */
  advBefore?: string
}

export interface MissingSetting { metric: RiskMetric['key']; band: 'limit' | 'warn'; note: string }

export interface PortfolioRiskResult {
  as_of: string | null
  positions_value: number | null
  nav: number | null
  nav_source: PortfolioRiskNavSource
  metrics: RiskMetric[]
  holdings: Array<{ symbol: string; shares: number; close: number | null; weight_nav: number | null; sector: string | null;
    beta: number | null; beta_overlap: number; adv: number | null; adv_ratio: number | null; days_to_liquidate: number | null }>
  missing_settings: MissingSetting[]
}

const r4 = (n: number) => Math.round(n * 10_000) / 10_000
const finitePositive = (value: unknown): number | null => {
  const n = Number(value)
  return value != null && value !== '' && Number.isFinite(n) && n > 0 ? n : null
}

export function metricStatus(value: number | null, limit: RiskLimit | null, warn: RiskLimit | null): MetricStatus {
  if (value == null) return 'unavailable'
  if (!limit) return warn && value >= warn.value ? 'warn' : 'no_limit'
  if (value >= limit.value) return 'danger'
  return warn && value >= warn.value ? 'warn' : 'safe'
}

function seriesBySymbol(prices: PriceRow[]) {
  const map = new Map<string, PriceRow[]>()
  for (const row of prices) map.set(row.symbol, [...(map.get(row.symbol) ?? []), row])
  for (const rows of map.values()) rows.sort((a, b) => a.date.localeCompare(b.date))
  return map
}

export function adjustedReturns(rows: PriceRow[]): Map<string, number> {
  const out = new Map<string, number>()
  for (let i = 1; i < rows.length; i++) {
    const prev = finitePositive(rows[i - 1].adj_close), cur = finitePositive(rows[i].adj_close)
    if (prev != null && cur != null) out.set(rows[i].date, cur / prev - 1)
  }
  return out
}

/** OLS β of a symbol's daily returns on the benchmark's over their latest `window` common dates. */
export function betaOf(symbol: Map<string, number>, benchmark: Map<string, number>, window: number, minOverlap: number):
  { beta: number | null; overlap: number } {
  const dates = [...symbol.keys()].filter((date) => benchmark.has(date)).sort().slice(-window)
  if (dates.length < Math.max(3, minOverlap)) return { beta: null, overlap: dates.length }
  const x = dates.map((d) => benchmark.get(d)!), y = dates.map((d) => symbol.get(d)!)
  const mx = x.reduce((s, v) => s + v, 0) / x.length, my = y.reduce((s, v) => s + v, 0) / y.length
  let cov = 0, varX = 0
  for (let i = 0; i < x.length; i++) { cov += (x[i] - mx) * (y[i] - my); varX += (x[i] - mx) ** 2 }
  return { beta: varX > 0 ? r4(cov / varX) : null, overlap: dates.length }
}

/** Five risk readings of the holdings and the KV limits behind them; pure (no IO). */
export function computePortfolioRisk(input: PortfolioRiskInput): PortfolioRiskResult {
  const { limits } = input
  const series = seriesBySymbol(input.prices)
  const held = input.positions.filter((p) => p.symbol && Number(p.shares) > 0)
  const asOf = series.get(BETA_BENCHMARK_SYMBOL)?.at(-1)?.date
    ?? held.map((p) => series.get(p.symbol)?.at(-1)?.date).filter((d): d is string => !!d).sort().at(-1) ?? null
  const closeOf = (symbol: string) => finitePositive(series.get(symbol)?.at(-1)?.close)
  const unpriced = held.filter((p) => closeOf(p.symbol) == null).map((p) => p.symbol)
  const positionsValue = unpriced.length ? null : held.reduce((s, p) => s + p.shares * closeOf(p.symbol)!, 0)
  const rawSnap = input.nav.snapshot
  const snapDate = rawSnap && /^\d{4}-\d{2}-\d{2}$/.test(String(rawSnap.date ?? '').slice(0, 10))
    ? String(rawSnap.date).slice(0, 10) : null
  const snapTotal = rawSnap ? finitePositive(rawSnap.total_value) : null
  const validSnap = snapDate && snapTotal != null ? { date: snapDate, total_value: snapTotal } : null
  const nav = validSnap?.total_value ?? null
  const navBasis: NavSourceBasis = !validSnap || !asOf
    ? 'unknown'
    : validSnap.date === asOf
      ? 'same_session'
      : validSnap.date > asOf
        ? 'snapshot_newer'
        : 'snapshot_stale'
  const nav_source: PortfolioRiskNavSource = {
    kind: 'paper_daily_snapshot',
    date: validSnap?.date ?? null,
    total_value: validSnap?.total_value ?? null,
    basis: navBasis,
  }
  const mv = (p: { symbol: string; shares: number }) => { const c = closeOf(p.symbol); return c == null ? null : p.shares * c }

  const benchmarkReturns = adjustedReturns(series.get(BETA_BENCHMARK_SYMBOL) ?? [])
  const window = limits.correlation_window, minOverlap = limits.min_correlation_overlap
  const participation = limits.participation?.value ?? null
  const holdings = held.map((p) => {
    const rows = series.get(p.symbol) ?? []
    const { beta, overlap } = window && minOverlap != null && benchmarkReturns.size
      ? betaOf(adjustedReturns(rows), benchmarkReturns, window, minOverlap) : { beta: null, overlap: 0 }
    const lookback = limits.adv_lookback
    const volumeRows = input.advBefore ? rows.filter((r) => r.date < input.advBefore!) : rows
    const volumes = lookback ? volumeRows.slice(-lookback).map((r) => Number(r.volume)).filter((v) => Number.isFinite(v) && v >= 0) : []
    const adv = lookback && volumes.length ? volumes.reduce((s, v) => s + v, 0) / volumes.length : null
    const value = mv(p)
    return {
      symbol: p.symbol, shares: p.shares, close: closeOf(p.symbol),
      weight_nav: value != null && nav ? r4(value / nav) : null,
      sector: input.sectors.get(p.symbol) ?? null,
      beta, beta_overlap: overlap,
      adv: adv != null ? Math.round(adv) : null,
      adv_ratio: adv ? r4(p.shares / adv) : null,
      days_to_liquidate: adv && participation && participation > 0 ? Math.round(p.shares / (adv * participation) * 1000) / 1000 : null,
    }
  })

  const metrics: RiskMetric[] = []
  const push = (key: RiskMetric['key'], value: number | null, limit: RiskLimit | null, reason: string | null, detail: Record<string, unknown>) =>
    metrics.push({ key, value, limit, warn: null, status: metricStatus(value, limit, null), reason: value == null ? reason : null, detail })

  // 1. Exposure: holdings at the last close over latest paper snapshot NAV.
  push('exposure', positionsValue != null && nav ? r4(positionsValue / nav) : null, limits.exposure,
    unpriced.length ? 'price_missing:' + unpriced.join(',') : 'nav_snapshot_missing',
    { positions_value: positionsValue != null ? Math.round(positionsValue) : null, nav: nav != null ? Math.round(nav) : null,
      limit_unavailable_reason: limits.exposure ? null : limits.exposure_unavailable_reason ?? 'runtime_exposure_cap_unavailable' })

  // 2. Largest stocks.sector share of NAV, grouped the way L4's sector cap groups (uncategorized names are not
  //    capped by L4, so they are listed, not summed). Beside it, the entry gate's names-per-sector count.
  const sectors = new Map<string, { label: string; value: number; symbols: string[] }>()
  for (const h of holdings) {
    const value = mv(h), key = l4SectorKey(h.sector)
    if (value == null || key == null) continue
    const slot = sectors.get(key) ?? { label: String(h.sector).trim(), value: 0, symbols: [] }
    slot.value += value; slot.symbols.push(h.symbol)
    sectors.set(key, slot)
  }
  const top = [...sectors.values()].sort((a, b) => b.value - a.value || a.label.localeCompare(b.label))[0]
  const uncategorized = holdings.filter((h) => l4SectorKey(h.sector) == null).map((h) => h.symbol)
  const gateCounts = new Map<string, string[]>()
  for (const h of holdings) {
    if (!input.sectors.has(h.symbol)) continue
    const key = entryGateSectorKey(input.sectors.get(h.symbol) ?? null)
    gateCounts.set(key, [...(gateCounts.get(key) ?? []), h.symbol])
  }
  push('sector', top && nav ? r4(top.value / nav) : null, limits.sector_share,
    !held.length ? 'no_positions' : !nav ? 'nav_snapshot_missing' : 'sector_missing',
    { sector: top?.label ?? null, symbols: top?.symbols ?? [], uncategorized,
      no_stocks_row: holdings.filter((h) => !input.sectors.has(h.symbol)).map((h) => h.symbol),
      max_per_sector: limits.max_per_sector,
      entry_gate: gateCounts.size ? { max_names: Math.max(...[...gateCounts.values()].map((v) => v.length)),
        by_sector: [...gateCounts].sort((a, b) => b[1].length - a[1].length || (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)).map(([sector, symbols]) => ({ sector, symbols })) } : null,
      sector_cap_inactive: limits.sector_share_inactive,
      taxonomy: 'core stocks.sector' })

  // 3. Market-value-weighted β of the held names.
  const betaRows = holdings.filter((h) => h.beta != null && mv(h) != null)
  const betaWeight = betaRows.reduce((s, h) => s + mv(h)!, 0)
  push('beta', betaRows.length && betaWeight > 0 ? r4(betaRows.reduce((s, h) => s + h.beta! * mv(h)!, 0) / betaWeight) : null, null,
    !held.length ? 'no_positions' : !window ? 'correlation_window_missing' : 'beta_history_insufficient',
    { benchmark: BETA_BENCHMARK_SYMBOL, window, min_overlap: minOverlap, covered: betaRows.map((h) => h.symbol),
      missing: holdings.filter((h) => h.beta == null).map((h) => h.symbol) })

  // 4. Highest pairwise ρ of daily returns, same Pearson and overlap rule as the entry correlation gate.
  let best: { rho: number; a: string; b: string; overlap: number } | null = null
  let pairs = 0
  if (window && minOverlap != null && held.length >= 2) {
    const rows: PositionPriceRow[] = held.flatMap((p) => (series.get(p.symbol) ?? []).slice(-(window + 1))
      .flatMap((r) => finitePositive(r.adj_close) != null ? [{ symbol: p.symbol, date: r.date, close: Number(r.adj_close) }] : []))
    const symbols = held.map((p) => p.symbol)
    for (const candidate of symbols) {
      const result = assessPositionCorrelation({ candidateSymbol: candidate, holdingSymbols: symbols.filter((s) => s > candidate),
        priceRows: rows, threshold: limits.correlation?.value ?? 1, minimumOverlappingReturns: minOverlap })
      if (result.max_positive_correlation == null || !result.max_correlation_peer) continue
      pairs++
      if (!best || result.max_positive_correlation > best.rho)
        best = { rho: result.max_positive_correlation, a: candidate, b: result.max_correlation_peer, overlap: result.overlapping_returns }
    }
  }
  push('correlation', best ? r4(best.rho) : null, limits.correlation,
    held.length < 2 ? 'fewer_than_two_positions' : !window ? 'correlation_window_missing' : 'correlation_history_insufficient',
    { pair: best ? [best.a, best.b] : null, overlap: best?.overlap ?? null, window, min_overlap: minOverlap, assessed_candidates: pairs })

  // 5. Largest holding as a share of its average daily volume, and sessions to exit at the G14 participation.
  const liquid = holdings.filter((h) => h.adv_ratio != null).sort((a, b) => b.adv_ratio! - a.adv_ratio! || a.symbol.localeCompare(b.symbol))
  const worst = liquid[0]
  push('liquidity', worst ? worst.adv_ratio : null, limits.participation,
    !held.length ? 'no_positions' : !limits.adv_lookback ? 'adv_lookback_missing' : 'volume_history_missing',
    { symbol: worst?.symbol ?? null, adv: worst?.adv ?? null, shares: worst?.shares ?? null,
      days_to_liquidate: worst?.days_to_liquidate ?? null, lookback: limits.adv_lookback, participation })

  const missing: MissingSetting[] = [
    ...(limits.exposure ? [] : [{ metric: 'exposure' as const, band: 'limit' as const, note: 'runtime targetExposureCap unavailable' }]),
    ...(limits.sector_share ? [] : [{ metric: 'sector' as const, band: 'limit' as const, note: limits.sector_share_inactive != null
      ? `l4Distribution.constraints.sector_concentration_cap=${limits.sector_share_inactive} is not applied by L4 (needs 0 < cap < 1)`
      : 'l4Distribution.constraints.sector_concentration_cap missing' }]),
    { metric: 'beta', band: 'limit', note: 'no KV setting caps portfolio beta' },
    ...(limits.correlation ? [] : [{ metric: 'correlation' as const, band: 'limit' as const, note: 'risk_config.position.correlationThreshold missing' }]),
    ...(limits.participation ? [] : [{ metric: 'liquidity' as const, band: 'limit' as const, note: 'risk_config.order.maxVolumeParticipation missing' }]),
    ...(['exposure', 'sector', 'beta', 'correlation', 'liquidity'] as const).map((metric) => ({ metric, band: 'warn' as const, note: 'no KV setting defines a watch band' })),
  ]
  return { as_of: asOf, positions_value: positionsValue != null ? Math.round(positionsValue) : null,
    nav: nav != null ? Math.round(nav) : null, nav_source, metrics, holdings, missing_settings: missing }
}

const validFraction = (value: unknown) => typeof value === 'number' && Number.isFinite(value) && value > 0 && value <= 1 ? value : null
const validCount = (value: unknown) => typeof value === 'number' && Number.isInteger(value) && value > 0 ? value : null

/** KV limits from the effective risk config, trading config and runtime market risk (no fallbacks). */
export function riskLimitsFrom(input: {
  risk: { position?: Record<string, unknown>; order?: Record<string, unknown> } | null
  trading: { momentum?: { avgVolumeLookbackDays?: unknown } | null; l4Distribution?: { constraints?: Record<string, unknown> } | null } | null
  runtime: { status?: string; level?: string | null; targetExposureCap?: number | null } | null
}): RiskLimits {
  const position = input.risk?.position ?? {}, order = input.risk?.order ?? {}
  const cap = validFraction(input.runtime?.targetExposureCap ?? null) ?? (input.runtime?.targetExposureCap === 0 ? 0 : null)
  const level = input.runtime?.level ?? null
  const rawSectorCap = input.trading?.l4Distribution?.constraints?.sector_concentration_cap
  const sectorCap = typeof rawSectorCap === 'number' && rawSectorCap > 0 && rawSectorCap < 1 ? rawSectorCap : null
  const corr = validFraction(position.correlationThreshold)
  const participation = validFraction(order.maxVolumeParticipation)
  const maxPerSector = validCount(position.maxPerSector)
  return {
    exposure: cap != null && level ? { value: cap, owner: `trading:risk_config.portfolio.${level}TargetExposure`,
      context: `market_risk_${level}${input.runtime?.status && input.runtime.status !== 'ready' ? `_${input.runtime.status}` : ''}` } : null,
    exposure_unavailable_reason: cap != null && level ? null : input.runtime ? 'runtime_exposure_cap_missing' : 'runtime_market_risk_unavailable',
    sector_share: sectorCap != null ? { value: sectorCap, owner: 'trading:config.l4Distribution.constraints.sector_concentration_cap' } : null,
    sector_share_inactive: sectorCap == null && typeof rawSectorCap === 'number' && Number.isFinite(rawSectorCap) ? rawSectorCap : null,
    max_per_sector: maxPerSector != null ? { value: maxPerSector, owner: 'trading:risk_config.position.maxPerSector' } : null,
    correlation: corr != null ? { value: corr, owner: 'trading:risk_config.position.correlationThreshold' } : null,
    correlation_window: validCount(position.correlationWindow),
    min_correlation_overlap: validCount(position.minCorrelationOverlap),
    participation: participation != null ? { value: participation, owner: 'trading:risk_config.order.maxVolumeParticipation' } : null,
    adv_lookback: validCount(input.trading?.momentum?.avgVolumeLookbackDays),
  }
}

/** Rows each symbol needs: window + 1 closes for returns, lookback + 1 volumes (today is left out of the average). */
export function priceRowsNeeded(limits: RiskLimits): number {
  return Math.max((limits.correlation_window ?? 0) + 1, (limits.adv_lookback ?? 0) + 1, 2)
}

type D1Like = { prepare: (sql: string) => { bind: (...values: unknown[]) => { all: <T>() => Promise<{ results?: T[] }> } } }

export async function loadPortfolioMarketData(market: D1Like, symbols: string[], onOrBefore: string, rows: number) {
  const unique = [...new Set([...symbols, BETA_BENCHMARK_SYMBOL])]
  const prices = await market.prepare(PORTFOLIO_PRICE_SQL).bind(JSON.stringify(unique), onOrBefore, rows).all<PriceRow>()
  return { prices: (prices.results ?? []).map((r) => ({ ...r, symbol: String(r.symbol) })) }
}

/** core stocks.sector of the held symbols (a symbol with no stocks row stays out of the map). */
export async function loadPortfolioSectors(core: D1Like, symbols: string[]): Promise<Map<string, string | null>> {
  if (!symbols.length) return new Map()
  const rows = await core.prepare(PORTFOLIO_SECTOR_SQL).bind(JSON.stringify(symbols)).all<{ symbol: string; sector: string | null }>()
  return new Map((rows.results ?? []).map((r) => [String(r.symbol), r.sector ?? null]))
}

/** Latest valid paper_daily_snapshots row for an account (same date/positive-finite filter as drawdownFromSnapshots). */
export async function loadLatestNavSnapshot(paper: D1Like, accountId: number): Promise<NavSnapshot | null> {
  const res = await paper.prepare(LATEST_NAV_SNAPSHOT_SQL).bind(accountId).all<{ date: unknown; total_value: unknown }>()
  const row = (res.results ?? [])[0]
  if (!row) return null
  const date = String(row.date ?? '').slice(0, 10)
  const totalValue = Number(row.total_value)
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || !Number.isFinite(totalValue) || totalValue <= 0) return null
  return { date, total_value: totalValue }
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL (additive; D1 unchanged) ──

export const PORTFOLIO_PRICE_PG_SQL = `
SELECT d.stock_id AS symbol, d.date, d.close, d.adj_close, d.volume
  FROM jsonb_array_elements_text($1::text::jsonb) AS ids(value)
  CROSS JOIN LATERAL (
    SELECT r.stock_id, r.date, r.close, r.adj_close, r.volume
      FROM market.canonical_market_daily AS r
     WHERE r.stock_id = ids.value
       AND r.source = '${PRICE_SOURCE}'
       AND r.date <= $2
     ORDER BY r.date DESC
     LIMIT $3
  ) AS d
 ORDER BY d.stock_id ASC, d.date ASC
`.trim()

export const PORTFOLIO_SECTOR_PG_SQL = `
SELECT symbol, sector
  FROM core.stocks
 WHERE symbol IN (SELECT value FROM jsonb_array_elements_text($1::text::jsonb) AS t(value))
 ORDER BY symbol ASC
`.trim()

export const LATEST_NAV_SNAPSHOT_PG_SQL = `
SELECT date, total_value
  FROM paper.paper_daily_snapshots
 WHERE account_id = $1
   AND total_value > 0
 ORDER BY date DESC
 LIMIT 1
`.trim()
