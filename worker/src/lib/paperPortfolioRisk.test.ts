import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  betaOf, computePortfolioRisk, l4SectorKey, loadPortfolioMarketData, loadPortfolioSectors, metricStatus, priceRowsNeeded, riskLimitsFrom,
  type PriceRow, type RiskMetric,
} from './paperPortfolioRisk'

// Prod read-only pull (12/03): held 2543 / 9925 / 9958, their last 61 canonical_market_daily (finlab.price) rows and
// 0050's, core stocks.sector, settled cash / unsettled net and the KV fields riskLimitsFrom reads (runtime level red).
const fx = JSON.parse(readFileSync('test-fixtures/paper-portfolio-risk-20261203.json', 'utf8'))
const PRICES: PriceRow[] = fx.prices.map((row: unknown[]) => Object.fromEntries(fx.price_columns.map((c: string, i: number) => [c, row[i]])) as PriceRow)
const LIMITS = riskLimitsFrom({ risk: fx.risk_config, trading: fx.trading_config, runtime: fx.runtime })
const INPUT = {
  positions: fx.positions,
  prices: PRICES,
  sectors: new Map<string, string | null>(fx.sectors),
  nav: { settled_cash: fx.cash, net_unsettled: fx.net_unsettled, corporate_lower: 0, complete: true },
  limits: LIMITS,
}
const metric = (metrics: RiskMetric[], key: RiskMetric['key']) => metrics.find((m) => m.key === key)!

test('limits are read from the KV configs and the runtime level, never defaulted', () => {
  assert.deepEqual(LIMITS.exposure, { value: 0.2, owner: 'trading:risk_config.portfolio.redTargetExposure', context: 'market_risk_red' })
  assert.equal(LIMITS.sector_share?.value, 0.5)
  assert.equal(LIMITS.correlation?.value, 0.7)
  assert.equal(LIMITS.participation?.value, 0.05)
  assert.deepEqual([LIMITS.correlation_window, LIMITS.min_correlation_overlap, LIMITS.adv_lookback], [60, 20, 20])
  assert.equal(priceRowsNeeded(LIMITS), 61)
  assert.equal(priceRowsNeeded({ ...LIMITS, correlation_window: 10 }), 21)
  const bare = riskLimitsFrom({ risk: null, trading: null, runtime: null })
  assert.deepEqual([bare.exposure, bare.sector_share, bare.correlation, bare.participation, bare.correlation_window, bare.adv_lookback],
    [null, null, null, null, null, null])
  assert.equal(bare.exposure_unavailable_reason, 'runtime_market_risk_unavailable')
  // black = 0 exposure is a real cap, not a missing one.
  assert.equal(riskLimitsFrom({ risk: null, trading: null, runtime: { status: 'ready', level: 'black', targetExposureCap: 0 } }).exposure?.value, 0)
})

test('12/03 holdings: exposure, stocks.sector share, β, ρ and volume share against their KV limits', () => {
  const r = computePortfolioRisk(INPUT)
  assert.equal(r.as_of, '2026-12-02')
  const positionsValue = 2346 * 24.75 + 1000 * 39.5 + 1000 * 53.7
  assert.equal(r.positions_value, Math.round(positionsValue))
  const nav = fx.cash + positionsValue + fx.net_unsettled
  assert.equal(r.nav, Math.round(nav))

  const exposure = metric(r.metrics, 'exposure')
  assert.equal(exposure.value, Math.round(positionsValue / nav * 1e4) / 1e4)
  assert.equal(exposure.status, 'safe')
  assert.equal(exposure.warn, null)

  const sector = metric(r.metrics, 'sector')
  assert.equal(sector.detail.sector, '建材營造')
  assert.equal(sector.value, Math.round(2346 * 24.75 / nav * 1e4) / 1e4)
  assert.deepEqual(sector.detail.symbols, ['2543'])
  assert.deepEqual(sector.detail.entry_gate, { max_names: 1, by_sector: [
    { sector: '其他', symbols: ['9925'] }, { sector: '建材營造', symbols: ['2543'] }, { sector: '鋼鐵工業', symbols: ['9958'] }] })
  assert.deepEqual(sector.detail.uncategorized, [])
  assert.equal(sector.status, 'safe')

  const beta = metric(r.metrics, 'beta')
  assert.equal(beta.limit, null)
  assert.equal(beta.status, 'no_limit')
  const byBeta = Object.fromEntries(r.holdings.map((h) => [h.symbol, h.beta]))
  assert.ok(Math.abs(byBeta['2543']! - 0.655) < 0.01 && Math.abs(byBeta['9925']! - 0.089) < 0.01 && Math.abs(byBeta['9958']! - 0.777) < 0.01)
  const weighted = r.holdings.reduce((s, h) => s + h.beta! * h.shares * h.close!, 0) / positionsValue
  assert.ok(Math.abs(beta.value! - weighted) < 1e-3)

  const corr = metric(r.metrics, 'correlation')
  assert.deepEqual(corr.detail.pair, ['9925', '9958'])
  assert.ok(Math.abs(corr.value! - 0.5655) < 1e-3 && corr.status === 'safe' && corr.detail.overlap === 60)

  const liq = metric(r.metrics, 'liquidity')
  assert.equal(liq.detail.symbol, '9925')
  const adv = PRICES.filter((p) => p.symbol === '9925').slice(-20).reduce((s, p) => s + Number(p.volume), 0) / 20
  assert.equal(liq.value, Math.round(1000 / adv * 1e4) / 1e4)
  assert.ok(Math.abs((liq.detail.days_to_liquidate as number) - 1000 / (adv * 0.05)) < 1e-3)
  // Like G14, the day being read is left out of the average when advBefore is set.
  const rows9925 = PRICES.filter((p) => p.symbol === '9925')
  const last = rows9925.at(-1)!.date
  const before = metric(computePortfolioRisk({ ...INPUT, advBefore: last }).metrics, 'liquidity')
  const advBefore = rows9925.slice(-21, -1).reduce((s, p) => s + Number(p.volume), 0) / 20
  assert.equal(before.detail.adv, Math.round(advBefore))

  // Every metric has no watch band in KV, and β has no limit at all: both are reported.
  assert.ok(r.missing_settings.some((m) => m.metric === 'beta' && m.band === 'limit'))
  assert.equal(r.missing_settings.filter((m) => m.band === 'warn').length, 5)
})

test('status: at or past the limit is danger; no limit is never warm', () => {
  const limit = { value: 0.2, owner: 'x' }
  assert.equal(metricStatus(0.19, limit, null), 'safe')
  assert.equal(metricStatus(0.2, limit, null), 'danger')
  assert.equal(metricStatus(0.15, limit, { value: 0.15, owner: 'w' }), 'warn')
  assert.equal(metricStatus(5, null, null), 'no_limit')
  assert.equal(metricStatus(null, limit, null), 'unavailable')
  // A tighter cap (e.g. black = 0) turns the same exposure into danger.
  const black = computePortfolioRisk({ ...INPUT, limits: { ...LIMITS, exposure: { value: 0, owner: 'trading:risk_config.portfolio.blackTargetExposure' } } })
  assert.equal(metric(black.metrics, 'exposure').status, 'danger')
})

test('missing inputs become explicit reasons, not zeros', () => {
  const unpriced = computePortfolioRisk({ ...INPUT, prices: PRICES.filter((p) => p.symbol !== '9958') })
  assert.equal(metric(unpriced.metrics, 'exposure').value, null)
  assert.equal(metric(unpriced.metrics, 'exposure').reason, 'price_missing:9958')
  const one = computePortfolioRisk({ ...INPUT, positions: [fx.positions[0]] })
  assert.equal(metric(one.metrics, 'correlation').reason, 'fewer_than_two_positions')
  const noRows = computePortfolioRisk({ ...INPUT, sectors: new Map() })
  assert.equal(metric(noRows.metrics, 'sector').reason, 'sector_missing')
  assert.deepEqual(metric(noRows.metrics, 'sector').detail.no_stocks_row, ['2543', '9925', '9958'])
  assert.equal(metric(noRows.metrics, 'sector').detail.entry_gate, null)
  const none = computePortfolioRisk({ ...INPUT, positions: [] })
  assert.equal(metric(none.metrics, 'exposure').value, 0)
  assert.equal(metric(none.metrics, 'liquidity').reason, 'no_positions')
})

test('β needs the minimum overlap', () => {
  const a = new Map([['d1', 0.01], ['d2', -0.02], ['d3', 0.03]]), m = new Map([['d1', 0.005], ['d2', -0.01], ['d3', 0.015]])
  assert.deepEqual(betaOf(a, m, 60, 3), { beta: 2, overlap: 3 })
  assert.equal(betaOf(a, m, 60, 20).beta, null)
})

test('sector grouping follows L4 apply_categorical_exposure_cap; the entry gate keeps null as UNKNOWN', () => {
  assert.equal(l4SectorKey(' 其他 '), '其他')
  assert.equal(l4SectorKey('semiconductor'), 'SEMICONDUCTOR')
  for (const blank of [null, '', ' ', 'unknown', 'Unclassified', 'none', 'NULL']) assert.equal(l4SectorKey(blank), null)
  // 9925 and 9958 in the same sector (different case) sum; 2543 with no sector is listed, not capped.
  const sectors = new Map<string, string | null>([['2543', null], ['9925', 'Steel'], ['9958', 'steel']])
  const r = metric(computePortfolioRisk({ ...INPUT, sectors }).metrics, 'sector')
  assert.deepEqual(r.detail.symbols, ['9925', '9958'])
  const nav = fx.cash + 2346 * 24.75 + 1000 * 39.5 + 1000 * 53.7 + fx.net_unsettled
  assert.equal(r.value, Math.round((1000 * 39.5 + 1000 * 53.7) / nav * 1e4) / 1e4)
  assert.deepEqual(r.detail.uncategorized, ['2543'])
  // Gate: sector ?? 'UNKNOWN' without normalizing, so 'Steel' and 'steel' are two keys and null counts as UNKNOWN.
  assert.deepEqual(r.detail.entry_gate, { max_names: 1, by_sector: [
    { sector: 'Steel', symbols: ['9925'] }, { sector: 'UNKNOWN', symbols: ['2543'] }, { sector: 'steel', symbols: ['9958'] }] })
  // L4 only caps when 0 < cap < 1: a KV cap of 1 is reported as not applied, not drawn as a limit.
  const one = riskLimitsFrom({ risk: fx.risk_config, trading: { l4Distribution: { constraints: { sector_concentration_cap: 1 } } }, runtime: fx.runtime })
  assert.equal(one.sector_share, null)
  assert.equal(one.sector_share_inactive, 1)
})

test('market SQL: per-symbol latest rows on or before the date, finlab.price only; core stocks.sector', async () => {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
  const insert = db.prepare(`INSERT INTO canonical_market_daily(stock_id, date, close, adj_close, volume, source, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?, '{}', ?)`)
  for (const p of PRICES) insert.run(p.symbol, p.date, p.close, p.adj_close, p.volume, 'finlab.price', p.date)
  insert.run('2543', '2026-12-02', 1, 1, 1, 'other.source', '2026-12-02')
  insert.run('2543', '2026-12-03', 25, 25, 1, 'finlab.price', '2026-12-03')
  const d1 = { prepare: (q: string) => { let args: unknown[] = []; const s = { bind: (...v: unknown[]) => { args = v; return s }, all: async () => ({ results: db.prepare(q).all(...(args as any[])) }) }; return s } }
  const out = await loadPortfolioMarketData(d1 as any, ['2543', '9925', '9958'], '2026-12-02', 61)
  assert.equal(out.prices.length, 4 * 61)
  assert.ok(out.prices.every((p) => p.date <= '2026-12-02'))
  assert.equal(out.prices.filter((p) => p.symbol === '2543' && p.date === '2026-12-02').length, 1)
  const core = new DatabaseSync(':memory:')
  core.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
  const stock = core.prepare(`INSERT INTO stocks(symbol, name, sector) VALUES (?, ?, ?)`)
  for (const [symbol, sector] of fx.sectors) stock.run(symbol, symbol, sector)
  stock.run('2330', '2330', '半導體業')
  const coreD1 = { prepare: (q: string) => { let args: unknown[] = []; const s = { bind: (...v: unknown[]) => { args = v; return s }, all: async () => ({ results: core.prepare(q).all(...(args as any[])) }) }; return s } }
  const sectors = await loadPortfolioSectors(coreD1 as any, ['2543', '9925', '9958', '6666'])
  assert.deepEqual([...sectors].sort(), [...fx.sectors].sort())
})
