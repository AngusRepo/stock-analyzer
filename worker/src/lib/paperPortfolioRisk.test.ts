import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  betaOf,
  computePortfolioRisk,
  drawdownCheckCacheKeyPath,
  l4SectorKey,
  LATEST_NAV_SNAPSHOT_SQL,
  loadLatestNavSnapshot,
  loadPortfolioMarketData,
  loadPortfolioSectors,
  metricStatus,
  navSnapshotKeyPart,
  portfolioRiskCacheKeyPath,
  priceRowsNeeded,
  riskLimitsFrom,
  type PriceRow,
  type RiskMetric,
} from './paperPortfolioRisk'
import { DRAWDOWN_SNAPSHOTS_SQL, drawdownFromSnapshots, type SnapshotRow } from './paperDrawdownCheck'

// Prod read-only pull (12/03): held 2543 / 9925 / 9958, their last 61 canonical_market_daily (finlab.price) rows and
// 0050's, core stocks.sector, settled cash / unsettled net and the KV fields riskLimitsFrom reads (runtime level red).
const fx = JSON.parse(readFileSync('test-fixtures/paper-portfolio-risk-20261203.json', 'utf8'))
const PRICES: PriceRow[] = fx.prices.map((row: unknown[]) => Object.fromEntries(fx.price_columns.map((c: string, i: number) => [c, row[i]])) as PriceRow)
const LIMITS = riskLimitsFrom({ risk: fx.risk_config, trading: fx.trading_config, runtime: fx.runtime })
const FX_POSITIONS_VALUE = 2346 * 24.75 + 1000 * 39.5 + 1000 * 53.7
const FX_SNAPSHOT_NAV = fx.cash + FX_POSITIONS_VALUE + fx.net_unsettled
const INPUT = {
  positions: fx.positions,
  prices: PRICES,
  sectors: new Map<string, string | null>(fx.sectors),
  nav: { snapshot: { date: '2026-12-03', total_value: FX_SNAPSHOT_NAV } },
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

test('T2: NAV comes solely from paper snapshot total_value and scales exposure accordingly', () => {
  const r900 = computePortfolioRisk({ ...INPUT, nav: { snapshot: { date: '2026-12-02', total_value: 900_000.42 } } })
  const r1000 = computePortfolioRisk({ ...INPUT, nav: { snapshot: { date: '2026-12-02', total_value: 1_000_000.68 } } })
  assert.equal(r900.nav, 900_000)
  assert.equal(r900.nav_source.total_value, 900_000.42)
  assert.equal(metric(r900.metrics, 'exposure').value, Math.round(FX_POSITIONS_VALUE / 900_000.42 * 1e4) / 1e4)
  assert.equal(r1000.nav, 1_000_001)
  assert.equal(r1000.nav_source.total_value, 1_000_000.68)
  assert.equal(metric(r1000.metrics, 'exposure').value, Math.round(FX_POSITIONS_VALUE / 1_000_000.68 * 1e4) / 1e4)
  assert.notEqual(r900.nav, r1000.nav)
  assert.notEqual(metric(r900.metrics, 'exposure').value, metric(r1000.metrics, 'exposure').value)
})

test('T3 & T6: loadLatestNavSnapshot matches drawdownFromSnapshots last row, filters account_id, and uses index SEARCH', async () => {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync('domain-schemas/paper.sql', 'utf8'))
  db.exec(`INSERT INTO paper_accounts(id) VALUES (1), (2)`)
  const insert = db.prepare(
    `INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct) VALUES (?, ?, ?, ?, ?, 0, 0)`,
  )
  insert.run(1, '2026-12-02', 700_000, 240_000, 940_000.12)
  insert.run(1, '2026-12-03', 705_000, 241_000, 946_000.34)
  insert.run(1, '2026-12-04', 707_405.68, 240_000, 947_405.68)
  // Account 2 has a newer date and larger NAV; must NOT leak into account 1.
  insert.run(2, '2026-12-05', 1_500_000, 500_000, 2_000_000.99)

  const paperD1 = {
    prepare: (q: string) => {
      let args: unknown[] = []
      const s = {
        bind: (...v: unknown[]) => { args = v; return s },
        all: async () => ({ results: db.prepare(q).all(...(args as any[])) }),
      }
      return s
    },
  }
  const latest = await loadLatestNavSnapshot(paperD1 as any, 1)
  const allAcct1 = db.prepare(DRAWDOWN_SNAPSHOTS_SQL).all(1) as unknown as SnapshotRow[]
  const dd = drawdownFromSnapshots(allAcct1)
  assert.ok(latest)
  assert.equal(latest.total_value, dd.current_nav)
  assert.equal(latest.total_value, 947_405.68)
  assert.equal(latest.date, dd.as_of)
  assert.equal(latest.date, '2026-12-04')
  assert.equal(await loadLatestNavSnapshot(paperD1 as any, 999), null)

  // T6: EXPLAIN QUERY PLAN must SEARCH on index, never SCAN paper_daily_snapshots.
  const plan = db.prepare(`EXPLAIN QUERY PLAN ${LATEST_NAV_SNAPSHOT_SQL}`).all(1) as Array<{ detail: string }>
  const details = plan.map((r) => String(r.detail))
  assert.ok(details.some((d) => /\bSEARCH\b/i.test(d)), `expected SEARCH in EXPLAIN: ${details.join(' | ')}`)
  assert.ok(details.every((d) => !/\bSCAN\s+paper_daily_snapshots\b/i.test(d)), `unexpected SCAN in EXPLAIN: ${details.join(' | ')}`)
})

test('T4: nav_source.basis covers same_session, snapshot_newer, snapshot_stale (no fallback!), and unknown', () => {
  // INPUT as_of is 2026-12-02
  const same = computePortfolioRisk({ ...INPUT, nav: { snapshot: { date: '2026-12-02', total_value: 947_405.68 } } })
  assert.deepEqual(same.nav_source, { kind: 'paper_daily_snapshot', date: '2026-12-02', total_value: 947_405.68, basis: 'same_session' })

  const newer = computePortfolioRisk({ ...INPUT, nav: { snapshot: { date: '2026-12-03', total_value: 947_405.68 } } })
  assert.equal(newer.nav_source.basis, 'snapshot_newer')

  // Stale snapshot (12/01 < 12/02): MUST still use snapshot total_value and NOT fall back to computed NAV!
  const stale = computePortfolioRisk({ ...INPUT, nav: { snapshot: { date: '2026-12-01', total_value: 888_888.88 } } })
  assert.equal(stale.nav_source.basis, 'snapshot_stale')
  assert.equal(stale.nav_source.total_value, 888_888.88)
  assert.equal(stale.nav, 888_889)

  const noSnap = computePortfolioRisk({ ...INPUT, nav: { snapshot: null } })
  assert.equal(noSnap.nav_source.basis, 'unknown')

  const noAsOf = computePortfolioRisk({ ...INPUT, prices: [], nav: { snapshot: { date: '2026-12-02', total_value: 900_000 } } })
  assert.equal(noAsOf.as_of, null)
  assert.equal(noAsOf.nav_source.basis, 'unknown')
})

test('T5: missing snapshot reports nav_snapshot_missing while beta, correlation, and liquidity still compute', () => {
  const r = computePortfolioRisk({ ...INPUT, nav: { snapshot: null } })
  assert.equal(r.nav, null)
  assert.deepEqual(r.nav_source, { kind: 'paper_daily_snapshot', date: null, total_value: null, basis: 'unknown' })
  assert.equal(metric(r.metrics, 'exposure').value, null)
  assert.equal(metric(r.metrics, 'exposure').reason, 'nav_snapshot_missing')
  assert.equal(metric(r.metrics, 'sector').value, null)
  assert.equal(metric(r.metrics, 'sector').reason, 'nav_snapshot_missing')
  assert.ok(metric(r.metrics, 'beta').value != null)
  assert.ok(metric(r.metrics, 'correlation').value != null)
  assert.ok(metric(r.metrics, 'liquidity').value != null)

  // price_missing:* priority remains ahead of nav_snapshot_missing.
  const bothMissing = computePortfolioRisk({ ...INPUT, prices: PRICES.filter((p) => p.symbol !== '9958'), nav: { snapshot: null } })
  assert.equal(metric(bothMissing.metrics, 'exposure').reason, 'price_missing:9958')
})

test('T7: shared cache key includes snapshot date and total_value so 18:25 same-day rewrites bust both routes', () => {
  const s1420 = { date: '2026-12-04', total_value: 944_429.0 }
  const s1825 = { date: '2026-12-04', total_value: 947_405.68 }
  assert.equal(navSnapshotKeyPart(null), 'none:none')
  assert.notEqual(navSnapshotKeyPart(s1420), navSnapshotKeyPart(s1825))

  const pos = [{ symbol: '2543', shares: 2346 }, { symbol: '9925', shares: 1000 }]
  const pr1 = portfolioRiskCacheKeyPath('2026-12-04', s1420, pos)
  const pr2 = portfolioRiskCacheKeyPath('2026-12-04', s1825, pos)
  assert.notEqual(pr1, pr2)
  assert.match(pr2, /2026-12-04:947405\.68/)

  const dd1 = drawdownCheckCacheKeyPath('2026-12-04', s1420, ['9925', '2543'])
  const dd2 = drawdownCheckCacheKeyPath('2026-12-04', s1825, ['2543', '9925'])
  assert.notEqual(dd1, dd2)
  assert.match(dd2, /2026-12-04:947405\.68\/2543,9925$/)
})
