import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { PortfolioRiskMetric, PortfolioRiskResponse } from './api'
import { bulletView, missingSettingsText, navHeaderText, riskReasonText, scaleMax } from './portfolioRiskView'

// 12/03 prod 唯讀：持股 2543／9925／9958、12/02 收盤價、trading:risk_config／trading:config 現值、市場風險紅燈。
const risk: PortfolioRiskResponse = {
  status: 'success', market_risk_level: 'red', as_of: '2026-12-02', positions_value: 151264, nav: 941916,
  nav_source: { kind: 'paper_daily_snapshot', date: '2026-12-02', total_value: 941916.42, basis: 'same_session' },
  metrics: [
    { key: 'exposure', value: 0.1606, limit: { value: 0.2, owner: 'trading:risk_config.portfolio.redTargetExposure', context: 'market_risk_red' }, warn: null, status: 'safe', reason: null, detail: { positions_value: 151264, nav: 941916 } },
    { key: 'sector', value: 0.0616, limit: { value: 0.5, owner: 'trading:config.l4Distribution.constraints.sector_concentration_cap' }, warn: null, status: 'safe', reason: null,
      detail: { sector: '建材營造', symbols: ['2543'], uncategorized: [], no_stocks_row: [], max_per_sector: { value: 2, owner: 'trading:risk_config.position.maxPerSector' },
        entry_gate: { max_names: 1, by_sector: [{ sector: '其他', symbols: ['9925'] }, { sector: '建材營造', symbols: ['2543'] }, { sector: '鋼鐵工業', symbols: ['9958'] }] },
        sector_cap_inactive: null, taxonomy: 'core stocks.sector' } },
    { key: 'beta', value: 0.5506, limit: null, warn: null, status: 'no_limit', reason: null, detail: { benchmark: '0050', window: 60 } },
    { key: 'correlation', value: 0.5655, limit: { value: 0.7, owner: 'trading:risk_config.position.correlationThreshold' }, warn: null, status: 'safe', reason: null, detail: { pair: ['9925', '9958'], overlap: 60, window: 60 } },
    { key: 'liquidity', value: 0.0017, limit: { value: 0.05, owner: 'trading:risk_config.order.maxVolumeParticipation' }, warn: null, status: 'safe', reason: null,
      detail: { symbol: '9925', adv: 575886, shares: 1000, days_to_liquidate: 0.035, lookback: 20, participation: 0.05 } },
  ],
  holdings: [
    { symbol: '2543', shares: 2346, close: 24.75, weight_nav: 0.0616, sector: '建材營造', beta: 0.6551, beta_overlap: 60, adv: 2350026, adv_ratio: 0.001, days_to_liquidate: 0.02 },
    { symbol: '9925', shares: 1000, close: 39.5, weight_nav: 0.0419, sector: '其他', beta: 0.0891, beta_overlap: 60, adv: 575886, adv_ratio: 0.0017, days_to_liquidate: 0.035 },
    { symbol: '9958', shares: 1000, close: 53.7, weight_nav: 0.057, sector: '鋼鐵工業', beta: 0.7771, beta_overlap: 60, adv: 2201317, adv_ratio: 0.0005, days_to_liquidate: 0.009 },
  ],
  missing_settings: [
    { metric: 'beta', band: 'limit', note: '' },
    ...(['exposure', 'sector', 'beta', 'correlation', 'liquidity'] as const).map((metric) => ({ metric, band: 'warn' as const, note: '' })),
  ],
}
const m = (key: PortfolioRiskMetric['key']) => risk.metrics.find((x) => x.key === key)!

test('numbers and limits are written on the row, not hidden in a tooltip', () => {
  const e = bulletView(m('exposure'), risk)
  assert.equal(e.valueText, '16.1%')
  assert.equal(e.limitText, '上限 20%（紅燈）')
  assert.equal(e.detail, '持股 $151,264／NAV $941,916')
  assert.equal(bulletView(m('correlation'), risk).detail, '9925 × 9958（60 日）')
  assert.equal(bulletView(m('correlation'), risk).limitText, '上限 0.70')
  const sector = bulletView(m('sector'), risk)
  assert.equal(sector.limitText, '上限 50%')
  assert.equal(sector.detail, '建材營造：2543；進場關卡同產業 ≤ 2 檔（目前 1）')
  assert.equal(bulletView(m('beta'), risk).detail, '2543 0.66 · 9925 0.09 · 9958 0.78')
  const liq = bulletView(m('liquidity'), risk)
  assert.equal(liq.label, '最大持股／20 日均量')
  assert.equal(liq.valueText, '0.17%')
  assert.equal(liq.detail, '9925 1,000 股／均量 575,886 股，0.04 天可出清')
})

test('bands come only from KV limits; no limit means one plain band and no tick', () => {
  const e = bulletView(m('exposure'), risk)
  assert.ok(Math.abs(scaleMax(m('exposure')) - 0.25) < 1e-12)
  assert.deepEqual(e.bands.map((b) => b.kind), ['safe', 'danger'])
  assert.ok(Math.abs(e.limitPos! - 0.8) < 1e-12)
  assert.equal(e.warm, false)
  const b = bulletView(m('beta'), risk)
  assert.deepEqual(b.bands, [{ from: 0, to: 1, kind: 'plain' }])
  assert.equal(b.limitPos, null)
  assert.equal(b.statusLabel, '未設上限')
  assert.equal(b.limitText, '')
  assert.equal(scaleMax(m('correlation')), 1)
})

test('warm colours only at watch or worse', () => {
  const danger = bulletView({ ...m('exposure'), value: 0.21, status: 'danger' }, risk)
  assert.equal(danger.warm, true)
  assert.equal(danger.statusTone, 'fail')
  assert.equal(danger.valuePos, 0.21 / (0.21 * 1.25))
  const watch = bulletView({ ...m('correlation'), warn: { value: 0.5, owner: 'x' }, status: 'warn' }, risk)
  assert.deepEqual(watch.bands.map((x) => x.kind), ['safe', 'warn', 'danger'])
  assert.equal(watch.warm, true)
  assert.equal(bulletView(m('sector'), risk).warm, false)
})

test('sector: blank sector and missing stocks row follow L4 / entry-gate handling; an inactive KV cap is said so', () => {
  const holdings = risk.holdings.map((h) => h.symbol === '9925' ? { ...h, sector: null } : h)
  const metric = { ...m('sector'), detail: { ...m('sector').detail, uncategorized: ['9925', '9958'], no_stocks_row: ['9958'] } }
  const d = bulletView(metric, { ...risk, holdings }).detail
  assert.match(d, /9925 無產業分類，不計入/)
  assert.match(d, /9958 無 stocks 資料，不計入/)
  const inactive = bulletView({ ...m('sector'), limit: null, status: 'no_limit', detail: { ...m('sector').detail, sector_cap_inactive: 1 } }, risk)
  assert.equal(inactive.limitText, 'KV 上限 100% 不生效')
  const noRuntime = bulletView({ ...m('exposure'), limit: null, status: 'no_limit' }, risk)
  assert.deepEqual([noRuntime.statusLabel, noRuntime.limitText], ['上限讀不到', '上限讀不到'])
  assert.equal(inactive.limitPos, null)
})

test('missing settings line and reasons in plain words (T8)', () => {
  assert.equal(missingSettingsText(risk), 'KV 未設：β 上限；曝險、產業佔比、β、ρ、均量比 的留意區間')
  assert.equal(riskReasonText('price_missing:9958,2543'), '缺 9958、2543 的收盤價')
  assert.equal(riskReasonText('nav_snapshot_missing'), '還沒有 paper NAV 快照')
  assert.notEqual(riskReasonText('nav_snapshot_missing'), 'nav_snapshot_missing')
  assert.equal(bulletView({ ...m('correlation'), value: null, status: 'unavailable', reason: 'fewer_than_two_positions' }, risk).detail, '算不出：持股不到 2 檔，沒有兩兩相關')
})

test('T9: navHeaderText flags snapshot_stale as warm with 快照落後 and stays calm on other bases', () => {
  const same = navHeaderText(risk)
  assert.equal(same.text, '12-02 收盤價 · NAV $941,916（12-02 快照）')
  assert.equal(same.warm, false)
  assert.equal(same.staleLabel, null)
  assert.equal(same.staleNote, null)
  assert.ok(!same.text.includes('快照落後'))
  assert.equal(same.levelText, ' · 市場風險 紅燈')

  const newer = navHeaderText({
    ...risk,
    nav_source: { kind: 'paper_daily_snapshot', date: '2026-12-03', total_value: 947405.68, basis: 'snapshot_newer' },
  })
  assert.equal(newer.text, '12-02 收盤價 · NAV $941,916（12-03 快照）')
  assert.equal(newer.warm, false)
  assert.equal(newer.staleLabel, null)
  assert.equal(newer.staleNote, null)

  const stale = navHeaderText({
    ...risk,
    as_of: '2026-12-05',
    nav: 947406,
    nav_source: { kind: 'paper_daily_snapshot', date: '2026-12-04', total_value: 947405.68, basis: 'snapshot_stale' },
  })
  assert.equal(stale.text, '12-05 收盤價 · NAV $947,406（12-04 快照）')
  assert.equal(stale.warm, true)
  assert.equal(stale.staleLabel, '快照落後')
  assert.ok(stale.staleNote?.includes('快照落後'))
  assert.ok(stale.staleNote?.includes('12-04'))
  assert.ok(stale.staleNote?.includes('12-05'))

  const unknown = navHeaderText({
    ...risk,
    nav: null,
    nav_source: { kind: 'paper_daily_snapshot', date: null, total_value: null, basis: 'unknown' },
  })
  assert.equal(unknown.warm, false)
  assert.equal(unknown.staleLabel, null)
  assert.equal(unknown.staleNote, null)
  assert.ok(!unknown.text.includes('快照落後'))
})

test('sector: ETF English codes display in Chinese while unknown codes and Chinese sectors stay unchanged', () => {
  const etfMetric = {
    ...m('sector'),
    detail: { ...m('sector').detail, sector: 'domestic_etf', symbols: ['0050', '0056'] },
  }
  assert.equal(bulletView(etfMetric, risk).detail, '國內 ETF：0050、0056；進場關卡同產業 ≤ 2 檔（目前 1）')

  const leveragedMetric = {
    ...m('sector'),
    detail: { ...m('sector').detail, sector: 'leveraged_etf', symbols: ['00631L'] },
  }
  assert.equal(bulletView(leveragedMetric, risk).detail, '槓桿／反向 ETF：00631L；進場關卡同產業 ≤ 2 檔（目前 1）')

  const unknownMetric = {
    ...m('sector'),
    detail: { ...m('sector').detail, sector: 'commodity_etf', symbols: ['00999'] },
  }
  assert.equal(bulletView(unknownMetric, risk).detail, 'commodity_etf：00999；進場關卡同產業 ≤ 2 檔（目前 1）')
})
