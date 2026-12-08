import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

const botPage = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
const simRoom = readFileSync(new URL('../components/simroom/SimRoom.tsx', import.meta.url), 'utf8')
const drawdownPanel = readFileSync(new URL('../components/DrawdownCheckPanel.tsx', import.meta.url), 'utf8')
const perfChart = readFileSync(new URL('../components/charts/PaperTradePerformanceChart.tsx', import.meta.url), 'utf8')
const histCard = readFileSync(new URL('../components/RealizedPnlHistogramCard.tsx', import.meta.url), 'utf8')

test('HC-F3b: BotDashboard provides a single top 2-tab switcher (trading vs review) aligned left with full-width Account and flat terminal framing', () => {
  assert.ok(botPage.includes('今日交易與持倉') && botPage.includes('績效與覆盤'), 'must render 2 top-level tabs')
  assert.ok(botPage.includes('SimRoom・帳戶・持倉・成交・卡控') && botPage.includes('績效・回撤・風險・分佈・換倉・回測'), 'tabs must summarize contained sections')
  assert.ok(botPage.includes("role=\"tablist\" aria-label=\"模擬交易室檢視\"") && botPage.includes('bg-[#161922]'), 'must expose accessible flat terminal pill tablist')
  assert.ok(botPage.includes('rounded-[10px] border border-[var(--border-subtle)] bg-[var(--bg-1)]'), 'BotSection must match flat terminal card styling')
  assert.ok(
    botPage.indexOf('title="帳戶"') < botPage.indexOf('xl:grid-cols-12') &&
      botPage.indexOf('xl:grid-cols-12') < botPage.indexOf('title="持倉"'),
    'Account panel must span full width above the 2-column holdings/risk row',
  )
  assert.ok(
    botPage.indexOf("useState<'trading' | 'review'>") < botPage.indexOf('if (!isAuthenticated)'),
    'activeTab hook must be declared before conditional auth return (React Rules of Hooks)',
  )
})

test('HC-F3b: SimRoom refines session selector into lightweight right-aligned picker', () => {
  assert.ok(simRoom.includes('sr-session-bar') && simRoom.includes('sr-session-picker'), 'SimRoom must use compact session bar')
  assert.ok(simRoom.includes('自動跟時間 · 回看'), 'SimRoom session picker must indicate auto-follow + lookback')
})

test('HC-F3b: PortfolioSummary adds capital waterline bar and wraps vs 0050 badges on narrow viewports', () => {
  assert.ok(botPage.includes('computeCapitalWaterline('), 'PortfolioSummary must compute capital waterline')
  assert.ok(botPage.includes('資金水位'), 'PortfolioSummary must render capital waterline label')
  const vs0050Block = botPage.match(/label="vs 0050"[\s\S]{0,700}<\/Kpi>/)
  assert.ok(vs0050Block, 'PortfolioSummary must render vs 0050 KPI')
  assert.ok(vs0050Block[0].includes('flex-wrap') && vs0050Block[0].includes('whitespace-nowrap'), 'vs 0050 badges must wrap cleanly without breaking mid-item')
})

test('HC-F3b: PositionsTable renders market value, SVG price ruler, and TradeHistory collapses split fills', () => {
  assert.ok(botPage.includes('computePositionPriceRuler('), 'PositionsTable must compute price ruler geometry')
  assert.ok(botPage.includes('白線成本 · 圓點現價'), 'PositionsTable must label SVG price ruler markers')
  assert.ok(botPage.includes('groupSplitOrderFills(orders)'), 'TradeHistory must group split partial fills')
  assert.ok(botPage.includes('筆拆單'), 'TradeHistory must badge grouped split fills')
})

test('HC-F3b: Drawdown chart uses amber warning token (--warn) and performance chart toggles trade arrows', () => {
  assert.ok(drawdownPanel.includes('fill-warn') && drawdownPanel.includes('stroke-warn'), 'DrawdownCheckPanel must draw underwater curve in amber (--warn)')
  assert.ok(!drawdownPanel.includes('fill-down') && !drawdownPanel.includes('stroke-down'), 'DrawdownCheckPanel must not draw underwater curve in TW green (--down)')
  assert.ok(perfChart.includes('showTradeArrows') && perfChart.includes('顯示交易箭頭') && perfChart.includes('隱藏交易箭頭'), 'PaperTradePerformanceChart must provide trade arrow toggle')
  assert.ok(histCard.includes('buildRealizedPnlHistogram('), 'RealizedPnlHistogramCard must compute histogram from real sell orders')
  assert.ok(histCard.includes('bg-[var(--bg-0)]') && histCard.includes('yTicks.map(') && histCard.includes('0%'), 'RealizedPnlHistogramCard must render framed plot background, Y-axis gridlines/ticks, and 0% divider')
})
