import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'
import { CONFIDENCE_SORT_OPTIONS } from './recommendationConfidence.ts'
import { formatAlphaDetailItem, translateAlphaFlag } from './alphaDetailLabels.ts'

const root = process.cwd()
const read = (...parts: string[]) => fs.readFileSync(path.join(root, ...parts), 'utf8')

test('HC-F3a removes GlobalStatusBar sitewide (Wei 12/09 approval) and uses flat 48px terminal nav pills', () => {
  const appShell = read('src', 'components', 'AppShell.tsx')
  assert.ok(!appShell.includes('GlobalStatusBar'), 'AppShell must not import or mount GlobalStatusBar')
  assert.equal(fs.existsSync(path.join(root, 'src', 'components', 'GlobalStatusBar.tsx')), false, 'GlobalStatusBar.tsx must be deleted')
  assert.ok(appShell.includes('bg-[#0d1017]') && appShell.includes('bg-[#161922]'), 'AppShell header must use flat dark terminal styling and pill highlight')
})

test('HC-F3a removes 舊排名 button from homepage sort options while keeping the 3 approved modes', () => {
  assert.deepEqual(
    CONFIDENCE_SORT_OPTIONS.map((opt) => opt.value),
    ['l4_ev', 'r33_percentile', 'win_rate'],
  )
  assert.ok(
    !CONFIDENCE_SORT_OPTIONS.some((opt) => opt.label.includes('舊排名')),
    'legacy 舊排名 button must stay removed per Wei decision #1',
  )
})

test('HC-F3a translates Alpha adjustment details and raw keys into Traditional Chinese', () => {
  const edge = formatAlphaDetailItem({
    key: 'bucket_bonus',
    label: 'Edge bucket',
    explain: 'Adds the configured score bonus for the ML edge bucket.',
  })
  assert.equal(edge.label, 'ML 優勢分層加分')
  assert.ok(edge.explain.includes('ML 優勢分層'))

  const risk = formatAlphaDetailItem({
    key: 'risk_overlay',
    label: 'Risk overlay',
    flags: ['low_liquidity', 'skip'],
    explain: 'Subtracts the configured risk-overlay penalty for low_liquidity, skip.',
  })
  assert.equal(risk.label, '風控風險折減')
  assert.ok(risk.explain.includes('低流動性') && risk.explain.includes('風控略過'))
  assert.equal(translateAlphaFlag('daily_proxy_fallback'), '日線代理估值')
})

test('HC-F3a upgrades homepage SVG visuals, removes hardcoded /25 denominators, and avoids fake 0/missing flashes while loading', () => {
  const home = read('src', 'pages', 'MarketHomePage.tsx')
  const futures = read('src', 'components', 'MarketRiskDetailBreakdown.tsx')
  const recCard = read('src', 'components', 'RecommendationCardClean.tsx')

  assert.ok(home.includes('function FearGreedGaugeSvg('), 'FearGreedCard must include custom SVG semicircle gauge')
  const gaugeBlock = home.slice(home.indexOf('function FearGreedGaugeSvg('), home.indexOf('function FearGreedCard('))
  assert.ok(!gaugeBlock.includes('<text'), 'FearGreedGaugeSvg must not render an inner score <text> overlapped by the needle')
  assert.ok(home.includes('function InstitutionalFlowBarsSvg('), 'InstitutionFlowStatTrack must include custom SVG bar chart')
  assert.ok(home.includes('function shortFlowDayLabel('), 'InstitutionalFlowBarsSvg must format X-axis dates as 2-digit day labels to prevent crowding')
  assert.ok(home.includes('y1="19" x2="154" y2="19"') && home.includes('* 14))') && home.includes('y="44"'), 'InstitutionalFlowBarsSvg negative bars (19..33) must stay clear of X-axis labels at y=44')
  assert.ok(home.includes('xl:grid-cols-3'), 'Row 3 Bento context grid must place News in 3rd column at 1440px (xl)')
  assert.ok(
    home.includes('Boolean(txfDayDate) && Boolean(txfNightDate) && txfDayDate === txfNightDate') && home.includes('較日盤'),
    'Night futures tile must require both day and night dates to exist and match (fail-closed) before showing day-night spread',
  )
  assert.ok(home.includes("listState === 'loading'\n                ? '名單載入中…'"), 'RecommendationPanel must not flash 共 0 檔 while loading')

  assert.ok(futures.includes('aria-label="三大法人期貨雙向未平倉圖條"'), 'FuturesOpenInterestBar must render bidirectional SVG open-interest chart')
  assert.ok(futures.includes('if (isLoading && !risk)'), 'MarketRiskDetailBreakdown must show skeleton instead of 資料不全 while loading')

  assert.ok(!recCard.includes('/25`'), 'RecommendationCardClean must not hardcode /25 denominators')
  assert.ok(recCard.includes('SCORE_V2_WEIGHTS.mlEdge'))
  assert.ok(recCard.includes('SCORE_V2_WEIGHTS.chipFlow'))
  assert.ok(recCard.includes('SCORE_V2_WEIGHTS.technicalStructure'))
  assert.ok(recCard.includes('formatAlphaDetailItem(item)'))
})
