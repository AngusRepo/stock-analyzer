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

  // Wei 12/09 AQ (A): remove redundant bidirectional futures OI bar; direction legend moved to header.
  assert.ok(!futures.includes('aria-label="三大法人期貨雙向未平倉圖條"'), 'FuturesOpenInterestBar must stay removed per Wei 12/09 AQ decision (A)')
  assert.ok(!futures.includes('function FuturesOpenInterestBar('), 'FuturesOpenInterestBar definition must stay removed per Wei 12/09 AQ decision (A)')
  assert.ok(futures.includes('← 偏空') && futures.includes('偏多 →'), 'Futures table header must preserve direction legend (← 偏空 | 偏多 →)')
  assert.ok(futures.includes('if (isLoading && !risk)'), 'MarketRiskDetailBreakdown must show skeleton instead of 資料不全 while loading')

  assert.ok(!recCard.includes('/25`'), 'RecommendationCardClean must not hardcode /25 denominators')
  assert.ok(recCard.includes('SCORE_V2_WEIGHTS.mlEdge'))
  assert.ok(recCard.includes('SCORE_V2_WEIGHTS.chipFlow'))
  assert.ok(recCard.includes('SCORE_V2_WEIGHTS.technicalStructure'))
  assert.ok(recCard.includes('formatAlphaDetailItem(item)'))
})

test('homepage-color-refresh: BUSINESS_SIGNAL_BANDS & FEAR_GREED_BANDS carry explicit colors while HEDGE_BANDS remains uncolored (Wei 12/09 AQ)', () => {
  const home = read('src', 'pages', 'MarketHomePage.tsx')
  const extractBlock = (name: string) => {
    const marker = `const ${name}: ScaleBand[] = [`
    const start = home.indexOf(marker)
    assert.ok(start >= 0, `missing ${name}`)
    const end = home.indexOf('\n]', start + marker.length)
    assert.ok(end > start, `unterminated ${name}`)
    return home.slice(start, end + 2)
  }

  const fgBlock = extractBlock('FEAR_GREED_BANDS')
  const fgColors = [...fgBlock.matchAll(/color:\s*'([^']+)'/g)].map((m) => m[1])
  assert.equal(fgColors.length, 5, 'FEAR_GREED_BANDS must define color on all 5 segments')
  assert.equal(fgColors[0], 'var(--fail)')
  assert.ok(fgColors[1].includes('var(--fail)') && fgColors[1].includes('60%'))
  assert.equal(fgColors[2], 'var(--primary)')
  assert.ok(fgColors[3].includes('var(--warn)') && fgColors[3].includes('70%'))
  assert.equal(fgColors[4], 'var(--warn)')

  const bizBlock = extractBlock('BUSINESS_SIGNAL_BANDS')
  const bizColors = [...bizBlock.matchAll(/color:\s*'([^']+)'/g)].map((m) => m[1])
  assert.deepEqual(bizColors, [
    'var(--cycle-blue)',
    'var(--cycle-yellow-blue)',
    'var(--cycle-green)',
    'var(--cycle-yellow-red)',
    'var(--cycle-red)',
  ])

  const hedgeBlock = extractBlock('HEDGE_BANDS')
  assert.ok(!hedgeBlock.includes('color:'), 'HEDGE_BANDS must not define color so MarketHedgeSentiment stays unchanged')

  assert.ok(!home.includes('neutral colour, the band label carries the meaning'), 'old neutral-gauge comment must be removed')
  assert.ok(!home.includes('the scale is labelled rather than painted'), 'old neutral-cycle comment must be removed')
})
