import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { formatSignedTwd } from './format.ts'
import { SCORE_V2_WEIGHTS } from './scoreV2ViewModel.ts'

const botDashboardSource = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
const recCardSource = readFileSync(new URL('../components/RecommendationCardClean.tsx', import.meta.url), 'utf8')
const marketHomeSource = readFileSync(new URL('../pages/MarketHomePage.tsx', import.meta.url), 'utf8')

test('formatSignedTwd places sign before $ and handles negative unsettled settlement', () => {
  assert.equal(formatSignedTwd(-264395), '-$264,395')
  assert.equal(formatSignedTwd(12000), '+$12,000')
  assert.equal(formatSignedTwd(0), '$0')
})

test('BotDashboard formats netUnsettledSettlement via formatSignedTwd and wraps recent returns cleanly', () => {
  assert.ok(
    botDashboardSource.includes('含未交割 ${formatSignedTwd('),
    'BotDashboard must format netUnsettledSettlement via formatSignedTwd',
  )
  assert.ok(
    !botDashboardSource.includes('$${fmt(Math.round(netUnsettledSettlement'),
    'BotDashboard must not manually interpolate $ before signed netUnsettledSettlement',
  )

  const recentReturnsMatch = botDashboardSource.match(/<Kpi label="近期報酬"[\s\S]*?<\/Kpi>/)
  assert.ok(recentReturnsMatch, 'BotDashboard must render 近期報酬 KPI')
  const recentReturnsBlock = recentReturnsMatch[0]
  assert.match(recentReturnsBlock, /\bflex-wrap\b/, '近期報酬 container must allow wrapping on narrow viewports')
  assert.match(recentReturnsBlock, /\bwhitespace-nowrap\b/, 'each 近期報酬 percentage value must use whitespace-nowrap')
})

test('RecommendationCardClean reads Score V2 fundamental denominator from SCORE_V2_WEIGHTS', () => {
  assert.equal(SCORE_V2_WEIGHTS.fundamentalQuality, 25)
  assert.ok(!recCardSource.includes('}/20'), 'RecommendationCardClean must not hardcode }/20 for Score V2 fundamental score')
  assert.ok(
    recCardSource.includes('SCORE_V2_WEIGHTS.fundamentalQuality'),
    'RecommendationCardClean must reference SCORE_V2_WEIGHTS.fundamentalQuality',
  )
})

test('MarketHomePage delegates GlobalEventContextCard metric formatting to globalEventMetricText', () => {
  assert.ok(marketHomeSource.includes('globalEventMetricText(sourceQuality, isReady)'))
  assert.ok(marketHomeSource.includes('globalEventMetricText(entityConfidence, isReady)'))
})
