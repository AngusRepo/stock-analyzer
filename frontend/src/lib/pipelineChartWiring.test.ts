import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const chartPath = path.join(root, 'src', 'components', 'charts', 'DailyPipelineRunLane.tsx')
const pagePath = path.join(root, 'src', 'pages', 'PipelinePage.tsx')
const packageLockPath = path.join(root, 'package-lock.json')

assert(!fs.existsSync(chartPath), 'DailyPipelineRunLane should stay deleted; the old funnel/run-lane chart was removed as low-signal UI')

const page = fs.readFileSync(pagePath, 'utf8')
assert(!page.includes('DailyPipelineRunLane'), 'PipelinePage must not render the deleted run lane')
assert(!page.includes('CandidateSourceMixChart'), 'PipelinePage must not render the deleted candidate source mix chart')
assert(!page.includes('SingleStockTrace'), 'PipelinePage must not bring back the duplicate single-stock trace panel')
// 2026-12-01 v3 (Wei-approved mock): the sector/theme cards were Worker placeholder text and are removed.
assert(!page.includes('buildScreenerSectorSummary('), 'PipelinePage must not bring back the placeholder sector/theme cards')
assert(page.includes('DebateTurnsList'), 'PipelinePage should keep debate turns attached to each T2 pending buy row')
// 0b2df83f removed the RecommendationSummaryColumn (also pinned absent by pipelineMaturityWiring);
// d54f39df replaced the single recommendation error banner with per-column PipelineColumnError.
// 2026-12-01 v3: KPI row → full-width convergence ribbon → 明日要買 + strategies | row detail.
for (const text of [
  '<ConvergenceRibbon segments={convergence.segments} />',
  '<DropColumns segments={convergence.segments} />',
  'function TomorrowBuysTable',
  'function StrategyUsage',
  'function BuyDetail',
  'function PipelinePanelError',
  'recData?.funnel_summary',
  'recData?.strategy_summary',
  'isError: recIsError',
  '母體怎麼收斂',
  '明日要買',
  '今天選股用到的策略',
  '訊號 BUY',
]) {
  assert(page.includes(text), `PipelinePage should render the v3 flow-tracking layout: ${text}`)
}
// The header count is the daily_recommendations signal count, not L4 allocation.
assert(!page.includes('L4 BUY'), 'PipelinePage must not label the signal count as L4 BUY')
// Ribbon is a hand-drawn SVG sized to the container (no chart library, no squashed text).
const ribbon = fs.readFileSync(path.join(root, 'src', 'components', 'pipeline', 'ConvergenceRibbon.tsx'), 'utf8')
assert(ribbon.includes('new ResizeObserver(update)') && ribbon.includes('viewBox={`0 0 ${width} ${height}`}'), 'ribbon draws at the container width')
for (const color of ['#c8f03c', '#22d3ee', '#818cf8', '#f0abfc']) assert(ribbon.includes(color), `ribbon keeps the approved lime→pink palette: ${color}`)
assert(ribbon.includes("strokeDasharray={s.gap ? '4 3' : undefined}"), 'population switches draw a dashed step')
for (const removed of ['strongestPairs', 'route bundle', '名詞說明', 'PipelineMaturityContribution']) {
  assert(!page.includes(removed), `PipelinePage must not bring back removed block: ${removed}`)
}
assert(!page.includes('RecommendationSummaryColumn'), 'PipelinePage must not bring back the removed recommendation summary column')
assert(!page.includes('function StepHeader'), 'PipelinePage should not bring back the old low-signal step-card layout')

const packageLock = JSON.parse(fs.readFileSync(packageLockPath, 'utf8')) as {
  packages?: Record<string, { license?: string; version?: string }>
}
assert(packageLock.packages?.['node_modules/lightweight-charts']?.version === '5.2.0', 'Chart surfaces should keep the accepted lightweight-charts 5.2.0 dependency')
assert(packageLock.packages?.['node_modules/lightweight-charts']?.license === 'Apache-2.0', 'Chart surfaces should keep the accepted Apache-2.0 chart dependency')
