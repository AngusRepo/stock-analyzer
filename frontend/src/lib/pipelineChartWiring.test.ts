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
// 2026-12-01 合併頁（Wei 核准 flow-strategy mock，① 採 A 逐層橫條）：KPI → ① FunnelBars → ② 明日要買｜明細 → ③ 策略。
for (const text of [
  '<FunnelBars segments={convergence.segments} />',
  'function TomorrowBuysTable',
  '<StrategyLabBoard lab={lab} hits={strategyHits} />',
  'function BuyDetail',
  'function PipelinePanelError',
  'recData?.funnel_summary',
  'recData?.strategy_summary',
  'isError: recIsError',
  '母體怎麼收斂',
  '明日要買',
  '今天怎麼收斂',
  '策略：今天用了誰、可不可信',
  '訊號 BUY',
]) {
  assert(page.includes(text), `PipelinePage should render the v3 flow-tracking layout: ${text}`)
}
// The header count is the daily_recommendations signal count, not L4 allocation.
assert(!page.includes('L4 BUY'), 'PipelinePage must not label the signal count as L4 BUY')
// ① 逐層橫條取代彩色階梯帶（B 步驟鏈不做）：舊色帶元件與 DropColumns／StrategyUsage 不得回來。
assert(!fs.existsSync(path.join(root, 'src', 'components', 'pipeline', 'ConvergenceRibbon.tsx')), 'ConvergenceRibbon is replaced by FunnelBars')
for (const removed of ['ConvergenceRibbon', 'function DropColumns', 'function StrategyUsage', '今天選股用到的策略', "href=\"/strategy-lab\""]) {
  assert(!page.includes(removed), `PipelinePage must not bring back: ${removed}`)
}
const bars = fs.readFileSync(path.join(root, 'src', 'components', 'pipeline', 'FunnelBars.tsx'), 'utf8')
assert(bars.includes('funnelBarWidthPct(s.count, max)') && bars.includes('const max = segments[0].count'), 'bar length is square-root scaled relative to the first segment')
assert(bars.includes("const LAST_COLOR = '#c8f03c'") && bars.includes('const last = i === segments.length - 1'), 'the last segment (明日待買) is highlighted lime')
const convergenceLib = fs.readFileSync(path.join(root, 'src', 'lib', 'pipelineConvergence.ts'), 'utf8')
assert(bars.includes('funnelKeepText(') && convergenceLib.includes('const base = segment.input ?? prev.count') && convergenceLib.includes("if (segment.gap && segment.input == null) return '—'"), 'keep % uses the segment population; an unknown switched population shows —')
assert(bars.includes("'l0-pass': '刷掉'") && bars.includes("s.key === 'l0-pass' ? 'text-fail'") && bars.includes("'l3-pass': '證據未合格（不淘汰）'"), 'only L0 is a hard drop; other layers keep their backend meaning')
assert(bars.includes('原因分布：未知（後端未提供完整分布）') && bars.includes('segment.reasons.slice(0, 3)') && bars.includes('另 {rest.length} 類'), 'top-3 reasons on one line; unknown distribution stays explicit')
assert(bars.includes('s.gap && s.gapNote') && bars.includes('<StatusIcon tone="warn"'), 'a population switch shows a warn icon and its note')
assert(bars.includes('md:grid-cols-[') && bars.includes('col-span-3') && bars.includes('md:col-span-1'), 'phones wrap drop and reasons onto a second line')
assert(!bars.includes('truncate') && !bars.includes('text-ellipsis'), 'reasons wrap instead of being cut short')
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
