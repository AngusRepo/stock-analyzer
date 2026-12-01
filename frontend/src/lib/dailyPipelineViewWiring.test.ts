import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

const sourceRoot = path.resolve(process.cwd(), 'src')
const page = fs.readFileSync(path.join(sourceRoot, 'pages/PipelinePage.tsx'), 'utf8')
const api = fs.readFileSync(path.join(sourceRoot, 'lib/api.ts'), 'utf8')
const apiClient = fs.readFileSync(path.join(sourceRoot, 'lib/apiClient.ts'), 'utf8')

test('daily flow consumes only the compact pipeline aggregate', () => {
  assert(page.includes("queryKey: ['recommendations', 'daily', today, 'pipeline-view-v1']"))
  assert(page.includes("view: 'pipeline', signal, timeoutMs: 15_000"))
  assert(page.includes('recData?.counts'))
  // 2026-12-01 v3：產業／題材卡（Worker 佔位文字）已移除，頁面不再讀 sector_summary。
  assert(!page.includes('sector_summary'))
  assert(page.includes('funnelSteps(layers)'), 'convergence ribbon is built from the API layers, not hard-coded counts')
  assert(!page.includes('const allRecs = recommendationRowsFromPayload(recData)'))
  assert(!page.includes('queryFn: () => recommendationsApi.daily()'))
  assert(page.includes('useQuery<DailyPipelineView>'))
  assert(api.includes("view?: 'full' | 'card' | 'pipeline'"))
  assert(api.includes('export type DailyPipelineView'))
  for (const field of ['counts', 'funnel_summary', 'strategy_summary', 'sector_summary', 'generated_at']) {
    assert(api.includes(field), `DailyPipelineView type missing ${field}`)
  }
})

test('daily flow isolates recommendation, pending-buy, and risk-audit failures', () => {
  assert(page.includes('recIsError ?'))
  assert(page.includes('pbIsError ?'))
  // Risk audit failure degrades the risk column to "unknown" instead of blanking the table.
  assert(page.includes('riskAuditIsError ? <DataState kind="error"'))
  assert(page.includes('const riskLoaded = riskAuditLoaded && !riskAuditIsError'))
  assert(page.includes('PipelinePanelLoading'))
  assert(page.includes('PipelinePanelError'))
  assert(!page.includes('const isLoading = recLoading || pbLoading'))
  assert(page.indexOf('{pbIsError ? (') > page.indexOf('{recIsError ? ('))
})

test('daily flow requests are abortable and bounded', () => {
  assert(page.includes("paperApi.pendingBuys({ signal, timeoutMs: 10_000 })"))
  assert(page.includes("paperApi.riskAudit(undefined, { signal, timeoutMs: 8_000 })"))
  assert(page.includes('queryTtl.dailyDecision'))
  assert(page.includes('queryTtl.dashboard'))
  assert(apiClient.includes('requestOptions.signal'))
  assert(apiClient.includes('new AbortController()'))
  assert(apiClient.includes('timeoutTriggered'))
})

test('strategy summary separates registry-active strategies from observed ones', () => {
  // 2026-12-01 合併頁：原「今天選股用到的策略」併進 ③ 策略表的「今日命中」欄（StrategyLab）。
  const lab = fs.readFileSync(path.join(sourceRoot, 'components/strategy/StrategyLab.tsx'), 'utf8')
  const hits = fs.readFileSync(path.join(sourceRoot, 'lib/strategyHits.ts'), 'utf8')
  // active_strategy_count (registry) and strategies.length (active + observed) were both labelled 活躍.
  assert(!page.includes('>活躍策略<') && !lab.includes('>活躍策略<'))
  assert(hits.includes("observed: row.status === 'observed'"))
  assert(lab.includes("hit.observed ? '（觀察）' : ''"))
  // 2026-12-01 v3: pairwise top-4 / Jaccard averages removed (Wei-approved mock).
  assert(!page.includes('個策略兩兩平均') && !lab.includes('個策略兩兩平均'))
  assert(!page.includes('strongestPairs') && !lab.includes('strongestPairs'))
  // Worker display_name wins; the mechanical id label is only the fallback.
  assert(hits.includes('strategyDisplayLabel(id, row.display_name)'))
  // Legacy fallback shows "—" for the count (not 0) and draws no share bar.
  assert(lab.includes("if (!canonical) return { count: null"))
  assert(lab.includes('{canonical && canonical.totalHits > 0 ? ('))
  assert(lab.includes('命中檔數未知（不是 0）'))
  // Share is of total hits (one stock can hit several strategies) — the label must say so.
  assert(lab.includes('占比以命中總數'))
})
