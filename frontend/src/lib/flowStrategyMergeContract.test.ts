import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'
import { strategyHitsFromSummary } from './strategyHits'

// 2026-12-01 Wei 核准：流程追蹤（/pipeline）＋策略實驗室（/strategy-lab）合併成一頁「流程與策略」
// （audits/uiux-3pages-20261130/mock/src/flow-strategy.html；① 只採 A 逐層橫條，B 步驟鏈不做）。
const src = (rel: string) => fs.readFileSync(path.resolve(process.cwd(), 'src', rel), 'utf8')
const page = src('pages/PipelinePage.tsx')
const lab = src('components/strategy/StrategyLab.tsx')
const app = src('App.tsx')
const shell = src('components/AppShell.tsx')

test('one route: /pipeline owns the page, /strategy-lab redirects there', () => {
  assert(app.includes('<Route path="/pipeline">') && app.includes('<PipelinePage />'))
  assert(app.includes('<Redirect to="/pipeline" replace />'))
  assert(!fs.existsSync(path.resolve(process.cwd(), 'src/pages/StrategyLearningPage.tsx')))
  assert(shell.includes("{ label: '流程與策略', icon: GitBranch, href: '/pipeline', adminOnly: true }"))
  assert(!shell.includes("href: '/strategy-lab'") && !shell.includes('流程追蹤') && !shell.includes('策略實驗室'))
  assert(src('pages/ObservabilityPage.tsx').includes('<a href="/pipeline"') && !src('pages/ObservabilityPage.tsx').includes('href="/strategy-lab"'))
})

test('header: h1, visible tabs (today default, research once), write actions on the right', () => {
  assert(page.includes('<h1 className="text-[1.0625rem] font-semibold text-foreground">流程與策略</h1>'))
  assert(page.includes('role="tablist"') && page.includes("useState<PageTab>('today')"))
  assert.equal(page.split('<ResearchValidationWorkbench />').length, 2)
  // 研究工作台第一次切到研究分頁才掛載，進頁不打研究 API。
  assert(page.includes('{researchOpened ? <ResearchValidationWorkbench /> : null}') && page.includes("if (key === 'research') setResearchOpened(true)"))
  assert(page.indexOf('<StrategyLabActions lab={lab} />') < page.indexOf('id="flow-panel-research"'))
})

test('sections run KPI(流程｜策略) → alerts → ① → ② → ③', () => {
  const order = [
    '<Kpi tone={recData ? (recData.is_stale',
    '<StrategyLabKpis lab={lab} Kpi={Kpi} />',
    '<StrategyLabAlerts lab={lab} />',
    'n="①" title="今天怎麼收斂"',
    '<FunnelBars segments={convergence.segments} />',
    'n="②" title="明日要買"',
    '<TomorrowBuysTable',
    'n="③" title="策略：今天用了誰、可不可信"',
    '<StrategyLabBoard lab={lab} hits={strategyHits} />',
  ]
  const at = order.map((text) => page.indexOf(text))
  at.forEach((index, i) => assert(index > 0, `missing: ${order[i]}`))
  assert.deepEqual([...at].sort((a, b) => a - b), at, 'sections must appear in the approved order')
  // 策略 KPI 用流程頁同一個 Kpi（數字 0.875rem），不是 text-base 大數字。
  assert(page.includes('<b className="sv-num text-[0.875rem] font-semibold text-[#f5f7fb]">{children}</b>'))
  assert(!lab.includes('text-base'))
})

test('both data sources load independently', () => {
  // 策略資料在 hook mount 時由三個獨立 useQuery 立即讀取，不掛在流程 query 的 enabled／loading 後面。
  assert(page.includes('const lab = useStrategyLab()'))
  assert(
    lab.includes('useQuery({')
    && lab.includes('queryKey: STRATEGY_LEARNING_QUERY_KEY')
    && lab.includes('queryKey: STRATEGY_SPECS_QUERY_KEY')
    && lab.includes('queryKey: STRATEGY_EVIDENCE_PROFILES_QUERY_KEY')
    && !/queryKey:\s*STRATEGY_(?:LEARNING|SPECS|EVIDENCE_PROFILES)_QUERY_KEY[\s\S]{0,200}enabled\s*:/.test(lab),
  )
  assert(!/useStrategyLab\([^)]+\)/.test(page), 'the hook takes no pipeline state')
  // 流程讀取失敗只讓今日命中變未知，策略表照常；策略讀取中只影響 ③ 與策略 KPI。
  assert(page.includes('error: recIsError') && lab.includes("hits.kind === 'error'") && lab.includes('今日命中未知（不是 0）'))
  assert(lab.includes('if (loading) return <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-2"><DataState kind="loading" title="讀取策略帳本中" /></div>'))
})

test('today hits join on strategy_id and never turn unknown into 0', () => {
  assert(lab.includes('const count = canonical.byId.get(id)') && lab.includes('const id = row.id') && lab.includes('hitFor(row)'))
  assert(lab.includes('if (canonical.truncated) return { count: null, title: `只回傳命中數前 ${canonical.listedCount} 個` }'))
  assert(lab.includes('今日正式策略矩陣尚未就緒：命中檔數未知（不是 0）'))
  assert(lab.includes('今日有命中但不在策略表'), 'hits for strategies outside the table must stay visible')
  assert(lab.includes('onClick={() => { if (key) pickStrategy(key) }}'), 'clicking a band segment selects that strategy row')

  const noop = () => undefined
  const base = { loading: false, error: false, onRetry: noop, l0Passed: 1113 }
  const summary = {
    raw_matrix_status: 'canonical_v4',
    strategies_truncated: false,
    strategies_total_count: 3,
    strategies: [
      { strategy_id: 'a', display_name: 'Alpha', selected_count: 12, status: 'active' },
      { strategy_id: 'obs', display_name: 'Observed', selected_count: 30, status: 'observed' },
      { strategy_id: 'z', display_name: 'Zero', selected_count: 0, status: 'active' },
    ],
  }
  const hits = strategyHitsFromSummary(summary, { ...base, canonical: true })
  assert.equal(hits.kind, 'canonical')
  if (hits.kind !== 'canonical') return
  assert.deepEqual(hits.hits.map((hit) => hit.id), ['obs', 'a', 'z'], 'sorted by hits')
  assert.equal(hits.byId.get('a'), 12)
  assert.equal(hits.byId.get('z'), 0)
  assert.equal(hits.totalHits, 42)
  assert.equal(hits.hits.find((hit) => hit.id === 'obs')?.observed, true)
  assert.equal(hits.hits.find((hit) => hit.id === 'z')?.color, '#334155', 'zero-hit strategies get the neutral swatch')

  for (const status of ['legacy_fallback', 'read_failed', undefined]) {
    assert.equal(strategyHitsFromSummary({ ...summary, raw_matrix_status: status }, { ...base, canonical: false }).kind, 'unknown')
  }
  assert.equal(strategyHitsFromSummary(summary, { ...base, canonical: false }).kind, 'unknown', 'page-level canonical flag wins')
  assert.equal(strategyHitsFromSummary(summary, { ...base, canonical: true, loading: true }).kind, 'loading')
  assert.equal(strategyHitsFromSummary(summary, { ...base, canonical: true, error: true }).kind, 'error')
  const truncated = strategyHitsFromSummary({ ...summary, strategies_truncated: true, strategies_total_count: 80 }, { ...base, canonical: true })
  assert(truncated.kind === 'canonical' && truncated.truncated && truncated.totalCount === 80 && truncated.listedCount === 3)
})

test('the merged page has no production write buttons (M1-c reruns via worker routes)', () => {
  for (const source of [lab, page]) {
    assert(!source.includes('runAction(') && !source.includes('setPendingWrite') && !source.includes('<StrategyWriteConfirm'))
    assert(!/dry_run:\s*false/.test(source), 'no production write call from the page')
  }
})

test('page rules: rem font sizes, no collapse, funnel bars replace the ribbon', () => {
  for (const source of [page, lab, src('components/pipeline/FunnelBars.tsx')]) {
    assert(!/text-\[[\d.]+px\]/.test(source), 'font sizes scale with the root (rem)')
    assert(!source.includes('<details'), 'no collapse')
  }
  assert(!fs.existsSync(path.resolve(process.cwd(), 'src/components/pipeline/ConvergenceRibbon.tsx')))
})

// 12/01 審查 #1：正式矩陣只算正式策略；候選策略的今日命中是「沒算」，不能顯示 0。
test('candidate strategies show unknown today-hits, not 0', () => {
  const lab = src('components/strategy/StrategyLab.tsx')
  const hitFor = lab.slice(lab.indexOf('const hitFor = (row: LearningRow): HitCell =>'), lab.indexOf('const outside ='))
  const candidateGuard = hitFor.indexOf("if (strategyLifecycleLane(row) !== 'active') return { count: null")
  assert(candidateGuard > 0 && candidateGuard < hitFor.indexOf('return { count: 0, share: 0'), 'candidate rows must return unknown before the 0 fallback')
  assert(lab.includes('hitFor(row)') && lab.includes('hitFor(selected.row)'))
})
