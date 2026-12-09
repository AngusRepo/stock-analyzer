import assert from 'node:assert/strict'
import { existsSync, readFileSync } from 'node:fs'
import { test } from 'node:test'

const modelPoolPage = readFileSync(new URL('../pages/ModelPoolPage.tsx', import.meta.url), 'utf8')
const modelWorkbench = readFileSync(new URL('../components/model-pool/ModelPoolNewFlowWorkbench.tsx', import.meta.url), 'utf8')
const cpcvChart = readFileSync(new URL('../components/model-pool/ModelCpcvCompareChart.tsx', import.meta.url), 'utf8')
const drawer = readFileSync(new URL('../components/StockQuickDrawer.tsx', import.meta.url), 'utf8')
const botPage = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
const pipelinePage = readFileSync(new URL('../pages/PipelinePage.tsx', import.meta.url), 'utf8')
const homePage = readFileSync(new URL('../pages/MarketHomePage.tsx', import.meta.url), 'utf8')
const app = readFileSync(new URL('../App.tsx', import.meta.url), 'utf8')

test('HC-F3d: ModelPool uses refresh timeout guard, 4 stratified status cards, ShortHashCopy cohort slug, CPCV compare SVG, and Live IC 0-sample collapse', () => {
  assert.ok(modelPoolPage.includes('withRefreshTimeout(load())'), 'ModelPoolPage must guard snapshot refresh with timeout so Refresh never hangs disabled')
  assert.ok(modelWorkbench.includes('className="mp-cards-4"'), 'ModelPoolNewFlowWorkbench must render 4 stratified status cards')
  assert.ok(modelWorkbench.includes('<ShortHashCopy value={bundle?.cohort_id}'), 'ModelPoolNewFlowWorkbench must reuse ShortHashCopy for long cohort slug')
  assert.ok(modelWorkbench.includes('<ModelCpcvCompareChart'), 'ModelPoolNewFlowWorkbench must mount multi-model CPCV stability comparison SVG chart')
  assert.ok(modelWorkbench.includes('<Link href="/pipeline"'), 'Research candidates panel must link to /pipeline via wouter Link')
  assert.ok(modelWorkbench.includes('shouldCollapseLiveIc(record.samples, record.weekly)'), 'Detail panel must auto-collapse Live IC chart when sample === 0')
  assert.ok(cpcvChart.includes('buildCpcvComparisonGeometry(') && cpcvChart.includes('<polyline'), 'ModelCpcvCompareChart must render multi-model SVG polylines')
})

test('HC-F3d: StockQuickDrawer is wired into /bot and /pipeline only (leaving / inline expansion untouched)', () => {
  assert.ok(drawer.includes("role=\"dialog\"") && drawer.includes("event.key === 'Escape'"), 'StockQuickDrawer must support accessible dialog + Escape close')
  assert.ok(botPage.includes('<StockQuickDrawer'), 'BotDashboard must wire StockQuickDrawer')
  assert.ok(pipelinePage.includes('<StockQuickDrawer') && pipelinePage.includes('onQuickView={openBuyQuickView}'), 'PipelinePage must wire StockQuickDrawer on TomorrowBuysTable')
  assert.ok(!homePage.includes('StockQuickDrawer'), 'MarketHomePage must preserve 12/02 inline expansion and not use StockQuickDrawer')
})

test('HC-F3d: /stock/:id and /report/:symbol routes redirect to / and legacy files are retired', () => {
  assert.ok(app.includes('<Route path="/stock/:id">') && app.includes('<Route path="/report/:symbol">'), 'Retired routes must redirect cleanly')
  assert.ok(!app.includes('StockReportPage') && !app.includes('loadDashboard'), 'App.tsx must not import retired Dashboard or StockReportPage')
  assert.equal(existsSync(new URL('../pages/Dashboard.tsx', import.meta.url)), false)
  assert.equal(existsSync(new URL('../pages/StockReportPage.tsx', import.meta.url)), false)
  assert.equal(existsSync(new URL('../components/StockAIReport.tsx', import.meta.url)), false)
})
