import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

const pipelinePage = readFileSync(new URL('../pages/PipelinePage.tsx', import.meta.url), 'utf8')
const researchWorkbench = readFileSync(new URL('../components/ResearchValidationWorkbench.tsx', import.meta.url), 'utf8')
const evDotPlot = readFileSync(new URL('../components/pipeline/EvCalibrationDotPlot.tsx', import.meta.url), 'utf8')
const strategyLab = readFileSync(new URL('../components/strategy/StrategyLab.tsx', import.meta.url), 'utf8')
const bubbleChart = readFileSync(new URL('../components/strategy/StrategyBubbleChart.tsx', import.meta.url), 'utf8')

test('HC-F3c: ResearchValidationWorkbench auto-loads latest report and labels all 4 audit fields', () => {
  assert.ok(researchWorkbench.includes('const [loaded, setLoaded] = useState(true)'), 'ResearchValidationWorkbench should auto-load once mounted on research tab')
  assert.ok(researchWorkbench.includes('latestRunKey'), 'ResearchValidationWorkbench should auto-select the latest run')
  for (const label of ['候選參數 ID', '測試標的（逗號分隔，最多 50）', '開始日期', '結束日期']) {
    assert.ok(researchWorkbench.includes(`<span>${label}</span>`), `missing visible form label: ${label}`)
  }
})

test('HC-F3c: PipelinePage abbreviates long SHAs with ShortHashCopy and prevents stage label wrapping', () => {
  assert.ok(pipelinePage.includes('<ShortHashCopy value={plan.plan_id} prefix="L4 計畫" />'), 'plan_id should use ShortHashCopy')
  assert.ok(pipelinePage.includes('<ShortHashCopy value={plan.model_checksum} prefix="模型版本" />'), 'model_checksum should use ShortHashCopy')
  assert.ok(pipelinePage.includes('shrink-0 whitespace-nowrap text-[#d7deea]'), 'BuyDetail stage labels must not break vertically')
})

test('HC-F3c: EvCalibrationDotPlot renders custom SVG 90% CI dot-line plot', () => {
  assert.ok(evDotPlot.includes('<svg') && evDotPlot.includes('computeEvSvgRowCoords('), 'EvCalibrationDotPlot must render SVG dot-line plot via computeEvSvgRowCoords')
  assert.ok(evDotPlot.includes('coords.ciStartX != null && coords.ciEndX != null'), 'EvCalibrationDotPlot must draw 90% CI band when present and degrade gracefully when null')
})

test('HC-F3c: StrategyLab removes 6.5rem name truncation, mounts bubble scatter chart, and renders cumulative Alpha area+line SVG', () => {
  assert.ok(!strategyLab.includes('max-w-[6.5rem]'), 'StrategyTable must not truncate strategy names at 6.5rem')
  assert.ok(!strategyLab.includes('block truncate'), 'StrategyTable must not apply truncate to strategy names')
  assert.ok(strategyLab.includes('<StrategyBubbleChart items={bubbleItems} selectedKey={selectedStrategyKey} onSelect={pickStrategy} />'), 'StrategyLabBoard must wire StrategyBubbleChart bidirectionally')
  assert.ok(bubbleChart.includes('buildStrategyBubbleGeometry(') && bubbleChart.includes('var(--ok)') && bubbleChart.includes('var(--primary)'), 'StrategyBubbleChart must separate active (--ok) and candidate (--primary) bubbles')
  assert.ok(strategyLab.includes('areaPath') && strategyLab.includes('fillOpacity={0.14}'), 'StrategyTrendChart should draw cumulative Alpha area + line SVG')
})
