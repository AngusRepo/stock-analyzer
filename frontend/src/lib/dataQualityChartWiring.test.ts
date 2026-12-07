import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const chartPath = path.join(root, 'src', 'components', 'charts', 'DataQualityTrendChart.tsx')
const pagePath = path.join(root, 'src', 'pages', 'DataQualityPage.tsx')

assert(fs.existsSync(chartPath), 'DataQualityTrendChart component should exist')

const chart = fs.readFileSync(chartPath, 'utf8')
// Checks are unrelated categories with no time order: one status bar per check, drawn in plain HTML (no chart library).
assert(!chart.includes("from 'lightweight-charts'") && !chart.includes("from 'recharts'"), 'DataQualityTrendChart should draw category status bars without a chart library')
assert(chart.includes('statusBarRows(') && chart.includes('data-dq-status-bar'), 'DataQualityTrendChart should render one status bar per check')
assert(chart.includes("TW_COLORS[tone]") && chart.includes('STATUS_LABEL[row.tone]'), 'DataQualityTrendChart bars should show the pass/warn/fail status by color and label')
assert(chart.includes('row.check.summary'), 'DataQualityTrendChart bars should show each check\'s key values')
assert(!chart.includes('setDate(') && !chart.includes('pointTime'), 'DataQualityTrendChart must not invent a date axis for a single snapshot')
assert(chart.includes('Data Quality Visual Workbench'), 'DataQualityTrendChart should render a visible visual workbench')
assert(chart.includes('這不是歷史趨勢'), 'DataQualityTrendChart should disclose that current API data is a snapshot, not historical trend')

const page = fs.readFileSync(pagePath, 'utf8')
assert(page.includes('DataQualityTrendChart'), 'DataQualityPage should render DataQualityTrendChart')
assert(page.includes('report={report}'), 'DataQualityPage should pass the data-quality report into the chart')
assert(page.includes('loading={quality.isLoading}'), 'DataQualityPage should pass loading state into the chart')
assert(page.includes('error={quality.error}'), 'DataQualityPage should pass error state into the chart')
// FinLab landing and source quality moved to Grafana ② (the V4.1 card marked weekend rows=0 as pass).
assert(/^const GRAFANA_EXECUTION_QUALITY_URL = 'https:\/\/narrowpeacock3250\.grafana\.net\/d\/sv-health'$/m.test(page),'DataQualityPage should link FinLab and source quality to Grafana ② 執行品質')
assert(page.includes('Grafana ② 執行品質') && page.includes('target="_blank" rel="noreferrer"'), 'DataQualityPage should label the Grafana ② link and open it in a new tab')
assert(!page.includes('v41RuntimeStatus') && !page.includes('FinLab Dagster Data Quality'), 'DataQualityPage should no longer read or render the retired V4.1 FinLab Dagster card')
assert(page.includes('formatTwTime('), 'DataQualityPage should show Generated in Taipei time')
assert(/另 \$\{[^}]+\} 項/.test(page), 'DataQualityPage metric evidence should say how many items are not shown instead of dropping them')
assert(page.includes('MarketMaterializationPanel'), 'DataQualityPage should render homepage market materialization audit')
assert(page.includes('market_dashboard_materialization'), 'DataQualityPage should surface market dashboard materialization checks')
assert(!page.includes('鞈??釭'), 'DataQualityPage visible title should not contain mojibake')

