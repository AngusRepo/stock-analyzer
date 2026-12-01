import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const packageJsonPath = path.join(root, 'package.json')
const lockPath = path.join(root, 'package-lock.json')
const modelChartPath = path.join(root, 'src', 'components', 'charts', 'ModelPoolHealthChart.tsx')
const modelPoolPagePath = path.join(root, 'src', 'pages', 'ModelPoolPage.tsx')
// 2026-12-01：策略實驗室併入「流程與策略」（/pipeline ③），策略表與明細在 StrategyLab 元件。
const strategyLabPagePath = path.join(root, 'src', 'components', 'strategy', 'StrategyLab.tsx')
const pipelinePagePath = path.join(root, 'src', 'pages', 'PipelinePage.tsx')
const viteConfigPath = path.join(root, 'vite.config.ts')

const packageJson = JSON.parse(fs.readFileSync(packageJsonPath, 'utf8')) as { dependencies?: Record<string, string> }
const packageLock = JSON.parse(fs.readFileSync(lockPath, 'utf8')) as { packages?: Record<string, { license?: string; version?: string }> }

assert(packageJson.dependencies?.['lightweight-charts'] === '^5.2.0', 'P0 workstation charts should pin lightweight-charts to the accepted 5.2.x line')
assert(packageLock.packages?.['node_modules/lightweight-charts']?.version === '5.2.0', 'package-lock should resolve lightweight-charts to 5.2.0')
assert(packageLock.packages?.['node_modules/lightweight-charts']?.license === 'Apache-2.0', 'package-lock should retain the accepted Apache-2.0 license')
assert(fs.existsSync(modelChartPath), 'ModelPoolHealthChart component should exist')

const modelChart = fs.readFileSync(modelChartPath, 'utf8')
assert(modelChart.includes("from 'lightweight-charts'"), 'ModelPoolHealthChart should use lightweight-charts')
assert(modelChart.includes('LineSeries'), 'ModelPoolHealthChart should render IC line series')
assert(modelChart.includes('HistogramSeries'), 'ModelPoolHealthChart should render sample/coverage histogram')
assert(modelChart.includes('createSeriesMarkers'), 'ModelPoolHealthChart should render lifecycle markers')
assert(modelChart.includes('ML Pool Visual Workbench'), 'ModelPoolHealthChart empty state should stay visible')
assert(modelChart.includes('!model.serving_block_reason') && modelChart.includes('model.serving_owner || model.serving_artifact_id'), 'ModelPoolHealthChart must require authoritative serving ownership and no blocker')
assert(!modelChart.includes('degraded still vote'), 'ModelPoolHealthChart should not imply degraded slots vote at full strength')
assert(modelChart.includes('Production alpha slots evidence surface'), 'ModelPoolHealthChart should describe serving alpha slots')

const modelPoolPage = fs.readFileSync(modelPoolPagePath, 'utf8')
assert(modelPoolPage.includes('ModelPoolNewFlowWorkbench'), 'ModelPool page should render the L2/L3 model cockpit')
assert(!modelPoolPage.includes('<PromotionQueuePanelV2'), 'ModelPool page should not duplicate per-artifact champion comparisons below the evidence table')
assert(!modelPoolPage.includes('UpgradeTrackPanelV2'), 'ModelPool page should not duplicate artifact-gated L3 tracks')
assert(modelPoolPage.includes('!isRetiredModelName(name)'), 'ModelPool page should filter retired ML')
assert(!modelPoolPage.includes('{false &&'), 'ModelPool page should not hide legacy UI in false branches')
assert(!modelPoolPage.includes('<Model' + 'PoolHealthChart'), 'ModelPool page should not render a duplicate health chart')
// 2026-12-01 Wei 核准的 mock 版面：頁首一句話講這頁回答的三個問題（取代 eba146b5 的長描述）。
assert(modelPoolPage.includes('正式組合能不能服務、哪個模型在變弱、有沒有要我處理的事'), 'ModelPool copy should describe the active model flow')

const strategyLabPage = fs.readFileSync(strategyLabPagePath, 'utf8')
const viteConfig = fs.readFileSync(viteConfigPath, 'utf8')
assert(fs.readFileSync(pipelinePagePath, 'utf8').includes('策略：今天用了誰、可不可信') && strategyLabPage.includes('export function StrategyLabBoard'), 'Strategy Lab should stay a focused production strategy surface (section ③ of the flow page)')
// 2026-12-01 Wei 核准的策略實驗室 mock：一張策略主表（正式在上、候選在下）＋右側明細，取代健康分流＋三欄工作區。
assert(strategyLabPage.includes('function StrategyTable') && strategyLabPage.includes("label: '正式策略'") && strategyLabPage.includes("label: '候選策略'") && strategyLabPage.includes("strategyLifecycleLane(item.row) === 'active'"), 'Strategy table should separate formal and candidate lifecycles before health routing')
assert(strategyLabPage.includes('visibleRows.map((row) =>') && strategyLabPage.includes('groups.flatMap((group) => group.rows)'), 'Strategy table should render every non-retired strategy')
assert(strategyLabPage.includes('<StrategyDetailPanel') && strategyLabPage.includes('item={selected}'), 'Strategy Lab should render one selected strategy detail panel')
assert(!strategyLabPage.includes('Action Lanes'), 'Strategy Lab should remove unrelated experiment action lanes')
assert(!strategyLabPage.includes('Registry / Evidence Inspector'), 'Strategy Lab should remove unrelated registry inspector UI')
assert(!strategyLabPage.includes('Pre-trade Spec + Dry-run'), 'Strategy Lab should remove pre-trade spec and dry-run duplication')
// 40cb11ea split the read-time preview from the formal lane production-effect owner; the 12-01 mock drops preview weights entirely.
assert(strategyLabPage.includes('strategyLanes?.formal.production_effect') && !strategyLabPage.includes('previewPolicyWeights'), 'Strategy weights must come only from the backend production-effect contract, never the read-time preview')
assert(viteConfig.includes("devOptions: { enabled: process.env.VITE_PWA_DEV === '1' }"), 'Vite PWA dev service worker should remain opt-in')

console.log('p0WorkstationChartWiring: OK')
