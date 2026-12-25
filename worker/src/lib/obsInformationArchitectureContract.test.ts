import * as fs from 'node:fs'
import * as path from 'node:path'

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = path.join(process.cwd(), '..')
const frontend = path.join(root, 'frontend', 'src')
const appShell = fs.readFileSync(path.join(frontend, 'components', 'AppShell.tsx'), 'utf8')
const obs = fs.readFileSync(path.join(frontend, 'pages', 'ObservabilityPage.tsx'), 'utf8')
const executionChain = fs.readFileSync(path.join(frontend, 'components', 'observability', 'ExecutionChainPanel.tsx'), 'utf8')
const executionChainCss = fs.readFileSync(path.join(frontend, 'components', 'observability', 'ExecutionChainPanel.css'), 'utf8')
const standaloneJobs = fs.readFileSync(path.join(frontend, 'components', 'observability', 'StandaloneJobRegistry.tsx'), 'utf8')
const standaloneJobsCss = fs.readFileSync(path.join(frontend, 'components', 'observability', 'StandaloneJobRegistry.css'), 'utf8')
const scheduler = fs.readFileSync(path.join(frontend, 'pages', 'SchedulerPage.tsx'), 'utf8')
const dataQuality = fs.readFileSync(path.join(frontend, 'pages', 'DataQualityPage.tsx'), 'utf8')

assert(appShell.includes("href: '/obs'"), 'OBS must remain the main observability entry in sidebar')
assert(appShell.includes("href: '/model-pool'"), 'Model Pool must remain a specialist lifecycle explorer in sidebar')
assert(!appShell.includes("href: '/scheduler'"), 'Scheduler must remain an OBS drilldown rather than a primary sidebar item')
assert(!appShell.includes("href: '/data-quality'"), 'Data Quality must remain an OBS drilldown rather than a primary sidebar item')

assert(!obs.includes('Incident Inbox'), 'OBS must not restore the duplicate incident inbox')
assert(!obs.includes('Selected Incident Detail'), 'OBS must not restore the old selected-incident pane')
assert(!obs.includes('Reliability Map'), 'OBS must not render the low-signal reliability map')
assert(!obs.includes('computeDataQualityScore'), 'top readiness must remain scheduler-only and must not revive the retired DQ score')
assert(!obs.includes('setActiveTab'), 'OBS must not expose fake content tabs')

assert(obs.includes('StandaloneJobRegistry') && obs.includes('MAPPED_JOB_IDS') && !obs.includes('<ExecutionChainPanel'), 'slimmed OBS must keep scheduler governance while execution chain DAG lives in Grafana ①② (#813)')
assert(!obs.includes('<ReadinessFlowMap'), 'OBS must not render the old readiness step-card grid')
assert(!obs.includes('<SchedulerReadinessGroupBoard'), 'OBS must not render the old scheduler card wall')
assert(!obs.includes('<SchedulerShortcutDeck'), 'OBS Source Gates must not duplicate scheduler scope cards')
assert(executionChain.includes("['regime-compute'],") && executionChain.includes("['screener'],") && executionChain.indexOf("['regime-compute'],") < executionChain.indexOf("['screener'],") && executionChain.includes("['allocator-ev-readiness'],") && !executionChain.includes("['s12-structure-snapshot'],"), 'daily execution chain must expose indicator -> regime -> screener -> allocator without a duplicate S12 evening stage')
assert(!executionChain.includes("id: 'daily_ops'"), 'independent scheduled roots must not be represented as a fake daily chain')
assert(executionChain.includes("id: 'weekly'") && executionChain.includes('Monthly artifact'), 'weekly research and monthly artifact cadences must each own an explicit lifecycle')
assert(executionChain.includes("['morning-setup'],") && executionChain.includes("['pre-market-warmup'],") && executionChain.includes("['intraday-check'],") && executionChain.includes("['eod-exit'],") && executionChain.includes("['post-close-price-refresh'],") && executionChain.includes("['daily-snapshot'],"), 'intraday main line must preserve verified readiness and post-close dependencies')
assert(executionChain.includes('DailyReadinessBoard') && !executionChain.includes("id: 'premarket-context'"), 'premarket jobs belong to daily phases, not an intraday branch')
assert(executionChain.includes("id: 'intraday-rescore-spots'") && executionChain.includes("['rescore-10']") && executionChain.includes("['rescore-11']") && executionChain.includes("['rescore-12']") && executionChain.includes("['rescore-1230']") && executionChain.includes("relation: 'shared_context'"), 'Intraday Re-score must expose four independent status-bearing spots')
assert(executionChain.includes('function scopeStageIds') && executionChain.includes('scope.branches ?? []'), 'branch jobs must participate in mapped scheduler coverage')
assert(executionChain.includes("'context with' : 'shares inputs with'") && executionChain.includes('${mainStageCount} main') && executionChain.includes('${branchStageCount} branch'), 'branch UI must state shared-input semantics and avoid a fake sequential phase number')
assert(!executionChain.includes("'intraday-rescore': {") && !executionChain.includes('Next up') && !executionChain.includes('obs-chain__detail--next'), 'legacy aggregate re-score and redundant Next Up detail must stay removed')
assert(executionChainCss.includes('.obs-chain__branches') && executionChainCss.includes('.obs-chain__branch-sequence') && executionChainCss.includes('grid-template-columns: minmax(0,1fr)'), 'branch layout and single-column detail must have explicit styling')
assert(executionChain.includes("['model-ic-rolling']") && !executionChain.includes('buildScopedJobMap') && !executionChain.includes('model-ic-tracker'), 'daily chain must consume the isolated rolling identity without timestamp inference')
assert(executionChain.includes("noop: 'Checked · no action'"), 'executed intraday no-op checks must not render as unexecuted skips')
assert(executionChain.includes('isAllocatorSafeAbstention'), 'Allocator model-quality abstention must be distinguished from infrastructure failure')
assert(executionChain.includes('no_validated_expected_return_lane|no_eligible_owner'), 'safe-abstention classification must use explicit serving-owner evidence')
assert(executionChain.includes('BUY/allocation remains fail-closed'), 'safe abstention must preserve the production fail-closed contract')
assert(executionChain.includes("job.lastStatus === 'sleep') return 'out_of_window'") && executionChain.includes("out_of_window: 'Not in window'"), 'sleep must render as Not in window rather than Not started')
assert(executionChainCss.includes('.obs-chain__stage.is-out_of_window'), 'out-of-window stages must retain neutral chain styling')
assert(executionChain.includes('Weekly validation & research chain'), 'weekly execution topology must be mapped')
assert(executionChain.includes("id: 'post-close-evidence-extension'") && executionChain.includes("['dataset-snapshot-export']") && executionChain.includes("['active8-oof-daily']"), 'daily DAG must expose the durable detached snapshot to Active-8 evidence branch')
assert(executionChain.includes("id: 'allocator-ev-lifecycle-recovery'") && executionChain.includes("['allocator-ev-lifecycle-watchdog']") && !executionChain.includes("      ['allocator-ev-lifecycle-watchdog'],\n      ['model-ic-rolling'],"), 'allocator EV lifecycle watchdog must be an independent recovery branch, not Verify callback downstream')
assert(executionChain.includes('function isExpectedEvidenceNoop') && executionChain.includes('Checked · awaiting maturity') && executionChain.includes('Checked · not applicable'), 'evidence maturity/no-production-action skips must render as explicit checked no-ops')
assert(!executionChain.includes("['weekly-drift-retrain']") && !executionChain.includes("['storage-capacity-report']"), 'DAG must not fabricate a weekly job or place a daily capacity job in monthly scope')
assert(executionChain.includes('duplicateScopeJobIds') && executionChain.includes('DUPLICATE_SCOPE_JOB_IDS'), 'DAG must fail closed when one job is assigned to multiple cadence scopes')
assert(executionChain.includes("job.lastRunBasis === 'started'") && executionChain.includes("Started '"), 'callback containers must label their durable start time instead of implying a reversed execution order')
assert(executionChain.includes('StandaloneJobRegistry') && executionChain.includes('MAPPED_JOB_IDS'), 'execution chain must route non-chain jobs into the registry')
assert(standaloneJobs.includes('.filter((job) => !mappedJobIds.has(job.id) && !isRetiredRegistryJob(job))'), 'all unmapped, non-retired scheduler API jobs must remain visible')
assert(
  standaloneJobs.includes(`export function isRetiredRegistryJob(job: SchedulerJob): boolean {
  return job.accounting?.desiredState === 'PAUSED'
    || (job.consolidation?.owner === 'manual_only'
      && job.consolidation.consolidationClass === 'disable_candidate')
}`),
  'only paused or manual-only disable-candidate jobs may be hidden as retired',
)
assert(standaloneJobs.includes("label: '獨立根工作'") && standaloneJobs.includes("label: '相依未對應'"), 'registry must distinguish independent jobs from true topology gaps')
assert(standaloneJobs.includes("label: '相依已審查'") && standaloneJobs.includes("label: '內部邏輯票據'"), 'governed dependencies and logical tickets must not be labeled as missing topology')
assert(standaloneJobs.includes('logical accounted') && standaloneJobs.includes('physical'), 'OBS must account for the full scheduler API universe')
assert(standaloneJobsCss.includes('.obs-standalone__group-card') && standaloneJobsCss.includes('.obs-standalone__job-grid') && !standaloneJobsCss.includes('.obs-standalone__rows'), 'standalone registry must preserve the grouped-card presentation')
assert(standaloneJobs.includes("['weekly', 'daily', 'pipeline_chain', 'intraday', 'monthly']") && standaloneJobs.includes('data-group={group}') &&
  standaloneJobsCss.includes('grid-template-columns: minmax(0, 1fr) minmax(0, 2fr);') &&
  standaloneJobsCss.includes(".obs-standalone__group-card[data-group='weekly'] { grid-column: 1; grid-row: 1; }") &&
  standaloneJobsCss.includes(".obs-standalone__group-card[data-group='pipeline_chain'] { grid-column: 1; grid-row: 2; }") &&
  standaloneJobsCss.includes(".obs-standalone__group-card[data-group='daily'] { grid-column: 2; grid-row: 1 / span 3; }") &&
  standaloneJobsCss.includes(".obs-standalone__group-card[data-group='daily'] .obs-standalone__job-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }"),
  'standalone desktop must stack Weekly and Pipeline support beside a two-column Daily operations card')
// HC-O1 (12/07 Wei)：running 時 3s 每分鐘約 5.5 萬 rows_read，降到 10s；idle 維持 15s。
assert(executionChain.includes("lastStatus === 'running') ? 10_000 : 15_000") && executionChain.includes('active 10s · idle 15s'), 'callback sync must be 10s while running and 15s while idle, and say so')
assert(executionChain.includes('previousStatuses') && executionChain.includes('justCompleted'), 'final callback must trigger a completed-stage transition')
assert(executionChainCss.includes('@keyframes obs-running-orbit'), 'running stage must have an attention animation')
assert(executionChainCss.includes('@keyframes obs-progress-flow'), 'Overall progress must animate during active execution')
assert(executionChain.includes('aria-current={currentId === id') && executionChain.includes("currentId === id ? 'is-current'"), 'actual current stage must remain highlighted when selection changes')
assert(executionChain.includes('Running now') && executionChain.includes('No active runtime · latest checkpoint') && executionChain.includes('obs-chain__runtime'), 'toolbar must explicitly identify the current runtime or state that none is active')
assert(executionChain.includes("if (status === 'blocked') return 0") && executionChain.includes("if (status === 'running') return 1"), 'a blocker must remain the current death point while an independent recovery branch is running')
assert(executionChainCss.includes('@keyframes obs-death-beacon') && executionChainCss.includes('@keyframes obs-death-wave'), 'death point must expose a visible blocked-stage animation')
assert(executionChainCss.includes('@keyframes obs-progress-track-flow'), 'Overall progress track must expose persistent active flow')
// Wei 規則（11/25）：全站不收合、不藏下拉，所以長錯誤不用 <details> 展開。
// 改成 600 字內全文換行直接顯示（手機沒有 hover 也看得到）；超過才截斷並註明全文字數，全文在 title。不開內捲軸。
const errorPreview = fs.readFileSync(path.join(frontend, 'lib', 'errorPreview.ts'), 'utf8')
const errorPreviewRule = executionChainCss.match(/\.obs-chain__error-preview \{[^}]*\}/)?.[0] ?? ''
assert(
  executionChain.includes('JobStatusSummary') &&
    executionChain.includes('<p className="obs-chain__error-preview" title={summary}>{clipErrorText(summary).text}</p>') &&
    errorPreview.includes('export const ERROR_PREVIEW_CHAR_LIMIT = 600') &&
    errorPreview.includes('…（全文 ${chars.length} 字，見 title）') &&
    !executionChain.includes('<details') &&
    errorPreviewRule.includes('white-space: pre-wrap') &&
    !/line-clamp|overflow(-y)?: (auto|scroll|hidden)|max-height|display: none/.test(errorPreviewRule),
  'long errors must show up to 600 characters inline and wrapped, with no collapse, clamp or internal scroll box',
)
assert(!executionChainCss.includes('max-height: 96px') && !executionChainCss.includes('.obs-chain__error-disclosure'), 'errors must not return to the removed scroll box or the <details> toggle')
assert(executionChainCss.includes('prefers-reduced-motion'), 'OBS animation must respect reduced-motion accessibility')

// #813 (12/25 Claude SA)：精簡 /obs，保留部署前檢查、R2/GCS 容量、GA 核准、排程治理與專頁入口；Grafana ①–④ 對應區塊移除。
assert(!obs.includes('<DataQualityCompactMatrix') && !obs.includes('EvidenceClockPanel'), 'Grafana-covered Source Gates and Evidence Clocks stay removed from OBS (#813)')
assert(obs.includes('<StorageCapacityPanel report={capacity.data} loading={capacity.isLoading}') && !obs.includes('report?.d1.capacities'), 'Storage loads on its own query and keeps R2/GCS while D1 lives in Grafana ③ (#813)')
assert(obs.includes('deployGateApi.predeploy') && obs.includes('reviewGaPromotion'), 'OBS must keep predeploy checks and GA promotion approval (#813)')
assert(!obs.includes('SourceGateSummary'), 'OBS must not restore the replacement Source Gates summary card')
assert(obs.includes('Data Quality'), 'OBS must keep Data Quality drilldown entry')
assert(!obs.includes('Model Health Snapshot'), 'OBS must not duplicate Model Pool health')
assert(!obs.includes('Cost / Resource'), 'OBS must not render low-signal resource blocks')
assert(obs.includes('/scheduler') && obs.includes('/data-quality'), 'OBS must keep specialist route deep links')

assert(scheduler.includes('Scheduler Drilldown'), 'Scheduler deep link should remain a drilldown')
assert(!scheduler.includes('dataQualityApi') && !scheduler.includes('deployGateApi') && !scheduler.includes('costsApi'), 'Scheduler drilldown must not duplicate other ownership')
assert(dataQuality.includes('Data Quality Drilldown'), 'Data Quality deep link should remain a drilldown')
assert(dataQuality.includes('freshness') && dataQuality.includes('schema') && dataQuality.includes('parity'), 'Data Quality drilldown must stay focused on freshness/schema/parity')
assert(!dataQuality.includes('deployGateApi') && !dataQuality.includes('Deploy Gate'), 'Data Quality drilldown must not duplicate Deploy Gate')

console.log('obsInformationArchitectureContract: execution chain + standalone registry passed')
