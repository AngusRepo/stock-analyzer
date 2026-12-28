import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const pagePath = path.join(root, 'src', 'pages', 'ObservabilityPage.tsx')
const chainPath = path.join(root, 'src', 'components', 'observability', 'ExecutionChainPanel.tsx')
const apiPath = path.join(root, 'src', 'lib', 'api.ts')
const chainCssPath = path.join(root, 'src', 'components', 'observability', 'ExecutionChainPanel.css')
const standalonePath = path.join(root, 'src', 'components', 'observability', 'StandaloneJobRegistry.tsx')
const standaloneCssPath = path.join(root, 'src', 'components', 'observability', 'StandaloneJobRegistry.css')
const attemptStatePath = path.join(root, 'src', 'components', 'observability', 'executionChainAttemptState.ts')
const removedChartPath = path.join(root, 'src', 'components', 'charts', 'ObservabilityEventTimeline.tsx')
const removedCutoverPath = path.join(root, 'src', 'components', 'observability', 'LearningCutoverPanel.tsx')

const page = fs.readFileSync(pagePath, 'utf8').replace(/\r\n/g, '\n')
const chain = fs.readFileSync(chainPath, 'utf8').replace(/\r\n/g, '\n')
const api = fs.readFileSync(apiPath, 'utf8').replace(/\r\n/g, '\n')
const chainCss = fs.readFileSync(chainCssPath, 'utf8').replace(/\r\n/g, '\n')
const standalone = fs.readFileSync(standalonePath, 'utf8').replace(/\r\n/g, '\n')
const standaloneCss = fs.readFileSync(standaloneCssPath, 'utf8').replace(/\r\n/g, '\n')
const attemptState = fs.readFileSync(attemptStatePath, 'utf8').replace(/\r\n/g, '\n')

assert(!fs.existsSync(removedChartPath), 'OBS severity timeline chart should remain removed')
assert(!fs.existsSync(removedCutoverPath), 'dead LearningCutoverPanel should remain removed (#813)')
assert(!page.includes('ObservabilityEventTimeline'), 'ObservabilityPage should not render the removed severity timeline')
assert(page.includes('GaPromotionPanel') && page.includes('reviewGaPromotion'), 'ObservabilityPage must keep GA promotion review intact (#813 / Wei 12/23 #814)')
assert(!page.includes('LinUCB Risk Guard') && !page.includes('Threshold Policy') && !page.includes("event.domain === 'ml_threshold_policy'"), 'retired Threshold and LinUCB dead sub-blocks must stay removed from OBS (#813)')
assert(page.includes('Operational Drilldown'), 'ObservabilityPage should keep actionable operations evidence')
assert(page.includes('Loading OBS evidence'), 'OBS should keep its loading transition')
// 11/28 Wei：不得整頁等最慢的 API；各區塊只等自己的 query。
assert(!page.includes('initialLoading'), 'OBS must not gate the whole page on every query')
assert(!/absolute inset-0 z-20/.test(page), 'OBS must not cover the page with a loading mask')
assert(page.includes('scheduler.isLoading ? ('), 'scheduler governance waits only for scheduler')
assert(page.includes('observability.isLoading ? ('), 'GA promotion waits only for model events')

assert(fs.existsSync(chainPath) && fs.existsSync(chainCssPath), 'OBS execution chain component and isolated CSS should remain as DAG authority')
assert(!page.includes('<ExecutionChainPanel') && page.includes('<StandaloneJobRegistry') && page.includes('MAPPED_JOB_IDS'), 'slimmed OBS renders StandaloneJobRegistry directly while execution chain DAG lives in Grafana ①② (#813)')
assert(!page.includes('<ReadinessFlowMap'), 'OBS should no longer render the old step-card readiness map')
assert(!page.includes('<SchedulerReadinessGroupBoard'), 'OBS should no longer render the scheduler card wall')
assert(!page.includes('<SchedulerShortcutDeck'), 'Source Gates should not duplicate scheduler scope cards')

for (const scope of ['Daily readiness', 'Intraday guard', 'Weekly research', 'Monthly artifact']) {
  assert(chain.includes(scope), `execution chain must expose ${scope}`)
}
assert(!chain.includes("id: 'daily_ops'"), 'independent daily jobs must not be forced into a fake chain')
assert(chain.includes("relation: 'event'") && chain.includes("relation: 'mixed'"), 'chain must distinguish event-only and mixed-trigger scopes')
assert(chain.includes("['regime-compute'],") && chain.includes("['screener'],") && chain.indexOf("['regime-compute'],") < chain.indexOf("['screener'],") && chain.includes("['allocator-ev-readiness'],") && !chain.includes("['s12-structure-snapshot'],"), 'daily chain must expose indicator -> regime -> screener -> allocator without a duplicate S12 evening stage')
assert(chain.includes("id: 'weekly'"), 'weekly validation dependencies must retain their explicit evidence topology')
assert(chain.includes("orchestratorId: 'evening-chain'") && !chain.includes("      ['evening-chain'],"), 'Evening Chain must render as parent orchestration rather than an earlier sequential step')
assert(chain.includes('function scopeExecutionStageIds') && chain.includes('Parent orchestration · terminal callback'), 'parent orchestration must be excluded from step progress and explain terminal-callback ownership')
assert(chain.includes('const STATUS_ICON') && chain.includes('<StageStatusMarker status={status} />'), 'every chain plot must use a semantic Lucide status marker')
assert(chainCss.includes('.obs-chain__stage.is-completed .obs-chain__state-mark') && chainCss.includes('@keyframes obs-status-spin'), 'status markers must expose completed color/icon and meaningful running motion')
assert(chain.includes("['morning-setup'],") && chain.includes("['pre-market-warmup'],") && chain.includes("['intraday-check'],") && chain.includes("['eod-exit'],") && chain.includes("['post-close-price-refresh'],") && chain.includes("['daily-snapshot'],"), 'intraday main line must preserve verified readiness and post-close dependencies')
assert(chain.includes('DailyReadinessBoard') && !chain.includes("id: 'premarket-context'"), 'premarket jobs belong to daily phases, not an intraday branch')
assert(chain.includes("id: 'intraday-rescore-spots'") && chain.includes("['rescore-10']") && chain.includes("['rescore-11']") && chain.includes("['rescore-12']") && chain.includes("['rescore-1230']") && chain.includes("relation: 'shared_context'"), 'Intraday Re-score must expose four independent status-bearing spots on a shared-context branch')
assert(chain.includes('function scopeStageIds') && chain.includes('scope.branches ?? []'), 'branch jobs must be included in mapped scheduler coverage')
assert(chain.includes("'context with' : 'shares inputs with'") && chain.includes('${mainStageCount} main') && chain.includes('${branchStageCount} branch'), 'branch UI must state shared-input semantics and avoid a fake sequential phase number')
assert(!chain.includes("'intraday-rescore': {") && !chain.includes('Next up') && !chain.includes('obs-chain__detail--next'), 'legacy aggregate re-score and redundant Next Up detail must stay removed')
assert(chainCss.includes('.obs-chain__branches') && chainCss.includes('.obs-chain__branch-sequence') && chainCss.includes('grid-template-columns: minmax(0,1fr)'), 'execution branches and single-column selected detail must have explicit responsive styling')
assert(chain.includes('obs-chain__topology is-${scope.id}') && chain.includes('Intraday main flow'), 'scope-specific topology classes must keep intraday branches and weekly compact layout explicit')
assert(chain.includes('PREMARKET_READINESS_IDS') && chain.includes('attemptScope'), 'morning receipts must not inherit the evening attempt date')
assert(chain.includes("['model-ic-rolling']") && !chain.includes('buildScopedJobMap') && !chain.includes('model-ic-tracker'), 'daily chain must consume the isolated rolling identity without timestamp inference')
assert(chain.includes("job.id === 'intraday-check' && job.lastStatus === 'skip'") && chain.includes("noop: 'Checked · no action'"), 'an executed intraday heartbeat with no action must not look unexecuted')
assert(chain.includes("job.lastStatus === 'sleep') return 'out_of_window'") && chain.includes("out_of_window: 'Not in window'"), 'sleep must render as Not in window rather than Not started')
assert(chainCss.includes('.obs-chain__stage.is-out_of_window'), 'out-of-window stages must retain the neutral chain style')
assert(chain.includes('Monthly artifact chain'), 'monthly scope should own artifact cadence')
assert(chain.includes("['active8-oof-monthly']") && !chain.includes("'monthly-retrain':"), 'OBS monthly DAG must show only the canonical Active-8 release owner')
assert(chain.includes("id: 'post-close-evidence-extension'") && chain.includes("['dataset-snapshot-export']") && chain.includes("['active8-oof-daily']"), 'daily DAG must expose the durable detached snapshot -> Active-8 evidence branch')
assert(chain.includes("id: 'allocator-ev-lifecycle-recovery'") && chain.includes("['allocator-ev-lifecycle-watchdog']") && !chain.includes("      ['allocator-ev-lifecycle-watchdog'],\n      ['model-ic-rolling'],"), 'allocator EV lifecycle watchdog must render as an independent recovery branch, never as Verify callback downstream')
assert(chain.includes("'evening-closure':") && chain.includes("['evening-closure']") && chain.includes("next.get('evening-chain')"), 'daily DAG must end with a closure receipt backed by the real Evening root ticket')
// 85e791ad moved the closure projection into eveningClosureDisplay (zh-TW receipt that waits for the whole chain).
const closureDisplay = fs.readFileSync(path.join(root, 'src', 'components', 'observability', 'eveningClosureDisplay.ts'), 'utf8')
assert(chain.includes("next.set('evening-closure', eveningClosureDisplay(rootClosure))") && closureDisplay.includes("id: 'evening-closure', name: '全鏈完成收據'") && closureDisplay.includes("'等待全鏈完成'") && closureDisplay.includes("logicalTask: 'evening-closure'"), 'closure receipt must be the final root projection that waits until the whole chain settles')
assert(chainCss.includes('.obs-chain__topology.is-daily_readiness .obs-chain__branches') && chainCss.includes('grid-template-columns: repeat(2, minmax(0, 1fr))'), 'daily evidence and shared-live branches must share one desktop row')
assert(chain.includes('function isExpectedEvidenceNoop') && chain.includes('Checked · awaiting maturity') && chain.includes('Checked · not applicable'), 'executed evidence no-ops must not render as unexplained skips')
assert(!chain.includes("['weekly-drift-retrain']") && !chain.includes("['storage-capacity-report']"), 'weekly/monthly DAG must not include nonexistent or daily-only jobs')
assert(chain.includes('duplicateScopeJobIds') && chain.includes('DUPLICATE_SCOPE_JOB_IDS'), 'one scheduler job must have exactly one cadence scope owner')
assert(chain.includes('Active-8 daily evidence') && chain.includes('Active-8 monthly release / validation') && !chain.includes("'active8-oof-weekly':"), 'Active-8 cadence roles must be visually distinct and omit retired active8-oof-weekly (board#742)')
assert(!chain.includes("dependsOn: 'monthly-retrain'"), 'Active-8 monthly release must not depend on the retired universal retrain scheduler')
assert(api.includes("statusScope?: 'today' | 'historical_replay' | 'schedule'"), 'scheduler API must expose historical replay scope')
assert(api.includes('statusRunDate?: string | null'), 'scheduler API must expose the effective replay date')
assert(chain.includes('function statusLabel') && chain.includes('Historical replay · ${formatReplayDate(job.statusRunDate)} · ${label}'), 'historical replay stages must identify their effective date and runtime status')

assert(fs.existsSync(standalonePath) && fs.existsSync(standaloneCssPath), 'standalone job registry and isolated CSS should exist')
assert(chain.includes('StandaloneJobRegistry') && chain.includes('MAPPED_JOB_IDS'), 'execution chain must account for jobs outside visual topology')
// 9a2001cb excludes PAUSED / manual-only disable candidates from the registry; mapped count no longer derives from the filter.
assert(standalone.includes('.filter((job) => !mappedJobIds.has(job.id) && !isRetiredRegistryJob(job))') && standalone.includes("job.accounting?.desiredState === 'PAUSED'") && standalone.includes('const mappedCount = jobs.filter(job => mappedJobIds.has(job.id)).length'), 'every unmapped, non-retired API job must enter the runtime registry')
assert(standalone.includes("label: '獨立根工作'") && standalone.includes("label: '相依未對應'") && standalone.includes("label: '相依已審查'") && standalone.includes("label: '內部邏輯票據'"), 'registry must distinguish reviewed, standalone, unmapped, and internal task accounting')
assert(standalone.includes('logical accounted') && standalone.includes('ticket contract') && standalone.includes('observed') && standalone.includes('terminal'), 'registry must expose 52/52 logical accounting and contract/observed/terminal ticket coverage')
assert(standalone.includes("job.accounting?.physicalRoot") && standalone.includes("ticketLabel(job.ticket)"), 'registry cards must identify physical roots and runtime ticket presence')
assert(standalone.includes('function ticketLabel') && standalone.includes("ticket?.missing ? 'missing' : 'not required'"), 'registry must distinguish a required missing ticket from a manual task that does not require one')
assert(standaloneCss.includes('.obs-standalone__group-card') && standaloneCss.includes('.obs-standalone__job-grid') && !standaloneCss.includes('.obs-standalone__rows'), 'standalone jobs must use the previous grouped-card presentation')
// 9a2001cb re-laid the registry as a 1:2 desktop grid keyed by data-group: Weekly + Pipeline support stack left, Daily spans the right column two cards per row.
assert(standalone.includes("['weekly', 'daily', 'pipeline_chain', 'intraday', 'monthly']") && standalone.includes('data-group={group}') && standaloneCss.includes('grid-template-columns: minmax(0, 1fr) minmax(0, 2fr);') && standaloneCss.includes(".obs-standalone__group-card[data-group='weekly'] { grid-column: 1; grid-row: 1; }") && standaloneCss.includes(".obs-standalone__group-card[data-group='pipeline_chain'] { grid-column: 1; grid-row: 2; }") && standaloneCss.includes(".obs-standalone__group-card[data-group='daily'] { grid-column: 2; grid-row: 1 / span 3; }") && standaloneCss.includes(".obs-standalone__group-card[data-group='daily'] .obs-standalone__job-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }"), 'standalone desktop must place Pipeline support beside Daily operations while Daily keeps two cards per row')

assert(page.includes('schedulerApi.status'), 'execution chain must use the formal scheduler status API')
assert(page.includes('schedulerRefreshInterval(query.state.data?.jobs)'), 'scheduler refresh must adapt to runtime status')
assert(page.includes('refetchIntervalInBackground: false'), 'OBS realtime polling must stop when the page is in the background')
// HC-O1 (12/07 Wei)：running 3s → 10s 降低 /api/scheduler/status 讀取量；idle 維持 15s。
assert(chain.includes("return jobs?.some((job) => job.lastStatus === 'running') ? 10_000 : 15_000") && chain.includes('active 10s · idle 15s'), 'running chains must sync every 10s and idle chains every 15s, and the label must match')
assert(chain.includes('previousStatuses') && chain.includes('justCompleted'), 'callback success transition must trigger a completion visual')
assert(
  chain.includes('viewportRef')
    && chain.includes('viewport.scrollWidth <= viewport.clientWidth + 1')
    && chain.includes('viewport.scrollTo'),
  'current callback stage must focus only inside an overflowing chain viewport',
)
assert(
  chain.includes("scope.columns.length >= 16 ? 'is-dense' : ''")
    && chainCss.includes('.obs-chain__sequence.is-dense .obs-chain__connector')
    && chainCss.includes('overflow-x: hidden')
    && chainCss.includes('justify-content: space-between')
    && chainCss.includes('clamp(4px, .35vw, 9px)')
    && chainCss.includes('clamp(64px, 3.45vw, 92px)'),
  'long desktop chains must fill the viewport without a horizontal scrollbar or trailing blank block',
)

for (const animation of ['obs-running-breathe', 'obs-running-orbit', 'obs-completed-burst', 'obs-progress-flow', 'obs-progress-head']) {
  assert(chainCss.includes(`@keyframes ${animation}`), `missing execution-chain animation ${animation}`)
}
assert(chainCss.includes('.obs-chain__progress-fill.is-running'), 'Overall progress must animate while any stage is running')
assert(chain.includes('aria-current={currentId === id') && chain.includes("currentId === id ? 'is-current'"), 'current execution or death point must remain highlighted independently of selection')
assert(chain.includes('Running now') && chain.includes('No active runtime · latest checkpoint') && chain.includes('obs-chain__runtime'), 'toolbar must explicitly identify the current runtime or state that none is active')
assert(chain.includes("if (status === 'blocked') return 0") && chain.includes("if (status === 'running') return 1"), 'a primary blocker must remain the current death point while an independent recovery branch is running')
assert(chainCss.includes('@keyframes obs-death-beacon') && chainCss.includes('@keyframes obs-death-wave'), 'blocked current stage must expose a death-point animation')
assert(chainCss.includes('.obs-chain__progress-track.is-active::after') && chainCss.includes('@keyframes obs-progress-track-flow'), 'Overall progress track must retain a visible flow animation')
const errorPreviewRule = chainCss.match(/\.obs-chain__error-preview \{[^}]*\}/)?.[0] ?? ''
assert(
  chain.includes('JobStatusSummary') &&
    chain.includes('<p className="obs-chain__error-preview" title={summary}>{clipErrorText(summary).text}</p>') &&
    !chain.includes('<details') &&
    errorPreviewRule.includes('white-space: pre-wrap') &&
    !/line-clamp|overflow(-y)?: (auto|scroll|hidden)|max-height|display: none/.test(errorPreviewRule),
  'long errors must show up to 600 characters inline and wrapped, without a collapse toggle, clamp or internal scrollbar',
)
assert(!chainCss.includes('max-height: 96px') && !chainCss.includes('.obs-chain__error-disclosure'), 'errors must not return to the removed scroll box or the <details> toggle')
assert(chainCss.includes('@media (prefers-reduced-motion: reduce)'), 'chain animations must respect reduced-motion preference')

assert(page.includes('const schedulerApiError = errorMessage(scheduler.error)'), 'Scheduler API error must remain first-class')
assert(!page.includes('computeDataQualityScore') && !page.includes('dataQualityScore * 0.48') && !page.includes('>DQ {formatStatus'), 'OBS must not revive retired DQ gating')
// #813 (12/25 Claude SA)：已有 Grafana 對應的區塊（流程鏈 DAG、資料就緒 Source Gates、證據時鐘、D1 容量、7d/24h 排程成功率）自 /obs 移除；
// 保留：部署前檢查、R2／GCS 容量、GA 核准、排程治理（StandaloneJobRegistry）與 /scheduler、/data-quality 入口。
assert(!page.includes('DataQualityCompactMatrix') && !page.includes('EvidenceClockPanel') && !page.includes('ReadinessGauge'), 'Grafana-covered Source Gates, Evidence Clocks and ReadinessGauge stay removed from /obs (#813)')
assert(page.includes('<StorageCapacityPanel report={capacity.data} loading={capacity.isLoading}') && !page.includes('report?.d1.capacities'), 'StorageCapacityPanel keeps R2/GCS while D1 utilization lives in Grafana ③ (#813)')
// 9a2001cb moved Execution Chain from hardcoded hex colors to the shared homepage theme tokens.
assert(/\.obs-chain__header \{[^}]*background: var\(--sv-bg-2\);/.test(chainCss) && chainCss.includes('.obs-chain__heading h3 { margin: 0; color: var(--foreground); font-size: 1rem; font-weight: 600; }') && !chainCss.includes('#171714') && !chainCss.includes('#f2ead8'), 'Execution Chain must use the homepage surface/foreground theme tokens')
assert(!page.includes('SourceGateSummary'), 'Source Gates must not collapse back into the replacement summary card')
assert(page.includes('/scheduler') && page.includes('/data-quality'), 'OBS must keep specialist drilldown links')
assert(!page.includes('text-[10px]') && !page.includes('text-[11px]'), 'OBS page should avoid tiny operational text')
assert(page.includes('<ApprovalReviewPanel') && page.includes('title="GA Promotion"'), 'GA Promotion approval panel must stay intact on OBS (#813)')

assert(chain.includes('buildAttemptAwareJobMap') && chain.includes('inferOrchestratorStage'), 'active historical replay must derive its current stage from parent orchestration evidence')
assert(attemptState.includes("lastStatus: 'waiting'") && attemptState.includes('Previous-attempt terminal state is suppressed'), 'active replay must suppress stale downstream terminal states from an older attempt')
assert(chain.includes("recoveredFromStatus === 'failed'") && chain.includes('Recovered'), 'durably recovered callbacks must render as one recovered result instead of simultaneous red and green states')
assert(api.includes('statusAuthority?:') && api.includes('attemptCount?: number | null'), 'scheduler API must expose durable authority and retry count')

assert(
  attemptState.includes('directRunningStageId')
    && attemptState.includes('!directRunningStageId && !orchestratorRunning')
    && attemptState.includes('Current stage confirmed by its direct scheduler head.'),
  'direct stage running evidence must outrank a lagging parent orchestration hint',
)
// #813 (12/25 Claude SA)：精簡 /obs — 部署前檢查＋R2/GCS 容量獨立載入＋兩條折疊帶（GA 核准、排程治理）＋Grafana ①–④。
assert(!page.includes('scheduler.isLoading || dataQuality.isLoading') && !page.includes('OperationalReadinessDeck'), 'storage capacity must not wait for scheduler or data quality')
assert(page.includes("const GRAFANA_BASE = 'https://narrowpeacock3250.grafana.net'") && ['sv-today', 'sv-health', 'sv-resources', 'sv-model'].every((slug) => page.includes(`slug: '${slug}'`)) && page.includes('target="_blank"') && page.includes('rel="noreferrer"'), 'header links to Grafana dashboards 1-4 in a new tab')
assert((page.match(/<ObsFold\b/g) ?? []).length === 2 && page.indexOf('<StorageCapacityPanel') < page.indexOf('<ObsFold'), 'storage sits above the two retained folds (GA promotion and scheduler governance)')
assert(page.includes('label="當前阻擋（部署閘門）"') && page.includes('deployGateApi.predeploy'), 'predeploy gate card stays on slimmed /obs')
assert(!page.includes('label="就緒階段"') && !page.includes('label="7 日排程成功率"') && !page.includes('label="資料品質（檢查通過率）"'), 'Grafana-covered KPI cards stay removed from slimmed /obs')
assert(page.includes('OBS retains GA promotion approval here; retired Threshold / LinUCB panels were removed.'), 'GA panel notes ownership and removal of retired blocks')
assert(!page.includes('EXECUTION_REALISM_STATES') && !page.includes('CriticalSchedulerErrors'), 'dead OBS blocks stay removed')
// 結構檢查：儲存容量卡不在任何 scheduler／data quality 載入條件裡。
// 從 <AppShell> 到儲存容量 section 的 JSX 大括號必須平衡（深度 0 = 不在任何 {cond ? ... : ...} 或 {cond && ...} 裡），
// section 本身只認 capacity 的載入狀態。
const shellStart = page.indexOf('<AppShell>')
const storageStart = page.indexOf('<section className="min-w-0 rounded-lg border border-border bg-card p-3" aria-label="儲存容量">')
const storageEnd = page.indexOf('</section>', storageStart)
assert(shellStart > 0 && storageStart > shellStart && storageEnd > storageStart, 'storage section is rendered inside the page shell')
const beforeStorage = page.slice(shellStart, storageStart)
const braceDepth = (beforeStorage.match(/\{/g) ?? []).length - (beforeStorage.match(/\}/g) ?? []).length
assert(braceDepth === 0, `storage section must not sit inside a JSX conditional (brace depth ${braceDepth})`)
const storageSlice = page.slice(storageStart, storageEnd)
assert(storageSlice.includes('<StorageCapacityPanel report={capacity.data} loading={capacity.isLoading}')
  && !storageSlice.includes('scheduler.isLoading') && !storageSlice.includes('dataQuality.isLoading'), 'storage only waits for its own capacity query')
console.log('observabilityInformationArchitecture: execution chain + standalone registry OK')
