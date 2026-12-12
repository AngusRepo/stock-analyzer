import fs from 'node:fs'
import path from 'node:path'
import assert from 'node:assert/strict'

// 2026-12-01 Wei 核准的策略實驗室 mock（audits/uiux-3pages-20261130/mock/src/strategy-lab.html）：
// 兩個可見分頁、KPI 列、警示列、一張策略主表（正式在上、候選在下）＋右側明細。
// 同日 Wei 核准合併（mock flow-strategy.html）：策略實驗室併入 /pipeline「流程與策略」③，
// 策略邏輯搬到 components/strategy/StrategyLab.tsx；分頁、路由斷言改看 PipelinePage／App。
// 健康分流牆、三欄工作區、名詞 chip、路由樣本外診斷卡、Legacy V7 三段、Preview weight 已依 mock 移除；
// 下面守的是同一組性質（分流規則、正式 lineage fail-closed、id:version 對齊、頁面不寫 prod）。

const root = process.cwd()
const appPath = path.join(root, 'src', 'App.tsx')
const routeModulesPath = path.join(root, 'src', 'lib', 'routeModules.ts')
const pagePath = path.join(root, 'src', 'components', 'strategy', 'StrategyLab.tsx')
const pipelinePath = path.join(root, 'src', 'pages', 'PipelinePage.tsx')
const apiPath = path.join(root, 'src', 'lib', 'api.ts')

assert(fs.existsSync(pagePath), 'Strategy Lab should keep a dedicated Learning + Reward Ledger module')
assert(!fs.existsSync(path.join(root, 'src', 'pages', 'StrategyLearningPage.tsx')), 'The standalone strategy page is merged into the flow page')

const app = fs.readFileSync(appPath, 'utf8')
const routeModules = fs.readFileSync(routeModulesPath, 'utf8')
const page = fs.readFileSync(pagePath, 'utf8')
const api = fs.readFileSync(apiPath, 'utf8')
const pipeline = fs.readFileSync(pipelinePath, 'utf8')

// 路由：/strategy-lab 不再有自己的頁面，轉址到 /pipeline（仍只限管理者）；預載也指向流程頁。
assert(!routeModules.includes('StrategyLearningPage') && !routeModules.includes('strategyLab:'), '/strategy-lab no longer has its own route module')
assert(routeModules.includes("if (href === '/pipeline' || href === '/strategy-lab') return routeModules.pipeline"), 'Preloading /strategy-lab loads the merged flow page')
const strategyRoute = app.slice(app.indexOf('<Route path="/strategy-lab">'), app.indexOf('</Route>', app.indexOf('<Route path="/strategy-lab">')))
assert(strategyRoute.includes('<AdminOnly label="Strategy Lab">') && strategyRoute.includes('<Redirect to="/pipeline" replace />'), '/strategy-lab redirects to /pipeline behind AdminOnly')
assert(!app.includes('StrategyLabPage'), 'No separate lazy strategy page remains')
assert(pipeline.includes('<StrategyLabBoard lab={lab} hits={strategyHits} />') && pipeline.includes('const lab = useStrategyLab()'), 'The flow page renders the strategy board from the shared hook')

// 分頁（移到流程頁頁首）：可見的 tab，預設今日；研究驗證工作台整個移到第二個分頁（不是收合）。
assert(pipeline.includes('role="tablist"') && pipeline.includes('role="tab"') && pipeline.includes('aria-selected={tab === key}'), 'Page tabs must be visible, accessible tabs')
assert(pipeline.includes("useState<PageTab>('today')") && pipeline.includes("['today', '今日']") && pipeline.includes("['research', '研究驗證（參數搜尋・前視檢查）']"), 'Today must be the default tab; research validation is the second tab')
const researchPanel = pipeline.slice(pipeline.indexOf('id="flow-panel-research"'), pipeline.indexOf('id="flow-panel-today"'))
assert(researchPanel.includes("hidden={tab !== 'research'}") && researchPanel.includes('<ResearchValidationWorkbench />'), 'The research workbench must live only in the research tab')
assert(pipeline.includes('id="flow-panel-today"') && pipeline.includes("hidden={tab !== 'today'}"), 'Today content is hidden (not unmounted, not collapsed) on the research tab')
assert(pipeline.split('<ResearchValidationWorkbench').length === 2 && page.split('<ResearchValidationWorkbench').length === 1, 'The research workbench must render exactly once')
assert(!page.includes('<details') && !pipeline.includes('<details'), 'No disclosure/collapse may hide strategy content')

// KPI：不寫死策略數。
assert(!page.includes('13 個正式策略'), 'The formal strategy count must come from data, not a hard-coded 13')
assert(page.includes('{activeItems.length}') && page.includes("formalPolicy ? affecting.length : '—'") && page.includes('top3Share') && page.includes('candidateMature') && page.includes('repairItems.length'), 'KPI row must show formal count, pending-buy count and weight, top-3 share, candidates, and repair count from data')
assert(page.includes('item.gate?.allocation_eligible === true && (item.weight ?? 0) > 0'), 'Pending-buy influence requires both the allocation gate and a positive formal weight')

// 主表：正式在上、候選在下，不藏列。
assert(page.includes("row.status !== 'retired'"), 'Retired strategies should stay outside the table')
assert(page.includes('visibleRows.map((row) =>') && page.includes('groups.flatMap((group) => group.rows)'), 'Every non-retired strategy must appear in the table without a hidden filter')
assert(!page.includes('StrategyViewFilter') && !page.includes('queueRows'), 'The old filtered queue must not hide strategy rows')
assert(page.includes("{ key: 'active' as const, label: '正式策略', rows: active }") && page.includes("{ key: 'candidate' as const, label: '候選策略', rows: candidate }"), 'Formal strategies sit above candidates')
assert(page.includes('aria-selected={selected}') && page.includes('focus-visible:ring-2') && page.includes("event.key === 'Enter'"), 'Table rows must expose selection state and keyboard access')
for (const label of ['正式・全額', '正式・降溫', '需修復']) assert(page.includes(`label: '${label}'`), 'Row state label must be translated: ' + label)
assert(page.includes('<StatusText tone={state.tone}'), 'Row state must use shape + colour + text, not colour alone')

// 單一口徑：勝率／Alpha／MDD 只用 rolling_*（gate.evidence 與 rolling 是同一窗，但不再並列兩份）。
assert(page.includes('rolling_hit_rate') && page.includes('rolling_avg_return_pct') && page.includes('rolling_max_drawdown_pct'), 'Hit rate, alpha and MDD must use the rolling window')
assert(!/evidence\.(hit_rate|avg_return_pct|max_drawdown_pct|date_return_lcb90)/.test(page), 'gate.evidence must not be shown as a second caliber next to rolling values')
assert(!page.includes('learning.hit_rate') && !page.includes('learning.avg_return_pct') && !page.includes('learning.max_drawdown_pct'), 'Lifetime metrics must not be mixed into the rolling caliber')
assert(page.includes('learning?.rolling_window?.sessions'), 'The rolling window length must come from the API, not a hard-coded 20')

// 關卡：2026-12-01 Wei 核准只留真的有門檻的三項（決策／樣本／成熟），門檻只取 API，不自訂門檻；
// 勝率／Alpha／MDD 是沒有門檻的診斷指標，數值照舊顯示，但不畫成關卡。
assert(page.includes('const t = gate?.thresholds') && page.includes('診斷指標，沒有門檻'), 'Gates must use API thresholds; threshold-less diagnostics stay labelled as such')
const gateBlock = page.slice(page.indexOf('function gateCells'), page.indexOf('const GATE_TEXT'))
const gateLabels = [...gateBlock.matchAll(/cell\('([^']+)'/g)].map((match) => match[1])
assert.deepEqual(gateLabels, ['決策', '樣本', '成熟'], 'The table shows exactly three gates: decisions, samples, maturity')
assert(gateBlock.includes('t?.min_evaluable_decisions') && gateBlock.includes('t?.min_reward_samples') && gateBlock.includes('t?.min_mature_dates'), 'Each gate reads its threshold from the API')
assert(gateBlock.includes('learning.rolling_evaluable_decisions') && gateBlock.includes('learning.rolling_samples') && gateBlock.includes('learning.rolling_reward_dates'), 'Gates use the same rolling window as the diagnostics')
for (const removed of ["'Alpha LCB'", "'Holm p'", "'相關性'", 'GateDots', '關卡 7 項']) assert(!page.includes(removed), 'Threshold-less gate dot must not return: ' + removed)
for (const header of ['>決策</th>', '>樣本</th>', '>成熟</th>', '>勝率</th>', '>Alpha</th>', '>MDD</th>']) assert(page.includes(header), 'Strategy table column missing: ' + header)

// 2026-12-02 Wei：任何寬度都不得有橫向捲軸；窄於 900px 改卡片列表（CSS 切換，不用 JS 量寬）。
const tableBlock = page.slice(page.indexOf('function StrategyTable('), page.indexOf('function StrategyCards('))
const cardBlock = page.slice(page.indexOf('function StrategyCards('), page.indexOf('function SideSection('))
assert(tableBlock.includes('<div className="hidden overflow-x-auto min-[900px]:block">') && !tableBlock.includes('min-w-['), 'Below 900px the table is not displayed; at 900px+ it has no forced minimum width')
assert(cardBlock.includes('min-[900px]:hidden') && cardBlock.includes('aria-label="策略卡片"') && !cardBlock.includes('<table'), 'Below 900px each strategy renders as a card, not a table')
assert(page.includes('<StrategyTable groups={groups}') && page.includes('<StrategyCards groups={groups}'), 'Both layouts render from the same grouped rows (formal above candidate)')
for (const piece of ['<WeightValue', '<HitValue', 'gateCells(row, gate, bucket)', 'diagnosticValues(row.learning)', 'ROW_STATE[bucket]', 'row.name']) {
  assert(tableBlock.includes(piece) && cardBlock.includes(piece), 'Card and table show the same field: ' + piece)
}
assert(cardBlock.includes('onClick={() => onSelect(key)}') && cardBlock.includes('onKeyDown={selectKeys(key, onSelect)}') && cardBlock.includes('aria-pressed={selected}'), 'Clicking a card selects the strategy like a table row')
assert(cardBlock.includes('group.label') && cardBlock.includes('groups.map((group)'), 'Cards keep the formal/candidate grouping')
assert(!/innerWidth|matchMedia|ResizeObserver/.test(page), 'Layout switch is CSS-only')

// 分流規則（保留原本的健康判定）。
assert(page.includes("String(gate.activation_gate.status) === 'prefilter_failed'") && page.includes("String(gate.activation_gate.status) === 'not_applicable'"), 'Candidate prefilter failure and non-selection owners keep their own buckets')
assert(page.includes("row.learning.reward_state === 'no_matches'") && page.includes("row.learning.reward_state === 'reward_join_missing'"), 'No-match accumulation and true reward-join repair must remain distinct')
assert(!page.includes("reason.includes('missing')"), 'Health routing must not treat every metric name containing missing as a broken pipeline')
const healthBucket = page.slice(page.indexOf('function strategyHealthBucket'), page.indexOf('/** 狀態一律'))
assert(healthBucket.indexOf("strategyLifecycleLane(row) === 'active'") < healthBucket.indexOf("row.learning.reward_state === 'pending_maturity'"), 'Active formal contribution routing must run before generic evidence accumulation')
assert(healthBucket.includes("ownerDecision?.performance_state === 'cooldown'") && healthBucket.includes("return 'performance_cooldown'"), 'Active performance cooldown must come from the persisted formal owner decision')
assert(healthBucket.includes('return gate.missing_evidence.length > 0') && healthBucket.includes("? 'accumulating' : 'evidence_repair'"), 'Readiness deficits must not be mislabeled as performance cooldown')
assert(healthBucket.includes("return 'formal_policy_pending'") && !healthBucket.includes("if (formalWeight == null) return 'evidence_repair'"), 'A missing or zero formal weight after data gates pass must be policy-pending rather than data repair')

// 正式 lineage：production_effect＋封存 lineage 才顯示權重；原因只取正式 owner，不拿預覽代替。
assert(page.includes('const formalPolicy = strategyLanes?.formal.production_effect === true') && page.includes('formal_policy_lineage'), 'Formal weights require production effect and formal lineage')
assert(page.includes('formalPolicy.base_policy_version === formalBasePolicyVersion') && page.includes('formalPolicy.base_policy_as_of_date === formalBasePolicyAsOfDate'), 'Cooldown reasons must come from the exact persisted formal owner policy lineage')
assert(page.includes('formalOwnerDecisions[row.id]') && page.includes('formalCooldownReasonCodes(formalRecommendation, formalQuarantined, ownerDecision)'), 'Cooldown reasons come from the persisted formal owner decision')
assert(page.includes('production_firewall_allocation_gate_blocked_reason_not_archived') && page.includes('formalQuarantinedStrategyIds.includes(selected.row.id)'), 'A quarantined Active without adaptive reasons must disclose the production firewall layer')
assert(page.includes('不拿預覽原因代替') && !page.includes('previewPolicyWeights') && !page.includes('Preview weight'), 'Preview weights are removed and never impersonate formal reasons')
assert(page.includes("'為什麼還不能升級'") && page.includes("'為什麼降溫'") && page.includes("'為什麼是這個權重'"), 'Detail panel must answer why this weight / why cooldown / why not promoted')
assert(page.includes('不是績效降溫，也不代表資料壞掉'), 'Zero formal weight must not be presented as cooldown or data damage')
assert(page.includes('正式 policy 待下一輪封存') && page.includes('正式權重由月度升級流程更新'), 'Formal policy materialization lag must stay visible, attributed to the R33 monthly owner')
assert(!page.includes('下一次盤後鏈完整成功才會換新'), 'The evening chain no longer refreshes formal weights')
assert(page.includes('const policyTitle') && page.includes('知識截止日'), 'Policy id and knowledge cutoff move into a tooltip')

// 警示列：需修復策略＋原因＋誰補跑（頁面沒有寫入按鈕，補跑由 M1-c 執行）。
assert(page.includes('repairItems.map((item) =>') && page.includes("請通知 M1-c 補跑{item.row.learning.reward_state === 'unavailable' ? '決策紀錄' : '報酬帳本'}"), 'Repair alerts must name the strategy, the reason and who reruns the repair')
assert(page.includes('請通知 M1-c 補跑報酬帳本（POST /api/admin/strategy/reward-ledger/refresh）'), 'reward_join_missing names the M1-c rerun route instead of a page button')
assert(page.includes('不歸因為各策略 PIT 缺欄') && page.includes('最新有效決策日'), 'Decision batch invalid/pending states stay distinct from per-strategy PIT gaps')

// NAV 比較顯示鏈已退役（R33 single-B 後 controller 不再產出）：頁面不讀 nav-evidence、不呼叫 controller；
// 候選升級文案照實說「分層評估＋Wei 核准，未開放自動升級」，不再提 NAV。
for (const removed of ['nav-evidence', 'navEvidence', 'StrategyNavEvidence', 'NavEvidenceDialog', 'NAV_STALE_MS', 'navByKey', 'NAV 比較', '候選・NAV 審查', 'policy-state', 'policyState', 'refreshStrategyPolicyState']) {
  assert(!page.includes(removed), 'Retired NAV/policy-state chain must not return: ' + removed)
}
assert(!fs.existsSync(path.join(root, 'src', 'components', 'StrategyNavEvidence.tsx')) && !fs.existsSync(path.join(root, 'src', 'lib', 'strategyNavContract.ts')), 'NAV display component and contract are deleted')
assert(!api.includes('/admin/strategy/nav-evidence') && !api.includes('/admin/strategy/policy-state'), 'API client no longer exposes the retired routes')
assert(page.includes("const CANDIDATE_PROMOTION_NOTE = '升級需分層評估＋Wei 核准；目前未開放自動升級。'") && page.includes("label: '候選・待審核', hint: CANDIDATE_PROMOTION_NOTE"), 'Candidate promotion copy states the real gate: layered evaluation plus Wei approval')

// 趨勢圖：只畫 API 日序列；缺欄位時明說需要後端。
assert(page.includes('learning.rolling_daily_series') && page.includes('需後端提供策略日序列'), 'Trend chart draws only the API series and says when the backend has not provided it')
assert(api.includes('rolling_daily_series?: Array<{ date: string; date_return: number; samples: number; hits: number }>') && api.includes('rolling_window?: { sessions: number; start_date: string | null; end_date: string }'), 'API types expose the rolling series and window')

// 已移除區塊不得回來。
for (const removed of ['原 Shadow A', '原 Shadow B', 'STRATEGY_GLOSSARY', 'Candidate → Active', 'PHASE A', 'Atomic V7 相對替換', 'Legacy V7 門檻', 'StrategyHealthBoard', 'StrategyLineageInspector', 'Stage transition']) {
  assert(!page.includes(removed), 'Removed block must not return: ' + removed)
}
assert(!page.includes('StrategyLifecycleSwimlane') && !page.includes('MetaLearningDecisionDesk') && !page.includes('ModelUpgradeLaunchpad') && !page.includes('Pre-trade Spec + Dry-run'), 'Unrelated experiment controls stay out of the page')

// 資料載入：三個獨立 react-query 各自容錯、retry: 1、timeout 15s、reload 帶 fresh=1，id:version 對齊。
const labState = fs.readFileSync(path.join(root, 'src', 'lib', 'strategyLabState.ts'), 'utf8')
assert(
  page.includes('useQuery(')
  && page.includes('STRATEGY_LEARNING_QUERY_KEY')
  && page.includes('STRATEGY_SPECS_QUERY_KEY')
  && page.includes('STRATEGY_EVIDENCE_PROFILES_QUERY_KEY')
  && page.includes('strategyLabApi.learning(')
  && page.includes('strategyLabApi.specs(')
  && page.includes('strategyLabApi.evidenceProfiles(')
  && page.includes('fresh: true')
  && labState.includes('STRATEGY_LAB_QUERY_RETRY = 1')
  && labState.includes('STRATEGY_LAB_QUERY_TIMEOUT_MS = 15_000')
  && labState.includes('資料是舊的'),
  'Strategy Lab must load all three read models via independent useQuery hooks with retry=1, 15s timeout, fresh=1 reload, and stale banner',
)
assert(page.includes('registryLearningRow'), 'Registry rows stay visible when the reward-ledger endpoint is unavailable')
assert(page.includes('gate.strategy_id') && page.includes('profile.strategy_id') && page.includes('strategy_version'), 'All joins must preserve exact id:version identity')

// API 型別（不因頁面改版而退化）。
const activationGateType = api.slice(api.indexOf('activation_gate:'), api.indexOf('missing_evidence:', api.indexOf('activation_gate:')))
assert(!activationGateType.includes("| 'pending'") && activationGateType.includes("'evidence_pending'") && activationGateType.includes("'prefilter_failed'") && activationGateType.includes("'not_evaluated'"), 'Activation API union must not expose generic pending')
assert(api.includes('owner_strategy_decisions') && api.includes('performance_reason'), 'Formal owner decisions stay typed')

// 2026-12-01 Wei 核准：頁面不放 prod 寫入按鈕（物化決策紀錄／更新報酬帳本／重算待買政策全刪）；
// 補跑由 M1-c 打 worker POST 路由，路由本身保留。
assert(!page.includes('materializeDecisionLog') && !page.includes('refreshStrategyRewardLedger') && !page.includes('dry_run: false'), 'The strategy block must not call production write routes')
assert(!api.includes('materializeDecisionLog:') && !api.includes('refreshStrategyRewardLedger:'), 'Unused write clients are removed from the API module')

console.log('strategyLabNewFlowContract: OK')

// 2026-12-01 Wei：策略實驗室字級跟交易室同比例（根字級 18px），不得用固定 px 小字。
for (const file of ['src/components/strategy/StrategyLab.tsx', 'src/pages/PipelinePage.tsx', 'src/components/pipeline/FunnelBars.tsx', 'src/components/ResearchValidationWorkbench.tsx']) {
  const source = fs.readFileSync(path.join(root, file), 'utf8')
  assert(!/text-\[[\d.]+px\]/.test(source), `${file} font sizes scale with the root (rem), not fixed px`)
}
