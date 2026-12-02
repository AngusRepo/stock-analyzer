import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const pagePath = path.join(root, 'src', 'pages', 'ModelPoolPage.tsx')
const trackPath = path.join(root, 'src', 'lib', 'modelUpgradeTrack.ts')
const workbenchPath = path.join(root, 'src', 'components', 'model-pool', 'ModelPoolNewFlowWorkbench.tsx')

assert(fs.existsSync(workbenchPath), 'ModelPoolNewFlowWorkbench should exist')

const page = fs.readFileSync(pagePath, 'utf8')
const track = fs.readFileSync(trackPath, 'utf8')
const workbench = fs.readFileSync(workbenchPath, 'utf8')
const css = fs.readFileSync(path.join(root, 'src', 'components', 'model-pool', 'modelPool.css'), 'utf8')
const presentation = fs.readFileSync(path.join(root, 'src', 'lib', 'modelPoolPresentation.ts'), 'utf8')
const api = fs.readFileSync(path.join(root, 'src', 'lib', 'api.ts'), 'utf8')

assert(page.includes('ModelPoolNewFlowWorkbench'), 'ModelPool page should render the active model cockpit')
assert(!page.includes('<PromotionQueuePanelV2'), 'ModelPool page should not render one comparison card per promotion-queue artifact')
assert(!workbench.includes('<PromotionReadinessPanel'), 'Candidate-vs-champion comparison should not be duplicated above the Evidence table')
assert(!workbench.includes('5-fold purged OOF'), 'BASE CPCV header must not hard-code a fold count; each cell shows the artifact\'s real folds')
// 2026-12-01 Wei 核准的 mock 版面：一個模型一列的主表取代 Fleet／Evidence matrix／Evidence table（同一批模型列了 4 次）。
assert((workbench.match(/<table /g) ?? []).length === 1 && workbench.includes('aria-label="模型"'), 'ModelPool should keep one dense model table')
for (const retired of ['Fleet status', 'Evidence matrix', 'Evidence table', 'Meta boundary', 'Candidate housekeeping', 'Parameter search and allocator/meta proposals']) {
  assert(!workbench.includes(retired) && !page.includes(retired), `Retired Model Pool block must stay removed: ${retired}`)
}
assert(workbench.includes('單模 OOF；與組合驗證窗口不同，不能直接比') && workbench.includes('組合 rank IC') && workbench.includes('組合驗證窗口'), 'Model Pool must distinguish full-window individual OOF IC from later-window ensemble validation')
assert(workbench.includes('retrain vs 正式') && workbench.includes('三個版本的 OOS IC'), 'Model table should separate the V5 serving version from latest retrain evidence')
assert(presentation.includes("validation_failed: { label: '組合驗證未過', tone: 'fail' }") && workbench.includes('pointerReadinessLabel(pointer?.readiness)'), 'Failed immutable V5 bundle validation must render as an error, not generic missing evidence')
assert(!workbench.includes('d1_pointer_version') && !workbench.includes('pointers?.pointers') && workbench.includes('legacy champion pointer 只是回滾稽核'), 'Legacy champion pointers stay audit-only and never render as the serving version')
assert(workbench.includes('row?.oof_full_fit_release_candidate ?? null'), 'Selection must use only the canonical immutable OOF release')
assert(workbench.includes('最新 retrain ${record.latestRetrainState.label}') && workbench.includes("record.latestRetrainState.tone === 'fail'"), 'Rejected latest retrains should remain visible as diagnosis outside production fleet health')
assert(workbench.includes('function v5ServingArtifact') && workbench.includes("pointer?.readiness === 'v5_serving'"), 'Production evidence must require the exact V5 bundle pointer')
assert(!workbench.includes('row?.serving_release_artifact ?? selectionCandidate(row)'), 'Legacy serving pointers must not fall back into V5 production evidence')
assert(workbench.includes('cpcv: baseCpcv(latestRetrainArtifact)'), 'Base CPCV evidence must come from the latest immutable OOF retrain artifact')
assert(workbench.includes('registration.oof_promotion_evidence') && workbench.includes("'model-cpcv-evidence-v1'") && workbench.includes("'outer_purged_walk_forward_rank_ic'"), 'Model Pool must read exact V5 base CPCV from the canonical OOF promotion evidence path')
assert(!workbench.includes('...notBetter.map((row) => String(row.artifact_id'), 'Candidate-not-better history must not be reinserted into the actionable archive queue')
assert(workbench.includes("'待補證據'"), 'Base CPCV missing evidence must be explicit instead of cryptic N/R')
assert(workbench.includes('selection risk：由 V5 ensemble') && !workbench.includes("label: 'PBO/CPCV'"), 'Per-model cells must not misreport missing PBO; selection risk belongs to V5 bundle validation')
// 任何寬度不橫捲：窄螢幕改卡片（mp-cards），不設固定寬表格、不 truncate。
assert(
  !workbench.includes('min-w-[') && !workbench.includes('overflow-x-auto') && !workbench.includes('truncate') &&
    workbench.includes('className="mp-cards"') && css.includes('.mpool table.mp-rows { display: none; }'),
  'Model table must switch to cards on narrow screens instead of a fixed-width table that needs horizontal scrolling',
)
assert(workbench.includes("version={record.servingArtifact?.version ?? null}") && workbench.includes('version={record.candidateVersion}') && workbench.includes("{version ?? '—'}"), 'Version rows should render complete serving and candidate identifiers')
assert(!workbench.includes('compactVersion') && !workbench.includes('compactText'), 'Artifact identifiers must not be truncated')
assert(workbench.includes('function selectedPromotionRow'), 'ModelPool should reconcile the queue against the selected best artifact')
assert(workbench.includes('row.artifact_id === artifactId') && workbench.includes('row.candidate_version === version'), 'Selected queue evidence should match artifact identity or version')
assert(workbench.includes('promotionRow: selectedPromotionRow(id, selectionRow, promotionQueue?.queue ?? [])') && !workbench.includes('promotionRows'), 'Each model record should receive at most one selected promotion comparison')
assert(workbench.includes('label="正式"') && workbench.includes('label="最新 retrain"') && workbench.includes('label="候選"'), 'Detail should identify V5 serving, latest retrain, and selected candidate separately')
assert(workbench.includes('{ version: latestRetrainArtifact?.version, oosIc: latestRetrainOosIc }') && workbench.includes('candidateDelta: firstFiniteNumber(compare?.oos_ic_delta)'), 'Model table should expose selected and latest-retrain OOS IC deltas against production')
assert(workbench.includes('candidate_oos_ic') && workbench.includes('champion_oos_ic') && workbench.includes('oos_ic_delta'), 'Comparison should use the canonical OOS IC evidence fields')
assert(workbench.includes("'沒有等待比較的候選'"), 'No-candidate rows should say so instead of manufacturing comparisons')
assert(workbench.includes('const candidateVersion = firstText(promotionRow?.candidate_version, selected?.version)'), 'Serving champion must never be relabeled as a challenger when selection is empty')
assert(workbench.includes('latestRetrainArtifact') && workbench.includes('只是最新 retrain，未被選為候選'), 'Rejected latest retrains must remain visible as diagnosis without entering promotion')
// 小字但可讀：最小 11px（mock 的 10px 字一律提到 11px）。
assert(!/text-\[(?:9|10)px\]/.test(workbench + page) && !/font-size:\s*(?:9|10)px/.test(css) && !/fontSize="(?:9|10)"/.test(workbench), 'Model Pool text must stay at 11px or larger')
// 2026-12-01：根字級 18px（原 17px），字級改用 rem 跟交易室同一個比例；px 字級會比其他頁小一號。
assert(!/text-\[[\d.]+px\]/.test(workbench + page) && !/font-size:\s*[\d.]+px/.test(css), 'Model Pool font sizes scale with the root (rem), not fixed px')
// inline style 的數字（React 當 px）與 'Npx' 字串也算；SVG 圖表座標字（fontSize="12" 屬性）不在此限。
assert(!/fontSize:\s*(?:[\d.]+\b|['"][\d.]+px['"])/.test(workbench + page), 'Model Pool inline fontSize uses rem strings, not numbers or px')
{
  const rems = [...(workbench + page + css).matchAll(/(?:text-\[|font-size:\s*|fontSize:\s*['"])([\d.]+)rem/g)].map((m) => Number(m[1]))
  assert(rems.length > 0 && rems.every((value) => value >= 0.75), `Model Pool text must stay at 0.75rem or larger: ${rems.filter((v) => v < 0.75)}`)
}
assert(!workbench.includes('monthly_release_candidate') && !workbench.includes('weekly_drift_candidate'), 'Legacy monthly/weekly fallback fields must stay absent from the canonical OOF-only UI')
assert(workbench.includes("url.searchParams.set('model', id)"), 'Model selection should remain URL-keyed')

// 2026-11-26: the Worker keeps the last verified controller observation and serves it in two
// halves tied by snapshot id (summary first, evidence by id), replacing the single 5 MB wait.
assert(page.includes('modelPoolApi.workbenchSummary(false)') && page.includes('modelPoolApi.workbenchEvidence(snapshotId!)'), 'ModelPool should paint the summary half first and read evidence of the same snapshot')
assert(page.includes("queryKey: ['model-pool', 'workbench', 'evidence', snapshotId]"), 'Evidence must be keyed by the summary snapshot id')
assert(page.includes('evidenceQuery.data?.snapshot?.id === snapshotId'), 'Evidence from another snapshot must never be combined with the summary')
assert(page.includes('model_pool_snapshot_expired'), 'An expired evidence snapshot should re-read the summary')
assert(page.includes('evidencePending={evidencePending}'), 'Workbench should mark evidence cells as loading instead of rendering missing evidence')
assert(!page.includes('refetchInterval: 60_000'), 'Independent query intervals should not stagger the UI')
assert(!page.includes('window.setInterval'), 'ModelPool should not poll while the page remains mounted')
assert((page.match(/refetchOnMount: 'always'/g) ?? []).length === 2 && page.includes('MODEL_POOL_SUMMARY_KEY') && page.includes("queryKey: ['strategy-lab', 'model-upgrade-status']"), 'Summary and upgrade status refresh once whenever ModelPool mounts')
assert(page.includes('modelPoolApi.workbenchSummary(true)') && page.includes('modelUpgradeStatus.refetch()'), 'Manual refresh must request a new controller observation and refetch upgrade status')
// 12/1：model-upgrade/status 冷 KV 18 秒，不能和 summary 綁在同一個 Promise.all；研究候選自己顯示載入中。
assert(!page.includes('Promise.all') && page.includes('await replaceSummary(() => modelPoolApi.workbenchSummary(true))'), 'Summary refresh must not wait for the slow model-upgrade status')
assert(workbench.includes('研究候選載入中') && workbench.includes('研究候選讀取失敗'), 'Research candidates show their own loading and error state')
assert(page.includes('summary?.snapshot?.stale') && page.includes('revalidatedSnapshot.current === snapshotId'), 'A stale cached snapshot is revalidated once per snapshot, not polled')
assert(page.includes('modelPoolApi.workbenchRevalidate(snapshotId)') && api.includes('&revalidate=${encodeURIComponent(staleSnapshotId)}'), 'The background refresh of a stale snapshot is a revalidate request, distinct from an explicit fresh observation')
assert(page.includes("const inlineEvidence = summary && ('selection' in summary || 'promotion_queue' in summary)") && page.includes('enabled: Boolean(snapshotId) && !inlineEvidence'), 'A degraded or pre-split Worker answer carries its evidence inline and must render it')
assert(page.includes('if (generation === refreshGeneration.current) queryClient.setQueryData(MODEL_POOL_SUMMARY_KEY, next)'), 'An older refresh answering later must not replace the newer summary')
assert(page.includes('const refreshing = refreshesInFlight > 0'), 'Refreshing tracks every request in flight, not the first one to finish')
assert(page.includes('summary?.snapshot?.degraded'), 'A degraded observation shows a small marker')
// Site rule: no folded sections; content is shown directly.
assert(!page.includes('<details') && !workbench.includes('<details'), 'Model Pool must not hide content behind <details>')
assert(page.includes('onClick={refreshModelPoolSnapshot}') && page.includes('> 重新整理'), 'ModelPool should retain explicit manual snapshot refresh')
assert(page.includes('onSuccess: async () =>') && page.includes('await refreshModelPoolSnapshot()'), 'Promotion success should refresh the complete model-pool snapshot')
assert(page.includes('!isRetiredModelName(name)'), 'Retired models should stay outside the main evidence table')
assert(!page.includes('Auto promote pointer') && !workbench.includes('onPromote(alert.promotion!.artifact_id!, false, true)'), 'Automatic promotion should not expose a manual auto-promote button')
// 核准按鈕只出現在「待 Wei 核准」的提示列，且要先確認。
assert(workbench.includes('row?.approval_required && !(row.blockers?.length)') && workbench.includes('window.confirm(') && workbench.includes('onPromote(row.artifact_id, true, true)'), 'Promotion approval appears only on approval-required rows and asks for confirmation')
// 英文 enum 一律經 modelPoolPresentation 對照成中文。
for (const fn of ['pointerReadinessLabel', 'registryStatusLabel', 'artifactStateLabel', 'candidateTypeLabel', 'promotionDecisionLabel', 'metricStatusLabel']) {
  assert(presentation.includes(`export const ${fn}`) && workbench.includes(fn), `${fn} must translate API enums for display`)
}
assert(!workbench.includes('{record.pointerRow?.readiness}') && !workbench.includes('{row.registry_status}') && !workbench.includes('{row.candidate_type}'), 'Raw API enums must not render as text')

for (const id of ['TabM', 'GNN', 'iTransformer']) {
  assert(track.includes(`id: '${id}'`), `${id} should remain a production L3 slot`)
  assert(workbench.includes(id), `${id} should remain visible in the model cockpit`)
}
assert(track.includes("id: 'TimesFM'") && track.includes("stage: 'l2_feature_sidecar_member'"), 'TimesFM should remain an L2 feature sidecar')
assert(track.includes('MODEL_POOL_RETIRED_MODEL_IDS'), 'Retired model taxonomy should remain explicit')

for (const token of ['\ueec4', '\uef3e', '\uea57']) {
  assert(!page.includes(token), `ModelPoolPage should not contain mojibake token ${token}`)
  assert(!workbench.includes(token), `ModelPoolNewFlowWorkbench should not contain mojibake token ${token}`)
}

console.log('modelPoolNewFlowContract: OK')
