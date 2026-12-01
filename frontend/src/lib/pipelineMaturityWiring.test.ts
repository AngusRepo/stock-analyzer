import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

const root = path.resolve(process.cwd(), 'src')
const page = fs.readFileSync(path.join(root, 'pages/PipelinePage.tsx'), 'utf8')
const panel = fs.readFileSync(path.join(root, 'components/PipelineMaturityContribution.tsx'), 'utf8')
const api = fs.readFileSync(path.join(root, 'lib/api.ts'), 'utf8')
const contract = fs.readFileSync(path.join(root, 'lib/pipelineMaturityContract.ts'), 'utf8')

test('NAV panel exposes preserved pre-outcome separately and renders optional diagnostics in place (no collapse)', () => {
  assert(panel.includes('NAV 審查進度（非 pre-outcome 成熟度）'))
  assert(panel.includes('原鎖定候選 pre-outcome 持續累積'))
  assert(panel.includes('retainedEvidenceSummary ? <p'))
  assert.match(panel, /title="原鎖定候選 pre-outcome 持續累積"[^]*?metrics=\{retainedPreoutcomeMetrics\}\s*\/>/)
  // 2026-11-26 design review: no <details> collapse; optional diagnostics stay visible with lower visual weight.
  assert.match(panel, /metrics=\{monitoringMetrics\}\s*secondary/)
  assert(!panel.includes('<details'), 'maturity panel must not hide content in collapsible details')
  assert.equal(panel.match(/metrics=\{offlineDiagnosticMetrics\}/g)?.length, 1)
})

test('Pipeline page reads the L4 plan from maturity but no longer renders the maturity sections', () => {
  // 2026-12-01 v3 (Wei-approved mock): the maturity contribution block and the L4 detail panel left the flow page.
  // The maturity component file stays (ml-controller test_nav_candidate_decision still renders it); L4DistributionPanel had no other user and was deleted.
  assert(!page.includes('PipelineMaturityContribution'))
  assert(!page.includes('L4DistributionPanel'))
  assert(!fs.existsSync(path.join(root, 'components/L4DistributionPanel.tsx')))
  // L4 targets still come from today's maturity packet (independent of the recommendation fallback date).
  assert(page.includes('dashboardV4Api.pipelineMaturity(today)'))
  assert(!page.includes('dashboardV4Api.pipelineMaturity(recDate)'))
  assert(page.includes('maturityData?.l4_distribution'))
  assert(!page.includes('RecommendationSummaryColumn'))
  assert(!page.includes('<details'))
  // Each stage spans the full width (metrics | blockers+lineage inside); no narrow 3-column grid with nested columns.
  assert(!panel.includes('lg:grid-cols-[minmax(0,32fr)_minmax(0,32fr)_minmax(0,36fr)]'))
  assert(panel.includes('lg:grid-cols-[minmax(0,1fr)_minmax(260px,320px)]'))
  assert(panel.includes('upstreamStages.map'))
  assert(!panel.includes('L4DistributionPanel'))
  assert(!panel.includes('NavCollectionSummary'))
  assert(!panel.includes('expectedReturnStages.map'), 'single L4 owner replaces legacy duplicate EV cards')
  assert(api.includes('/dashboard/v4/pipeline/maturity'))
})

test('maturity panel exposes independent maturity owners without pretending to be the full runtime chain', () => {
  for (const stage of [
    'threshold_margin_affinity_v2', 'oof_redundancy', 'route_score_v2',
    'l4', 'fusion',
  ]) {
    assert(contract.includes(`'${stage}'`), `missing maturity owner contract: ${stage}`)
  }
  for (const text of ['data.stages', 'stage.title', '正式服務中', '影子學習', '尚未通過的必要條件', '資料來源與版本 lineage']) {
    assert(panel.includes(text), `missing maturity UI contract: ${text}`)
  }
  assert(panel.includes('progress?.complete'))
  assert(panel.includes("stage.status === 'failed_quality'"))
  assert(!contract.includes("'s12'"), 'retired S12 serving must not return as a maturity owner')
  assert(panel.includes('各階段目前是否真的影響正式選股'))
  assert(panel.includes('完整 L3 訊號 → 三頭 L4 → sparse＋OPB'))
  assert(!panel.includes('B 主策略帳務'))
  assert(!panel.includes('尚未正式採用'))
  // The flow page's never-rendered layer trace (incl. the L3.5 conflict audit row) was removed 2026-12-01.
  assert(!page.includes('L1.5 ↔ L3 Conflict Audit'))
})

test('maturity lineage labels cadence, role, availability, and comparable contract explicitly', () => {
  assert(contract.includes("schema_version: 'pipeline-decision-maturity-v2'"))
  for (const field of ['cadence', 'role', 'date_semantic', 'availability', 'reason_code']) {
    assert(contract.includes(field), `missing maturity evidence scope field: ${field}`)
  }
  for (const label of [
    '資料截止日',
    '成熟結果已知截至',
    'OOF 訊號截止日',
    '監控封包業務日（非成熟進度）',
    '目前正式服務中的產物（Production pointer）',
    '${evidenceScopes.offline_candidate.cadence} 離線候選來源（只建立／排隊 candidate）',
    'Rolling cohort 日更診斷（非升級門檻）',
    '首筆可比較證據',
  ]) {
    assert(panel.includes(label), `missing explicit maturity label: ${label}`)
  }
  assert(!panel.includes("return metric.note ? 'Pending' : 'Unavailable'"))
  assert(panel.includes("metric.availability === 'pending'"))
  assert(panel.includes('point.artifact_contract_version === latestHistory?.artifact_contract_version'))
  assert(panel.includes('目前證據不可用或身分受阻'))
  assert(panel.includes('每日鎖定候選正式升級門檻'))
  assert(panel.includes('離線候選生成與入場門檻'))
  assert(panel.includes('Production 物化覆蓋與下一批候選 readiness'))
  assert(panel.includes('Rolling cohort 日更診斷（非升級成熟度）'))
  assert(panel.includes('0–9 日維持 PENDING，不判失敗'))
  assert(panel.includes('鎖定候選 freeze'))
  assert(panel.includes('訓練截止'))
  assert(panel.includes('合格前瞻證據起算'))
  assert(panel.indexOf('每日鎖定候選正式升級門檻') < panel.indexOf('離線候選生成與入場門檻'))
  assert(panel.indexOf('離線候選生成與入場門檻') < panel.indexOf('Rolling cohort 日更診斷（非升級成熟度）'))
  for (const key of ['prospective_gate_decision', 'prospective_evaluable_dates', 'prospective_top_return_lcb90']) {
    assert(panel.includes(key), `missing prospective gate label: ${key}`)
  }
  assert(panel.indexOf("scope: 'frozen_forward'") < panel.indexOf("scope: 'offline_candidate'"))
  assert(panel.includes('診斷與不適用欄位（非必要門檻）'))
  assert(panel.includes('此範圍證據被 lineage 擋住'))
  assert(panel.includes("item.scope === 'promotion_gate'"))
  assert(contract.includes("'promotion_gate' | 'lifecycle' | 'monitoring' | 'diagnostic' | 'production'"))
  for (const field of [
    "data_cutoff_date", "mature_outcome_max_date", "oof_max_date", "frozen_forward_business_date",
  ]) {
    assert(contract.includes(field), "missing four-date lineage field: " + field)
  }
  assert(contract.includes("maturity_projection"))
  assert(panel.includes("最佳情境達 11 日"))
  assert(panel.includes("每一日仍須完整 V5 carrier、T+5 outcome、canonical identity 與 re-audit 全部通過"))
})

test('L4 numbers on the flow page never format missing values as NaN%', () => {
  // 2026-11-28: r33-roster-isotonic-v1 carries only the mean → the old L4 panel showed NaN%.
  // The flow page formats every L4 percentage through one finite guard and shows "—" otherwise.
  assert(page.includes("return n == null ? '—' : `${(n * 100).toFixed(digits)}%`"))
  assert(page.includes('signedPctText(row.target?.expected_return_gross, 2)'))
  assert(!/\(target\.(weight|expected_return_gross)\s*\*\s*100\)/.test(page))
  assert(contract.includes('p_loss?:number'))
})
