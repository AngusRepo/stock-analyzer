import assert from 'node:assert/strict'
import {
  artifactStateLabel, bundleAdoptionLabel, cpcvFoldIcs, ensembleQualificationPresentation, gateLabel, metricStatusLabel, modelPoolHealth, modelMembership,
  pointerReadinessLabel, presentationTime, promotionDecisionLabel, registryStatusLabel, retrainDelta, signed, weeklyIcWindow,
} from './modelPoolPresentation.ts'
import type { ModelChampionPointersResponse } from './api'

const names = ['TabM', 'GNN', 'DLinear', 'PatchTST', 'iTransformer']
const base = Object.fromEntries(names.map(name => [name, { artifact_id: name + ':v1', version: 'v1', checksum: 'sha256:x' }]))
const pointers = {
  ready_count: 5, model_count: 8,
  active8_bundle: { status: 'production', production_effect: true, selected_models: names, base_artifacts: base, blockers: [] },
  models: Object.fromEntries([
    ...names.map(name => [name, { readiness: 'v5_serving', serving_artifact_id: name + ':v1', serving_version: 'v1', serving_checksum: 'sha256:x' }]),
    ...['LightGBM', 'XGBoost', 'ExtraTrees'].map(name => [name, { readiness: 'evidence_only_no_action' }]),
  ]),
} as unknown as ModelChampionPointersResponse
assert.equal(modelPoolHealth(pointers).tone, 'ok')
assert.equal(modelPoolHealth(pointers).selected.length, 5)
assert.equal(modelPoolHealth(pointers).ready, 5)
assert.equal(modelMembership('ExtraTrees', pointers), 'not_selected')
assert.deepEqual(modelPoolHealth(pointers).blockers, [])
assert.equal(modelPoolHealth(undefined).tone, 'neutral')
assert.equal(modelMembership('TabM', undefined), 'unknown')
const wrong = structuredClone(pointers)
wrong.models.TabM.serving_checksum = 'sha256:wrong'
assert.equal(modelPoolHealth(wrong).tone, 'error')
assert.equal(modelPoolHealth(wrong).ready, 4)
assert.ok(!modelPoolHealth(wrong).readyModels.includes('TabM'))
assert.ok(modelPoolHealth(wrong).readyModels.includes('GNN'))
assert.ok(modelPoolHealth(wrong).blockers.some(x => x.startsWith('TabM:')))
const missing = structuredClone(pointers)
delete missing.models.TabM
assert.equal(modelPoolHealth(missing).tone, 'error')
const noBundle = structuredClone(pointers)
noBundle.active8_bundle.production_effect = false
assert.notEqual(modelPoolHealth(noBundle).tone, 'ok')
assert.equal(modelMembership('ExtraTrees', noBundle), 'unknown')
const failed = structuredClone(pointers)
failed.active8_bundle.blockers = ['failed_quality_gate']
assert.equal(modelPoolHealth(failed).tone, 'error')
const duplicate = structuredClone(pointers)
duplicate.active8_bundle.selected_models.push('TabM')
assert.equal(modelPoolHealth(duplicate).tone, 'error')
assert.equal(presentationTime(null), '尚未取得')
assert.equal(presentationTime('bad date'), '日期未知')

const qualifiedRanking = structuredClone(pointers)
qualifiedRanking.active8_bundle.qualifications = {
  schema_version: 'active8-ensemble-qualifications-v1', promotion_scope: 'ranking',
  ranking: { decision: 'PASS', blockers: [] },
  calibration: { decision: 'PASS', scope: 'prediction_interval_coverage', probability_status: 'diagnostic_only', blockers: [] },
  directional: { decision: 'BLOCKED', allowed_signals: [], signals: Object.fromEntries(
    ['BUY', 'STRONG_BUY', 'SELL', 'STRONG_SELL'].map(signal => [signal, {
      decision: 'BLOCKED', blockers: ['signal_unreachable'], reachable: false, rows: 0, dates: 0,
    }])) },
}
assert.equal(modelPoolHealth(qualifiedRanking).tone, 'ok', 'directional block must not downgrade serving fleet health')
assert.equal(modelPoolHealth(qualifiedRanking).ready, 5)
const separate = ensembleQualificationPresentation(qualifiedRanking)
assert.equal(separate.ranking, '排名資格通過')
assert.equal(separate.direction, '方向訊號資格受阻')
assert.ok(separate.detail.includes('預測與排名仍可服務'))
assert.equal(ensembleQualificationPresentation(pointers).direction, '訊號資格待確認')

// Paper admission: the controller serves all observation models, so unselected ones report
// v5_serving. They are still "not selected" (觀測池保留), never "角色待確認".
const allEight = [...names, 'LightGBM', 'XGBoost', 'ExtraTrees']
const paperAdmission = {
  ready_count: 8, model_count: 8,
  active8_bundle: {
    status: 'production', production_effect: true, adoption_basis: 'paper_experiment_unproven',
    selected_models: names.slice(0, 4), model_order: allEight,
    base_artifacts: Object.fromEntries(names.slice(0, 4).map(name => [name, base[name]])),
    serving_artifacts: Object.fromEntries(allEight.map(name => [name, { artifact_id: name + ':v1', version: 'v1', checksum: 'sha256:x' }])),
    blockers: [],
  },
  models: Object.fromEntries(allEight.map(name => [name, { readiness: 'v5_serving', serving_artifact_id: name + ':v1', serving_version: 'v1', serving_checksum: 'sha256:x' }])),
} as unknown as ModelChampionPointersResponse
assert.equal(modelPoolHealth(paperAdmission).ready, 4)
assert.equal(modelPoolHealth(paperAdmission).tone, 'ok')
for (const name of names.slice(0, 4)) assert.equal(modelMembership(name, paperAdmission), 'selected')
const unselected = allEight.filter(name => modelMembership(name, paperAdmission) === 'not_selected')
assert.deepEqual(unselected.sort(), ['ExtraTrees', 'LightGBM', 'XGBoost', 'iTransformer'].sort())
assert.equal(allEight.filter(name => modelMembership(name, paperAdmission) === 'unknown').length, 0)
const invalidPaper = structuredClone(paperAdmission)
invalidPaper.active8_bundle.status = 'validation_failed'
assert.equal(modelMembership('LightGBM', invalidPaper), 'unknown', 'unknown is only for a missing/invalid bundle')
assert.equal(modelMembership('NotInPool', paperAdmission), 'unknown')

// 2026-12-01 mock 版面：英文 enum 一律翻成中文；沒對照到的值保留原字並標「未對照」，不會被翻錯。
assert.deepEqual(pointerReadinessLabel('v5_serving'), { label: '可服務', tone: 'ok' })
assert.equal(pointerReadinessLabel('evidence_only_no_action').tone, 'na')
assert.equal(pointerReadinessLabel('validation_failed').tone, 'fail')
assert.equal(pointerReadinessLabel('serving_contract_blocked').label, '服務受阻')
assert.equal(pointerReadinessLabel(undefined).label, '尚無資料')
assert.equal(pointerReadinessLabel('brand_new_state').label, '未對照：brand_new_state')
assert.equal(registryStatusLabel('experiment_missing').label, '缺實驗')
assert.equal(registryStatusLabel('track_only').label, '只追蹤')
assert.equal(artifactStateLabel('offline_failed').tone, 'fail')
assert.equal(promotionDecisionLabel('approval_required').label, '待 Wei 核准')
assert.equal(metricStatusLabel('candidate_not_better').label, '沒比正式版好')
assert.equal(gateLabel('cpcv_positive_fold_ratio'), '正 IC 折數比例不足')
assert.equal(bundleAdoptionLabel(paperAdmission.active8_bundle), 'Paper 實驗採用（NAV 尚未證實）')
assert.equal(bundleAdoptionLabel(undefined), '尚無有效正式組合')

// 週 IC：取最近 12 週、舊→新，不足補 null；非數字當無資料。
assert.deepEqual(weeklyIcWindow([0.01, -0.02], 4), [null, null, 0.01, -0.02])
assert.deepEqual(weeklyIcWindow(Array.from({ length: 14 }, (_, i) => i), 12)[0], 2)
assert.deepEqual(weeklyIcWindow([Number.NaN, 0.03], 2), [null, 0.03])
assert.equal(weeklyIcWindow(undefined).length, 12)

// CPCV 每折：只讀 fold_metrics 的 oos_ic，沒有就不編折序。
assert.deepEqual(cpcvFoldIcs({ fold_metrics: [{ oos_ic: 0.02 }, { oos_ic: -0.01 }, { fold_id: 'x' }] }), [0.02, -0.01])
assert.deepEqual(cpcvFoldIcs({ folds: 5, positive_fold_ratio: 0.6 }), [])

// retrain vs 正式：同版不算差、缺一邊不編數字。
assert.deepEqual(retrainDelta({ version: 'b', oosIc: 0.09 }, { version: 'a', oosIc: 0.1 }).kind, 'delta')
assert.ok(Math.abs((retrainDelta({ version: 'b', oosIc: 0.09 }, { version: 'a', oosIc: 0.1 }) as { value: number }).value + 0.01) < 1e-12)
assert.equal(retrainDelta({ version: 'a', oosIc: 0.1 }, { version: 'a', oosIc: 0.1 }).kind, 'same')
assert.equal(retrainDelta({ version: null, oosIc: null }, { version: 'a', oosIc: 0.1 }).kind, 'no_retrain')
assert.equal(retrainDelta({ version: 'b', oosIc: 0.1 }, { version: null, oosIc: null }).kind, 'no_serving')
assert.equal(retrainDelta({ version: 'b', oosIc: null }, { version: 'a', oosIc: 0.1 }).kind, 'missing_metric')
assert.equal(signed(0.0123), '+0.012')
assert.equal(signed(-0.0123), '−0.012')
assert.equal(signed(null), '—')
console.log('modelPoolPresentation: OK')
