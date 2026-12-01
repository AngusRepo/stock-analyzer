import type { ModelChampionPointersResponse } from './api'

export type PoolTone = 'ok' | 'info' | 'warn' | 'error' | 'neutral'
export type PoolMembership = 'selected' | 'not_selected' | 'unknown'

export function modelPoolHealth(pointers?: ModelChampionPointersResponse) {
  const bundle = pointers?.active8_bundle
  const selected = [...new Set(bundle?.selected_models ?? [])]
  const blockers = [...(bundle?.blockers ?? [])]
  let ready = 0
  const readyModels: string[] = []
  if (!bundle) return { selected, ready, readyModels, blockers, tone: 'neutral' as PoolTone, label: '未知' }
  for (const name of selected) {
    const expected = bundle.base_artifacts?.[name]
    const actual = pointers?.models?.[name]
    const matches = actual?.readiness === 'v5_serving'
      && Boolean(expected?.artifact_id && expected.version && expected.checksum)
      && actual.serving_artifact_id === expected?.artifact_id
      && actual.serving_version === expected?.version
      && actual.serving_checksum === expected?.checksum
    if (matches) {
      ready += 1
      readyModels.push(name)
    }
    else blockers.push(`${name}: bundle 成員尚未就緒或 identity 不一致`)
  }
  if (selected.length !== (bundle.selected_models ?? []).length) blockers.push('bundle 成員重複')
  if (Object.keys(bundle.base_artifacts ?? {}).some(name => !selected.includes(name))) blockers.push('bundle identity 成員不一致')
  const active = bundle.production_effect === true && bundle.status === 'production' && selected.length > 0
  const tone: PoolTone = active && ready === selected.length && blockers.length === 0 ? 'ok'
    : blockers.length || bundle.status.startsWith('invalid') || bundle.status === 'validation_failed' ? 'error' : 'neutral'
  return { selected, ready, readyModels, blockers: [...new Set(blockers)], tone, label: tone === 'ok' ? '可服務' : tone === 'error' ? '受阻' : '尚未就緒' }
}

// Membership comes from the bundle itself, not from per-model readiness. Under a Paper admission
// grant (adoption_basis 'paper_experiment_unproven') the controller serves every observation
// model (serving_artifacts), so unselected models report readiness v5_serving; inferring the role
// from readiness labelled them "角色待確認" while the header counted 0 unselected.
export function modelMembership(name: string, pointers?: ModelChampionPointersResponse): PoolMembership {
  const bundle = pointers?.active8_bundle
  if (bundle?.selected_models?.includes(name)) return 'selected'
  const validBundle = bundle?.production_effect === true && bundle.status === 'production' && (bundle.selected_models?.length ?? 0) > 0
  if (!validBundle) return 'unknown'
  const inPool = (bundle.model_order ?? []).includes(name)
    || Object.prototype.hasOwnProperty.call(bundle.serving_artifacts ?? {}, name)
    || pointers?.models?.[name]?.readiness === 'evidence_only_no_action'
  return inPool ? 'not_selected' : 'unknown'
}

export function membershipLabel(role: PoolMembership): string {
  return role === 'selected' ? '本輪入選' : role === 'not_selected' ? '本輪未入選' : '角色待確認'
}

export function presentationTime(value?: string | number | null): string {
  if (value == null) return '尚未取得'
  const normalized = typeof value === 'string' && /^\d{4}-\d{2}-\d{2} /.test(value) ? value.replace(' ', 'T') + 'Z' : value
  const date = new Date(normalized)
  return Number.isNaN(date.getTime()) ? '日期未知' : new Intl.DateTimeFormat('zh-TW', {
    timeZone: 'Asia/Taipei', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false,
  }).format(date)
}


export function ensembleQualificationPresentation(pointers?: ModelChampionPointersResponse) {
  const q = pointers?.active8_bundle?.qualifications
  const signals = Object.values(q?.directional.signals ?? {})
  const unreachable = signals.length > 0 && signals.every(signal => signal.reachable === false)
  return {
    ranking: q?.ranking.decision === 'PASS' ? '排名資格通過' : q ? '排名資格未通過' : '排名資格待確認',
    calibration: q?.calibration.decision === 'PASS' ? '區間 coverage 通過' : '區間校準證據不足或待確認',
    direction: !q ? '訊號資格待確認' : q.directional.allowed_signals.length
      ? `已具備訊號資格：${q.directional.allowed_signals.join('、')}` : '方向訊號資格受阻',
    detail: unreachable ? '目前模型輸出無法跨過訊號門檻；預測與排名仍可服務。'
      : q?.directional.decision === 'BLOCKED' ? '方向訊號證據不足；不影響排名資格晉級。'
      : '交易訊號資格與 ensemble 排名晉級分開判定。',
  }
}

// ── 模型池畫面用的中文對照（2026-12-01 mock 版面）。API 的英文 enum 一律在這裡翻，元件不直接顯示原字。
// 沒列到的值照原字顯示並標「未對照」，讓新 enum 一眼看得出來，不會被翻成錯的意思。

export type PoolShape = 'ok' | 'warn' | 'fail' | 'na'
type Labelled = { label: string; tone: PoolShape }

function lookup(table: Record<string, Labelled>, value: string | null | undefined, empty: Labelled): Labelled {
  const key = String(value ?? '').trim()
  if (!key) return empty
  return table[key] ?? { label: `未對照：${key}`, tone: 'warn' }
}

const POINTER_READINESS: Record<string, Labelled> = {
  v5_serving: { label: '可服務', tone: 'ok' },
  serving_contract_blocked: { label: '服務受阻', tone: 'fail' },
  validation_failed: { label: '組合驗證未過', tone: 'fail' },
  evidence_only_no_action: { label: '只觀測', tone: 'na' },
  missing: { label: '缺 pointer', tone: 'fail' },
  artifact_mismatch: { label: 'artifact 不一致', tone: 'fail' },
}
export const pointerReadinessLabel = (value?: string | null) => lookup(POINTER_READINESS, value, { label: '尚無資料', tone: 'na' })

const ARTIFACT_STATE: Record<string, Labelled> = {
  registered: { label: '已登錄', tone: 'na' },
  offline_passed: { label: '離線檢查通過', tone: 'ok' },
  offline_strong_pass: { label: '離線檢查強通過', tone: 'ok' },
  offline_passed_weak: { label: '離線檢查勉強通過', tone: 'warn' },
  offline_failed: { label: '離線檢查未通過', tone: 'fail' },
  registration_failed: { label: '登錄失敗', tone: 'fail' },
  live_gate_passed: { label: '上線檢查通過', tone: 'ok' },
  production: { label: '正式', tone: 'ok' },
  approved: { label: '已核准', tone: 'ok' },
  approval_required: { label: '待核准', tone: 'warn' },
  rejected: { label: '已退回', tone: 'fail' },
  archived: { label: '已封存', tone: 'na' },
  failed: { label: '失敗', tone: 'fail' },
  shadowing: { label: '影子觀察中', tone: 'na' },
  superseded: { label: '已被新版取代', tone: 'na' },
}
export const artifactStateLabel = (value?: string | null) => lookup(ARTIFACT_STATE, value, { label: '尚無資料', tone: 'na' })

const CANDIDATE_TYPE: Record<string, Labelled> = {
  oof_full_fit_release: { label: 'OOF 全量重訓版', tone: 'na' },
  manual_hotfix: { label: '手動修補版', tone: 'na' },
  model_family_shadow: { label: '影子模型', tone: 'na' },
  research_benchmark: { label: '研究基準', tone: 'na' },
  timesfm_l175_l2_feature_release: { label: 'TimesFM L2 特徵版', tone: 'na' },
  unknown: { label: '類型未知', tone: 'na' },
}
export const candidateTypeLabel = (value?: string | null) => lookup(CANDIDATE_TYPE, value, { label: '類型未知', tone: 'na' })

const REGISTRY_STATUS: Record<string, Labelled> = {
  track_only: { label: '只追蹤', tone: 'na' },
  experiment_missing: { label: '缺實驗', tone: 'warn' },
  evaluation_pending: { label: '評估中', tone: 'ok' },
  needs_attention: { label: '需處理', tone: 'warn' },
  ready_for_review: { label: '待審查', tone: 'ok' },
  approved_for_patch: { label: '已核准上線準備', tone: 'ok' },
  rejected: { label: '已退回', tone: 'fail' },
}
export const registryStatusLabel = (value?: string | null) => lookup(REGISTRY_STATUS, value, { label: '尚無資料', tone: 'na' })

const PROMOTION_DECISION: Record<string, Labelled> = {
  auto_promote_candidate: { label: '自動晉級候選', tone: 'ok' },
  approval_required: { label: '待 Wei 核准', tone: 'warn' },
  eligible_pending_approval: { label: '符合條件，待核准', tone: 'warn' },
  needs_multi_evidence_gate: { label: '待多重證據檢查', tone: 'warn' },
  not_evaluated: { label: '尚未評估', tone: 'na' },
  blocked: { label: '受阻', tone: 'fail' },
  blocked_live_evidence_required: { label: '受阻：缺 live 證據', tone: 'fail' },
  blocked_missing_champion_pointer: { label: '受阻：缺正式 pointer', tone: 'fail' },
  blocked_multi_evidence_gate: { label: '受阻：多重證據未過', tone: 'fail' },
  direct_alpha_blocked: { label: '受阻：direct alpha', tone: 'fail' },
  multi_evidence_gate_blocked: { label: '受阻：多重證據未過', tone: 'fail' },
}
export const promotionDecisionLabel = (value?: string | null) => lookup(PROMOTION_DECISION, value, { label: '尚無決定', tone: 'na' })

const METRIC_STATUS: Record<string, Labelled> = {
  candidate_beats_champion: { label: '優於正式版', tone: 'ok' },
  candidate_not_better: { label: '沒比正式版好', tone: 'fail' },
  candidate_is_current_champion: { label: '候選就是正式版', tone: 'na' },
  candidate_version_already_current_champion: { label: '候選就是正式版', tone: 'na' },
  candidate_missing: { label: '缺候選', tone: 'na' },
  candidate_sample_window_too_short: { label: '候選樣本期太短', tone: 'warn' },
  missing_candidate_metric: { label: '缺候選 OOS IC', tone: 'warn' },
  missing_champion_artifact: { label: '缺正式 artifact', tone: 'warn' },
  missing_champion_metric: { label: '缺正式 OOS IC', tone: 'warn' },
  missing_champion_pointer: { label: '缺正式 pointer', tone: 'warn' },
}
export const metricStatusLabel = (value?: string | null) => lookup(METRIC_STATUS, value, { label: '尚未比較', tone: 'na' })

const CPCV_GATE: Record<string, string> = {
  cpcv_fold_count: '折數不足',
  cpcv_test_rows: '測試樣本不足',
  cpcv_oos_ic: 'OOS IC 低於門檻',
  cpcv_positive_fold_ratio: '正 IC 折數比例不足',
  cpcv_ic_instability: '折間 IC 不穩',
  cpcv_coverage: '覆蓋率不足',
  oof_fold_artifact_contract: '折 artifact 契約缺漏',
}
export function gateLabel(code: string): string {
  return CPCV_GATE[code] ?? `未對照：${code}`
}

const OVERLAY_STATUS: Record<string, Labelled> = {
  active: { label: '正常', tone: 'ok' },
  ok: { label: '正常', tone: 'ok' },
  degraded: { label: '降級', tone: 'warn' },
  failed: { label: '失敗', tone: 'fail' },
  retired: { label: '已退役', tone: 'na' },
}
// 疊加模型沒有 status 時，舊頁也當 active 顯示。
export const overlayStatusLabel = (value?: string | null) => lookup(OVERLAY_STATUS, value, { label: '正常', tone: 'ok' })

export function bundleAdoptionLabel(bundle?: { status?: string; production_effect?: boolean; adoption_basis?: string; nav_decision_checksum?: string }): string {
  const serving = bundle?.status === 'production' && bundle.production_effect === true
  if (!serving) return '尚無有效正式組合'
  if (bundle.adoption_basis === 'committed_paired_nav' && bundle.nav_decision_checksum) return '原始配對 NAV 已核對'
  if (bundle.adoption_basis === 'paper_experiment_unproven') return 'Paper 實驗採用（NAV 尚未證實）'
  return '既有正式組合（非 NAV 採用）'
}

export function modelFamilyLabel(family: string): string {
  return ({ Tree: '樹模型', TabM: '表格神經網路', Sequence: '序列模型', GNN: '圖神經網路', Sidecar: 'L2 輔助特徵', Other: '其他' } as Record<string, string>)[family] ?? family
}

/** 週 IC 熱度格：最近 n 週，舊→新；不足的週補 null（畫成無資料格）。 */
export function weeklyIcWindow(values: readonly number[] | null | undefined, weeks = 12): Array<number | null> {
  const finite = (Array.isArray(values) ? values : []).map((value) => (typeof value === 'number' && Number.isFinite(value) ? value : null)).slice(-weeks)
  return [...Array<null>(Math.max(0, weeks - finite.length)).fill(null), ...finite]
}

/** CPCV 每折：oos_ic > 0 算正（與 controller positive_fold_ratio 同口徑）。沒有 fold_metrics 就回空陣列，不用比例編出折序。 */
export function cpcvFoldIcs(evidence: Record<string, unknown>): number[] {
  const rows = Array.isArray(evidence.fold_metrics) ? evidence.fold_metrics : []
  return rows
    .map((row) => (row && typeof row === 'object' ? Number((row as Record<string, unknown>).oos_ic) : Number.NaN))
    .filter((value) => Number.isFinite(value))
}

/** retrain 和正式版的 OOS IC 差；同一版或缺一邊時不算。 */
export function retrainDelta(latest: { version?: string | null; oosIc: number | null }, serving: { version?: string | null; oosIc: number | null }):
  { kind: 'delta'; value: number } | { kind: 'same' } | { kind: 'no_serving' } | { kind: 'no_retrain' } | { kind: 'missing_metric' } {
  if (!latest.version) return { kind: 'no_retrain' }
  if (!serving.version) return { kind: 'no_serving' }
  if (latest.version === serving.version) return { kind: 'same' }
  if (latest.oosIc == null || serving.oosIc == null) return { kind: 'missing_metric' }
  return { kind: 'delta', value: latest.oosIc - serving.oosIc }
}

export function signed(value: number | null | undefined, digits = 3): string {
  if (value == null || !Number.isFinite(value)) return '—'
  return `${value > 0 ? '+' : value < 0 ? '−' : ''}${Math.abs(value).toFixed(digits)}`
}
