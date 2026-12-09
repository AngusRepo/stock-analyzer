import { useMemo, useState, type KeyboardEvent, type ReactNode } from 'react'
import { Link } from 'wouter'
import './modelPool.css'
import { ShortHashCopy } from '@/components/ui/ShortHashCopy'
import { ModelCpcvCompareChart } from '@/components/model-pool/ModelCpcvCompareChart'
import { shouldCollapseLiveIc } from '@/lib/modelPoolWorkbenchView'
import {
  artifactStateLabel,
  bundleAdoptionLabel,
  candidateTypeLabel,
  cpcvFoldIcs,
  ensembleQualificationPresentation,
  gateLabel,
  membershipLabel,
  metricStatusLabel,
  modelFamilyLabel,
  modelMembership,
  modelPoolHealth,
  overlayStatusLabel,
  pointerReadinessLabel,
  presentationTime,
  promotionDecisionLabel,
  registryStatusLabel,
  retrainDelta,
  signed,
  weeklyIcWindow,
  type PoolMembership,
  type PoolShape,
} from '@/lib/modelPoolPresentation'
import { formalModelSlots, MODEL_POOL_RETIRED_MODEL_IDS } from '@/lib/modelUpgradeTrack'
import type {
  ModelArtifactPromotionControllerResponse,
  ModelArtifactPromotionQueueResponse,
  ModelArtifactSelectionResponse,
  ModelChampionPointersResponse,
  ModelPoolLineageModel,
  ModelPoolOverview,
  ModelPoolStateOverlay,
  ModelUpgradeResearchStatusRow,
} from '@/lib/api'
import { DataState } from '@/components/ui/data-state'

type ModelEntry = [string, ModelPoolLineageModel]

type ModelPoolNewFlowWorkbenchProps = {
  models: ModelEntry[]
  overview?: ModelPoolOverview
  overviewLoading?: boolean
  stale?: boolean
  selection?: ModelArtifactSelectionResponse
  pointers?: ModelChampionPointersResponse
  promotionQueue?: ModelArtifactPromotionQueueResponse
  /** Summary half is on screen; selection/promotion-queue evidence of the same snapshot is loading. */
  evidencePending?: boolean
  statusRows?: ModelUpgradeResearchStatusRow[]
  /** model-upgrade/status 可能晚十幾秒才到：研究候選自己顯示載入中，不擋整頁。 */
  modelUpgradeStatusReady?: boolean
  modelUpgradeStatusError?: Error | null
  onRetryModelUpgradeStatus?: () => void
  overlays?: Array<[string, ModelPoolStateOverlay]>
  promotionResult?: ModelArtifactPromotionControllerResponse | null
  /** 最近一次送出的是「核准並切換正式」（true）或比較 dry-run（false）。 */
  promotionApproved?: boolean
  /** 最近一次送出失敗的訊息；有值時不顯示舊的結果橫條。 */
  promotionError?: string | null
  promotionPending?: boolean
  onPromote?: (artifactId: string, approved: boolean, confirm: boolean) => void
}

const RETIRED_MODELS = new Set<string>(MODEL_POOL_RETIRED_MODEL_IDS)
const TREE_MODELS = new Set(['LightGBM', 'XGBoost', 'ExtraTrees'])
const SEQUENCE_MODELS = new Set(['DLinear', 'TimeXer', 'PatchTST', 'iTransformer'])
const L2_SIDECAR_MODELS = new Set(['TimesFM'])
const GRAPH_MODELS = new Set(['GNN'])
const TABULAR_NEURAL_MODELS = new Set(['TabM'])
// 連續負週達這個數就在頂部提示（mock：TabM 連 3 週為負）。
const NEGATIVE_WEEKS_ALERT = 3
const HEAT_FULL_SCALE = 0.05

type SelectionModelRow = ModelArtifactSelectionResponse['models'][string]
type SelectedArtifactRow = NonNullable<SelectionModelRow['oof_full_fit_release_candidate']>
type PromotionQueueRow = ModelArtifactPromotionQueueResponse['queue'][number]
type PointerRow = ModelChampionPointersResponse['models'][string]
type Labelled = { label: string; tone: PoolShape }

function modelFamily(name: string, model?: ModelPoolLineageModel): 'Tree' | 'TabM' | 'Sequence' | 'GNN' | 'Sidecar' | 'Other' {
  const family = `${model?.balance_family ?? ''} ${model?.model_type ?? ''}`.toLowerCase()
  if (L2_SIDECAR_MODELS.has(name) || family.includes('sidecar') || family.includes('timesfm_l2')) return 'Sidecar'
  if (TREE_MODELS.has(name) || family.includes('tree') || family.includes('boost')) return 'Tree'
  if (TABULAR_NEURAL_MODELS.has(name) || family.includes('tabm') || family.includes('tabular_neural')) return 'TabM'
  if (GRAPH_MODELS.has(name) || family.includes('graph') || family.includes('gnn')) return 'GNN'
  if (SEQUENCE_MODELS.has(name) || family.includes('sequence') || family.includes('time')) return 'Sequence'
  return 'Other'
}

function selectionCandidate(row?: SelectionModelRow) {
  return row?.oof_full_fit_release_candidate ?? null
}

function selectedPromotionRow(
  modelId: string,
  selectionRow: SelectionModelRow | undefined,
  rows: PromotionQueueRow[],
): PromotionQueueRow | null {
  const selected = selectionCandidate(selectionRow)
  if (!selected) return null
  const modelRows = rows.filter((row) => row.model_name === modelId)
  const artifactId = String(selected.artifact_id ?? '').trim()
  const version = String(selected.version ?? '').trim()
  return modelRows.find((row) => artifactId && row.artifact_id === artifactId)
    ?? modelRows.find((row) => version && row.candidate_version === version)
    ?? null
}

// 正式版只認 V5 bundle pointer 指到的那一版；legacy champion pointer 只是回滾稽核，不進這頁。
function v5ServingArtifact(row: SelectionModelRow | undefined, pointer?: PointerRow) {
  const serving = row?.serving_release_artifact ?? null
  return pointer?.readiness === 'v5_serving'
    && Boolean(pointer.serving_artifact_id)
    && pointer.serving_artifact_id === serving?.artifact_id
    ? serving
    : null
}

function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>
  if (typeof value !== 'string' || !value.trim()) return {}
  try {
    const parsed = JSON.parse(value)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed as Record<string, unknown> : {}
  } catch {
    return {}
  }
}

function asStringList(value: unknown): string[] {
  if (Array.isArray(value)) return value.map((item) => String(item ?? '').trim()).filter(Boolean)
  if (typeof value === 'string' && value.trim()) {
    try {
      const parsed = JSON.parse(value)
      if (Array.isArray(parsed)) return parsed.map((item) => String(item ?? '').trim()).filter(Boolean)
    } catch {
      return [value.trim()]
    }
  }
  return []
}

function firstFiniteNumber(...values: unknown[]): number | null {
  for (const value of values) {
    if (typeof value === 'number' && Number.isFinite(value)) return value
    if (typeof value === 'string' && value.trim()) {
      const parsed = Number(value)
      if (Number.isFinite(parsed)) return parsed
    }
  }
  return null
}

function firstText(...values: unknown[]): string | null {
  for (const value of values) {
    const text = String(value ?? '').trim()
    if (text) return text
  }
  return null
}

function uniqueTokens(items: Array<string | null | undefined>): string[] {
  return [...new Set(items.map((item) => String(item ?? '').trim()).filter(Boolean))]
}

function selectedArtifactEvidence(artifact?: SelectedArtifactRow | null) {
  const offline = asRecord(artifact?.offline_evidence_json)
  const registration = asRecord(offline.registration)
  const gate = asRecord(offline.gate)
  const metrics = asRecord(gate.metrics)
  const registrationIcTracking = asRecord(registration.ic_tracking)
  const lifecycleResult = asRecord(registration.artifact_lifecycle_result)
  const foundationForecastValidation = asRecord(
    registration.foundation_forecast_validation
      ?? lifecycleResult.foundation_forecast_validation
      ?? offline.foundation_forecast_validation,
  )
  const modelCpcv = asRecord(
    registration.oof_promotion_evidence
      ?? registration.model_cpcv
      ?? registrationIcTracking.model_cpcv
      ?? gate.model_cpcv
      ?? offline.model_cpcv
      ?? foundationForecastValidation,
  )
  const icSummary = asRecord(offline.ic_summary)
  return { offline, gate, metrics, modelCpcv, icSummary, foundationForecastValidation, rowFailedGates: asStringList(artifact?.offline_gate_failed_gates) }
}

function artifactOosIc(artifact: SelectedArtifactRow | null | undefined, modelId: string): number | null {
  if (!artifact) return null
  const evidence = selectedArtifactEvidence(artifact)
  return firstFiniteNumber(
    evidence.metrics.oos_ic,
    evidence.icSummary[modelId],
    evidence.modelCpcv.oos_ic_mean,
    evidence.foundationForecastValidation.oos_ic_mean,
  )
}

// 個別模型的 CPCV 只認 V5 契約（schema＋outer purged walk-forward＋至少 5 折）；折數照 artifact 實際值，不寫死。
function baseCpcv(artifact?: SelectedArtifactRow | null) {
  const evidence = selectedArtifactEvidence(artifact)
  const folds = firstFiniteNumber(evidence.modelCpcv.folds, evidence.foundationForecastValidation.folds)
  const contractReady = (
    evidence.modelCpcv.schema_version === 'model-cpcv-evidence-v1'
    && evidence.modelCpcv.method === 'outer_purged_walk_forward_rank_ic'
    && folds != null
    && folds >= 5
  )
  const rawDecision = firstText(
    evidence.metrics.model_cpcv_decision,
    evidence.modelCpcv.decision,
    evidence.foundationForecastValidation.decision,
  ) ?? (typeof evidence.modelCpcv.passed === 'boolean' ? (evidence.modelCpcv.passed ? 'PASS' : 'FAIL') : null)
  const decision = contractReady ? String(rawDecision ?? '').toLowerCase() : ''
  const failedGates = uniqueTokens([
    ...evidence.rowFailedGates,
    ...asStringList(evidence.gate.failed_gates),
    ...asStringList(evidence.modelCpcv.failed_gates),
    ...asStringList(evidence.foundationForecastValidation.failed_gates),
  ])
  const failed = decision.includes('fail')
  const passed = decision.includes('pass')
  return {
    tone: (failed ? 'fail' : passed ? 'ok' : 'warn') as PoolShape,
    label: failed ? '未通過' : passed ? '通過' : '待補證據',
    folds: contractReady ? Math.trunc(folds!) : null,
    foldIcs: contractReady ? cpcvFoldIcs(evidence.modelCpcv) : [],
    positiveRatio: contractReady ? firstFiniteNumber(evidence.modelCpcv.positive_fold_ratio) : null,
    failedGates,
  }
}

function serviceState(id: string, membership: PoolMembership, pointer: PointerRow | undefined, readyModels: string[]): Labelled {
  if (membership === 'selected' && pointer?.readiness === 'v5_serving' && !readyModels.includes(id)) return { label: 'identity 不一致', tone: 'fail' }
  return pointerReadinessLabel(pointer?.readiness)
}

function artifactDate(artifact?: SelectedArtifactRow | null): string | null {
  return firstText(artifact?.source_run_date, artifact?.created_at, artifact?.updated_at)?.slice(0, 10) ?? null
}

function shortDate(value: string | null | undefined): string {
  const match = String(value ?? '').match(/^\d{4}-(\d{2})-(\d{2})/)
  return match ? `${match[1]}/${match[2]}` : '—'
}

type ModelRecord = ReturnType<typeof buildRecord>

function buildRecord({ id, model, selectionRow, pointerRow, promotionRow, membership, readyModels, rankCoef }: {
  id: string
  model?: ModelPoolLineageModel
  selectionRow?: SelectionModelRow
  pointerRow?: PointerRow
  promotionRow: PromotionQueueRow | null
  membership: PoolMembership
  readyModels: string[]
  rankCoef: number | null
}) {
  const latestRetrainArtifact = selectionRow?.latest_oof_full_fit_release_artifact ?? null
  const servingArtifact = v5ServingArtifact(selectionRow, pointerRow)
  const selected = selectionCandidate(selectionRow)
  const compare = promotionRow?.artifact_compare
  const servingOosIc = artifactOosIc(servingArtifact, id)
  const latestRetrainOosIc = artifactOosIc(latestRetrainArtifact, id)
  // 候選只來自 canonical OOF selection／對應的 queue 列；正式版不會被改稱成候選。
  const candidateVersion = firstText(promotionRow?.candidate_version, selected?.version)
  const candidateOosIc = firstFiniteNumber(compare?.candidate_oos_ic, artifactOosIc(selected, id))
  const latestRetrainIsCandidate = Boolean(candidateVersion && latestRetrainArtifact?.version === candidateVersion)
  return {
    id,
    model,
    family: modelFamily(id, model),
    membership,
    service: serviceState(id, membership, pointerRow, readyModels),
    pointerRow,
    servingArtifact,
    latestRetrainArtifact,
    latestRetrainState: artifactStateLabel(latestRetrainArtifact?.state),
    latestRetrainIsCandidate,
    promotionRow,
    servingOosIc,
    latestRetrainOosIc,
    candidateVersion,
    candidateOosIc,
    // 候選 vs 正式的比較以 queue 的 artifact_compare 為準；沒有才用正式 artifact 自己的 OOS IC。
    championOosIc: firstFiniteNumber(compare?.champion_oos_ic, servingOosIc),
    candidateDelta: firstFiniteNumber(compare?.oos_ic_delta),
    compareStatus: metricStatusLabel(compare?.metric_status),
    delta: retrainDelta(
      { version: latestRetrainArtifact?.version, oosIc: latestRetrainOosIc },
      { version: servingArtifact?.version, oosIc: servingOosIc },
    ),
    // Base CPCV evidence comes from the latest immutable OOF retrain artifact (same as before the redesign).
    cpcv: baseCpcv(latestRetrainArtifact),
    weekly: weeklyIcWindow(model?.weekly_ic),
    ic4w: firstFiniteNumber(model?.ic_4w_avg),
    negWeeks: model?.consecutive_negative_weeks ?? null,
    liveIc: firstFiniteNumber(model?.rolling_ic),
    samples: model?.last_ic_sample_count ?? null,
    rankCoef,
  }
}

function blockersFor(record: ModelRecord, healthBlockers: string[]): Labelled[] {
  const items: Labelled[] = []
  for (const blocker of healthBlockers) if (blocker.startsWith(`${record.id}:`)) items.push({ label: blocker.slice(record.id.length + 1).trim(), tone: 'fail' })
  if (record.model?.serving_block_reason) items.push({ label: `服務受阻：${record.model.serving_block_reason}`, tone: 'fail' })
  if ((record.negWeeks ?? 0) >= NEGATIVE_WEEKS_ALERT) items.push({ label: `週 IC 連 ${record.negWeeks} 週為負`, tone: 'warn' })
  if (record.latestRetrainState.tone === 'fail') items.push({ label: `最新 retrain ${record.latestRetrainState.label}`, tone: 'fail' })
  for (const gate of record.cpcv.failedGates) items.push({ label: `CPCV ${gateLabel(gate)}`, tone: 'fail' })
  for (const blocker of record.promotionRow?.blockers ?? []) items.push({ label: `候選受阻：${blocker.label ?? blocker.code}`, tone: 'fail' })
  return items
}

function Shape({ tone }: { tone: PoolShape }) {
  return <i className={`shape ${tone}`} aria-hidden="true" />
}

function Status({ value }: { value: Labelled }) {
  return <span className="st"><Shape tone={value.tone} />{value.label}</span>
}

function roleView(membership: PoolMembership): Labelled {
  if (membership === 'selected') return { label: '正式', tone: 'ok' }
  if (membership === 'not_selected') return { label: '觀測', tone: 'na' }
  return { label: '待確認', tone: 'warn' }
}

function heatColor(value: number | null): string {
  if (value == null) return 'var(--na)'
  const strength = Math.min(1, Math.abs(value) / HEAT_FULL_SCALE)
  return `color-mix(in srgb, ${value >= 0 ? 'var(--ok)' : 'var(--fail)'} ${Math.round(25 + strength * 75)}%, #15161c)`
}

function WeeklyHeat({ values, id }: { values: Array<number | null>; id: string }) {
  return (
    <span className="heat" role="img" aria-label={`${id} 近 ${values.length} 週 IC，舊到新：${values.map((v) => v == null ? '無資料' : signed(v)).join('、')}`}>
      {values.map((value, index) => <i key={index} style={{ background: heatColor(value) }} title={`W-${values.length - index}：${value == null ? '無資料' : signed(value)}`} />)}
    </span>
  )
}

function FoldDots({ cpcv }: { cpcv: ModelRecord['cpcv'] }) {
  if (cpcv.folds == null) return <span className="st"><Shape tone={cpcv.tone} />{cpcv.label}</span>
  if (!cpcv.foldIcs.length) {
    const positive = cpcv.positiveRatio == null ? null : Math.round(cpcv.positiveRatio * cpcv.folds)
    return <span className="st"><Shape tone={cpcv.tone} />{cpcv.label} <span className="dim">{positive == null ? `${cpcv.folds} 折` : `${positive}/${cpcv.folds} 折為正`}</span></span>
  }
  const positive = cpcv.foldIcs.filter((ic) => ic > 0).length
  return (
    <span className="st">
      <span className="fold" aria-hidden="true">{cpcv.foldIcs.map((ic, index) => <i key={index} className={ic > 0 ? 'ok' : 'fail'} />)}</span>
      <span className={cpcv.tone === 'fail' ? 'neg' : 'dim'}>{positive}/{cpcv.foldIcs.length}{cpcv.tone === 'fail' ? ' 未過' : ''}</span>
    </span>
  )
}

function DeltaCell({ record, pending }: { record: ModelRecord; pending: boolean }) {
  if (pending) return <span className="dim">…</span>
  const delta = record.delta
  if (delta.kind === 'same') return <span className="dim">無新 retrain</span>
  if (delta.kind === 'no_retrain') return <span className="dim">無 retrain 紀錄</span>
  if (delta.kind === 'no_serving') return <span className="dim">無正式版可比</span>
  if (delta.kind === 'missing_metric') return <span className="warnc">缺 OOS IC</span>
  const width = Math.min(50, Math.abs(delta.value) / 0.015 * 50)
  return (
    <span className="st">
      <span className="delta" aria-hidden="true"><i style={{ left: `${delta.value >= 0 ? 50 : 50 - width}%`, width: `${width}%`, background: delta.value >= 0 ? 'var(--ok)' : 'var(--fail)' }} /></span>
      <span className={delta.value < 0 ? 'neg' : ''}>{signed(delta.value)}</span>
    </span>
  )
}

function RankCoefficient({ value, max }: { value: number | null; max: number }) {
  if (value == null) return <span className="dim">—</span>
  return <span className="st"><span className="bar" style={{ width: 46 }}><i style={{ width: `${max > 0 ? Math.abs(value) / max * 100 : 0}%` }} /></span>{value.toFixed(2)}</span>
}

function onActivate(handler: () => void) {
  return (event: KeyboardEvent) => {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault()
      handler()
    }
  }
}

function WeeklyIcChart({ values }: { values: Array<number | null> }) {
  const width = 350
  const height = 90
  const plotRight = width - 44
  const slot = (plotRight - 8) / values.length
  const max = Math.max(HEAT_FULL_SCALE, ...values.map((v) => Math.abs(v ?? 0)))
  return (
    <svg viewBox={`0 0 ${width} ${height}`} width="100%" height={height} role="img" aria-label="週 IC 長條，近 12 週，舊到新" style={{ display: 'block', marginTop: 4 }}>
      <line x1="0" x2={plotRight} y1={height / 2} y2={height / 2} stroke="#5b6272" />
      {values.map((value, index) => {
        const x = 8 + index * slot
        if (value == null) return <rect key={index} x={x} y={height / 2 - 1} width={slot - 3} height="2" fill="#2c303c" />
        const barHeight = Math.abs(value) / max * (height / 2 - 6)
        return <rect key={index} x={x} y={value >= 0 ? height / 2 - barHeight : height / 2} width={slot - 3} height={barHeight} fill={value >= 0 ? 'var(--ok)' : 'var(--fail)'} />
      })}
      <text x={width - 2} y="12" fontSize="11" fill="#8992a3" textAnchor="end">+{max.toFixed(2)}</text>
      <text x={width - 2} y={height - 3} fontSize="11" fill="#8992a3" textAnchor="end">−{max.toFixed(2)}</text>
    </svg>
  )
}

function VersionRow({ label, version, value, scale, note }: { label: string; version: string | null; value: number | null; scale: number; note?: ReactNode }) {
  return (
    <div className="ver">
      <span className="k">{label}</span>
      <span className="bar" style={{ width: '100%' }}><i style={{ width: `${value == null || scale <= 0 ? 0 : Math.max(0, value) / scale * 100}%` }} /></span>
      <span style={{ textAlign: 'right' }}>{value == null ? '—' : value.toFixed(3)}</span>
      <span className="id">{version ?? '—'}{note ? <> · {note}</> : null}</span>
    </div>
  )
}

function ModelDetail({ record, healthBlockers, overlays, evidencePending }: {
  record: ModelRecord
  healthBlockers: string[]
  overlays: Array<[string, ModelPoolStateOverlay]>
  evidencePending: boolean
}) {
  const role = roleView(record.membership)
  const blockers = blockersFor(record, healthBlockers)
  const versionScale = Math.max(0.01, ...[record.servingOosIc, record.latestRetrainOosIc, record.candidateOosIc].map((v) => Math.abs(v ?? 0))) * 1.15
  const latestRetrainVersion = record.latestRetrainArtifact?.version ?? null
  const collapseLiveIc = shouldCollapseLiveIc(record.samples, record.weekly)
  return (
    <div className="mp-panel mp-side" aria-live="polite">
      <h2>{record.id}<span>{modelFamilyLabel(record.family)} · {role.label}{record.membership === 'selected' ? '成員' : '池'} · {record.service.label}</span></h2>
      <div className="vgroup">週 IC（近 12 週，舊→新）· 版本 {record.model?.version ?? '—'}</div>
      {collapseLiveIc ? (
        <div className="mp-live-collapsed">
          <span>尚無成熟 Live IC 樣本（樣本 0）— 自動收合空圖</span>
          <span className="chip">樣本 0</span>
        </div>
      ) : (
        <>
          <WeeklyIcChart values={record.weekly} />
          <div className="wk">{record.weekly.map((value, index) => <div key={index}><span>W-{record.weekly.length - index}</span>{signed(value)}</div>)}</div>
        </>
      )}
      <div className="vals">
        <div className={`v ${record.ic4w == null ? '' : record.ic4w < 0 ? 'warn' : 'ok'}`}><div className="k">4 週均</div><div className="n">{signed(record.ic4w)}</div></div>
        <div className={`v ${record.negWeeks == null ? '' : record.negWeeks >= NEGATIVE_WEEKS_ALERT ? 'warn' : 'ok'}`}><div className="k">連續負週</div><div className="n">{record.negWeeks ?? '—'}</div></div>
        <div className={`v ${record.liveIc == null ? '' : record.liveIc < 0 ? 'warn' : 'ok'}`}><div className="k">Live IC</div><div className="n">{signed(record.liveIc)}</div></div>
        <div className="v"><div className="k">IC 樣本</div><div className="n">{record.samples == null ? '—' : record.samples.toLocaleString()}</div></div>
      </div>

      <div className="vgroup">三個版本的 OOS IC（單模 OOF；與組合驗證窗口不同，不能直接比）</div>
      {evidencePending ? <DataState kind="loading" title="版本證據載入中" /> : <>
        <VersionRow label="正式" version={record.servingArtifact?.version ?? null} value={record.servingOosIc} scale={versionScale} note={record.servingArtifact ? null : '沒有 V5 正式版'} />
        <VersionRow
          label="最新 retrain"
          version={latestRetrainVersion}
          value={record.latestRetrainOosIc}
          scale={versionScale}
          note={latestRetrainVersion ? <><Status value={record.latestRetrainState} />{latestRetrainVersion === record.servingArtifact?.version ? ' · 就是正式版' : record.latestRetrainIsCandidate ? ' · 已選為候選' : ' · 只是最新 retrain，未被選為候選'}</> : '沒有 retrain 紀錄'}
        />
        <VersionRow
          label="候選"
          version={record.candidateVersion}
          value={record.candidateOosIc}
          scale={versionScale}
          note={record.candidateVersion
            ? <>{record.compareStatus.label}{record.candidateDelta != null ? ` · Δ ${signed(record.candidateDelta)}` : ''}{record.promotionRow ? ` · ${promotionDecisionLabel(record.promotionRow.promotion_decision).label} · ${candidateTypeLabel(record.promotionRow.candidate_type).label}` : ''}</>
            : '沒有等待比較的候選'}
        />
      </>}

      <div className="vgroup">CPCV（最新 retrain 的 outer purged walk-forward）</div>
      {evidencePending ? <span className="dim">…</span> : record.cpcv.foldIcs.length ? (
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 2 }}>
          {record.cpcv.foldIcs.map((ic, index) => <span key={index} className={`chip ${ic > 0 ? 'ok' : 'fail'}`}><Shape tone={ic > 0 ? 'ok' : 'fail'} />折 {index + 1} {signed(ic)}</span>)}
          <span className="chip"><Shape tone={record.cpcv.tone} />{record.cpcv.label}</span>
        </div>
      ) : <div style={{ marginTop: 2 }}><FoldDots cpcv={record.cpcv} /></div>}
      <div className="dim" style={{ fontSize: '0.75rem', marginTop: 3 }}>selection risk：由 V5 ensemble 的組合驗證（rank IC／spread LCB90）把關，單一模型不重複填 PBO。</div>

      <div className="vgroup">阻擋項</div>
      {evidencePending && !blockers.length ? <span className="dim">…</span> : blockers.length ? (
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 2 }}>
          {blockers.map((item, index) => <span key={index} className={`chip ${item.tone}`}><Shape tone={item.tone} />{item.label}</span>)}
        </div>
      ) : <span className="dim">無</span>}

      <div className="vgroup">狀態疊加（Kalman／Markov）</div>
      <div className="dim">
        只做 regime 輸入，不投票{overlays.length ? ' · ' : ' · 沒有登記的疊加模型'}
        {overlays.map(([name, overlay], index) => {
          const status = overlayStatusLabel(overlay.status)
          return <span key={name}>{index ? '、' : ''}<span className="st" style={{ color: 'var(--mp-fg)' }}><Shape tone={status.tone} />{name} {status.label}</span></span>
        })}
      </div>
    </div>
  )
}

type AlertItem = { key: string; tone: 'fail' | 'warn'; text: ReactNode; model?: string; promotion?: PromotionQueueRow }

export default function ModelPoolNewFlowWorkbench({
  models,
  overview,
  overviewLoading = false,
  stale = false,
  selection,
  pointers,
  promotionQueue,
  evidencePending = false,
  statusRows,
  modelUpgradeStatusReady = false,
  modelUpgradeStatusError = null,
  onRetryModelUpgradeStatus,
  overlays = [],
  promotionResult,
  promotionApproved = false,
  promotionError = null,
  promotionPending = false,
  onPromote,
}: ModelPoolNewFlowWorkbenchProps) {
  const bundle = pointers?.active8_bundle
  const health = modelPoolHealth(pointers)
  const currentOverview = overview?.bundle_artifact_id && overview.bundle_artifact_id === bundle?.artifact_id ? overview : undefined
  const byName = useMemo(() => new Map(models), [models])
  const records = useMemo(() => {
    const slots = formalModelSlots(bundle?.model_order).filter((id) => !RETIRED_MODELS.has(id))
    const coefficients = currentOverview?.rank_coefficients ?? {}
    const rank = (membership: PoolMembership) => membership === 'selected' ? 0 : membership === 'not_selected' ? 1 : 2
    return slots
      .map((id) => {
        const selectionRow = selection?.models?.[id]
        const membership = modelMembership(id, pointers)
        return buildRecord({
          id,
          model: byName.get(id),
          selectionRow,
          pointerRow: pointers?.models?.[id],
          promotionRow: selectedPromotionRow(id, selectionRow, promotionQueue?.queue ?? []),
          membership,
          readyModels: health.readyModels,
          rankCoef: firstFiniteNumber(coefficients[id]),
        })
      })
      .map((record, index) => ({ record, index }))
      .sort((a, b) => rank(a.record.membership) - rank(b.record.membership) || a.index - b.index)
      .map(({ record }) => record)
  }, [bundle?.model_order, byName, currentOverview, health.readyModels, pointers, promotionQueue, selection])
  const maxCoef = Math.max(0, ...records.map((record) => Math.abs(record.rankCoef ?? 0)))

  const alerts = useMemo<AlertItem[]>(() => {
    const items: AlertItem[] = []
    for (const blocker of health.blockers) {
      const model = records.find((record) => blocker.startsWith(`${record.id}:`))?.id
      items.push({ key: `health:${blocker}`, tone: 'fail', text: model ? `${model} ${blocker.slice(model.length + 1).trim()}` : `組合阻擋項：${gateLabel(blocker)}`, model })
    }
    const attempt = bundle?.latest_validation_attempt
    if (attempt?.validation_decision === 'FAIL') {
      const gates = (attempt.validation?.failed_gates ?? []).map(gateLabel).join('、')
      items.push({
        key: 'validation-attempt',
        tone: 'warn',
        text: `最近一次組合驗證未通過（cohort ${attempt.cohort_id ?? '—'}，驗證窗口 ${attempt.validation?.validation_start_date ?? '—'}～${attempt.validation?.validation_end_date ?? '—'}）${gates ? `：${gates}` : ''}；正式組合不變`,
      })
    }
    for (const record of records) {
      if (record.membership === 'selected' && (record.negWeeks ?? 0) >= NEGATIVE_WEEKS_ALERT) {
        items.push({ key: `neg:${record.id}`, tone: 'warn', model: record.id, text: `${record.id} 週 IC 連 ${record.negWeeks} 週為負（4 週均 ${signed(record.ic4w)}），仍是正式成員` })
      }
      const row = record.promotionRow
      if (row?.approval_required && !(row.blockers?.length)) {
        items.push({
          key: `approval:${record.id}`,
          tone: 'fail',
          model: record.id,
          promotion: row,
          text: `${record.id} 候選 ${row.candidate_version ?? row.artifact_id ?? '—'} 待 Wei 核准 · 候選 ${record.candidateOosIc == null ? '—' : record.candidateOosIc.toFixed(3)} vs 正式 ${record.championOosIc == null ? '—' : record.championOosIc.toFixed(3)}（${record.compareStatus.label}）`,
        })
      } else if (row?.blockers?.length) {
        items.push({ key: `blocked:${record.id}`, tone: 'warn', model: record.id, text: `${record.id} 候選受阻：${row.blockers.map((b) => b.label ?? b.code).join('、')}` })
      }
    }
    return items
  }, [bundle?.latest_validation_attempt, health.blockers, records])

  const defaultSelectedModelId = alerts.find((alert) => alert.model)?.model ?? records[0]?.id ?? null
  const [selectedModelIdIntent, setSelectedModelIdIntent] = useState<string | null>(() => new URLSearchParams(window.location.search).get('model'))
  const selectedModelId = records.some((record) => record.id === selectedModelIdIntent) ? selectedModelIdIntent : defaultSelectedModelId
  const selectedRecord = records.find((record) => record.id === selectedModelId) ?? null

  function selectModel(id: string) {
    setSelectedModelIdIntent(id)
    const url = new URL(window.location.href)
    url.searchParams.set('model', id)
    window.history.replaceState({}, '', url)
  }

  function approve(row: PromotionQueueRow) {
    if (!row.artifact_id || !onPromote) return
    if (!window.confirm(`核准 ${row.model_name} 候選 ${row.candidate_version ?? row.artifact_id} 並切換正式 pointer？`)) return
    onPromote(row.artifact_id, true, true)
  }

  // KPI
  const validation = currentOverview?.validation
  const cohort = currentOverview?.cohort
  const qualification = ensembleQualificationPresentation(pointers)
  const retrainDates = records.map((record) => artifactDate(record.latestRetrainArtifact)).filter((d): d is string => Boolean(d)).sort()
  const notBetter = records.filter((record) => record.delta.kind === 'delta' && record.delta.value < 0).length
  const approvals = records.filter((record) => record.promotionRow?.approval_required && !(record.promotionRow.blockers?.length)).length
  const blockedCount = health.blockers.length + records.filter((record) => record.promotionRow?.blockers?.length).length
  const healthTone: PoolShape = stale ? 'warn' : health.tone === 'ok' ? 'ok' : health.tone === 'error' ? 'fail' : 'na'
  const cohortKnown = cohort?.status === 'observed' && cohort.pending_mature_dates != null
  const pendingDates = cohort?.pending_mature_dates ?? 0
  const requiredDates = Number.isInteger(cohort?.required_dates) && (cohort?.required_dates ?? 0) > 0 && (cohort?.required_dates ?? 0) <= 60 ? cohort!.required_dates! : 10
  const pct = (value: number | null | undefined) => value == null ? '—' : `${(value * 100).toFixed(2)}%`
  const ic = (value: number | null | undefined) => value == null ? '—' : value.toFixed(3)
  const researchRows = (statusRows ?? []).filter((row) => !records.some((record) => record.id === row.candidate_id))

  return (
    <div className="mpool space-y-2.5">
      {/* 頂部 4 張分層狀態卡（取代原 8 顆同色灰膠囊，清楚說明可服務與採用依據） */}
      <section className="mp-cards-4" aria-label="模型池狀態">
        <div className={`mp-stat-card tone-${healthTone}`}>
          <div className="mp-stat-lbl">正式組合服務狀態</div>
          <div className="mp-stat-val"><Shape tone={healthTone} /><span>{stale ? '快照待更新' : health.label}</span><small>必要成員 {health.ready}/{health.selected.length || '—'}</small></div>
          <div className="mp-stat-sub">採用依據：<b>{bundleAdoptionLabel(bundle)}</b> · {bundle?.selected_models?.join(' · ') || '—'}</div>
        </div>
        <div className="mp-stat-card tone-info">
          <div className="mp-stat-lbl">組合驗證與資格</div>
          <div className="mp-stat-val">
            <span>組合 rank IC {overviewLoading && !validation ? '…' : ic(validation?.rank_ic_equal_date_market_mean)}</span>
            <small>LCB90 {ic(validation?.rank_ic_equal_date_market_lcb90)}</small>
          </div>
          <div className="mp-stat-sub">
            spread <b>{overviewLoading && !validation ? '…' : pct(validation?.top_bottom_net_return_spread)}</b> (LCB90 {pct(validation?.top_bottom_net_return_spread_lcb90)}) · 資格 {qualification.ranking} · {qualification.calibration} · {qualification.direction}
          </div>
        </div>
        <div className={`mp-stat-card tone-${blockedCount ? 'fail' : approvals ? 'warn' : 'ok'}`}>
          <div className="mp-stat-lbl">待辦決策與重訓</div>
          <div className="mp-stat-val">
            <span className="st"><Shape tone={approvals ? 'warn' : 'ok'} />待核准 {evidencePending ? '…' : approvals}</span>
            <span className="st"><Shape tone={blockedCount ? 'fail' : 'ok'} />阻擋 {evidencePending ? '…' : blockedCount}</span>
          </div>
          <div className="mp-stat-sub">最近 retrain <b>{evidencePending ? '…' : shortDate(retrainDates[retrainDates.length - 1])}</b>{evidencePending ? '' : ` · ${notBetter} 個沒比正式好`}</div>
        </div>
        <div className="mp-stat-card">
          <div className="mp-stat-lbl">目前 Cohort 批次</div>
          <div className="mp-stat-cohort">
            <ShortHashCopy value={bundle?.cohort_id} head={16} tail={6} />
            {bundle?.nav_decision_checksum ? <ShortHashCopy value={bundle.nav_decision_checksum} prefix="NAV 憑證" /> : null}
          </div>
          <div className="mp-stat-sub">
            下個 cohort {cohortKnown
              ? <><span className="prog" aria-hidden="true">{Array.from({ length: requiredDates }, (_, index) => <i key={index} className={index < pendingDates ? 'ok' : ''} />)}</span> <b>{pendingDates}/{requiredDates}</b> 成熟日</>
              : <><b>—</b>{cohort ? ' 沒有可驗證的 lifecycle 紀錄' : ''}</>} · 晉級 <b>{presentationTime(bundle?.promoted_at)}</b>
          </div>
        </div>
      </section>
      <div className="mp-meta">
        <span>組合驗證窗口 <b>{validation?.validation_start_date || '—'}～{validation?.validation_end_date || '—'}</b></span>
        {cohort ? <span>cohort 資料截止 <b>{cohort.as_of || '—'}</b> · 成熟至 <b>{cohort.mature_through || '—'}</b> · 已納入 OOF <b>{cohort.covered_through || '—'}</b></span> : null}
      </div>

      {alerts.length > 0 && (
        <div className="space-y-1" aria-label="要處理的事">
          {alerts.map((alert) => (
            <div key={alert.key} className={`mp-alert ${alert.tone === 'warn' ? 'warn' : ''}`} role={alert.tone === 'fail' ? 'alert' : undefined}>
              <Shape tone={alert.tone} />
              <span style={{ minWidth: 0 }}>{alert.text}</span>
              <span className="act">
                {alert.promotion?.artifact_id && onPromote ? <>
                  <button type="button" className="mp-btn" disabled={promotionPending} onClick={() => onPromote(alert.promotion!.artifact_id!, false, false)}>比較 dry-run</button>
                  <button type="button" className="mp-btn warn" disabled={promotionPending} onClick={() => approve(alert.promotion!)}>核准並切換正式</button>
                </> : null}
                {alert.model ? <button type="button" className="mp-link" onClick={() => selectModel(alert.model!)}>看明細 →</button> : null}
              </span>
            </div>
          ))}
        </div>
      )}
      {promotionPending ? (
        <div className="mp-alert warn" role="status"><Shape tone="na" /><span>{promotionApproved ? '核准並切換正式送出中…' : '比較 dry-run 執行中…'}</span></div>
      ) : promotionError ? (
        <div className="mp-alert" role="alert">
          <Shape tone="fail" />
          <span>{promotionApproved ? '核准並切換正式失敗，正式 pointer 未確認切換' : '比較 dry-run 失敗'}：{promotionError}</span>
        </div>
      ) : promotionResult ? (
        <div className="mp-alert warn" role="status">
          <Shape tone="na" />
          <span>{promotionResult.model_name ?? ''} {promotionApproved ? '核准結果' : '比較 dry-run 結果'}：{promotionDecisionLabel(promotionResult.decision ?? promotionResult.status).label}{promotionResult.candidate_version ? ` · 候選 ${promotionResult.candidate_version}` : ''}{promotionResult.final_compared_to ? ` · 比對正式 ${promotionResult.final_compared_to}` : ''}</span>
        </div>
      ) : null}

      <div className="mp-main">
        <div className="mp-left">
          <div className="mp-panel">
            <div className="mp-ph"><h2>模型</h2><span>每列一個模型；點列看明細{evidencePending ? ' · 版本證據（OOF／CPCV／retrain）載入中' : ''}</span></div>
            {records.length === 0 ? <DataState kind="empty" title="正式名單沒有可對應的模型" hint="頁首服務狀態和名單來源不一致，請重新整理快照" className="p-3" /> : <>
              <table className="mp-rows" aria-label="模型">
                <thead><tr>
                  <th className="l" scope="col">模型</th><th className="l" scope="col">角色</th><th className="l" scope="col">服務</th>
                  <th scope="col">Rank 係數</th><th scope="col">OOF IC</th><th className="l" scope="col">CPCV 折</th>
                  <th className="l" scope="col">週 IC（近 12 週，舊→新）</th><th scope="col">4 週均</th><th scope="col">連負</th><th scope="col">Live IC</th>
                  <th className="l" scope="col">retrain vs 正式</th>
                </tr></thead>
                <tbody>
                  {records.map((record) => (
                    <tr
                      key={record.id}
                      className={`mp-row ${record.id === selectedModelId ? 'sel' : ''}`}
                      tabIndex={0}
                      aria-selected={record.id === selectedModelId}
                      onClick={() => selectModel(record.id)}
                      onKeyDown={onActivate(() => selectModel(record.id))}
                    >
                      <td className="l mdl"><b>{record.id}</b><small>{modelFamilyLabel(record.family)}</small></td>
                      <td className="l"><Status value={roleView(record.membership)} /></td>
                      <td className="l"><Status value={record.service} /></td>
                      <td><RankCoefficient value={record.rankCoef} max={maxCoef} /></td>
                      <td>{evidencePending ? <span className="dim">…</span> : record.latestRetrainOosIc == null ? <span className="dim">—</span> : record.latestRetrainOosIc.toFixed(3)}</td>
                      <td className="l">{evidencePending ? <span className="dim">…</span> : <FoldDots cpcv={record.cpcv} />}</td>
                      <td className="l"><WeeklyHeat values={record.weekly} id={record.id} /></td>
                      <td className={(record.ic4w ?? 0) < 0 ? 'neg' : ''}>{signed(record.ic4w)}</td>
                      <td>{record.negWeeks == null ? <span className="dim">—</span> : record.negWeeks > 0 ? <span className="warnc">{record.negWeeks} 週</span> : <span className="dim">0</span>}</td>
                      <td className={(record.liveIc ?? 0) < 0 ? 'neg' : ''}>{signed(record.liveIc)}</td>
                      <td className="l"><DeltaCell record={record} pending={evidencePending} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
              <div className="mp-cards" aria-label="模型（窄螢幕）">
                {records.map((record) => (
                  <div
                    key={record.id}
                    role="button"
                    tabIndex={0}
                    aria-pressed={record.id === selectedModelId}
                    className={`mp-card ${record.id === selectedModelId ? 'sel' : ''}`}
                    onClick={() => selectModel(record.id)}
                    onKeyDown={onActivate(() => selectModel(record.id))}
                  >
                    <div className="st" style={{ flexWrap: 'wrap', gap: '4px 10px' }}>
                      <b style={{ fontSize: '0.875rem' }}>{record.id}</b><span className="dim">{modelFamilyLabel(record.family)}</span>
                      <Status value={roleView(record.membership)} /><Status value={record.service} />
                    </div>
                    <div style={{ marginTop: 6 }}><WeeklyHeat values={record.weekly} id={record.id} /></div>
                    <dl>
                      <div><dt>Rank 係數</dt><dd><RankCoefficient value={record.rankCoef} max={maxCoef} /></dd></div>
                      <div><dt>OOF IC</dt><dd>{evidencePending ? '…' : record.latestRetrainOosIc == null ? '—' : record.latestRetrainOosIc.toFixed(3)}</dd></div>
                      <div><dt>CPCV 折</dt><dd>{evidencePending ? '…' : <FoldDots cpcv={record.cpcv} />}</dd></div>
                      <div><dt>4 週均／連負</dt><dd>{signed(record.ic4w)} · {record.negWeeks ?? '—'} 週</dd></div>
                      <div><dt>Live IC</dt><dd>{signed(record.liveIc)}</dd></div>
                      <div><dt>retrain vs 正式</dt><dd><DeltaCell record={record} pending={evidencePending} /></dd></div>
                    </dl>
                  </div>
                ))}
              </div>
            </>}
            <div className="legend">
              <span><Shape tone="ok" />正式成員</span>
              <span><Shape tone="na" />觀測池（本輪未入選，保留觀測與下次擬合資格）</span>
              <span><i style={{ display: 'inline-block', width: 10, height: 10, borderRadius: 2, background: heatColor(0.04) }} />週 IC 正（越亮越強）</span>
              <span><i style={{ display: 'inline-block', width: 10, height: 10, borderRadius: 2, background: heatColor(-0.04) }} />週 IC 負</span>
              <span><i style={{ display: 'inline-block', width: 10, height: 10, borderRadius: 2, background: 'var(--na)' }} />無資料</span>
              <span>Rank 係數不是資金權重 · OOF IC／CPCV 取最新 retrain · Live IC 空白不代表模型失效</span>
            </div>
          </div>

          <ModelCpcvCompareChart
            models={records.map((r) => ({ id: r.id, foldIcs: r.cpcv.foldIcs }))}
            selectedModelId={selectedModelId}
            onSelect={selectModel}
            evidencePending={evidencePending}
          />

          <div className="mp-panel">
            <div className="mp-ph">
              <h2>研究候選</h2>
              <span>{modelUpgradeStatusReady ? `${researchRows.length} 個；只列狀態，細節在「流程與策略」的研究驗證分頁` : '只列狀態，細節在「流程與策略」的研究驗證分頁'}</span>
              <Link href="/pipeline" className="mp-link ml-auto">前往研究驗證 ↗</Link>
            </div>
            {modelUpgradeStatusError && !modelUpgradeStatusReady ? (
              <DataState kind="error" title="研究候選讀取失敗" code={modelUpgradeStatusError.message} onRetry={onRetryModelUpgradeStatus} />
            ) : !modelUpgradeStatusReady ? (
              <DataState kind="loading" title="研究候選載入中（這份狀態較慢，不影響上方資料）" />
            ) : researchRows.length ? (
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, padding: '8px 12px' }}>
                {researchRows.map((row) => {
                  const status = registryStatusLabel(row.registry_status)
                  return <span key={row.candidate_id} className={`chip ${status.tone === 'na' ? '' : status.tone}`}><Shape tone={status.tone} />{row.candidate_id} · {status.label}</span>
                })}
              </div>
            ) : <DataState kind="empty" title="沒有研究候選" />}
            <div className="legend">
              <span><b>狀態疊加（Kalman／Markov）</b>：只做 regime 輸入，不參與投票{overlays.length ? ` · 已登記 ${overlays.length} 個` : ' · 目前尚無登記疊加模型'}</span>
            </div>
          </div>
        </div>
        {selectedRecord ? <ModelDetail record={selectedRecord} healthBlockers={health.blockers} overlays={overlays} evidencePending={evidencePending} /> : null}
      </div>
    </div>
  )
}
