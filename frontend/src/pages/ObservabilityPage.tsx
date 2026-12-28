import type { ReactNode } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import {
  Database,
  ExternalLink,
  Loader2,
} from 'lucide-react'
import AppShell from '@/components/AppShell'
import { MAPPED_JOB_IDS, schedulerRefreshInterval } from '@/components/observability/ExecutionChainPanel'
import ObsFold, { toneSegments, type FoldSegment } from '@/components/observability/ObsFold'
import StandaloneJobRegistry, { isRetiredRegistryJob } from '@/components/observability/StandaloneJobRegistry'
import { Button } from '@/components/ui/button'
import {
  WorkstationPageTitle,
  WorkstationPanel,
  WorkstationStatusPill,
  type WorkstationTone,
} from '@/components/workstation/WorkstationChrome'
import { TW_COLORS } from '@/lib/colorTokens'
import { StatusIcon } from '@/components/ui/status'
import { humanStatus, humanizeId } from '@/lib/humanLabels'
import { formatNumber } from '@/lib/format'
import { formatTwDateTimeShort } from '@/lib/twTime'
import {
  ApprovalReviewPanel,
  type ApprovalReviewGate,
  type ApprovalReviewImpact,
  type ApprovalReviewMetric,
} from '@/components/workstation/ApprovalReviewPanel'
import {
  deployGateApi,
  observabilityApi,
  schedulerApi,
  storageApi,
  systemApi,
  type DeployGateReport,
  type ObservabilityEvent,
  type ObservabilitySeverity,
  type StorageCapacitySnapshot,
} from '@/lib/api'

function severityTone(severity?: ObservabilitySeverity | null): WorkstationTone {
  if (severity === 'error') return 'error'
  if (severity === 'warn') return 'warn'
  if (severity === 'ok') return 'ok'
  return 'info'
}

function toneColor(tone: WorkstationTone) {
  if (tone === 'ok') return TW_COLORS.ok
  if (tone === 'warn') return TW_COLORS.warn
  if (tone === 'error') return TW_COLORS.fail
  if (tone === 'info') return '#38bdf8'
  return '#94a3b8'
}

/** 狀態碼 → 中文短名；原始碼放 title。 */
const OBS_STATUS_LABELS: Record<string, string> = {
  high_recent_loss_rate_force_explore: '近期虧損率高，強制探索',
}

// 後端識別名（snake_case）顯示時把底線換成空白，畫面不露原碼、長名稱可換行。
function plainCode(value: unknown): string {
  return String(value ?? '').replace(/_/g, ' ')
}

// GA 晉級所需 evidence 的中文名稱（後端 required_evidence 代碼）。
const GA_EVIDENCE_LABELS: Record<string, string> = {
  policy_candidate: '候選策略',
  primary_gate: '主要門檻',
  stable_history: '穩定歷史',
  pbo_mc_cost_governance: 'PBO／蒙地卡羅／成本治理',
}

const L3_BLOCKER_LABELS: Record<string, string> = {
  primary_gate: '主要門檻',
  min_trade_count: '交易筆數不足',
  min_sharpe: 'Sharpe 不足',
  max_drawdown: '最大回撤超標',
  pbo: '過度擬合機率（PBO）超標',
  promotion_packet: '升級封包未就緒',
  model_pool: '模型池未就緒',
}

// GA L3 阻擋原因：primary_gate / min_trade_count → 主要門檻／交易筆數不足。
function l3BlockerLabel(raw: string): string {
  return raw.split('/').map((part) => part.trim()).filter(Boolean)
    .map((part) => L3_BLOCKER_LABELS[part] ?? (looksInternalCode(part) ? part.replace(/_/g, ' ') : part)).join('／')
}

function looksInternalCode(text: string): boolean {
  return /^[a-z0-9]+(?:_[a-z0-9]+)+$/i.test(text)
}

function StatusCode({ raw, fallback = 'N/A' }: { raw?: string | null; fallback?: string }) {
  if (!raw) return <>{fallback}</>
  const key = String(raw).trim()
  const mapped = OBS_STATUS_LABELS[key.toLowerCase()]
  return <span>{mapped ?? humanStatus(key, key.replace(/_/g, ' ').toLowerCase())}</span>
}

function errorMessage(error: unknown) {
  if (!error) return null
  if (error instanceof Error && error.message) return error.message
  return String(error)
}

// 筆數的顯示值：number 或純數字字串取四捨五入到整數；其餘（空白、boolean、陣列、"1,234" 這類已格式化字串）不轉數字。
function countValue(value: unknown): number | null {
  if (typeof value === 'number') return Number.isFinite(value) ? Math.round(value) : null
  if (typeof value === 'string' && /^\s*-?\d+(\.\d+)?\s*$/.test(value)) return Math.round(Number(value))
  return null
}

// 筆數／樣本數：千分位；非數字字串原樣顯示；空值、boolean、陣列顯示 fallback，不造數字。
function fmtCount(value: unknown, fallback = '-'): string {
  const n = countValue(value)
  if (n != null) return formatNumber(n, 0, fallback)
  if (typeof value === 'string' && value.trim()) return value.trim()
  return fallback
}

// 後端 ISO 時間 → 台北 MM-DD HH:mm。tw=true 才代表真的換算成台北時間；只有日期或解析不了就原樣（不吞資料）。
function twStampParts(value: unknown, fallback = '-'): { text: string; tw: boolean } {
  const raw = String(value ?? '').trim()
  if (!raw) return { text: fallback, tw: false }
  if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) return { text: raw, tw: false }
  const text = formatTwDateTimeShort(raw, '')
  return text ? { text, tw: true } : { text: raw, tw: false }
}

function twStamp(value: unknown, fallback = '-'): string {
  return twStampParts(value, fallback).text
}

// 只有成功換算時才標「（台北）」。
function twStampZoned(value: unknown, fallback = '-'): string {
  const { text, tw } = twStampParts(value, fallback)
  return tw ? `${text}（台北）` : text
}

// 11/28 Wei：OBS 不再整頁等最慢的 API；各區塊只等自己的資料來源。
function SectionLoading({ sources }: { sources: string }) {
  return (
    <div className="flex items-center gap-2 border-t border-border p-4 text-xs text-slate-400">
      <Loader2 className="h-4 w-4 animate-spin text-sky-300" /> Loading OBS evidence · {sources}
    </div>
  )
}

function formatStorageBytes(bytes: number | null | undefined): string {
  const value = Number(bytes)
  if (!Number.isFinite(value)) return 'N/A'
  if (Math.abs(value) >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(2)} GB`
  if (Math.abs(value) >= 1_000_000) return `${(value / 1_000_000).toFixed(1)} MB`
  return `${Math.round(value).toLocaleString()} B`
}

// D1 各資料庫用量已由 Grafana ③ 資源與成本「D1 各資料庫用量」呈現；此處保留尚無 Grafana 對應面板的 R2／GCS 容量。
function StorageCapacityPanel({
  report,
  loading,
  error,
}: {
  report?: StorageCapacitySnapshot
  loading: boolean
  error?: string | null
}) {
  const r2 = report?.r2
  const gcs = report?.gcs

  return (
    <div className="min-w-0">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <div className="flex items-center gap-2 text-sky-200">
            <Database className="h-4 w-4" />
            <p className="text-sm font-semibold">R2 / GCS Storage Capacity</p>
          </div>
          <h3 className="mt-2 font-['Space_Grotesk'] text-xl font-semibold text-[#f8efe0]">物件儲存容量</h3>
          <p className="mt-1 text-xs leading-5 text-[#9badbf]">
            R2／GCS 顯示可稽核 manifest 容量；D1 各資料庫用量請見 Grafana ③ 資源與成本（D1 各資料庫用量）。
          </p>
        </div>
        <div className="flex gap-2">
          <WorkstationStatusPill tone={r2?.count ? 'ok' : 'warn'}>R2 {r2?.count ?? 0}</WorkstationStatusPill>
          <WorkstationStatusPill tone={gcs?.count ? 'ok' : 'warn'}>GCS {gcs?.count ?? 0}</WorkstationStatusPill>
        </div>
      </div>
      {loading && <p className="mt-4 sv-num text-xs normal-case text-sky-200">Loading current storage snapshot...</p>}
      {error && <p className="mt-4 flex items-center gap-1 text-xs text-fail"><StatusIcon tone="fail" />Capacity API：{error}</p>}
      {!loading && !error && (
        <div className="mt-4 grid gap-2 sm:grid-cols-2">
          <div className="border-l-2 border-violet-400/40 p-2 text-violet-100">
            <div className="flex items-center justify-between gap-2">
              <p className="sv-num text-xs normal-case">R2 · {r2?.binding_name ?? 'ARTIFACTS'}</p>
              <span className="sv-num text-xs normal-case">容量百分比 N/A</span>
            </div>
            <p className="mt-2 sv-num text-xs normal-case text-violet-200">{formatStorageBytes(r2?.tracked_bytes)} · {fmtCount(r2?.tracked_object_count ?? 0)} objects</p>
            <p className="mt-1 text-xs leading-4 text-slate-400">R2 bucket 無固定容量上限；不偽造百分比，改顯示 manifest 可稽核用量。</p>
          </div>
          <div className="border-l-2 border-sky-400/40 p-2 text-sky-100">
            <div className="flex items-center justify-between gap-2">
              <p className="sv-num text-xs normal-case">GCS · {gcs?.binding_name ?? 'GCS_BUCKET_NAME'}</p>
              <span className="sv-num text-xs normal-case">容量百分比 N/A</span>
            </div>
            <p className="mt-2 sv-num text-xs normal-case text-sky-200">{formatStorageBytes(gcs?.tracked_bytes)} · {fmtCount(gcs?.tracked_object_count ?? 0)} objects</p>
            <p className="mt-1 text-xs leading-4 text-slate-400">GCS 顯示 snapshot component manifest 去重後的可稽核用量。</p>
          </div>
        </div>
      )}
      <p className="mt-3 sv-num text-xs normal-case text-[#70809b]">snapshot {twStampZoned(report?.generated_at, 'pending')}</p>
    </div>
  )
}

function fmtNumber(value: unknown, digits = 4) {
  const n = Number(value)
  return Number.isFinite(n) ? n.toFixed(digits) : '-'
}

function asRecord(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' ? value as Record<string, unknown> : {}
}

function scoreDelta(historyTail: unknown) {
  if (!Array.isArray(historyTail) || historyTail.length < 2) return '-'
  const prev = Number(asRecord(historyTail[historyTail.length - 2]).best_score)
  const last = Number(asRecord(historyTail[historyTail.length - 1]).best_score)
  if (!Number.isFinite(prev) || !Number.isFinite(last)) return '-'
  const delta = last - prev
  return `${delta >= 0 ? '+' : ''}${delta.toFixed(4)}`
}

function summarizeLearnedPolicy(policy: Record<string, unknown>) {
  const allocation = asRecord(asRecord(policy.allocation).weights)
  const bull = asRecord(allocation.bull)
  const risk = asRecord(policy.riskOverlay)
  const scoring = asRecord(policy.scoring)
  const parts = [
    bull.trend_following != null ? `多頭時趨勢追蹤權重 ${fmtNumber(bull.trend_following, 2)}` : null,
    bull.breakout_volatility_expansion != null ? `突破量能擴張權重 ${fmtNumber(bull.breakout_volatility_expansion, 2)}` : null,
    risk.highVolThreshold != null ? `高波動門檻 ${fmtNumber(risk.highVolThreshold, 3)}` : null,
    scoring.buyThreshold != null ? `買進分數門檻 ${fmtNumber(scoring.buyThreshold, 2)}` : null,
  ].filter(Boolean)
  return parts.length ? parts.join('、') : '候選未提供參數'
}

function stringList(primary: unknown, fallback: unknown): string[] {
  if (Array.isArray(primary)) return primary.map(String)
  if (Array.isArray(fallback)) return fallback.map(String)
  return []
}

// 折疊帶徽章與 GA Promotion 面板共用同一份判讀，兩處的燈號不會分岔。
function readGaPromotionMeta(events: ObservabilityEvent[]) {
  const adaptive = events.find((event) => event.domain === 'adaptive_meta' && event.source === 'adaptive_params')
  const ga = events.find((event) => event.domain === 'adaptive_meta' && event.source === 'ga_optimizer')
  const evidence = asRecord(adaptive?.evidence)
  const gaEvidence = asRecord(ga?.evidence)
  const promotion = asRecord(gaEvidence.promotion)
  const missingEvidence = stringList(promotion.missingEvidence, promotion.missing_evidence)
  const pendingApprovalRaw = String(promotion.pendingApprovalLevel ?? promotion.pending_approval_level ?? '').toUpperCase()
  const pendingApprovalLevel = (pendingApprovalRaw === 'L3' || pendingApprovalRaw === 'L4' ? pendingApprovalRaw : '') as '' | 'L3' | 'L4'
  const canRequestNextLevel = promotion.canRequestNextLevel === true || promotion.can_request_next_level === true
  const approvalRequiredForNextLevel =
    promotion.approvalRequiredForNextLevel === true || promotion.approval_required_for_next_level === true
  const gate = asRecord(gaEvidence.gate)
  const failedGates = stringList(gaEvidence.failed_gates, gate.failed_gates)
  const gaReviewStatusTone: WorkstationTone = pendingApprovalLevel
    ? 'warn'
    : missingEvidence.length || failedGates.length
      ? 'error'
      : canRequestNextLevel || approvalRequiredForNextLevel
        ? 'warn'
        : severityTone(ga?.severity)
  return {
    ga, evidence, gaEvidence, promotion,
    missingEvidence, pendingApprovalLevel, canRequestNextLevel, approvalRequiredForNextLevel,
    failedGates, gaReviewStatusTone,
  }
}

function GaPromotionPanel({
  events,
  onGaReview,
  gaReviewPending = false,
  gaReviewError,
}: {
  events: ObservabilityEvent[]
  onGaReview?: (action: 'request' | 'approve' | 'reject', level: 'L3' | 'L4') => void
  gaReviewPending?: boolean
  gaReviewError?: string | null
}) {
  const {
    ga, evidence, gaEvidence, promotion,
    missingEvidence, pendingApprovalLevel, canRequestNextLevel, approvalRequiredForNextLevel,
    failedGates, gaReviewStatusTone,
  } = readGaPromotionMeta(events)
  const bestMetrics = asRecord(gaEvidence.best_metrics)
  const learnedPolicy = asRecord(gaEvidence.learned_alpha_framework)
  const historyTail = gaEvidence.history_tail
  const gaLearningUpdatedAt = twStamp(gaEvidence.learning_updated_at ?? ga?.ts)
  const gaRunPopulation = gaEvidence.run_population_size ?? gaEvidence.population_size
  const gaRunGenerations = gaEvidence.run_generations ?? gaEvidence.generations
  const requiredEvidence = stringList(promotion.requiredEvidence, promotion.required_evidence)
  const nextLevel = (String(promotion.nextLevel ?? promotion.next_level ?? 'L3').toUpperCase() === 'L4' ? 'L4' : 'L3') as 'L3' | 'L4'
  const gaNextAction = plainCode(promotion.nextAction ?? ga?.next_action ?? '')
  const rawL3Blockers = missingEvidence.length
    ? missingEvidence
    : canRequestNextLevel && approvalRequiredForNextLevel
      ? ['Wei approval']
      : pendingApprovalLevel
        ? [`pending ${pendingApprovalLevel}`]
        : ['keep collecting GA history']
  const gaRuntime = asRecord(evidence.ga_optimizer_runtime)
  const gaEffectPolicy = asRecord(gaRuntime.effect_policy)
  const historyRows = Array.isArray(historyTail) ? historyTail.map(asRecord) : []
  const previousHistory = historyRows.length >= 2 ? historyRows[historyRows.length - 2] : null
  const latestHistory = historyRows.length >= 1 ? historyRows[historyRows.length - 1] : null
  const validation = asRecord(gaEvidence.validation)
  const gaInfrastructureBlocked = validation.status === 'infra_blocked'
  const l3Blockers = gaInfrastructureBlocked ? [String(validation.reason ?? '驗證資料未就緒')] : rawL3Blockers.flatMap((item) => (
    item === 'primary_gate' && failedGates.length
      ? failedGates.map((gateName) => 'primary_gate / ' + gateName)
      : [item]
  ))
  const gaMetrics: ApprovalReviewMetric[] = [
    {
      label: 'Best score',
      candidate: fmtNumber(gaEvidence.best_score, 4),
      champion: previousHistory ? fmtNumber(previousHistory.best_score, 4) : 'previous N/A',
      delta: scoreDelta(historyTail),
      detail: 'GA fitness；必須搭配 PBO/MDD/Sharpe，不可單看分數。',
      tone: Number(latestHistory?.best_score ?? gaEvidence.best_score) >= Number(previousHistory?.best_score ?? -Infinity) ? 'ok' : 'warn',
    },
    {
      label: 'Sharpe',
      value: fmtNumber(bestMetrics.sharpe, 2),
      detail: '候選策略風險調整後報酬；低於門檻不能只靠 score delta 通過。',
      tone: Number(bestMetrics.sharpe) >= 0.5 ? 'ok' : 'warn',
    },
    {
      label: 'PBO',
      value: fmtNumber(bestMetrics.pbo, 3),
      detail: '過擬合風險；越低越好，>= 0.5 應擋 promotion。',
      tone: Number(bestMetrics.pbo) < 0.5 ? 'ok' : 'error',
    },
    {
      label: 'MDD95',
      value: fmtNumber(bestMetrics.mdd_95th, 3),
      detail: 'Monte Carlo 95th percentile drawdown；用來避免只挑漂亮回測。',
      tone: Number(bestMetrics.mdd_95th) <= 0.2 ? 'ok' : 'warn',
    },
    {
      label: 'Training cadence',
      value: `${fmtCount(gaRunPopulation)} pop / ${fmtCount(gaRunGenerations)} gen`,
      detail: `history ${fmtCount(gaEvidence.history_count ?? (historyRows.length || null))}; last ${gaLearningUpdatedAt}`,
      tone: historyRows.length >= 2 ? 'ok' : 'warn',
    },
  ]
  const gaGates: ApprovalReviewGate[] = [
    ...(requiredEvidence.length ? requiredEvidence : ['policy_candidate', 'primary_gate', 'stable_history', 'pbo_mc_cost_governance'])
      .filter((item) => !(item === 'primary_gate' && failedGates.length))
      .map((item) => ({
      label: GA_EVIDENCE_LABELS[item] ?? item.replace(/_/g, ' '),
      status: missingEvidence.includes(item) ? 'missing' as const : 'pass' as const,
      detail: missingEvidence.includes(item) ? '缺 evidence，不能升 L3/L4。' : 'promotion packet 已具備此 evidence。',
    })),
    ...(gaInfrastructureBlocked ? [{
      label: '驗證資料未就緒', status: 'missing' as const,
      detail: String(validation.reason ?? '缺少有效回測證據；尚未測得本輪績效。'),
    }] : failedGates.map((item) => ({
      label: '主要門檻 / ' + item.replace(/_/g, ' '),
      status: 'fail' as const,
      detail: '已完成驗證但未通過此門檻；保留原本晉級標準。',
    }))),
    {
      label: 'Wei approval boundary',
      status: pendingApprovalLevel || approvalRequiredForNextLevel ? 'warn' : 'pass',
      detail: pendingApprovalLevel
        ? `等待 ${pendingApprovalLevel} approval；通過前不改 production config。`
        : '目前沒有待批准層級。',
    },
  ]
  const gaImpacts: ApprovalReviewImpact[] = [
    {
      label: 'Runtime owner',
      value: plainCode(gaRuntime.runtime_role ?? 'learning/review only'),
      detail: 'GA 不進模型池；由 adaptive meta context 消費。',
      tone: gaRuntime.runtime_role ? 'info' : 'neutral',
    },
    {
      label: 'Production write',
      value: gaEvidence.mutates_trading_config === false ? 'trading:config blocked' : 'unknown',
      detail: '批准也應走 gated resolver，不直接 raw mutate trading config。',
      tone: gaEvidence.mutates_trading_config === false ? 'ok' : 'error',
    },
    {
      label: 'Exposure cap',
      value: gaEffectPolicy.max_bandit_max_mult != null ? `bandit max ${fmtNumber(gaEffectPolicy.max_bandit_max_mult, 2)}x` : 'not active',
      detail: plainCode(gaEffectPolicy.scope ?? 'L3 approved 才能套 capped meta-policy effect。'),
      tone: gaEffectPolicy.enabled === true ? 'warn' : 'neutral',
    },
  ]
  const gaCandidateSummary = (
    <>
      <div>候選：{plainCode(gaEvidence.best_candidate_id ?? '最佳 GA 政策')}</div>
      <div>學到的參數：{summarizeLearnedPolicy(learnedPolicy)}</div>
      <div>已申請：{pendingApprovalLevel || (canRequestNextLevel ? `${nextLevel} 可申請核准` : '無')}</div>
    </>
  )
  const gaCurrentSummary = (
    <>
      <div>level: {String(promotion.level ?? 'L0')} / status: {plainCode(promotion.status ?? ga?.status ?? '-')}</div>
      <div>runtime: {plainCode(gaRuntime.runtime_role ?? 'no approved runtime effect')}</div>
      <div>last candidate generated: {gaLearningUpdatedAt}</div>
    </>
  )
  const gaActions = (
    <>
      {canRequestNextLevel && !pendingApprovalLevel && (
        <Button
          size="sm"
          variant="outline"
          disabled={!onGaReview || gaReviewPending}
          className="h-8 rounded-full border-sky-400/30 px-3 text-xs text-sky-200 hover:bg-sky-400/10"
          onClick={() => onGaReview?.('request', nextLevel)}
        >
          {gaReviewPending ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : null}
          Request {nextLevel} review
        </Button>
      )}
      {pendingApprovalLevel && (
        <>
          <Button
            size="sm"
            variant="outline"
            disabled={!onGaReview || gaReviewPending}
            className="h-8 rounded-full border-ok/30 px-3 text-xs text-ok hover:bg-ok/10"
            onClick={() => onGaReview?.('approve', pendingApprovalLevel)}
          >
            {gaReviewPending ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : null}
            Approve {pendingApprovalLevel}
          </Button>
          <Button
            size="sm"
            variant="outline"
            disabled={!onGaReview || gaReviewPending}
            className="h-8 rounded-full border-fail/30 px-3 text-xs text-fail hover:bg-fail/10"
            onClick={() => onGaReview?.('reject', pendingApprovalLevel)}
          >
            Reject {pendingApprovalLevel}
          </Button>
        </>
      )}
      <a href="/pipeline" className="inline-flex items-center gap-1 sv-num text-xs normal-case text-sky-200 hover:text-sky-100">
        Review GA candidate <ExternalLink className="h-3 w-3" />
      </a>
    </>
  )

  return (
    <WorkstationPanel title="GA Promotion" kicker="parameter candidate / manual approval">
      <div className="p-3">
        <ApprovalReviewPanel
          title="GA Promotion"
          kicker="parameter candidate / manual approval"
          status={`${plainCode(promotion.status ?? ga?.status ?? 'learning')} / ${String(promotion.level ?? 'L0')}`}
          statusTone={gaReviewStatusTone}
          candidate={gaCandidateSummary}
          champion={gaCurrentSummary}
          summary="weekly/monthly GA 只產生候選政策與 promotion packet；approval 前必須看分數、PBO、MDD、history、gate 與 production impact。"
          metrics={gaMetrics}
          gates={gaGates}
          impacts={gaImpacts}
          blockers={l3Blockers.map((item) => `L3：${l3BlockerLabel(item)}`)}
          nextAction={(gaReviewError ?? gaNextAction) || 'GA promotion state has not exposed a next action yet.'}
          actions={gaActions}
        />
      </div>
      <div className="border-t border-[#263247] p-3">
        <p className="text-xs leading-5 text-muted-foreground">
          Meta learner research cards are owned by Strategy Lab / Model Pool. OBS retains GA promotion approval here; retired Threshold / LinUCB panels were removed.
        </p>
      </div>
    </WorkstationPanel>
  )
}

const GRAFANA_BASE = 'https://narrowpeacock3250.grafana.net'
const GRAFANA_DASHBOARDS: Array<{ slug: string; label: string }> = [
  { slug: 'sv-today', label: '① 今天' },
  { slug: 'sv-health', label: '② 執行品質' },
  { slug: 'sv-resources', label: '③ 資源與成本' },
  { slug: 'sv-model', label: '④ 策略與模型' },
]

const GATE_CHECK_LABELS: Record<string, string> = {
  worker_health_payload: 'Worker 健康檢查',
  scheduler_failed_24h: '24 小時內排程失敗',
  control_plane_env: 'ML controller 連線設定',
  controller_live_health: 'ML controller 即時健康',
}

// Gate 檢查名稱：資料品質項沿用該檢查的 label，其餘查對照表；畫面不露原始 id。
function gateCheckLabel(check: DeployGateReport['checks'][number], report?: DeployGateReport): string {
  const prefix = 'data_quality.'
  if (check.id.startsWith(prefix)) {
    const id = check.id.slice(prefix.length)
    const label = report?.data_quality?.checks?.find((row) => row.id === id)?.label
    return label ? `資料品質：${label}` : humanizeId(id, {}, '資料品質檢查')
  }
  return humanizeId(check.id, GATE_CHECK_LABELS, '其他部署檢查')
}

const GATE_DECISION: Record<DeployGateReport['decision'], { label: string; tone: WorkstationTone }> = {
  PASS: { label: '通過', tone: 'ok' },
  WARN: { label: '注意', tone: 'warn' },
  BLOCK: { label: '阻擋', tone: 'error' },
}

function toneTextClass(tone: WorkstationTone) {
  if (tone === 'ok') return 'text-ok'
  if (tone === 'warn') return 'text-warn'
  if (tone === 'error') return 'text-fail'
  return 'text-foreground'
}

// 異常置頂的 KPI 卡：資料不存在一律顯示「—」，不補假數字。
function KpiCard({
  label,
  value,
  tone = 'neutral',
  loading = false,
  loadingLabel,
  children,
}: {
  label: string
  value?: ReactNode
  tone?: WorkstationTone
  loading?: boolean
  loadingLabel?: string
  children?: ReactNode
}) {
  return (
    <section className="relative min-w-0 overflow-hidden rounded-lg border border-border bg-card p-3" aria-label={label}>
      {/* 失敗紅／注意琥珀的左緣色條；頁面全域 .border !important 會蓋掉 border-l 顏色，所以用色條元素。 */}
      {(tone === 'error' || tone === 'warn') && <span aria-hidden="true" className="absolute inset-y-0 left-0 w-[3px]" style={{ backgroundColor: toneColor(tone) }} />}
      <p className="text-xs text-muted-foreground">{label}</p>
      {loading ? (
        <p className="mt-2 flex items-center gap-2 text-sm text-slate-400"><Loader2 className="h-4 w-4 animate-spin text-sky-300" aria-label={loadingLabel} />載入中</p>
      ) : (
        <div className={`mt-1 font-['Space_Grotesk'] text-2xl font-semibold ${toneTextClass(tone)}`}>{value ?? '—'}</div>
      )}
      {children && <div className="mt-1.5 break-words text-xs leading-5 text-[#9badbf]">{children}</div>}
    </section>
  )
}

export default function ObservabilityPage() {
  const scheduler = useQuery({
    queryKey: ['obs', 'scheduler'],
    queryFn: schedulerApi.status,
    refetchInterval: (query) => schedulerRefreshInterval(query.state.data?.jobs),
    refetchIntervalInBackground: false,
    staleTime: 1_000,
  })
  const deployGate = useQuery({ queryKey: ['obs', 'deploy-gate'], queryFn: () => deployGateApi.predeploy({ reuseRecent: true }), refetchInterval: 60_000, staleTime: 30_000 })
  const system = useQuery({ queryKey: ['obs', 'system'], queryFn: systemApi.status, refetchInterval: 60_000, staleTime: 30_000 })
  const observability = useQuery({ queryKey: ['obs', 'events'], queryFn: () => observabilityApi.events({ reuseRecent: true }), refetchInterval: 60_000, staleTime: 30_000 })
  const capacity = useQuery({
    queryKey: ['obs', 'storage-capacity'],
    queryFn: storageApi.capacity,
    refetchInterval: 300_000,
    refetchIntervalInBackground: false,
    staleTime: 240_000,
  })
  const gaReview = useMutation({
    mutationFn: ({ action, level }: { action: 'request' | 'approve' | 'reject'; level: 'L3' | 'L4' }) =>
      observabilityApi.reviewGaPromotion({ action, level, reason: `obs_ui_${action}` }),
    onSuccess: () => {
      observability.refetch()
    },
  })

  const events = observability.data?.events ?? []
  const jobs = scheduler.data?.jobs ?? []
  const schedulerApiError = errorMessage(scheduler.error)
  const governance = scheduler.data?.governance

  const gateReport = deployGate.data
  const gateChecks = gateReport?.checks ?? []
  const gateBlockers = gateChecks.filter((check) => check.status === 'fail')
  const gateWarnings = gateChecks.filter((check) => check.status === 'warn')
  const gateDecision = gateReport ? GATE_DECISION[gateReport.decision] : undefined

  // 折疊帶①：GA Promotion 與面板共用 readGaPromotionMeta；有缺件或錯誤時預設展開。
  const gaMeta = observability.data ? readGaPromotionMeta(events) : null
  const gaSegments: FoldSegment[] = gaMeta
    ? (gaMeta.ga
      ? toneSegments([gaMeta.gaReviewStatusTone])
      : [{ label: '無資料', count: 1, tone: 'neutral' }])
    : []
  const gaFailures = [
    ...(gaMeta?.ga && gaMeta.gaReviewStatusTone === 'error' ? ['signal:GA Promotion'] : []),
    ...(observability.error ? ['api:observability-events'] : []),
  ]

  // 折疊帶②：Scheduler Governance（獨立排程登錄與任務帳務，不含已搬至 Grafana ①② 的流程鏈 DAG）。
  const registryJobs = jobs.filter((job) => !MAPPED_JOB_IDS.has(job.id) && !isRetiredRegistryJob(job))
  const governanceCount = (statuses: string[]) => registryJobs.filter((job) => statuses.includes(job.lastStatus)).length
  const governanceSegments: FoldSegment[] = [
    { label: '完成', count: governanceCount(['success', 'skip', 'sleep']), tone: 'ok' },
    { label: '執行中', count: governanceCount(['running']), tone: 'info' },
    { label: '等待', count: governanceCount(['waiting']), tone: 'warn' },
    { label: '失敗／阻擋', count: governanceCount(['failed', 'blocked']), tone: 'error' },
  ]
  const governanceFailures = [
    ...registryJobs.filter((job) => job.lastStatus === 'failed' || job.lastStatus === 'blocked').map((job) => `job:${job.id}`),
    ...(governance?.unmappedDependencies ? ['governance:unmapped'] : []),
    ...(schedulerApiError ? ['api:scheduler'] : []),
  ]
  const governanceSubtitle = governance
    ? `${formatNumber(governance.accountedLogicalTasks)} / ${formatNumber(governance.uniqueLogicalTasks)} logical accounted · ${formatNumber(registryJobs.length)} 項獨立排程`
    : `${formatNumber(registryJobs.length)} 項獨立排程`

  return (
    <AppShell>
      <div className="sv-stockintelli-page min-h-[70vh] p-4 lg:p-5">
        <div className="min-w-0 space-y-4">
        <WorkstationPageTitle
          kicker="Observability"
          title="OBS 可觀測中心"
          description="常態流程鏈、資料就緒、證據時鐘與 D1 容量已移至 Grafana ①–④；本頁保留部署前檢查、R2／GCS 容量、GA 核准、排程治理與專頁入口。"
          action={
            <div className="flex min-w-0 flex-col gap-2 lg:items-end">
              <nav aria-label="Grafana 儀表板" className="flex flex-wrap gap-2 lg:justify-end">
                {GRAFANA_DASHBOARDS.map((dashboard) => (
                  <a
                    key={dashboard.slug}
                    href={`${GRAFANA_BASE}/d/${dashboard.slug}`}
                    target="_blank"
                    rel="noreferrer"
                    className="inline-flex items-center gap-1 rounded border border-sky-500/25 bg-sky-500/10 px-3 py-1.5 text-xs text-sky-200 hover:border-sky-300/50"
                  >
                    Grafana {dashboard.label} <ExternalLink className="h-3 w-3" />
                  </a>
                ))}
              </nav>
              <div className="flex flex-wrap items-center gap-2 lg:justify-end">
                <a href="/scheduler" className="inline-flex items-center gap-1 rounded border border-sky-500/25 bg-sky-500/10 px-3 py-1 sv-num text-xs text-sky-200 hover:border-sky-300/50">
                  Scheduler <ExternalLink className="h-3 w-3" />
                </a>
                <a href="/data-quality" className="inline-flex items-center gap-1 rounded border border-sky-500/25 bg-sky-500/10 px-3 py-1 sv-num text-xs text-sky-200 hover:border-sky-300/50">
                  Data Quality <ExternalLink className="h-3 w-3" />
                </a>
                <WorkstationStatusPill tone={observability.isLoading ? 'neutral' : severityTone(observability.data?.overall)}>OBS {observability.isLoading ? '載入中' : <StatusCode raw={observability.data?.overall} />}</WorkstationStatusPill>
                <WorkstationStatusPill tone={system.isLoading ? 'neutral' : system.error ? 'error' : 'ok'}>System {system.isLoading ? '載入中' : system.error ? '異常' : '連線中'}</WorkstationStatusPill>
              </div>
            </div>
          }
        />

        <KpiCard
          label="當前阻擋（部署閘門）"
          loading={deployGate.isLoading}
          tone={gateDecision?.tone}
          value={gateReport ? `${formatNumber(gateBlockers.length)} 項` : '—'}
        >
          {deployGate.error ? (
            <span className="text-fail">Gate API：{errorMessage(deployGate.error)}</span>
          ) : gateReport && gateDecision ? (
            <>
              <span>Gate {gateDecision.label}</span>
              {gateBlockers.length > 0 && <span className="text-fail"> · {gateBlockers.map((check) => gateCheckLabel(check, gateReport)).join('、')}</span>}
              {gateBlockers.length === 0 && gateWarnings.length > 0 && <span className="text-warn"> · 注意：{gateWarnings.map((check) => gateCheckLabel(check, gateReport)).join('、')}</span>}
              {gateBlockers.length === 0 && gateWarnings.length === 0 && <span> · 全部 {formatNumber(gateChecks.length)} 項檢查通過</span>}
              <span> · 更新 {twStampZoned(gateReport.generated_at)}</span>
            </>
          ) : null}
        </KpiCard>

        <section className="min-w-0 rounded-lg border border-border bg-card p-3" aria-label="儲存容量">
          <StorageCapacityPanel report={capacity.data} loading={capacity.isLoading} error={errorMessage(capacity.error)} />
        </section>

        <ObsFold
          title="GA Promotion（參數候選與人工核准）"
          subtitle={gaMeta?.ga ? `${plainCode(gaMeta.promotion.status ?? gaMeta.ga.status)} / ${String(gaMeta.promotion.level ?? 'L0')}` : '參數候選審核'}
          segments={gaSegments}
          extra={observability.isLoading ? ['載入中'] : observability.error ? ['讀取失敗'] : []}
          failureKeys={gaFailures}
        >
          {observability.isLoading ? (
            <WorkstationPanel title="GA Promotion" kicker="parameter candidate / manual approval">
              <SectionLoading sources="model events" />
            </WorkstationPanel>
          ) : (
            <GaPromotionPanel
              events={events}
              onGaReview={(action, level) => gaReview.mutate({ action, level })}
              gaReviewPending={gaReview.isPending}
              gaReviewError={gaReview.error ? (gaReview.error as Error).message : null}
            />
          )}
        </ObsFold>

        <ObsFold
          title="Scheduler Governance（排程治理與獨立工作登錄）"
          subtitle={governanceSubtitle}
          segments={governanceSegments}
          extra={scheduler.isLoading ? ['載入中'] : schedulerApiError ? ['讀取失敗'] : []}
          failureKeys={governanceFailures}
        >
          <div>
            <p className="text-xs text-muted-foreground">full rows, not fake tabs</p>
            <h3 className="break-words text-[15px] font-semibold text-foreground">Operational Drilldown / 排程治理</h3>
          </div>
          <div className="flex flex-wrap items-center justify-between gap-3">
            <p className="text-xs leading-5 text-slate-400">
              4 條流程鏈與 14 天執行歷史已移至 Grafana ①／②；本區保留獨立排程 job 登錄與 physical／unmapped／ticket 治理帳務。
            </p>
            <a href="/scheduler" className="inline-flex items-center gap-1 rounded border border-sky-500/25 bg-sky-500/10 px-3 py-1.5 sv-num text-xs text-sky-200 hover:border-sky-300/50">
              Scheduler <ExternalLink className="h-3 w-3" />
            </a>
          </div>
          {schedulerApiError && (
            <p className="flex items-center gap-1 text-xs text-fail"><StatusIcon tone="fail" />Scheduler API：{schedulerApiError}</p>
          )}
          {scheduler.isLoading ? (
            <WorkstationPanel title="Scheduler governance" kicker="scheduler">
              <SectionLoading sources="scheduler" />
            </WorkstationPanel>
          ) : (
            <StandaloneJobRegistry jobs={jobs} mappedJobIds={MAPPED_JOB_IDS} governance={governance} />
          )}
        </ObsFold>
        </div>
      </div>
    </AppShell>
  )
}
