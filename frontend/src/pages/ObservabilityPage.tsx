import type { ReactNode } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import {
  Database,
  ExternalLink,
  Loader2,
} from 'lucide-react'
import AppShell from '@/components/AppShell'
import ExecutionChainPanel, { chainDisplayStatuses, schedulerRefreshInterval } from '@/components/observability/ExecutionChainPanel'
import ObsFold, { toneSegments, type FoldSegment } from '@/components/observability/ObsFold'
import { Button } from '@/components/ui/button'
import {
  WorkstationPageTitle,
  WorkstationPanel,
  WorkstationStatusPill,
  type WorkstationTone,
} from '@/components/workstation/WorkstationChrome'
import { TW_COLORS } from '@/lib/colorTokens'
import { StatusIcon } from '@/components/ui/status'
import { humanSource, humanStatus, humanizeId, jobSummaryText } from '@/lib/humanLabels'
import { formatNumber } from '@/lib/format'
import { formatTwDateTimeShort } from '@/lib/twTime'
import {
  ApprovalReviewPanel,
  type ApprovalReviewGate,
  type ApprovalReviewImpact,
  type ApprovalReviewMetric,
} from '@/components/workstation/ApprovalReviewPanel'
import {
  dataQualityApi,
  deployGateApi,
  observabilityApi,
  schedulerApi,
  storageApi,
  systemApi,
  type DataQualityCheck,
  type DataQualityReport,
  type DeployGateReport,
  type ObservabilityEvent,
  type ObservabilitySeverity,
  type SchedulerJob,
  type ShadowEvidenceClockReport,
  type StorageCapacitySnapshot,
} from '@/lib/api'

function statusTone(status?: string | null): WorkstationTone {
  const value = String(status ?? '').toLowerCase()
  if (['ok', 'pass', 'success', 'resolved'].includes(value)) return 'ok'
  if (value === 'running') return 'info'
  if (['warn', 'warning', 'watch', 'waiting'].includes(value)) return 'warn'
  if (['sleep', 'skip', 'skipped'].includes(value)) return 'neutral'
  if (['fail', 'failed', 'error', 'block', 'blocked'].includes(value)) return 'error'
  return 'info'
}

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

// 狀態碼：先查白話對照，查不到就把底線換空白（可換行、不撐出右緣）；原碼不進 tooltip。
const GOVERNANCE_LABELS: Record<string, string> = {
  manual_only: '僅人工核准',
  comparison_only: '僅供比較',
  regime_independent: '不分盤勢',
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
// 標色門檻要用這個值，跟畫面上的數字一致。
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

function MiniBar({ value, tone }: { value: number; tone: WorkstationTone }) {
  const clamped = Math.max(0, Math.min(100, Number.isFinite(value) ? value : 0))
  return (
    <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-slate-800">
      <div className="h-full rounded-full" style={{ width: `${clamped}%`, backgroundColor: toneColor(tone) }} />
    </div>
  )
}

type ReadinessStatus = 'ready' | 'running' | 'waiting' | 'blocked' | 'pending'

type ReadinessStage = {
  id: string
  label: string
  owner: string
  detail: string
  status: ReadinessStatus
  tone: WorkstationTone
  job?: SchedulerJob
  nextAction: string
}

type ReadinessGate = {
  id: string
  label: string
  status: ReadinessStatus
  tone: WorkstationTone
  value: string
  source: string
  detail: string
  latestDate?: string | null
}

type MarketMaterializationItem = {
  key: string
  label: string
  status: string
  rows: number
  latest_date: string | null
  lag_days: number | null
  required: boolean
  source: string
  scope: string
  root_cause: string | null
}

const READINESS_STAGES: Array<{
  id: string
  label: string
  owner: string
  detail: string
  jobIds: string[]
  nextAction: string
}> = [
  {
    id: 'market-close-refresh',
    label: '收盤資料刷新',
    owner: 'FinLab / TWSE-TPEX',
    detail: '價格、成交額、指數、期貨與信用交易先進 canonical。',
    jobIds: ['market-close-refresh', 'finlab-v4-backfill', 'update'],
    nextAction: '等待 FinLab canonical callback 或 TWSE/TPEX supplemental refresh。',
  },
  {
    id: 'source-readiness',
    label: '資料就緒閘門',
    owner: 'evening chain',
    detail: '由 evening chain 內建 source readiness retry 檢查 primary canonical 與官方補件。',
    jobIds: ['evening-chain', 'finlab-v4-backfill', 'update'],
    nextAction: '若未 ready，evening chain 會延遲重試；不再依賴獨立 probe job。',
  },
  {
    id: 'indicator-queue',
    label: '指標計算',
    owner: 'worker queue',
    detail: '技術、籌碼、題材、風險特徵入庫後才放行 screener。',
    jobIds: ['indicator-queue'],
    nextAction: '補齊指標產物，確認 downstream row count。',
  },
  {
    id: 'screener',
    label: '候選池',
    owner: 'screener',
    detail: 'L0-L2 篩選產生可辯論候選，不在 OBS 手動跳關。',
    jobIds: ['screener'],
    nextAction: '確認候選數與 hard gate reason 分布。',
  },
  {
    id: 'ml-pipeline',
    label: '模型與推薦',
    owner: 'pipeline-v2',
    detail: 'pipeline、ML predict、recommendation 必須共用同一 run date。',
    jobIds: ['pipeline', 'ml-predict', 'recommendation'],
    nextAction: '若卡住，先看前序 readiness，不直接 rerun recommendation。',
  },
  {
    id: 'post-verify',
    label: '驗證與回饋',
    owner: 'verify / learner',
    detail: 'verify、IC、LinUCB、adaptive evidence 回寫後形成隔日 guard。',
    jobIds: ['verify-v2', 'model-ic-rolling', 'linucb-reward-ledger', 'adapt'],
    nextAction: '確認 reward ledger 與 adaptive meta 沒有 stale evidence。',
  },
]

function readinessTone(status: ReadinessStatus): WorkstationTone {
  if (status === 'ready') return 'ok'
  if (status === 'running') return 'info'
  if (status === 'waiting' || status === 'pending') return 'warn'
  return 'error'
}

function readinessLabel(status: ReadinessStatus) {
  if (status === 'ready') return '就緒'
  if (status === 'running') return '執行中'
  if (status === 'waiting') return '等待中'
  if (status === 'blocked') return '阻擋'
  return '待定'
}

function readinessStatusFromScheduler(status?: string | null): ReadinessStatus {
  const value = String(status ?? '').toLowerCase()
  if (value === 'success') return 'ready'
  if (value === 'running') return 'running'
  if (value === 'failed' || value === 'error') return 'blocked'
  if (value === 'waiting') return 'waiting'
  if (value === 'sleep' || value === 'skip' || value === 'skipped') return 'pending'
  return 'pending'
}

function chooseRepresentativeJob(jobs: SchedulerJob[], ids: string[]) {
  const byId = new Map(jobs.map((job) => [job.id, job]))
  const candidates = ids.map((id) => byId.get(id)).filter((job): job is SchedulerJob => Boolean(job))
  return candidates.find((job) => ['failed', 'running', 'waiting'].includes(job.lastStatus)) ?? candidates.find((job) => job.lastStatus === 'success') ?? candidates[0]
}

function stageFromDefinition(def: typeof READINESS_STAGES[number], jobs: SchedulerJob[]): ReadinessStage {
  const job = chooseRepresentativeJob(jobs, def.jobIds)
  const status = readinessStatusFromScheduler(job?.lastStatus)
  return {
    id: def.id,
    label: def.label,
    owner: def.owner,
    detail: job?.summary ? jobSummaryText(job) : def.detail,
    status,
    tone: readinessTone(status),
    job,
    nextAction: status === 'ready' ? '已放行下一段；保留 evidence 供 drilldown。' : def.nextAction,
  }
}

function parseMarketMaterialization(checks: DataQualityCheck[]): { check?: DataQualityCheck; items: MarketMaterializationItem[] } {
  const check = checks.find((row) => row.id === 'market_dashboard_materialization')
  const raw = check?.metrics?.materialization_checks
  return {
    check,
    items: Array.isArray(raw) ? raw as MarketMaterializationItem[] : [],
  }
}

function gateStatusFromQuality(status?: string | null): ReadinessStatus {
  const value = String(status ?? '').toLowerCase()
  if (value === 'ok' || value === 'success' || value === 'ready') return 'ready'
  if (value === 'warn' || value === 'waiting') return 'waiting'
  if (value === 'fail' || value === 'failed' || value === 'blocked') return 'blocked'
  return 'pending'
}

function buildReadinessGates(checks: DataQualityCheck[]): ReadinessGate[] {
  const { check, items } = parseMarketMaterialization(checks)
  if (items.length) {
    return items.map((item) => {
      const status = gateStatusFromQuality(item.status)
      const freshness = item.lag_days == null ? '落後天數未知' : `落後 ${item.lag_days} 天`
      return {
        id: item.key,
        label: item.label,
        status,
        tone: readinessTone(status),
        value: `${Number(item.rows ?? 0).toLocaleString()} 筆`,
        // source／root_cause 是後端識別名（canonical_*、formal_shadow_fetch_failed），畫面只放白話。
        source: humanSource(item.source, '正式日資料'),
        detail: item.root_cause ? humanStatus(item.root_cause, '需要檢查來源') : `${humanSource(item.scope, '市場儀表板')}／${freshness}`,
        latestDate: item.latest_date,
      }
    })
  }

  const fallbackIds = ['price_freshness', 'market_dashboard_materialization', 'recommendation_payload', 'canonical_chip_daily']
  const selected = checks.filter((checkRow) => fallbackIds.some((id) => checkRow.id.includes(id))).slice(0, 8)
  if (selected.length) {
    return selected.map((checkRow) => {
      const status = gateStatusFromQuality(checkRow.status)
      return {
        id: checkRow.id,
        label: checkRow.label,
        status,
        tone: readinessTone(status),
        value: checkRow.status.toUpperCase(),
        source: 'data-quality report',
        detail: checkRow.summary,
        latestDate: null,
      }
    })
  }

  return [
    {
      id: 'finlab-canonical',
      label: 'FinLab canonical',
      status: 'pending',
      tone: 'warn',
      value: '待 API payload',
      source: 'data-quality API',
      detail: '目前 OBS 尚未取得首頁資料匯入檢查；local preview 只顯示結構。',
    },
    {
      id: 'official-supplement',
      label: 'TWSE/TPEX 補件',
      status: 'pending',
      tone: 'warn',
      value: '待 API payload',
      source: 'official supplemental',
      detail: '補件包含券商分點、融資融券與市場缺口修補。',
    },
  ]
}

function statusRingClass(tone: WorkstationTone) {
  if (tone === 'ok') return 'border-ok/35 bg-ok/10 text-ok'
  if (tone === 'warn') return 'border-warn/35 bg-warn/10 text-warn'
  if (tone === 'error') return 'border-fail/35 bg-fail/10 text-fail'
  if (tone === 'info') return 'border-sky-400/35 bg-sky-400/10 text-sky-100 shadow-[0_0_28px_rgba(56,189,248,0.10)]'
  return 'border-slate-500/35 bg-slate-500/10 text-slate-200'
}

// 11/28 Wei：OBS 不再整頁等最慢的 API；各區塊只等自己的資料來源。
function SectionLoading({ sources }: { sources: string }) {
  return (
    <div className="flex items-center gap-2 border-t border-border p-4 text-xs text-slate-400">
      <Loader2 className="h-4 w-4 animate-spin text-sky-300" /> Loading OBS evidence · {sources}
    </div>
  )
}

function ReadinessGauge({ score, tone }: { score: number; tone: WorkstationTone }) {
  const clamped = Math.max(0, Math.min(100, Number.isFinite(score) ? score : 0))
  const color = toneColor(tone)
  return (
    <div className="relative grid h-20 w-20 shrink-0 place-items-center rounded-full border border-[#2b3a49] bg-[#070a10]">
      <div
        className="absolute inset-2 rounded-full"
        style={{ background: `conic-gradient(${color} ${clamped * 3.6}deg, rgba(148,163,184,0.14) 0deg)` }}
      />
      <div className="relative grid h-16 w-16 place-items-center rounded-full bg-[#0f151d] shadow-[inset_0_0_20px_rgba(0,0,0,0.45)]">
        <div className="text-center">
          <p className="sv-num text-2xl font-semibold text-[#f2ead8]">{clamped}</p>
          <p className="sv-num text-xs normal-case text-[#7f8ba0]">readiness</p>
        </div>
      </div>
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

function capacityTone(status?: string): WorkstationTone {
  if (status === 'critical') return 'error'
  if (status === 'drain' || status === 'warning') return 'warn'
  return 'ok'
}

function StorageCapacityPanel({
  report,
  loading,
  error,
}: {
  report?: StorageCapacitySnapshot
  loading: boolean
  error?: string | null
}) {
  const priorities = new Map([['DB', 0], ['LEARNING_DB', 1], ['OPS_DB', 2]])
  const rows = [...(report?.d1.capacities ?? [])].sort((a, b) =>
    (priorities.get(a.binding_name) ?? 10) - (priorities.get(b.binding_name) ?? 10)
      || a.binding_name.localeCompare(b.binding_name),
  )
  const r2 = report?.r2
  const gcs = report?.gcs

  return (
    <div className="min-w-0">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <div className="flex items-center gap-2 text-sky-200">
            <Database className="h-4 w-4" />
            <p className="text-sm font-semibold">D1 / R2 / GCS Storage Capacity</p>
          </div>
          <h3 className="mt-2 font-['Space_Grotesk'] text-xl font-semibold text-[#f8efe0]">資料庫容量</h3>
          <p className="mt-1 text-xs leading-5 text-[#9badbf]">D1 顯示即時 binding query metadata；R2／GCS 顯示可稽核 manifest 容量。</p>
        </div>
        <div className="flex gap-2">
          <WorkstationStatusPill tone={rows.length === report?.d1.expected_count ? 'ok' : 'warn'}>D1 {report?.d1.count ?? 0}/{report?.d1.expected_count ?? 8}</WorkstationStatusPill>
          <WorkstationStatusPill tone={r2?.count ? 'ok' : 'warn'}>R2 {r2?.count ?? 0}</WorkstationStatusPill>
          <WorkstationStatusPill tone={gcs?.count ? 'ok' : 'warn'}>GCS {gcs?.count ?? 0}</WorkstationStatusPill>
        </div>
      </div>
      {loading && <p className="mt-4 sv-num text-xs normal-case text-sky-200">Loading current storage snapshot...</p>}
      {error && <p className="mt-4 flex items-center gap-1 text-xs text-fail"><StatusIcon tone="fail" />Capacity API：{error}</p>}
      {!loading && !error && (
        <div className="mt-4 grid gap-2 sm:grid-cols-2 xl:grid-cols-4">
          {rows.map((row) => {
            const tone = capacityTone(row.status)
            const daysToMax = countValue(row.projected_days_to_max)
            return (
              <div key={row.binding_name} className={`min-w-0 border-0 border-l-2 p-2 ${statusRingClass(tone)}`}>
                <div className="flex items-center justify-between gap-2">
                  <p className="truncate sv-num text-xs normal-case text-[#f2ead8]">{row.domain} · {row.binding_name}</p>
                  <span className="sv-num text-xs normal-case" style={{ color: toneColor(tone) }}>{row.utilization_pct.toFixed(2)}%</span>
                </div>
                <MiniBar value={row.utilization_pct} tone={tone} />
                <p className="mt-1 sv-num text-xs normal-case text-[#9badbf]">{formatStorageBytes(row.used_bytes)} / {formatStorageBytes(row.max_bytes)}</p>
                {row.daily_growth_bytes != null && row.daily_growth_bytes > 0 && (
                  <p className={`mt-1 text-xs ${daysToMax != null && daysToMax < 30 ? 'text-fail' : 'text-slate-400'}`}>
                    +{formatStorageBytes(row.daily_growth_bytes)}/日 · 預估 {fmtCount(row.projected_days_to_max, 'N/A')} 日滿載
                  </p>
                )}
                {row.growth_baseline_status === 'awaiting_post_cutover_observations' && (
                  <p className="mt-1 text-xs text-cyan-200">
                    等待 {row.growth_baseline_after ?? 'Learning 切轉'} 後容量基線
                  </p>
                )}
              </div>
            )
          })}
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

function DataQualityCompactMatrix({ gates, compact = false }: { gates: ReadinessGate[]; compact?: boolean }) {
  return (
    <div className={compact ? 'grid grid-cols-2 gap-2 lg:grid-cols-4' : 'grid gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-6'}>
      {gates.map((gate) => (
        <div key={gate.id} className={`min-h-[106px] min-w-0 rounded-xl border p-2 ${statusRingClass(gate.tone)}`}>
          <div className="flex items-start justify-between gap-2">
            <div className="min-w-0">
              <p className="break-words text-xs font-semibold text-[#f2ead8]">{gate.label}</p>
              <p className="mt-0.5 break-words sv-num text-xs normal-case text-[#7f8ba0]">{gate.source}</p>
            </div>
            <span className="shrink-0 rounded-full border border-white/10 bg-black/20 px-1.5 py-0.5 sv-num text-xs normal-case" style={{ color: toneColor(gate.tone) }}>
              {readinessLabel(gate.status)}
            </span>
          </div>
          <div className="mt-2 flex flex-wrap items-end justify-between gap-x-2">
            <p className="whitespace-nowrap sv-num text-base font-semibold" style={{ color: toneColor(gate.tone) }}>{gate.value}</p>
            <p className="shrink-0 sv-num text-xs normal-case text-[#8b9bab]">{gate.latestDate ?? 'n/a'}</p>
          </div>
          <MiniBar value={gate.status === 'ready' ? 94 : gate.status === 'running' ? 72 : gate.status === 'waiting' ? 48 : gate.status === 'blocked' ? 100 : 28} tone={gate.tone} />
          <p className="mt-1 break-words text-xs leading-4 text-[#9badbf]">{gate.detail}</p>
        </div>
      ))}
    </div>
  )
}

// 11/28 Wei：各區塊只等自己的資料來源；Source Gates 只等 data quality。
function SourceGatesSection({ gates }: { gates: ReadinessGate[] }) {
  return (
    <section className="min-w-0" aria-labelledby="source-gates-title">
      <div className="mb-3 flex items-center justify-between gap-3">
        <div className="flex min-w-0 items-center gap-2">
          <Database className="h-4 w-4 shrink-0 text-sky-300" />
          <p id="source-gates-title" className="truncate text-sm font-semibold text-[#f2ead8]">Source Gates / &#36039;&#26009;&#23601;&#32210;</p>
        </div>
        <a href="/data-quality" className="inline-flex shrink-0 items-center gap-1 sv-num text-xs normal-case text-sky-200 hover:text-sky-100">
          Data Quality <ExternalLink className="h-3 w-3" />
        </a>
      </div>
      <DataQualityCompactMatrix gates={gates} compact />
    </section>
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

function EvidenceClockPanel({
  report,
  loading,
  error,
}: {
  report?: ShadowEvidenceClockReport
  loading: boolean
  error: string | null
}) {
  return (
    <WorkstationPanel title="Independent Evidence Clocks" kicker="comparison lanes do not share maturity credit">
      <div className="p-3">
        <p className="mb-3 text-xs leading-5 text-slate-400">
          各條有效 evidence clock 獨立累積；已證偽或退役的機制不再占用成熟時鐘，也不會影響正式決策。
        </p>
        {loading ? (
          <div className="flex items-center gap-2 border-t border-border p-4 text-xs text-slate-400">
            <Loader2 className="h-4 w-4 animate-spin text-sky-300" /> Loading evidence clocks
          </div>
        ) : error ? (
          <div className={`flex items-center gap-2 p-1 text-xs text-fail`}><StatusIcon tone="fail" />{error}</div>
        ) : (
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-3">
            {(report?.clocks ?? []).filter(clock => clock.mechanism !== 'shadow_a').map((clock) => (
              <article key={clock.mechanism} className="min-w-0 border-t border-border p-3">
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="min-w-0">
                    <p className="break-words text-sm font-medium text-slate-100">{clock.label}</p>
                    <p className="mt-1 sv-num text-xs normal-case text-muted-foreground">{GOVERNANCE_LABELS[String(clock.governance)] ?? String(clock.governance ?? '').replace(/_/g, ' ')} · auto promote OFF</p>
                  </div>
                  <WorkstationStatusPill tone={statusTone(clock.status)}><StatusCode raw={clock.status} /></WorkstationStatusPill>
                </div>
                <dl className="mt-3 grid grid-cols-2 gap-2 text-xs">
                  <div><dt className="text-muted-foreground">latest</dt><dd className="sv-num mt-1 text-slate-200">{clock.latest_evidence_date ?? 'N/A'}</dd></div>
                  <div>
                    <dt className="text-muted-foreground">{clock.mechanism === 'rfs_allocator' ? '有效配置配對' : 'samples'}</dt>
                    <dd className="sv-num mt-1 text-slate-200">
                      {clock.mechanism === 'execution_parity' && clock.status === 'not_applicable_no_real_intents'
                        ? 'N/A'
                        : fmtCount(clock.sample_count, 'N/A')}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-muted-foreground">{clock.mechanism === 'rfs_allocator' ? '有效配置日期' : 'dates'}</dt>
                    <dd className="sv-num mt-1 text-slate-200">
                      {clock.mechanism === 'execution_parity' && clock.status === 'not_applicable_no_real_intents'
                        ? 'N/A'
                        : fmtCount(clock.distinct_dates, 'N/A')}
                    </dd>
                  </div>
                  <div><dt className="text-muted-foreground">coverage</dt><dd className="sv-num mt-1 text-slate-200">{clock.coverage == null ? 'N/A' : (clock.coverage * 100).toFixed(1) + '%'}</dd></div>
                </dl>
                <div className="mt-3 space-y-1 border-t border-[#1c2534] pt-2 sv-num text-xs normal-case text-muted-foreground">
                  <p>regimes {clock.supported_regimes.length ? clock.supported_regimes.join(' / ') : 'N/A'}</p>
                  <p>delta {clock.incumbent_delta == null ? 'N/A' : clock.incumbent_delta.toFixed(4)} · LCB {clock.confidence_bound == null ? 'N/A' : clock.confidence_bound.toFixed(4)}</p>
                  <p className="truncate">receipt {clock.artifact_or_packet_checksum?.slice(0, 16) ?? 'N/A'}</p>
                </div>
                {clock.mechanism === 'rfs_allocator' && (
                  <div className="mt-2 border-l-2 border-border p-2 text-xs leading-5 text-slate-400">
                    <p>配置配對 {fmtCount(clock.sample_count ?? 0)} · 阻擋 {fmtCount(asRecord(clock.details).blocked_receipts ?? 0)}</p>
                    <p>同池候選 {fmtCount(asRecord(clock.details).candidate_count, 'N/A')} · 對手 sparse allocator</p>
                    <p>5 日成熟 {fmtCount(asRecord(clock.details).mature_5_session_dates ?? 0)} · 20 日成熟 {fmtCount(asRecord(clock.details).mature_20_session_dates ?? 0)}</p>
                    <p>相同輸入與配置限制；固定籃子收盤價比較，不代表 Paper 帳戶績效。</p>
                  </div>
                )}
                {clock.mechanism === 'execution_parity' && (
                  <div className="mt-2 border-l-2 border-border p-2 text-xs leading-5 text-slate-400">
                    <p>paper intents {fmtCount(asRecord(clock.details).paper_intents ?? 0)} · real intents {fmtCount(asRecord(clock.details).real_intents ?? 0)}</p>
                    {clock.status === 'not_applicable_no_real_intents' && (
                      <p className="text-sky-200">No real-order authority is enabled; parity is not applicable, so zero is not treated as maturity evidence.</p>
                    )}
                  </div>
                )}
                <div className="mt-2 text-xs leading-5 text-slate-400 [overflow-wrap:anywhere]">
                  {clock.blockers.length ? clock.blockers.join(' · ').replace(/_/g, ' ') : 'No current blocker'}
                </div>
              </article>
            ))}
          </div>
        )}
      </div>
    </WorkstationPanel>
  )
}

// missing：該訊號沒有事件或欄位（面板顯示「缺資料」）；info 是事件本身 severity=info（例如 GA 在 L0）。
type AdaptiveMetaSignal = { label: string; tone: WorkstationTone; missing: boolean }

function stringList(primary: unknown, fallback: unknown): string[] {
  if (Array.isArray(primary)) return primary.map(String)
  if (Array.isArray(fallback)) return fallback.map(String)
  return []
}

// 折疊帶徽章與 Adaptive／Meta 面板共用同一份判讀，兩處的燈號不會分岔。
function readAdaptiveMeta(events: ObservabilityEvent[]) {
  const adaptive = events.find((event) => event.domain === 'adaptive_meta' && event.source === 'adaptive_params')
  const ga = events.find((event) => event.domain === 'adaptive_meta' && event.source === 'ga_optimizer')
  const thresholdPolicyEvent = events.find((event) => event.domain === 'ml_threshold_policy' && event.source === 'predictions.forecast_data')
  const evidence = asRecord(adaptive?.evidence)
  const bandit = asRecord(evidence.bandit_context)
  const linucbLedger = asRecord(bandit.linucb_reward_ledger)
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
  const signals: AdaptiveMetaSignal[] = [
    { label: 'Threshold Policy', tone: severityTone(adaptive?.severity ?? ga?.severity), missing: !adaptive?.status },
    { label: 'Active-8 signal policy', tone: severityTone(thresholdPolicyEvent?.severity), missing: !thresholdPolicyEvent?.status },
    { label: 'LinUCB Risk Guard', tone: bandit.decision ? 'ok' : 'warn', missing: bandit.decision == null },
    { label: 'LinUCB ledger', tone: linucbLedger.reward_ledger_status === 'updated' ? 'ok' : 'warn', missing: linucbLedger.reward_ledger_status == null },
    { label: 'GA Promotion', tone: gaReviewStatusTone, missing: !ga },
  ]
  return {
    adaptive, ga, thresholdPolicyEvent, evidence, bandit, linucbLedger, gaEvidence, promotion,
    missingEvidence, pendingApprovalLevel, canRequestNextLevel, approvalRequiredForNextLevel,
    failedGates, gaReviewStatusTone, signals,
  }
}

function AdaptiveMetaPanel({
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
    adaptive, ga, thresholdPolicyEvent, evidence, bandit, linucbLedger, gaEvidence, promotion,
    missingEvidence, pendingApprovalLevel, canRequestNextLevel, approvalRequiredForNextLevel,
    failedGates, gaReviewStatusTone,
  } = readAdaptiveMeta(events)
  const threshold = asRecord(evidence.threshold_components)
  const thresholdInputs = asRecord(threshold.inputs)
  const thresholdPolicyEvidence = asRecord(thresholdPolicyEvent?.evidence)
  const runtimePolicy = asRecord(thresholdPolicyEvidence.policy)
  const runtimePolicyThresholds = asRecord(runtimePolicy.thresholds)
  const runtimePolicyOverlay = asRecord(runtimePolicy.adaptive_overlay)
  const runtimeSignalPolicy = asRecord(runtimePolicy.signal_policy)
  const runtimePolicyRequestedDate = String(thresholdPolicyEvidence.requested_date ?? '-')
  const runtimePolicyEvidenceDate = String(thresholdPolicyEvidence.evidence_date ?? '-')
  const runtimePolicyStaleDays = thresholdPolicyEvidence.stale_days
  const expandedContext = asRecord(bandit.expanded_context)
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
  const tone = severityTone(adaptive?.severity ?? ga?.severity)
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
    <WorkstationPanel title="Adaptive / Meta Evidence" kicker="threshold, bandit, GA">
      <div className="grid items-stretch gap-3 p-3 xl:grid-cols-[minmax(0,0.78fr)_minmax(0,1.22fr)]">
        <div className="grid h-full gap-3 xl:grid-rows-[auto_minmax(0,1fr)]">
          <div className="border-t border-border p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="sv-num text-xs normal-case text-[#70809b]">Threshold Policy</p>
              <WorkstationStatusPill tone={tone}><StatusCode raw={adaptive?.status} fallback="缺資料" /></WorkstationStatusPill>
            </div>
            <div className="mt-3 grid grid-cols-2 gap-2 text-xs">
              <div>
                <p className="text-muted-foreground">effective delta</p>
                <p className="sv-num text-lg text-sky-200">{fmtNumber(threshold.effective_delta ?? evidence.confidence_delta)}</p>
              </div>
              <div>
                <p className="text-muted-foreground">regime</p>
                <p className="sv-num text-lg text-slate-100">{String(thresholdInputs.regime ?? asRecord(evidence.provenance).regime ?? '-')}</p>
              </div>
            </div>
            <div className="mt-3 grid grid-cols-2 gap-2 text-xs text-slate-400">
              <span>risk {fmtNumber(threshold.risk_penalty)}</span>
              <span>model {fmtNumber(threshold.model_quality_penalty)}</span>
              <span>vol {fmtNumber(threshold.volatility_penalty)}</span>
              <span>credit {fmtNumber(Number(threshold.regime_opportunity_credit ?? 0) + Number(threshold.trend_quality_credit ?? 0))}</span>
            </div>
            <div className="mt-3 border-l-2 border-border p-2 text-xs leading-5 text-slate-300">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="sv-num text-sky-200">Runtime Active-8 signal policy</span>
                <WorkstationStatusPill tone={severityTone(thresholdPolicyEvent?.severity)}><StatusCode raw={thresholdPolicyEvent?.status} fallback="缺資料" /></WorkstationStatusPill>
              </div>
              <div className="mt-2 grid grid-cols-2 gap-x-3 gap-y-1 break-all">
                <span>id {String(runtimePolicy.policy_id ?? '-')}</span>
                <span>scope {GOVERNANCE_LABELS[String(runtimePolicy.selected_regime)] ?? plainCode(runtimePolicy.selected_regime ?? '-')}</span>
                <span>buy coverage {fmtNumber(runtimePolicyThresholds.buyCoverage ?? runtimeSignalPolicy.buy_coverage, 3)}</span>
                <span>strong coverage {fmtNumber(runtimePolicyThresholds.strongCoverage ?? runtimeSignalPolicy.strong_coverage, 3)}</span>
                <span>overlay {runtimePolicyOverlay.applied_delta == null ? 'N/A' : fmtNumber(runtimePolicyOverlay.applied_delta, 3)}</span>
                <span>hash {String(runtimePolicy.evidence_hash ?? '-').slice(0, 10)}</span>
                <span>requested {runtimePolicyRequestedDate}</span>
                <span>evidence {runtimePolicyEvidenceDate}</span>
                <span>age {runtimePolicyStaleDays == null ? '-' : String(runtimePolicyStaleDays) + 'd'}</span>
                <span>rows {fmtCount(thresholdPolicyEvidence.sample_count)}</span>
              </div>
            </div>
          </div>

          <div className="border-t border-border p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="sv-num text-xs normal-case text-[#70809b]">LinUCB Risk Guard</p>
              <WorkstationStatusPill tone={bandit.decision ? 'ok' : 'warn'}><StatusCode raw={bandit.decision == null ? null : String(bandit.decision)} fallback="缺資料" /></WorkstationStatusPill>
            </div>
            <div className="mt-3 grid grid-cols-3 gap-2 text-xs">
              <div>
                <p className="text-muted-foreground">max mult</p>
                <p className="sv-num text-lg text-foreground">{fmtNumber(evidence.bandit_max_mult, 2)}</p>
              </div>
              <div>
                <p className="text-muted-foreground">loss rate</p>
                <p className="sv-num text-lg text-foreground">{bandit.loss_rate == null ? '-' : `${fmtNumber(bandit.loss_rate, 2)}`}</p>
              </div>
              <div>
                <p className="text-muted-foreground">5d paper exits</p>
                <p className="sv-num text-lg text-slate-100">{fmtCount(bandit.total_5d)}</p>
              </div>
            </div>
            <div className="mt-3 border-l-2 border-border p-2 text-xs leading-5 text-slate-300">
              <div className="flex flex-wrap items-center gap-2">
                <WorkstationStatusPill tone={linucbLedger.reward_ledger_status === 'updated' ? 'ok' : 'warn'}>
                  ledger <StatusCode raw={linucbLedger.reward_ledger_status == null ? null : String(linucbLedger.reward_ledger_status)} fallback="缺資料" />
                </WorkstationStatusPill>
                <span>arms {fmtCount(linucbLedger.arm_count)}</span>
                <span>lifetime ledger samples {fmtCount(linucbLedger.total_samples ?? linucbLedger.source_rows)}</span>
                <span>ledger updated {twStamp(linucbLedger.updated_at)}</span>
                <span>ctx {String(expandedContext.version ?? linucbLedger.context_version ?? '-')}</span>
              </div>
              <p className="mt-2 text-[#70809b]">
                上方 5d paper exits 只控制近期虧損保護；lifetime ledger samples 才是 LinUCB 的學習樣本。兩者不可互相代稱。NeuralUCB / NeuralTS 只使用這些 evidence 做 shadow 訓練，不直接改 production。
              </p>
            </div>
          </div>
        </div>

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
        <div className="grid gap-2 xl:grid-cols-5">
          <div className="border-t border-border p-3 text-xs leading-5 text-muted-foreground xl:col-span-5">
            Meta learner research cards are owned by Strategy Lab / Model Pool. OBS only shows operational evidence: Active-8 signal policy, LinUCB ledger, and GA promotion health.
          </div>
        </div>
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

function dataQualityCounts(report?: DataQualityReport) {
  const checks = report?.checks ?? []
  const ok = checks.filter((check) => check.status === 'ok').length
  const warn = checks.filter((check) => check.status === 'warn').length
  const fail = checks.filter((check) => check.status === 'fail').length
  return { total: checks.length, ok, warn, fail }
}

export default function ObservabilityPage() {
  const scheduler = useQuery({
    queryKey: ['obs', 'scheduler'],
    queryFn: schedulerApi.status,
    refetchInterval: (query) => schedulerRefreshInterval(query.state.data?.jobs),
    refetchIntervalInBackground: false,
    staleTime: 1_000,
  })
  const dataQuality = useQuery({ queryKey: ['obs', 'data-quality'], queryFn: () => dataQualityApi.status(undefined, { reuseRecent: true }), refetchInterval: 60_000, staleTime: 30_000 })
  const deployGate = useQuery({ queryKey: ['obs', 'deploy-gate'], queryFn: () => deployGateApi.predeploy({ reuseRecent: true }), refetchInterval: 60_000, staleTime: 30_000 })
  const system = useQuery({ queryKey: ['obs', 'system'], queryFn: systemApi.status, refetchInterval: 60_000, staleTime: 30_000 })
  const observability = useQuery({ queryKey: ['obs', 'events'], queryFn: () => observabilityApi.events({ reuseRecent: true }), refetchInterval: 60_000, staleTime: 30_000 })
  const evidenceClocks = useQuery({
    queryKey: ['obs', 'evidence-clocks'],
    queryFn: observabilityApi.evidenceClocks,
    refetchInterval: 60_000,
    staleTime: 30_000,
  })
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
  const dqChecks = dataQuality.data?.checks ?? []
  const schedulerScore = Number(scheduler.data?.stats?.successRate7d ?? 0)
  const schedulerApiError = errorMessage(scheduler.error)
  const readinessStages = READINESS_STAGES.map((stage) => stageFromDefinition(stage, jobs))
  const readinessScore = Math.round(schedulerScore)
  const readinessTone: WorkstationTone = schedulerApiError
    || readinessStages.some((stage) => stage.status === 'blocked')
    ? 'error'
    : readinessStages.some((stage) => stage.status === 'waiting' || stage.status === 'running' || stage.status === 'pending')
      ? 'warn'
      : 'ok'

  const gateReport = deployGate.data
  const gateChecks = gateReport?.checks ?? []
  const gateBlockers = gateChecks.filter((check) => check.status === 'fail')
  const gateWarnings = gateChecks.filter((check) => check.status === 'warn')
  const gateDecision = gateReport ? GATE_DECISION[gateReport.decision] : undefined
  const stats = scheduler.data?.stats
  const readyStageCount = readinessStages.filter((stage) => stage.status === 'ready').length
  const dq = dataQualityCounts(dataQuality.data)
  const dqTone: WorkstationTone = dataQuality.data?.overall === 'fail' ? 'error' : dataQuality.data?.overall === 'warn' ? 'warn' : dataQuality.data ? 'ok' : 'neutral'

  // 折疊帶①：Source Gates 只等 data quality；Evidence Clocks 只等自己的 query。
  // 載入中或讀取失敗時不計數（buildReadinessGates([]) 的佔位卡不算數）。
  const gates = buildReadinessGates(dqChecks)
  const clocks = (evidenceClocks.data?.clocks ?? []).filter((clock) => clock.mechanism !== 'shadow_a')
  const gatesState = dataQuality.isLoading ? 'loading' : dataQuality.error ? 'failed' : 'ready'
  const clocksState = evidenceClocks.isLoading ? 'loading' : evidenceClocks.error ? 'failed' : 'ready'
  const sourceSegments = toneSegments([
    ...(gatesState === 'ready' ? gates.map((gate) => gate.tone) : []),
    ...(clocksState === 'ready' ? clocks.map((clock) => statusTone(clock.status)) : []),
  ])
  const sourceExtra = [
    gatesState === 'loading' ? '資料閘門載入中' : gatesState === 'failed' ? '資料閘門讀取失敗' : null,
    clocksState === 'loading' ? '證據時鐘載入中' : clocksState === 'failed' ? '證據時鐘讀取失敗' : null,
  ].filter((item): item is string => Boolean(item))
  const sourceFailures = [
    ...(gatesState === 'ready' ? gates.filter((gate) => gate.status === 'blocked').map((gate) => `gate:${gate.id}`) : []),
    ...(clocksState === 'ready' ? clocks.filter((clock) => statusTone(clock.status) === 'error').map((clock) => `clock:${clock.mechanism}`) : []),
    ...(gatesState === 'failed' ? ['api:data-quality'] : []),
    ...(clocksState === 'failed' ? ['api:evidence-clocks'] : []),
  ]
  const sourceSubtitle = [
    gatesState === 'ready' ? `${formatNumber(gates.length)} 項資料閘門` : null,
    clocksState === 'ready' ? `${formatNumber(clocks.length)} 條證據時鐘` : null,
  ].filter(Boolean).join(' · ') || 'Source Gates／Evidence Clocks'
  // 折疊帶②：Threshold／LinUCB／GA 與面板共用 readAdaptiveMeta；「無資料」和 severity=info 分開計。
  const adaptiveSignals = observability.data ? readAdaptiveMeta(events).signals : []
  const adaptiveSegments = toneSegments(adaptiveSignals.filter((signal) => !signal.missing).map((signal) => signal.tone))
  adaptiveSegments.push({ label: '無資料', count: adaptiveSignals.filter((signal) => signal.missing).length, tone: 'neutral' })
  const adaptiveFailures = [
    ...adaptiveSignals.filter((signal) => !signal.missing && signal.tone === 'error').map((signal) => `signal:${signal.label}`),
    ...(observability.error ? ['api:observability-events'] : []),
  ]
  // 折疊帶③：跟 ExecutionChainPanel 共用 chainDisplayStatuses（attempt-aware），重跑時被壓成等待的舊失敗不會亮紅。
  const chainStatuses = chainDisplayStatuses(jobs)
  const chainCount = (statuses: string[]) => chainStatuses.filter((item) => statuses.includes(item.status)).length
  const chainSegments: FoldSegment[] = [
    { label: '完成', count: chainCount(['completed', 'noop']), tone: 'ok' },
    { label: '執行中', count: chainCount(['running']), tone: 'info' },
    { label: '注意', count: chainCount(['waiting', 'attention', 'stale']), tone: 'warn' },
    { label: '失敗／阻擋', count: chainCount(['blocked']), tone: 'error' },
  ]
  const chainFailures = [
    ...chainStatuses.filter((item) => item.status === 'blocked').map((item) => `stage:${item.id}`),
    ...(schedulerApiError ? ['api:scheduler'] : []),
  ]

  return (
    <AppShell>
      <div className="sv-stockintelli-page min-h-[70vh] p-4 lg:p-5">
        <div className="min-w-0 space-y-4">
        <WorkstationPageTitle
          kicker="Observability"
          title="OBS 可觀測中心"
          description="用事件、時間、count、SLO 與 drilldown CTA 回答：哪裡壞、多久了、影響哪一層。"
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
              <div className="flex flex-wrap gap-2 lg:justify-end">
                <WorkstationStatusPill tone={observability.isLoading ? 'neutral' : severityTone(observability.data?.overall)}>OBS {observability.isLoading ? '載入中' : <StatusCode raw={observability.data?.overall} />}</WorkstationStatusPill>
                <WorkstationStatusPill tone={system.isLoading ? 'neutral' : system.error ? 'error' : 'ok'}>System {system.isLoading ? '載入中' : system.error ? '異常' : '連線中'}</WorkstationStatusPill>
              </div>
            </div>
          }
        />

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4">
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
              </>
            ) : null}
          </KpiCard>

          <KpiCard
            label="就緒階段"
            loading={scheduler.isLoading}
            loadingLabel="Loading readiness"
            tone={scheduler.data ? readinessTone : 'neutral'}
            // Main figure is the stage count: the gauge score is the 7-day success rate (contract), the next card's number.
            value={scheduler.data ? `${readyStageCount} / ${readinessStages.length} 通過` : '—'}
          >
            {scheduler.data ? (
              <>
                <ReadinessGauge score={readinessScore} tone={readinessTone} />
                <p className="sv-num text-xs normal-case text-muted-foreground">Readiness-gated Chain Control</p>
              </>
            ) : schedulerApiError ? (
              <span className="text-fail">Scheduler API：{schedulerApiError}</span>
            ) : null}
          </KpiCard>

          <KpiCard
            label="7 日排程成功率"
            loading={scheduler.isLoading}
            value={stats ? `${formatNumber(stats.successRate7d, 1)}%` : '—'}
          >
            {stats && (
              <>
                <span>{formatNumber(stats.active)} / {formatNumber(stats.total)} 啟用 · </span>
                <span className={stats.failed24h > 0 ? 'text-fail' : 'text-ok'}>24h 失敗 {formatNumber(stats.failed24h)} 次</span>
                {stats.missed24h ? <span className="text-fail"> · 漏跑監看 {formatNumber(stats.missed24h)} 次</span> : null}
              </>
            )}
          </KpiCard>

          <KpiCard
            label="資料品質（檢查通過率）"
            loading={dataQuality.isLoading}
            tone={dq.total ? dqTone : 'neutral'}
            value={dq.total ? `${formatNumber((dq.ok / dq.total) * 100, 0)}%` : '—'}
          >
            {dataQuality.error ? (
              <span className="text-fail">Data Quality API：{errorMessage(dataQuality.error)}</span>
            ) : dq.total ? (
              <>
                <span className="text-ok">{formatNumber(dq.ok)} 通過</span>
                {dq.warn > 0 && <span className="text-warn"> · {formatNumber(dq.warn)} 注意</span>}
                {dq.fail > 0 && <span className="text-fail"> · {formatNumber(dq.fail)} 失敗</span>}
                <span> · 更新 {twStampZoned(dataQuality.data?.generated_at)}</span>
              </>
            ) : null}
          </KpiCard>
        </div>

        <section className="min-w-0 rounded-lg border border-border bg-card p-3" aria-label="儲存容量">
          <StorageCapacityPanel report={capacity.data} loading={capacity.isLoading} error={errorMessage(capacity.error)} />
        </section>

        <ObsFold
          title="Source Gates ＆ Independent Evidence Clocks"
          subtitle={sourceSubtitle}
          segments={sourceSegments}
          extra={sourceExtra}
          failureKeys={sourceFailures}
        >
          {dataQuality.isLoading ? <SectionLoading sources="data quality" /> : (
            <>
              {dataQuality.error && <p className="flex items-center gap-1 text-xs text-fail"><StatusIcon tone="fail" />Data Quality API：{errorMessage(dataQuality.error)}</p>}
              <SourceGatesSection gates={gates} />
            </>
          )}
          <EvidenceClockPanel
            report={evidenceClocks.data}
            loading={evidenceClocks.isLoading}
            error={errorMessage(evidenceClocks.error)}
          />
        </ObsFold>

        <ObsFold
          title="Adaptive／Meta Evidence（Threshold · LinUCB · GA）"
          subtitle={`${formatNumber(adaptiveSignals.length)} 項營運訊號`}
          segments={adaptiveSegments}
          extra={observability.isLoading ? ['載入中'] : observability.error ? ['讀取失敗'] : []}
          failureKeys={adaptiveFailures}
        >
          {observability.isLoading ? (
            <WorkstationPanel title="Adaptive / Meta Evidence" kicker="threshold, bandit, GA">
              <SectionLoading sources="model events" />
            </WorkstationPanel>
          ) : <AdaptiveMetaPanel
            events={events}
            onGaReview={(action, level) => gaReview.mutate({ action, level })}
            gaReviewPending={gaReview.isPending}
            gaReviewError={gaReview.error ? (gaReview.error as Error).message : null}
          />}
        </ObsFold>

        <ObsFold
          title="Daily Readiness 執行鏈 ＆ Scheduler Governance"
          subtitle={`${formatNumber(jobs.length)} 個排程`}
          segments={chainSegments}
          extra={scheduler.isLoading ? ['載入中'] : schedulerApiError ? ['讀取失敗'] : []}
          failureKeys={chainFailures}
        >
          {(open) => (<>
          <div>
            <p className="text-xs text-muted-foreground">full rows, not fake tabs</p>
            <h3 className="break-words text-[15px] font-semibold text-foreground">Operational Drilldown / 維運追蹤</h3>
          </div>
          <div className="flex flex-wrap items-center justify-between gap-3">
            <p className="text-xs leading-5 text-slate-400">
              Scheduler row 直接顯示 root cause、發生時間與可能影響；OBS 不再另外維護重複的事件收件匣。
            </p>
            <a href="/scheduler" className="inline-flex items-center gap-1 rounded border border-sky-500/25 bg-sky-500/10 px-3 py-1.5 sv-num text-xs text-sky-200 hover:border-sky-300/50">
              Scheduler <ExternalLink className="h-3 w-3" />
            </a>
          </div>
          {scheduler.isLoading ? (
            <WorkstationPanel title="Execution chain" kicker="scheduler">
              <SectionLoading sources="scheduler" />
            </WorkstationPanel>
          ) : (
            <ExecutionChainPanel jobs={jobs} isFetching={scheduler.isFetching}
              dataUpdatedAt={scheduler.dataUpdatedAt} apiError={schedulerApiError}
              governance={scheduler.data?.governance} visible={open} />
          )}
          </>)}
        </ObsFold>
        </div>
      </div>
    </AppShell>
  )
}
