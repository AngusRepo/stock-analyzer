import { jobErrorText, jobSummaryText } from '@/lib/humanLabels'
import { eveningClosureDisplay } from './eveningClosureDisplay'
import { postcloseDispatchLabel, withPostcloseDispatchWait } from './postcloseDispatchWait'
import { isMissedWatchdog } from './missedWatchdog'
import { useEffect, useMemo, useRef, useState } from 'react'
import type { LucideIcon } from 'lucide-react'
import {
  Activity,
  AlertTriangle,
  Archive,
  BarChart3,
  BookOpenCheck,
  BrainCircuit,
  Check,
  CircleGauge,
  CircleHelp,
  Database,
  FileCheck2,
  GitBranch,
  Hourglass,
  Layers3,
  Link2,
  LoaderCircle,
  Microscope,
  Minus,
  MoonStar,
  Radar,
  RefreshCw,
  ScanSearch,
  Settings2,
  ShieldCheck,
  Target,
  Waypoints,
  Workflow,
  Wrench,
  X,
  Zap,
} from 'lucide-react'
import type { SchedulerJob, SchedulerStatus } from '@/lib/api'
import { buildAttemptAwareJobMap } from './executionChainAttemptState'
import { attentionSkipReason, finalizerInterruptedReason } from '@/lib/schedulerDisplay'
import StandaloneJobRegistry, { isRetiredRegistryJob } from './StandaloneJobRegistry'
import JobRunTiming from './JobRunTiming'
import DailyReadinessBoard from './DailyReadinessBoard'
import { pipelinePreparationLabel, PipelinePhaseDetails, SchedulerStageCard } from '../SchedulerPipelineChain'
import { dailyPhaseForStage, PREMARKET_READINESS_IDS } from './dailyReadinessPhases'
import { FINLAB_STAGE_CARDS, expandFinlabStages, finlabStageCards } from '@/lib/finlabStageCards'
import { PIPELINE_STAGE_CARDS, expandPipelineStages, pipelineStageCards, pipelineRunSummary } from '@/lib/pipelineStageCards'
import './ExecutionChainPanel.css'
import { clipErrorText } from '@/lib/errorPreview'

type VisualStatus = 'completed' | 'noop' | 'running' | 'waiting' | 'blocked' | 'out_of_window' | 'not_started' | 'skipped' | 'stale' | 'attention'

type StageDefinition = {
  id: string
  label: string
  icon: LucideIcon
  optional?: boolean
  dependsOn?: string
}

type ChainBranch = {
  id: string
  label: string
  description: string
  anchorId: string
  relation: 'evidence' | 'shared_context'
  columns: string[][]
}

type ChainScope = {
  id: 'daily_readiness' | 'intraday' | 'weekly' | 'monthly'
  label: string
  title: string
  description: string
  relation: 'event' | 'mixed'
  columns: string[][]
  orchestratorId?: string
  branches?: ChainBranch[]
}

const STAGES: Record<string, StageDefinition> = {
  ...Object.fromEntries(FINLAB_STAGE_CARDS.map(card => [card.id, { id: card.id, label: card.label, icon: Database }])),
  'market-close-refresh': { id: 'market-close-refresh', label: 'Close refresh', icon: RefreshCw },
  'evening-chain': { id: 'evening-chain', label: 'Evening root', icon: Link2 },
  'finlab-v4-backfill': { id: 'finlab-v4-backfill', label: 'FinLab canonical', icon: Database },
  'finlab-backfill-watchdog': { id: 'finlab-backfill-watchdog', label: 'FinLab watchdog', icon: Radar, optional: true },
  update: { id: 'update', label: 'Market update', icon: BarChart3 },
  'indicator-queue': { id: 'indicator-queue', label: 'Indicator queue', icon: CircleGauge },
  screener: { id: 'screener', label: 'Screener', icon: ScanSearch },
  'regime-compute': { id: 'regime-compute', label: 'HMM regime', icon: Activity },
  'allocator-ev-readiness': { id: 'allocator-ev-readiness', label: 'Allocator EV', icon: CircleGauge },
  'strategy-learning-mature-evidence': { id: 'strategy-learning-mature-evidence', label: '成熟策略證據', icon: BookOpenCheck },
  ...Object.fromEntries(PIPELINE_STAGE_CARDS.map(card => [card.id, { id: card.id, label: card.label, icon: card.id === 'pipeline-l3' ? BrainCircuit : Layers3 }])),
  pipeline: { id: 'pipeline', label: 'Pipeline · 整體進度', icon: Workflow },
  'ml-predict': { id: 'ml-predict', label: 'ML Predict · L3 預測', icon: BrainCircuit },
  recommendation: { id: 'recommendation', label: 'Recommendation · L4 推薦', icon: Target },
  'post-pipeline-chain': { id: 'post-pipeline-chain', label: 'Pipeline callback', icon: GitBranch },
  'dataset-snapshot-export': { id: 'dataset-snapshot-export', label: 'Research snapshot', icon: Database },
  'allocator-ev-feature-snapshot-backfill': { id: 'allocator-ev-feature-snapshot-backfill', label: 'EV feature snapshot', icon: Database },
  'verify-v2': { id: 'verify-v2', label: 'Verify', icon: ShieldCheck },
  'post-verify-chain': { id: 'post-verify-chain', label: 'Verify callback', icon: GitBranch },
  'allocator-ev-lifecycle-watchdog': { id: 'allocator-ev-lifecycle-watchdog', label: 'EV lifecycle', icon: Radar, optional: true },
  'model-ic-rolling': { id: 'model-ic-rolling', label: 'Model IC rolling', icon: Activity },
  'linucb-reward-ledger': { id: 'linucb-reward-ledger', label: 'Reward ledger', icon: BookOpenCheck },
  adapt: { id: 'adapt', label: 'Adapt params', icon: Settings2 },
  'paper-active-postmarket': { id: 'paper-active-postmarket', label: 'Paper active', icon: Zap, optional: true },
  'obsidian-sync': { id: 'obsidian-sync', label: 'Obsidian sync', icon: Archive, optional: true },
  'meta-learning-shadow': { id: 'meta-learning-shadow', label: 'Meta shadow', icon: MoonStar, optional: true },
  'strategy-learning': { id: 'strategy-learning', label: 'Strategy learning', icon: BrainCircuit, optional: true },
  'evening-closure': { id: 'evening-closure', label: '全鏈完成收據', icon: FileCheck2, dependsOn: 'strategy-learning' },
  'morning-setup': { id: 'morning-setup', label: 'Morning setup', icon: Settings2 },
  'pre-market-warmup': { id: 'pre-market-warmup', label: 'Pre-market', icon: CircleGauge },
  'intraday-check': { id: 'intraday-check', label: 'Intraday check', icon: Radar },
  'rescore-10': { id: 'rescore-10', label: '10:00 re-score', icon: BarChart3 },
  'rescore-11': { id: 'rescore-11', label: '11:00 re-score', icon: BarChart3 },
  'rescore-12': { id: 'rescore-12', label: '12:00 re-score', icon: BarChart3 },
  'rescore-1230': { id: 'rescore-1230', label: '12:30 re-score', icon: BarChart3 },
  'eod-exit': { id: 'eod-exit', label: 'EOD exit', icon: Target },
  'post-close-price-refresh': { id: 'post-close-price-refresh', label: 'Close price', icon: RefreshCw },
  'daily-snapshot': { id: 'daily-snapshot', label: 'Daily snapshot', icon: Database },
  'us-leading': { id: 'us-leading', label: 'US leading', icon: Activity },
  'news-analyst': { id: 'news-analyst', label: 'News analyst', icon: Microscope },
  'premarket-evidence-watchdog': { id: 'premarket-evidence-watchdog', label: '盤前鏈監看', icon: Radar, optional: true },
  'external-evidence': { id: 'external-evidence', label: 'External evidence', icon: Layers3 },
  'artifact-reconcile': { id: 'artifact-reconcile', label: 'Artifact reconcile', icon: Archive },
  'legacy-hot-data-retirement': { id: 'legacy-hot-data-retirement', label: 'Hot-data retire', icon: Archive, optional: true },
  'legacy-evidence-migration': { id: 'legacy-evidence-migration', label: 'Evidence migrate', icon: Database, optional: true },
  'legacy-strategy-evidence-migration': { id: 'legacy-strategy-evidence-migration', label: 'Strategy migrate', icon: Database, optional: true },
  'd1-evidence-scrub': { id: 'd1-evidence-scrub', label: 'D1 scrub', icon: Wrench, optional: true },
  'r2-retention-sweep': { id: 'r2-retention-sweep', label: 'R2 retention', icon: Archive, optional: true },
  'orphan-reachability-gc': { id: 'orphan-reachability-gc', label: 'Reachability GC', icon: Wrench, optional: true },
  'storage-health-check': { id: 'storage-health-check', label: 'Storage health', icon: ShieldCheck },
  'weekly-backtest': { id: 'weekly-backtest', label: 'Validation / MC', icon: BarChart3 },
  'alpha-quality': { id: 'alpha-quality', label: 'Alpha quality', icon: Activity },
  'weekly-audit': { id: 'weekly-audit', label: 'Weekly audit', icon: ShieldCheck },
  'weekly-readiness': { id: 'weekly-readiness', label: 'Weekly root', icon: Link2 },
  'storage-integrity-audit': { id: 'storage-integrity-audit', label: 'Storage integrity', icon: ShieldCheck },
  'model-ic-full-check': { id: 'model-ic-full-check', label: 'Model IC full', icon: Activity },
  'weekly-cleanup': { id: 'weekly-cleanup', label: 'Weekly cleanup', icon: Archive },
  'weekly-optuna': { id: 'weekly-optuna', label: 'Drift research', icon: Microscope, optional: true },
  'adaptive-meta-policy-replay': { id: 'adaptive-meta-policy-replay', label: 'Meta replay', icon: BrainCircuit, optional: true },
  's12-smcvwap-calibration': { id: 's12-smcvwap-calibration', label: 'S12 calibration', icon: Settings2, optional: true },
  'linucb-multiplier-replay': { id: 'linucb-multiplier-replay', label: 'LinUCB replay', icon: BrainCircuit, optional: true },
  'active8-oof-daily': { id: 'active8-oof-daily', label: 'Active-8 daily evidence', icon: Layers3 },
  'active8-oof-weekly': { id: 'active8-oof-weekly', label: 'Active-8 weekly cohort / validation-release', icon: Layers3 },
  'sector-leaders': { id: 'sector-leaders', label: 'Sector leaders', icon: Target, optional: true },
  'monthly-strategy-mining': { id: 'monthly-strategy-mining', label: 'Strategy mining', icon: ScanSearch },
  'monthly-readiness': { id: 'monthly-readiness', label: 'Monthly root', icon: Link2 },
  'monthly-optuna': { id: 'monthly-optuna', label: 'Monthly search', icon: Microscope },
  'active8-oof-monthly': { id: 'active8-oof-monthly', label: 'Active-8 monthly release / validation', icon: Layers3 },
}

const SCOPES: ChainScope[] = [
  {
    id: 'daily_readiness',
    label: 'Daily readiness',
    title: 'Daily readiness execution chain',
    description: '晚間資料、模型驗證與次日盤前準備分段查看；狀態與日期以各階段執行收據為準。',
    relation: 'event',
    orchestratorId: 'evening-chain',
    columns: [
      ['market-close-refresh'],
      ['finlab-v4-backfill', 'finlab-backfill-watchdog'],
      ['update'],
      ['indicator-queue'],
      ['regime-compute'],
      ['strategy-learning-mature-evidence'],
      ['screener'],
      ['allocator-ev-readiness'],
      ['pipeline'],
      ['ml-predict'],
      ['post-pipeline-chain'],
      ['allocator-ev-feature-snapshot-backfill'],
      ['verify-v2'],
      ['post-verify-chain'],
      ['model-ic-rolling'],
      ['linucb-reward-ledger'],
      ['adapt'],
      ['paper-active-postmarket'],
      ['obsidian-sync'],
      ['meta-learning-shadow', 'strategy-learning'],
      ['evening-closure'],
      ['us-leading', 'news-analyst'],
      ['morning-setup'],
      ['recommendation'],
      ['pre-market-warmup'],
    ],
    branches: [
      {
        id: 'premarket-chain-watchdog',
        label: '盤前鏈監看',
        description: '定期檢查盤前事件鏈並恢復未完成階段；等待下游期間不代表持續運算。',
        anchorId: 'news-analyst',
        relation: 'shared_context',
        columns: [['premarket-evidence-watchdog']],
      },
      {
        id: 'post-close-evidence-extension',
        label: 'Post-close evidence extension',
        description: 'Detached compute snapshot 完成後，以 durable ticket 事件接續 Active-8 daily evidence；不等待固定 watchdog，也不執行 retrain。',
        anchorId: 'post-pipeline-chain',
        relation: 'evidence',
        columns: [
          ['dataset-snapshot-export'],
          ['active8-oof-daily'],
        ],
      },
      {
        id: 'allocator-ev-lifecycle-recovery',
        label: 'Allocator EV lifecycle recovery',
        description: '獨立每 10 分鐘檢查 replay maturity 與 lineage；不是 Verify callback 的下游，也不代表主鏈可越過 blocker。',
        anchorId: 'allocator-ev-readiness',
        relation: 'shared_context',
        columns: [
          ['allocator-ev-lifecycle-watchdog'],
        ],
      },
    ],
  },
  {
    id: 'intraday',
    label: 'Intraday guard',
    title: 'Intraday execution & account chain',
    description: '盤中執行、持倉保護與收盤帳務。US、新聞及盤前定案請查看 Daily readiness。',
    relation: 'mixed',
    columns: [
      ['intraday-check'],
      ['eod-exit'],
      ['post-close-price-refresh'],
      ['daily-snapshot'],
    ],
    branches: [
      {
        id: 'intraday-rescore-spots',
        label: 'Intraday Re-score branch',
        description: '10:00 / 11:00 / 12:00 / 12:30；與 heartbeat 共用持倉與 broker quotes，但由獨立排程觸發。',
        anchorId: 'intraday-check',
        relation: 'shared_context',
        columns: [
          ['rescore-10'],
          ['rescore-11'],
          ['rescore-12'],
          ['rescore-1230'],
        ],
      },
    ],
  },
  {
    id: 'weekly',
    label: 'Weekly research',
    title: 'Weekly validation & research chain',
    description: 'Point-in-time validation, adaptive research, calibration, and approval-gated retrain evidence.',
    orchestratorId: 'weekly-readiness',
    relation: 'mixed',
    columns: [
      ['weekly-audit', 'storage-integrity-audit', 'model-ic-full-check'],
      ['weekly-backtest', 'alpha-quality', 'active8-oof-weekly'],
      ['weekly-optuna', 'sector-leaders'],
      ['adaptive-meta-policy-replay', 's12-smcvwap-calibration', 'linucb-multiplier-replay'],
      ['weekly-cleanup'],
    ],
  },
  {
    id: 'monthly',
    label: 'Monthly artifact',
    title: 'Monthly artifact chain',
    orchestratorId: 'monthly-readiness',
    description: '策略挖掘、搜尋與 Active-8 月度 full-fit／ensemble validation；weekly 與 monthly 都可在整合 bundle 通過時 promotion。',
    relation: 'mixed',
    columns: [
      ['monthly-strategy-mining'],
      ['monthly-optuna'],
      ['active8-oof-monthly'],
    ],
  },
]

function scopeExecutionStageIds(scope: ChainScope): string[] {
  return [
    ...scope.columns.flat(),
    ...(scope.branches ?? []).flatMap((branch) => branch.columns.flat()),
  ]
}

function scopeStageIds(scope: ChainScope): string[] {
  return [
    ...(scope.orchestratorId ? [scope.orchestratorId] : []),
    ...scopeExecutionStageIds(scope),
  ]
}

const MAPPED_JOB_IDS = new Set(SCOPES.flatMap(scopeStageIds))

function duplicateScopeJobIds(scopes: ChainScope[]): string[] {
  const owners = new Map<string, string[]>()
  for (const scope of scopes) {
    for (const jobId of scopeStageIds(scope)) {
      owners.set(jobId, [...(owners.get(jobId) ?? []), scope.id])
    }
  }
  return [...owners.entries()]
    .filter(([, scopeIds]) => new Set(scopeIds).size > 1)
    .map(([jobId]) => jobId)
    .sort()
}

const DUPLICATE_SCOPE_JOB_IDS = duplicateScopeJobIds(SCOPES)
if (DUPLICATE_SCOPE_JOB_IDS.length > 0) {
  throw new Error(`scheduler DAG jobs assigned to multiple cadence scopes: ${DUPLICATE_SCOPE_JOB_IDS.join(',')}`)
}

const STATUS_LABEL: Record<VisualStatus, string> = {
  stale: '待確認',
  completed: 'Completed',
  noop: 'Checked · no action',
  running: 'Running',
  waiting: 'Waiting',
  blocked: 'Blocked',
  out_of_window: 'Not in window',
  not_started: 'Not started',
  skipped: 'Skipped',
  attention: 'Skipped · 未正式執行',
}

const STATUS_ICON: Record<VisualStatus, LucideIcon> = {
  stale: CircleHelp,
  completed: Check,
  noop: Check,
  running: LoaderCircle,
  waiting: Hourglass,
  blocked: X,
  out_of_window: Minus,
  not_started: CircleHelp,
  skipped: Minus,
  attention: AlertTriangle,
}

function isAllocatorSafeAbstention(job?: SchedulerJob): boolean {
  if (!job || job.id !== 'allocator-ev-readiness' || job.lastStatus !== 'failed') return false
  const evidence = [job.lastError, job.summary, ...(job.details ?? [])]
    .filter(Boolean)
    .join(' ')
  return /no_validated_expected_return_lane|no_eligible_owner|expected_return_serving_state=no_eligible_owner/i.test(evidence)
}

function isExpectedEvidenceNoop(job?: SchedulerJob): boolean {
  if (!job || job.lastStatus !== 'skip') return false
  const evidence = [job.lastError, job.summary, ...(job.details ?? [])]
    .filter(Boolean)
    .join(' ')
  if (job.id === 'allocator-ev-feature-snapshot-backfill') {
    return /not applicable: Active8 evidence-only authority attested[\s\S]*actionable=0[\s\S]*production_effect=0/i.test(evidence)
  }
  if (job.id === 'verify-v2') {
    return /pending predictions do not yet have five stock-specific trading sessions[\s\S]*verified=0/i.test(evidence)
  }
  return false
}

export function visualStatus(job?: SchedulerJob): VisualStatus {
  if (!job) return 'not_started'
  if (job.stageVisualStatus) return job.stageVisualStatus
  if (job.lastStatus === 'success') return 'completed'
  // Should-have-run work: never the neutral skipped look, and never counted as done.
  if (attentionSkipReason(job)) return 'attention'
  // Waiting on a finalizer that was cut off: needs a look, not a calm wait.
  if (finalizerInterruptedReason(job)) return 'attention'
  if (isAllocatorSafeAbstention(job)) return 'noop'
  if (isExpectedEvidenceNoop(job)) return 'noop'
  if (job.id === 'intraday-check' && job.lastStatus === 'skip') return 'noop'
  if (job.lastStatus === 'running') return 'running'
  if (job.lastStatus === 'waiting') return 'waiting'
  if (job.lastStatus === 'blocked') return 'blocked'
  if (job.lastStatus === 'failed') return 'blocked'
  if (job.lastStatus === 'sleep') return 'out_of_window'
  if (job.lastStatus === 'skip') return 'skipped'
  return 'not_started'
}

function formatReplayDate(runDate?: string | null): string {
  if (!runDate) return ''
  const parts = /^(\d{4})-(\d{2})-(\d{2})$/.exec(runDate)
  if (!parts) return runDate
  return `${Number(parts[2])}/${Number(parts[3])}`
}

function statusLabel(job?: SchedulerJob): string {
  if (job?.finlabPhase && job.summary.startsWith('無階段紀錄')) return '無階段紀錄'
  if (job?.lastStatus === 'blocked') return job.id === 'evening-closure' ? '全鏈中止' : '上游阻擋 · 未執行'
  if (finalizerInterruptedReason(job)) return '留意 · 收尾中斷'
  const label = STATUS_LABEL[visualStatus(job)]
  if (isAllocatorSafeAbstention(job)) return 'Checked · safe abstention'
  if (isExpectedEvidenceNoop(job)) {
    return job?.id === 'verify-v2' ? 'Checked · awaiting maturity' : 'Checked · not applicable'
  }
  if (job?.recoveredFromStatus === 'failed' && job.lastStatus === 'success') {
    const replay = job.statusScope === 'historical_replay' && job.statusRunDate ? `Historical replay \u00b7 ${formatReplayDate(job.statusRunDate)} \u00b7 ` : ''
    return `${replay}Recovered`
  }
  if (job?.statusScope !== 'historical_replay' || !job.statusRunDate) return label
  return `Historical replay · ${formatReplayDate(job.statusRunDate)} · ${label}`
}

function runtimeEvidence(job?: SchedulerJob): string {
  if (!job) return 'no runtime evidence'
  if (job.lastRun && job.lastRun !== 'N/A') {
    return `${job.lastRunBasis === 'started' ? 'Started ' : ''}${job.lastRun}`
  }
  return job.nextRun || 'no runtime evidence'
}

function StageStatusMarker({ status }: { status: VisualStatus }) {
  const StatusIcon = STATUS_ICON[status]
  return <span className="obs-chain__state-mark" aria-hidden="true">
    <StatusIcon />
  </span>
}

function statusPriority(status: VisualStatus): number {
  if (status === 'blocked') return 0
  if (status === 'running') return 1
  if (status === 'waiting') return 2
  if (status === 'completed' || status === 'noop') return 3
  if (status === 'out_of_window') return 4
  if (status === 'not_started') return 5
  return 5
}

const ORCHESTRATOR_STAGE_HINTS: Array<[RegExp, string]> = [
  [/strategy-learning-mature-evidence|mature evidence/i, 'strategy-learning-mature-evidence'],
  [/strategy-learning/i, 'strategy-learning'],
  [/meta(?:-| )learning/i, 'meta-learning-shadow'],
  [/obsidian/i, 'obsidian-sync'],
  [/paper(?:-| )active/i, 'paper-active-postmarket'],
  [/adapt/i, 'adapt'],
  [/reward ledger|linucb/i, 'linucb-reward-ledger'],
  [/model ic|rolling ic/i, 'model-ic-rolling'],
  [/post(?:-| )verify/i, 'post-verify-chain'],
  [/verify/i, 'verify-v2'],
  [/snapshot callback|post(?:-| )pipeline|allocator snapshot/i, 'post-pipeline-chain'],
  [/pipeline/i, 'pipeline'],
  [/allocator ev readiness/i, 'allocator-ev-readiness'],
  [/regime/i, 'regime-compute'],
  [/screener/i, 'screener'],
  [/indicator/i, 'indicator-queue'],
  [/market data|market update|source readiness/i, 'update'],
  [/finlab/i, 'finlab-v4-backfill'],
]

export function inferOrchestratorStage(summary?: string | null): string | null {
  const normalized = String(summary ?? '').trim()
  if (!normalized) return null
  return ORCHESTRATOR_STAGE_HINTS.find(([pattern]) => pattern.test(normalized))?.[1] ?? null
}

export function connectorStatus(previousJobs: Array<SchedulerJob | undefined>, nextJobs: Array<SchedulerJob | undefined>): VisualStatus {
  const previous = previousJobs.map(visualStatus)
  const next = nextJobs.map(visualStatus)
  if (previous.includes('blocked')) return 'blocked'
  if (previous.includes('running') || next.includes('running')) return 'running'
  if (previous.includes('attention')) return 'attention'
  // Skips pass the flow on only next to real work; an all-skipped column completed nothing.
  if (previous.length > 0 && previous.every((status) => status === 'skipped')) return 'skipped'
  if (previous.length > 0 && previous.every((status) => status === 'completed' || status === 'noop' || status === 'skipped')) return 'completed'
  if (next.includes('waiting')) return 'waiting'
  return 'not_started'
}

function stageDetails(job?: SchedulerJob): string[] {
  if (!job) return []
  const details = Array.isArray(job.details) ? job.details.filter(Boolean) : []
  return details.slice(0, 8)
}

function formatUpdatedAt(value: number): string {
  if (!value) return 'waiting for API'
  return new Intl.DateTimeFormat('zh-TW', {
    timeZone: 'Asia/Taipei', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
  }).format(new Date(value))
}

function statusSummary(job?: SchedulerJob): string {
  if (!job) return '正式 API 尚未回傳此 job。'
  if (isAllocatorSafeAbstention(job)) {
    return `No validated Fusion owner; BUY/allocation remains fail-closed. ${jobSummaryText(job)}`.trim()
  }
  if (job.lastError) return jobErrorText(job)
  if (job.summary) return jobSummaryText(job)
  if (job.lastStatus === 'running') return '已收到 start/trigger evidence，等待 final callback。'
  if (job.lastStatus === 'waiting') return '等待 upstream callback 或 readiness gate。'
  if (job.lastStatus === 'success') return 'Final callback 已完成並寫入 scheduler log。'
  if (job.lastStatus === 'sleep') return '目前不在執行窗口。'
  return '目前沒有新的 runtime evidence。'
}

function JobStatusSummary({ job, fallback }: { job?: SchedulerJob; fallback?: string }) {
  const summary = job ? statusSummary(job) : (fallback ?? 'No runtime evidence.')
  if (!job?.lastError) return <p className="obs-chain__summary">{summary}</p>
  if (isAllocatorSafeAbstention(job)) return <p className="obs-chain__summary">{summary}</p>

  return (
    // 長錯誤：600 字內全文換行顯示（手機可讀）；超過才截斷並註明全文字數，全文在 title。不收合、不開內捲軸。
    <div className="obs-chain__error-log" role="group" aria-label="Error log">
      <strong>Error log</strong>
      <p className="obs-chain__error-preview" title={summary}>{clipErrorText(summary).text}</p>
    </div>
  )
}


// 面板每個 scope 實際顯示的 job（attempt-aware、FinLab／Pipeline 分卡、收尾收據）；OBS 折疊帶徽章共用同一份。
function scopeDisplayJobMap(jobMap: Map<string, SchedulerJob>, scope: ChainScope): Map<string, SchedulerJob> {
  // Morning receipts belong to their own trade date, not the previous evening root attempt.
  const attemptScope = scope.id === 'daily_readiness'
    ? { ...scope, columns: scope.columns.filter(column => !column.some(id => PREMARKET_READINESS_IDS.has(id))) } : scope
  const attemptAware = buildAttemptAwareJobMap(jobMap, attemptScope, inferOrchestratorStage)
  const next = new Map(attemptAware)
  if (scope.id === 'daily_readiness') {
    finlabStageCards(next.get('finlab-v4-backfill')).forEach(job => next.set(job.id, job))
    pipelineStageCards(jobMap.get('pipeline')).forEach(job => next.set(job.id, job))
    const rootClosure = next.get('evening-chain')
    if (rootClosure) {
      next.set('evening-closure', eveningClosureDisplay(rootClosure))
    }
    const dispatchLabel = postcloseDispatchLabel(rootClosure)
    next.forEach((job, id) => {
      if (dailyPhaseForStage(id) === 'evidence') next.set(id, withPostcloseDispatchWait(job, dispatchLabel))
    })
  }
  scopeExecutionStageIds(scope).forEach((id) => {
    const definition = STAGES[id]
    const job = next.get(id)
    const upstream = definition?.dependsOn ? next.get(definition.dependsOn) : undefined
    if (!job || !upstream || job.lastStatus !== 'sleep' || !['running', 'failed', 'waiting'].includes(upstream.lastStatus)) return
    next.set(id, {
      ...job,
      lastStatus: 'waiting',
      summary: `Waiting for ${definition.dependsOn} terminal callback`,
      summaryZh: undefined,
      statusScope: upstream.statusScope,
      statusRunDate: upstream.statusRunDate,
      displayNote: 'Callback-owned downstream stage has not started because its upstream owner is not complete.',
    })
  })
  return next
}

function scopeDisplayStageIds(scope: ChainScope): string[] {
  return scope.id === 'daily_readiness' ? scopeExecutionStageIds(scope).flatMap(expandFinlabStages).flatMap(expandPipelineStages) : scopeExecutionStageIds(scope)
}

/** 面板實際顯示的狀態：各 scope 的階段＋父層編排（attempt-aware），再加上獨立排程登記表裡顯示的 job（不含已退役）。 */
export function chainDisplayStatuses(jobs: SchedulerJob[]): Array<{ id: string; status: VisualStatus }> {
  const jobMap = new Map(jobs.map((job) => [job.id, job]))
  const out: Array<{ id: string; status: VisualStatus }> = []
  for (const scope of SCOPES) {
    const display = scopeDisplayJobMap(jobMap, scope)
    const ids = [...(scope.orchestratorId ? [scope.orchestratorId] : []), ...scopeDisplayStageIds(scope)]
    for (const id of ids) {
      const job = display.get(id)
      if (job) out.push({ id, status: visualStatus(job) })
    }
  }
  for (const job of jobs) {
    // Same filter as StandaloneJobRegistry: a retired job is not shown, so it does not count either.
    if (!MAPPED_JOB_IDS.has(job.id) && !isRetiredRegistryJob(job)) out.push({ id: job.id, status: visualStatus(job) })
  }
  return out
}

export function schedulerRefreshInterval(jobs?: SchedulerJob[]): number {
  return jobs?.some((job) => job.lastStatus === 'running') ? 10_000 : 15_000
}

export default function ExecutionChainPanel({
  jobs,
  isFetching,
  dataUpdatedAt,
  apiError,
  governance,
  visible = true,
}: {
  jobs: SchedulerJob[]
  isFetching: boolean
  dataUpdatedAt: number
  apiError?: string | null
  governance?: SchedulerStatus['governance']
  /** OBS 把面板放在折疊帶裡；收合時量不到寬度，展開時要重量一次。 */
  visible?: boolean
}) {
  const [scopeId, setScopeId] = useState<ChainScope['id']>('daily_readiness')
  const [selectedId, setSelectedId] = useState<string | null>(null)
  const [justCompleted, setJustCompleted] = useState<Set<string>>(new Set())
  const previousStatuses = useRef<Record<string, SchedulerJob['lastStatus']>>({})
  const viewportRef = useRef<HTMLDivElement | null>(null)

  const jobMap = useMemo(() => new Map(jobs.map((job) => [job.id, job])), [jobs])
  const scope = SCOPES.find((item) => item.id === scopeId) ?? SCOPES[0]
  const scopedJobMap = useMemo(() => scopeDisplayJobMap(jobMap, scope), [jobMap, scope])
  const stageIds = scopeDisplayStageIds(scope)
  const orchestratorJob = scope.orchestratorId ? scopedJobMap.get(scope.orchestratorId) : undefined
  const orchestratorStatus = visualStatus(orchestratorJob)
  const scopeJobs = stageIds.map((id) => scopedJobMap.get(id))
  const availableJobs = scopeJobs.filter((job): job is SchedulerJob => Boolean(job))
  // A screener whose finalizer was cut off is where the chain stopped, ahead of later waiting steps.
  const currentJob = availableJobs.find((job) => finalizerInterruptedReason(job))
    ?? [...availableJobs]
    .filter((job) => ['running', 'blocked', 'waiting'].includes(visualStatus(job)) && !isMissedWatchdog(job))
    .sort((a, b) => statusPriority(visualStatus(a)) - statusPriority(visualStatus(b)))[0]
    ?? [...availableJobs].reverse().find((job) => visualStatus(job) === 'completed')
    ?? availableJobs[0]
  const currentId = currentJob?.id ?? stageIds[0]
  const currentStatus = visualStatus(currentJob)
  const CurrentStatusIcon = STATUS_ICON[currentStatus]
  const currentCue = currentStatus === 'running'
    ? 'Running now'
    : currentStatus === 'blocked'
      ? 'Blocked here'
      : currentStatus === 'waiting'
        ? 'Waiting next'
        : currentStatus === 'attention'
          ? 'Needs attention'
        : 'No active runtime · latest checkpoint'
  const selectedJob = scopedJobMap.get(selectedId ?? currentId)
  const selectedDefinition = STAGES[selectedId ?? currentId] ?? STAGES[currentId]

  const expectedJobs = scopeJobs.filter((job): job is SchedulerJob => Boolean(
    job && visualStatus(job) !== 'skipped' && !STAGES[job.id]?.optional,
  ))
  // Missing receipts count as incomplete; do not silently shrink the daily denominator.
  const progressJobs = scope.id === 'daily_readiness' ? scope.columns.flat().flatMap(expandFinlabStages).flatMap(expandPipelineStages).map(id=>scopedJobMap.get(id))
    : expectedJobs.length > 0 ? expectedJobs : scopeJobs.filter((job): job is SchedulerJob => Boolean(job))
  const completedCount = progressJobs.filter((job) => ['completed', 'noop'].includes(visualStatus(job))).length
  const progress = progressJobs.length > 0 ? Math.round((completedCount / progressJobs.length) * 100) : 0
  const running = scopeJobs.some((job) => job?.lastStatus === 'running') || orchestratorJob?.lastStatus === 'running'
  const blockedCurrent = visualStatus(currentJob) === 'blocked'
  const progressBlocked = blockedCurrent || orchestratorStatus === 'blocked'
  const progressActive = running || progressBlocked

  const currentStageIndex = Math.max(0, stageIds.indexOf(currentId))
  const mainStageCount = scope.columns.flat().length
  const branchStageCount = (scope.branches ?? []).flatMap((branch) => branch.columns.flat()).length

  useEffect(() => {
    const nextStatuses = Object.fromEntries(jobs.map((job) => [job.id, job.lastStatus]))
    const completed = jobs
      .filter((job) => previousStatuses.current[job.id] && previousStatuses.current[job.id] !== 'success' && job.lastStatus === 'success')
      .map((job) => job.id)
    previousStatuses.current = nextStatuses
    if (!completed.length) return
    setJustCompleted(new Set(completed))
    const timer = window.setTimeout(() => setJustCompleted(new Set()), 1_600)
    return () => window.clearTimeout(timer)
  }, [jobs])

  useEffect(() => {
    setSelectedId(currentId)
  }, [scopeId, currentId])

  useEffect(() => {
    if (!visible) return
    const timer = window.setTimeout(() => {
      const viewport = viewportRef.current
      const stage = viewport?.querySelector<HTMLElement>(`[data-chain-stage="${currentId}"]`)
      if (!viewport || !stage) return

      if (viewport.scrollWidth <= viewport.clientWidth + 1) {
        viewport.scrollLeft = 0
        return
      }

      const viewportBounds = viewport.getBoundingClientRect()
      const stageBounds = stage.getBoundingClientRect()
      const edgePadding = 24
      const isVisible = stageBounds.left >= viewportBounds.left + edgePadding
        && stageBounds.right <= viewportBounds.right - edgePadding
      if (isVisible) return

      const stageCenter = stageBounds.left - viewportBounds.left
        + viewport.scrollLeft
        + stageBounds.width / 2
      const maxScrollLeft = viewport.scrollWidth - viewport.clientWidth
      viewport.scrollTo({
        left: Math.max(0, Math.min(stageCenter - viewport.clientWidth / 2, maxScrollLeft)),
        behavior: 'smooth',
      })
    }, 120)
    return () => window.clearTimeout(timer)
  }, [scopeId, currentId, visible])

  return (
    <section className={`obs-chain is-${scope.id}`} aria-labelledby="obs-chain-title">
      <div className="obs-chain__header">
        <div className="obs-chain__heading">
          <div className="obs-chain__heading-icon"><Waypoints aria-hidden="true" /></div>
          <div>
            <p className="obs-chain__kicker">Execution chain</p>
            <h3 id="obs-chain-title">{scope.title}</h3>
            <p>{scope.description}</p>
          </div>
        </div>
        <div className="obs-chain__live" aria-live="polite">
          <div className={`obs-chain__live-dot ${isFetching ? 'is-fetching' : ''}`} />
          <div>
            <strong>{apiError ? 'API unavailable' : isFetching ? 'Syncing callback state' : 'Callback sync active'}</strong>
            <span className="sv-num">{apiError ?? `active 10s · idle 15s · ${formatUpdatedAt(dataUpdatedAt)}`}</span>
          </div>
        </div>
      </div>

      <div className="obs-chain__toolbar">
        <div className="obs-chain__scopes" role="tablist" aria-label="Scheduler execution scope">
          {SCOPES.map((item) => (
            <button
              key={item.id}
              type="button"
              role="tab"
              aria-selected={item.id === scopeId}
              className={item.id === scopeId ? 'is-active' : ''}
              onClick={() => setScopeId(item.id)}
            >
              {item.label}
            </button>
          ))}
        </div>
        <div className="obs-chain__toolbar-meta">
          <button
            type='button'
            className={`obs-chain__runtime is-${currentStatus}`}
            onClick={() => setSelectedId(currentId)}
            aria-label={`${currentCue}: ${currentJob?.name ?? currentId}`}
          >
            <span className='obs-chain__runtime-icon'><CurrentStatusIcon aria-hidden='true' /></span>
            <span>
              <small>{currentCue}</small>
              <strong>{currentJob?.name ?? STAGES[currentId]?.label ?? currentId}</strong>
            </span>
            <em>{statusLabel(currentJob)}</em>
          </button>
          {scope.orchestratorId && (
            <button
              type="button"
              className={`obs-chain__orchestrator is-${orchestratorStatus} ${selectedId === scope.orchestratorId ? 'is-selected' : ''}`}
              onClick={() => setSelectedId(scope.orchestratorId ?? null)}
              aria-label={`Parent orchestration: ${statusLabel(orchestratorJob)}`}
              aria-pressed={selectedId === scope.orchestratorId}
              title="Parent orchestration; completion is owned by the terminal callback."
            >
              <Link2 aria-hidden="true" />
              <span>
                <small>Parent orchestration · terminal callback</small>
                <strong>{orchestratorJob?.name ?? STAGES[scope.orchestratorId]?.label ?? scope.orchestratorId}</strong>
              </span>
              <em>{statusLabel(orchestratorJob)}</em>
              <StageStatusMarker status={orchestratorStatus} />
            </button>
          )}
          <div className="obs-chain__phase sv-num">
            <span>{scope.relation === 'event' ? 'event-driven' : 'mixed triggers'}</span>
            <strong>{branchStageCount > 0 ? `${mainStageCount} main · ${branchStageCount} branch` : `Step ${Math.min(currentStageIndex + 1, stageIds.length)} / ${stageIds.length}`}</strong>
          </div>
        </div>
      </div>

      <div className={`obs-chain__topology is-${scope.id}`}>
        <section className="obs-chain__main-lane" aria-labelledby={scope.id === 'intraday' ? 'intraday-main-flow-title' : 'obs-chain-title'}>
          {scope.id === 'intraday' && (
            <div className="obs-chain__lane-head">
              <span>Primary guard</span>
              <strong id="intraday-main-flow-title">Intraday main flow</strong>
              <p>Intraday guard &rarr; EOD &rarr; close refresh &rarr; daily snapshot.</p>
            </div>
          )}
          {scope.id === 'daily_readiness' ? <DailyReadinessBoard
            pipelineSummary={pipelineRunSummary(jobMap.get('pipeline'))}
            stageView={id => ({ label: STAGES[id]?.label ?? id, status: visualStatus(scopedJobMap.get(id)),
              statusLabel: statusLabel(scopedJobMap.get(id)), date: scopedJobMap.get(id)?.statusRunDate })}
            renderStage={(id) => {
              const definition = STAGES[id] ?? { id, label: id, icon: Workflow }
              const job = scopedJobMap.get(id)
              const status = visualStatus(job)
              const Icon = definition.icon
              return <SchedulerStageCard id={id} title={definition.label} job={job} timingJob={job?.stageCard || job?.finlabPhase || job?.lastStatus === 'running' ? job : jobMap.get(id) ?? job}
                overview visualState={status} justCompleted={justCompleted.has(id)}
                leading={<span className="obs-chain__orb"><Icon aria-hidden="true" /><StageStatusMarker status={status} /></span>}
                statusText={statusLabel(job)} statusTone={status === 'blocked' ? 'error' : status === 'running' || status === 'attention' ? 'warn' : status === 'completed' ? 'ok' : status === 'waiting' ? 'info' : 'neutral'}
                selected={selectedId === id} current={currentId === id} onSelect={() => setSelectedId(id)}
                detail={`${runtimeEvidence(job)}${job?.lastDuration ? ` · ${job.lastDuration}` : ''}`} />
            }} /> : <div className="obs-chain__viewport" ref={viewportRef}>
        <div className={`obs-chain__sequence ${scope.columns.length >= 16 ? 'is-dense' : ''}`}>
          {scope.columns.map((column, index) => {
            const previousColumn = scope.columns[index - 1] ?? []
            const connection = connectorStatus(
              previousColumn.map((id) => scopedJobMap.get(id)),
              column.map((id) => scopedJobMap.get(id)),
            )
            return (
              <div className="obs-chain__segment" key={`${scope.id}-${column.join('-')}`}>
                {index > 0 && <div className={`obs-chain__connector is-${connection}`} aria-hidden="true"><span /></div>}
                <div className={`obs-chain__column ${column.length > 1 ? 'is-parallel' : ''}`}>
                  {column.map((id, stageIndex) => {
                    const definition = STAGES[id] ?? { id, label: id, icon: Workflow }
                    const job = scopedJobMap.get(id)
                    const status = visualStatus(job)
                    const Icon = definition.icon
                    return (
                      <button
                        type="button"
                        key={id}
                        data-chain-stage={id}
                        className={`obs-chain__stage is-${status} ${currentId === id ? 'is-current' : ''} ${selectedId === id ? 'is-selected' : ''} ${justCompleted.has(id) ? 'just-completed' : ''}`}
                        onClick={() => setSelectedId(id)}
                        aria-label={`${definition.label}: ${statusLabel(job)}`}
                        aria-current={currentId === id ? 'step' : undefined}
                      >
                        <span className="obs-chain__ordinal sv-num">{index + 1}{column.length > 1 ? String.fromCharCode(97 + stageIndex) : ''}</span>
                        <span className="obs-chain__orb">
                          <Icon aria-hidden="true" />
                          <StageStatusMarker status={status} />
                        </span>
                        <span className="obs-chain__stage-copy">
                          <strong>{definition.label}</strong>
                          <span>{job?.name ?? id}</span>
                          <JobRunTiming job={jobMap.get(id) ?? job} />
                          <em>{statusLabel(job)}{definition.optional ? ' · optional' : ''}</em>
                        </span>
                      </button>
                    )
                  })}
                </div>
              </div>
            )
          })}
        </div>
      </div>}
        </section>

      {scope.id !== 'daily_readiness' && scope.branches && scope.branches.length > 0 && (
        <section className="obs-chain__branch-group" aria-labelledby={`${scope.id}-branch-group-title`}>
        <h3 className="obs-chain__branch-group-title" id={`${scope.id}-branch-group-title`}>獨立排程 · {(scope.branches ?? []).flatMap(branch=>branch.columns.flat()).length} 項
          <span>{(scope.branches ?? []).flatMap(branch=>branch.columns.flat()).filter(id=>visualStatus(scopedJobMap.get(id))==='blocked').length} 項異常</span>
        </h3>
        <div className="obs-chain__branches" aria-label="Execution branches">
          {scope.branches.map((branch) => (
            <section className="obs-chain__branch" key={branch.id} aria-labelledby={`${branch.id}-title`}>
              <div className="obs-chain__branch-anchor">
                <span>{branch.relation === 'evidence' ? 'Evidence branch' : 'Shared live context'}</span>
                <strong id={`${branch.id}-title`}>{branch.label}</strong>
                <p>{branch.description}</p>
                <em>{branch.relation === 'evidence' ? 'context with' : 'shares inputs with'} {STAGES[branch.anchorId]?.label ?? branch.anchorId}</em>
              </div>
              <div className="obs-chain__branch-sequence">
                {branch.columns.map((column, index) => {
                  const previousColumn = branch.columns[index - 1] ?? []
                  const connection = connectorStatus(
                    previousColumn.map((id) => scopedJobMap.get(id)),
                    column.map((id) => scopedJobMap.get(id)),
                  )
                  return (
                    <div className="obs-chain__segment" key={`${branch.id}-${column.join('-')}`}>
                      {index > 0 && <div className={`obs-chain__connector is-${connection}`} aria-hidden="true"><span /></div>}
                      <div className={`obs-chain__column ${column.length > 1 ? 'is-parallel' : ''}`}>
                        {column.map((id, stageIndex) => {
                          const definition = STAGES[id] ?? { id, label: id, icon: Workflow }
                          const job = scopedJobMap.get(id)
                          const status = visualStatus(job)
                          const Icon = definition.icon
                          return (
                            <button
                              type="button"
                              key={id}
                              data-chain-stage={id}
                              className={`obs-chain__stage is-branch is-${status} ${currentId === id ? 'is-current' : ''} ${selectedId === id ? 'is-selected' : ''} ${justCompleted.has(id) ? 'just-completed' : ''}`}
                              onClick={() => setSelectedId(id)}
                              aria-label={`${definition.label}: ${statusLabel(job)}`}
                              aria-current={currentId === id ? 'step' : undefined}
                            >
                              <span className="obs-chain__ordinal sv-num">{branch.id === 'intraday-rescore-spots' ? `R${index + 1}` : `B${index + 1}${column.length > 1 ? String.fromCharCode(97 + stageIndex) : ''}`}</span>
                              <span className="obs-chain__orb">
                                <Icon aria-hidden="true" />
                                <StageStatusMarker status={status} />
                              </span>
                              <span className="obs-chain__stage-copy">
                                <strong>{definition.label}</strong>
                                <span>{job?.name ?? id}</span>
                                <JobRunTiming job={jobMap.get(id) ?? job} />
                                <em>{statusLabel(job)}</em>
                              </span>
                            </button>
                          )
                        })}
                      </div>
                    </div>
                  )
                })}
              </div>
            </section>
          ))}
        </div>
        </section>
      )}
      </div>

      <div className="obs-chain__progress">
        <div className="obs-chain__progress-label">
          <span><Activity aria-hidden="true" /> {scope.id === 'daily_readiness' ? '主流程進度（含尚無收據項目）' : 'Overall progress'}</span>
          <strong className="sv-num">{completedCount} / {progressJobs.length} completed · {progress}%</strong>
        </div>
        <div className={`obs-chain__progress-track ${progressActive ? 'is-active' : ''} ${progressBlocked ? 'is-blocked' : ''}`} aria-label={`Overall progress ${progress}%`}>
          <div className={`obs-chain__progress-fill ${running ? 'is-running' : ''} ${progressBlocked ? 'is-blocked' : ''}`} style={{ transform: `scaleX(${progress / 100})` }} />
        </div>
      </div>

      {scope.id === 'daily_readiness' && (
        <section className="obs-chain__details" aria-label="Pipeline 階段與耗時">
          <article className="obs-chain__detail">
            <h4>Pipeline 階段與耗時</h4>
            <p className="mt-2 text-xs text-slate-400">{pipelinePreparationLabel(scopedJobMap.get('pipeline'))}</p>
            <PipelinePhaseDetails job={scopedJobMap.get('pipeline')} />
          </article>
        </section>
      )}

      <div className="obs-chain__details">
        <article className={`obs-chain__detail obs-chain__detail--selected ${selectedJob?.lastError && !isAllocatorSafeAbstention(selectedJob) ? 'has-error' : ''}`}>
          <div className="obs-chain__detail-title">
            <span className={`obs-chain__detail-dot is-${visualStatus(selectedJob)}`} />
            <div>
              <p>Selected stage</p>
              <h4>{selectedDefinition?.label ?? selectedJob?.name ?? 'No stage selected'}</h4>
            </div>
          </div>
          <JobStatusSummary job={selectedJob} />
          <dl className="obs-chain__metrics">
            <div><dt>Status</dt><dd>{statusLabel(selectedJob)}</dd></div>
            <div><dt>{selectedJob?.lastRunBasis === 'started' ? 'Started' : 'Last run'}</dt><dd className="sv-num">{selectedJob?.lastRun ?? '—'}</dd></div>
            <div><dt>Duration</dt><dd className="sv-num">{selectedJob?.lastDuration ?? '—'}</dd></div>
          </dl>
          {stageDetails(selectedJob).length > 0 && (
            <div className="obs-chain__evidence">
              {stageDetails(selectedJob).map((detail) => <span key={detail}>{detail}</span>)}
            </div>
          )}
        </article>

      </div>
      <StandaloneJobRegistry jobs={jobs} mappedJobIds={MAPPED_JOB_IDS} governance={governance} />
    </section>
  )
}
