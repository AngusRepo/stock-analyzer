import { useQuery } from '@tanstack/react-query'
import { humanJobSummary, jobSummaryText } from '@/lib/humanLabels'
import { AlertTriangle, Clock, ExternalLink, RefreshCw } from 'lucide-react'
import { lazy, Suspense } from 'react'
import AppShell from '@/components/AppShell'
import SchedulerPipelineChain from '@/components/SchedulerPipelineChain'
import { schedulerApi, type SchedulerHistoryCell, type SchedulerJob } from '@/lib/api'
import { attentionSkipReason, finalizerInterruptedReason, historicalReplayLabel, historyCellStyle } from '@/lib/schedulerDisplay'
import { queryTtl } from '@/lib/queryPolicy'
import {
  WorkstationPageTitle,
  WorkstationPanel,
  WorkstationPill,
  WorkstationStatusPill,
  WorkstationToneIcon,
  type WorkstationTone,
} from '@/components/workstation/WorkstationChrome'
import { STATUS_CHIP } from '@/lib/colorTokens'
import { StatusIcon } from '@/components/ui/status'

const LazySchedulerCadenceChart = lazy(() => import('@/components/charts/SchedulerCadenceChart'))

function statusTone(status?: string): WorkstationTone {
  if (status === 'success') return 'ok'
  if (status === 'failed') return 'error'
  if (status === 'blocked') return 'warn'
  if (status === 'running') return 'warn'
  if (status === 'waiting') return 'info'
  if (status === 'sleep' || status === 'skip' || status === 'skipped') return 'neutral'
  return 'neutral'
}

function jobTone(job: SchedulerJob): WorkstationTone {
  return attentionSkipReason(job) || finalizerInterruptedReason(job) ? 'warn' : statusTone(job.lastStatus)
}

function suspiciousDuration(job: SchedulerJob) {
  if (['blocked', 'waiting', 'sleep', 'skip'].includes(job.lastStatus)) return false
  return job.durationConcern === 'suspicious_short' || job.lastDuration === '--' || job.lastDuration === 'N/A'
}

function statusLabel(status?: string) {
  if (status === 'success') return '成功'
  if (status === 'failed') return '失敗'
  if (status === 'running') return '執行中'
  if (status === 'blocked') return '被擋下'
  if (status === 'waiting') return '等待中'
  if (status === 'sleep') return '今日不跑'
  if (status === 'skip' || status === 'skipped') return '略過'
  return status || '未知'
}

function consolidationTone(job: SchedulerJob): WorkstationTone {
  const kind = job.consolidation?.consolidationClass
  if (kind === 'keep_scheduler') return 'ok'
  if (kind === 'disable_candidate') return 'error'
  if (kind === 'manual_maintenance_candidate') return 'warn'
  if (kind === 'merge_into_chain' || kind === 'downstream_evidence') return 'info'
  return 'neutral'
}

function consolidationLabel(job: SchedulerJob) {
  const kind = job.consolidation?.consolidationClass
  if (kind === 'keep_scheduler') return '保留'
  if (kind === 'merge_into_chain') return '併入鏈'
  if (kind === 'downstream_evidence') return '下游證據'
  if (kind === 'manual_maintenance_candidate') return '手動維護'
  if (kind === 'disable_candidate') return '可停用？'
  return '未分類'
}

function HistoryStrip({ history }: { history: SchedulerHistoryCell[] }) {
  const items: SchedulerHistoryCell[] = history.length ? history : ['none', 'none', 'none', 'none', 'none', 'none', 'none']
  return (
    <div className="flex gap-1" aria-label="7 day scheduler status">
      {items.map((status, index) => (
        <span
          key={`${status}-${index}`}
          title={historyCellStyle(status).label}
          className={`h-2 flex-1 rounded-full ${historyCellStyle(status).className}`}
        />
      ))}
    </div>
  )
}

function MetricCell({ label, value, tone = 'neutral', detail }: {
  label: string
  value: string
  tone?: WorkstationTone
  detail?: string
}) {
  return (
    <div className="border-r border-[#263247] bg-[#070a10] p-3 last:border-r-0">
      <div className="flex items-center justify-between gap-2">
        <p className="sv-num text-xs normal-case text-[#8a92a6]">{label}</p>
        <WorkstationToneIcon tone={tone} size={12} />
      </div>
      <p className={`mt-2 sv-num text-xl font-semibold ${tone === 'ok' ? 'text-ok' : tone === 'warn' ? 'text-warn' : tone === 'error' ? 'text-fail' : 'text-slate-100'}`}>
        {value}
      </p>
      <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-slate-800">
        <div className={`h-full rounded-full ${tone === 'ok' ? 'bg-ok' : tone === 'warn' ? 'bg-warn' : tone === 'error' ? 'bg-fail' : 'bg-slate-500'}`} style={{ width: tone === 'error' ? '100%' : tone === 'warn' ? '64%' : '92%' }} />
      </div>
      {detail && <p className="mt-1 break-words text-xs text-muted-foreground">{detail}</p>}
    </div>
  )
}

const GROUP_LABELS: Record<SchedulerJob['group'], string> = {
  pipeline_chain: '每日主鏈',
  intraday: '盤中',
  daily: '每日獨立',
  weekly: '每週',
  monthly: '每月',
}

function JobRow({ job }: { job: SchedulerJob }) {
  const suspicious = suspiciousDuration(job)
  const consolidation = job.consolidation
  const attention = attentionSkipReason(job) ?? finalizerInterruptedReason(job)
  const replay = historicalReplayLabel(job)
  return (
    <div className="grid grid-cols-1 gap-2 border-b border-[#263247] px-3 py-2 sv-num text-xs sm:grid-cols-[minmax(0,1fr)_96px_92px_112px] sm:items-center">
      <div className="min-w-0">
        <div className="flex flex-wrap items-center gap-2">
          <WorkstationStatusPill tone={jobTone(job)}>{statusLabel(job.lastStatus)}</WorkstationStatusPill>
          {replay && <WorkstationPill tone="info">{replay}</WorkstationPill>}
          <span><WorkstationPill tone={consolidationTone(job)}>{consolidationLabel(job)}</WorkstationPill></span>
          <p className="min-w-0 break-words text-slate-100">{job.name}</p>
          {(suspicious || attention) && <AlertTriangle className="h-3.5 w-3.5 text-warn" />}
        </div>
        <p className={`mt-1 break-all ${attention ? 'text-warn' : 'text-[#70809b]'}`}>
          {GROUP_LABELS[job.group] ?? String(job.group).replace(/_/g, ' ')}／{attention ? humanJobSummary(attention) : jobSummaryText(job, job.schedule)}
        </p>
        {consolidation && (
          <p className="mt-1 break-words text-[#8a92a6]">
            {consolidation.suggestionZh
              ? `建議：${consolidation.suggestionZh}`
              : consolidation.replacementOwner
                ? `建議：${String(consolidation.replacementOwner).replace(/_/g, " ")}`
                : consolidation.recommendation}
          </p>
        )}
        <div className="mt-2 max-w-[220px]">
          <HistoryStrip history={job.history7d ?? []} />
        </div>
      </div>
      <div className="grid grid-cols-3 gap-2 text-[#8a92a6] sm:contents">
        <span className={suspicious ? 'text-warn' : 'text-[#8a92a6]'}>{job.lastDuration || '-'}</span>
        <span>{job.rate7d || '-'}</span>
        <span className="text-right text-[#70809b]">{job.nextRun || '-'}</span>
      </div>
    </div>
  )
}

export default function SchedulerPage() {
  const scheduler = useQuery({
    queryKey: ['scheduler', 'drilldown'],
    queryFn: schedulerApi.status,
    refetchInterval: 60_000,
    staleTime: queryTtl.realtime,
  })

  const jobs = scheduler.data?.jobs ?? []
  const failedJobs = jobs.filter((job) => job.lastStatus === 'failed')
  const suspiciousJobs = jobs.filter((job) => job.lastStatus === 'failed' || suspiciousDuration(job) || attentionSkipReason(job))
  const stats = scheduler.data?.stats ?? {
    total: 0,
    active: 0,
    failed24h: 0,
    successRate7d: 0,
    nextJob: 'N/A',
    nextIn: 'N/A',
  }
  // Missed watchdog windows count here for the reader; stats.failed24h stays the deploy gate's count.
  const missed24h = stats.missed24h ?? 0
  const failed24hShown = stats.failed24h + missed24h
  const pipelineLast = jobs.find((job) => job.id === 'pipeline')

  return (
    <AppShell>
      <div className="space-y-4 p-4 lg:p-5">
        <WorkstationPageTitle
          kicker="Scheduler"
          title="Scheduler Drilldown / 排程追蹤"
          description="用 SLO、7 日狀態條、duration 與 next run 判斷：排程有沒有跑、是不是假成功、下一個卡點在哪。"
          action={
            <div className="flex flex-wrap gap-2">
              <a href="/obs" className="inline-flex items-center gap-1 rounded-full border border-[#d6a85f]/30 px-2 py-1 sv-num text-xs normal-case text-[#f1c16f]">
                OBS <ExternalLink className="h-3 w-3" />
              </a>
              <a href="/data-quality" className="inline-flex items-center gap-1 rounded-full border border-[#3a3125] px-2 py-1 sv-num text-xs normal-case text-[#b9b1a1]">
                Data Quality <ExternalLink className="h-3 w-3" />
              </a>
              <button
                type="button"
                onClick={() => void scheduler.refetch()}
                className="inline-flex items-center gap-1 rounded-full border border-[#d6a85f]/30 px-2 py-1 sv-num text-xs normal-case text-[#f1c16f]"
              >
                <RefreshCw className={`h-3 w-3 ${scheduler.isFetching ? 'animate-spin' : ''}`} />
                Refresh
              </button>
            </div>
          }
        />

        {scheduler.error && (
          <div className={`flex items-center gap-2 border p-3 text-sm ${STATUS_CHIP.fail}`}>
            <StatusIcon tone="fail" />Scheduler API 載入失敗：{(scheduler.error as Error).message}
          </div>
        )}

        <section className="grid grid-cols-1 overflow-hidden rounded-2xl border border-[#3a3125] bg-[#3a3125] md:grid-cols-5">
          <MetricCell label="Jobs" value={String(stats.total)} tone="info" detail={`${stats.active} active`} />
          <MetricCell label="7d SLO" value={`${stats.successRate7d}%`} tone={stats.successRate7d >= 95 ? 'ok' : stats.successRate7d >= 80 ? 'warn' : 'error'} />
          <MetricCell label="24h Failed" value={String(failed24hShown)} tone={failed24hShown ? 'error' : 'ok'} detail={`${failedJobs.length} current failed${missed24h ? ` · ${missed24h} watchdog missed` : ''}`} />
          <MetricCell label="Next Job" value={stats.nextJob || 'N/A'} tone="neutral" detail={stats.nextIn || 'N/A'} />
          <MetricCell label="Pipeline" value={pipelineLast?.lastDuration ?? 'N/A'} tone={pipelineLast && !suspiciousDuration(pipelineLast) ? 'ok' : 'warn'} detail={pipelineLast?.lastRun ?? 'no run'} />
        </section>

        <Suspense fallback={<div className="min-h-80 rounded-2xl border border-[#3a3125] bg-[#171714]/86" />}>
          <LazySchedulerCadenceChart
            status={scheduler.data}
            loading={scheduler.isLoading}
            error={scheduler.error}
          />
        </Suspense>

        <WorkstationPanel title="Daily Pipeline Chain / 每日流程鏈" kicker="dependency chain">
          <SchedulerPipelineChain jobs={jobs} loading={scheduler.isLoading} error={scheduler.error} />
        </WorkstationPanel>

        <section className="grid gap-4 xl:grid-cols-[1fr_360px]">
          <WorkstationPanel title="Scheduler Runs / 排程執行" kicker="run state, callback, duration">
            {/* 全部攤開（Wei：不准內捲軸）；原本 520px 虛擬捲動框要捲 7,900px 才看完。 */}
            {jobs.length ? (
              <div>{jobs.map((job) => <JobRow key={job.id} job={job} />)}</div>
            ) : (
              <div className="p-4 text-sm text-muted-foreground">尚未取得 scheduler jobs。</div>
            )}
          </WorkstationPanel>

          <WorkstationPanel title="Needs Attention / 優先處理" kicker="failed or suspicious duration">
            <div className="divide-y divide-border">
              {suspiciousJobs.slice(0, 8).map((job) => (
                <div key={job.id} className="px-4 py-3">
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div className="min-w-0">
                      <p className="break-words sv-num text-xs normal-case text-slate-100">{job.name}</p>
                      <p className="mt-1 break-all text-xs leading-5 text-[#8a92a6]">{attentionSkipReason(job) ? `${attentionSkipReason(job)} · ` : ''}{jobSummaryText(job, job.schedule)}</p>
                      {job.consolidation && (
                        <p className="mt-1 text-xs leading-5 text-[#70809b]">
                          Consolidation: {consolidationLabel(job)} / risk {job.consolidation.operatorRisk}
                        </p>
                      )}
                    </div>
                    <WorkstationStatusPill tone={jobTone(job)}>{statusLabel(job.lastStatus)}</WorkstationStatusPill>
                  </div>
                  <p className="mt-2 sv-num text-xs text-[#70809b]">last {job.lastRun}{historicalReplayLabel(job) ? ` / 補跑日 ${historicalReplayLabel(job)}` : ''} / duration {job.lastDuration} / next {job.nextRun}</p>
                </div>
              ))}
              {!suspiciousJobs.length && (
                <div className="flex items-start gap-2 px-4 py-3 text-sm text-ok">
                  <StatusIcon tone="ok" size={14} />
                  目前沒有 failed、suspicious duration 或未正式執行的 job。
                </div>
              )}
              <div className="px-4 py-3 text-xs leading-5 text-muted-foreground">
                <div className="mb-1 flex items-center gap-2 text-foreground">
                  <Clock className="h-4 w-4" />
                  判讀規則
                </div>
                <span className="sv-num">&lt;1s</span>、<span className="sv-num">--</span>、<span className="sv-num">N/A</span> 代表需要追 callback / queue / run log，不應直接視為成功。
              </div>
            </div>
          </WorkstationPanel>
        </section>
      </div>
    </AppShell>
  )
}
