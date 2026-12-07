import { useQuery } from '@tanstack/react-query'
import { lazy, Suspense, useEffect, useMemo } from 'react'
import { Database, ExternalLink, RefreshCw } from 'lucide-react'
import AppShell from '@/components/AppShell'
import { dataQualityApi, type DataQualityCheck } from '@/lib/api'
import { queryTtl } from '@/lib/queryPolicy'
import {
  WorkstationPageTitle,
  WorkstationPanel,
  WorkstationStatusPill,
  WorkstationToneIcon,
  type WorkstationTone,
} from '@/components/workstation/WorkstationChrome'
import { STATUS_CHIP, TW_COLORS } from '@/lib/colorTokens'
import { StatusIcon } from '@/components/ui/status'
import { humanSource, humanStatus } from '@/lib/humanLabels'
import { formatTwDateTimeShort, formatTwTime } from '@/lib/twTime'

const DataQualityTrendChart = lazy(() => import('@/components/charts/DataQualityTrendChart'))

function statusTone(status?: string): WorkstationTone {
  if (status === 'ok' || status === 'PASS') return 'ok'
  if (status === 'warn' || status === 'WARN') return 'warn'
  if (status === 'fail' || status === 'BLOCK') return 'error'
  return 'neutral'
}

const DQ_STATUS_LABEL: Record<string, string> = { ok: '通過', pass: '通過', warn: '注意', fail: '未通過', block: '阻擋', missing: '缺資料' }

/** 資料品質狀態碼 → 中文短名；原始碼不進 tooltip（Wei 規則）。 */
function DqStatusPill({ tone, raw }: { tone: WorkstationTone; raw?: string | null }) {
  const code = raw ?? 'missing'
  return (
    <WorkstationStatusPill tone={tone}>
      <span>{DQ_STATUS_LABEL[code.toLowerCase()] ?? humanStatus(code)}</span>
    </WorkstationStatusPill>
  )
}

function scoreFromChecks(checks: DataQualityCheck[]) {
  if (!checks.length) return 0
  const score = checks.reduce((sum, check) => sum + (check.status === 'ok' ? 1 : check.status === 'warn' ? 0.5 : 0), 0)
  return Math.round((score / checks.length) * 100)
}

// 後端識別名（snake_case）換成空白分隔的字，畫面不露原碼、長名稱可換行。
function plainId(value: unknown): string {
  return String(value ?? '').replace(/_/g, ' ')
}

const METRIC_PREVIEW_LIMIT = 4
const METRIC_VALUE_MAX_CHARS = 80

function clipText(text: string): string {
  return text.length > METRIC_VALUE_MAX_CHARS ? `${text.slice(0, METRIC_VALUE_MAX_CHARS - 1)}…` : text
}

// 單一值；字串超過 80 字才截斷。
function scalarText(value: unknown): string | null {
  if (value === null || value === undefined) return '無'
  if (typeof value === 'number') return String(Number(value.toFixed(4)))
  if (typeof value === 'string' || typeof value === 'boolean') return clipText(plainId(value))
  return null
}

// 只列放得進 80 字的完整項目，其餘報「另 N 項」，不在項目中間截斷（只有第一項本身就超過 80 字時例外）。
function joinWithinLimit(items: string[]): string {
  const shown: string[] = []
  let length = 0
  for (const item of items) {
    const next = length + (shown.length ? 2 : 0) + item.length
    if (shown.length && next > METRIC_VALUE_MAX_CHARS) break
    shown.push(item)
    length = next
  }
  const hidden = items.length - shown.length
  return hidden > 0 ? `${shown.join(', ')}, 另 ${hidden} 項` : shown.join(', ')
}

// 陣列與物件攤成一行可讀文字；裡面還有巢狀結構時只報項數。
function metricValueText(value: unknown): string {
  const scalar = scalarText(value)
  if (scalar !== null) return scalar
  if (Array.isArray(value)) {
    if (!value.length) return '無'
    const items = value.map(scalarText)
    return items.every((item) => item !== null) ? joinWithinLimit(items as string[]) : `${value.length} 項`
  }
  const entries = Object.entries(value as Record<string, unknown>)
  if (!entries.length) return '無'
  const pairs = entries.map(([key, inner]) => {
    const text = scalarText(inner)
    return text === null ? null : `${plainId(key)} ${text}`
  })
  return pairs.every((pair) => pair !== null) ? joinWithinLimit(pairs as string[]) : `${entries.length} 項`
}

function metricSummary(check: DataQualityCheck): string {
  if (!check.metrics) return 'no metrics'
  const entries = Object.entries(check.metrics)
  const shown = entries
    .slice(0, METRIC_PREVIEW_LIMIT)
    .map(([key, value]) => `${plainId(key)}: ${metricValueText(value)}`)
  const hidden = entries.length - shown.length
  return hidden > 0 ? `${shown.join(' / ')} / 另 ${hidden} 項` : shown.join(' / ')
}

function MiniBar({ tone, value }: { tone: WorkstationTone; value: number }) {
  const color = tone === 'ok' ? TW_COLORS.ok : tone === 'warn' ? TW_COLORS.warn : tone === 'error' ? TW_COLORS.fail : '#94a3b8'
  return (
    <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-slate-800">
      <div className="h-full rounded-full" style={{ width: `${Math.max(0, Math.min(100, value))}%`, backgroundColor: color }} />
    </div>
  )
}

function DataQualityMetric({ label, value, tone, detail }: { label: string; value: string; tone: WorkstationTone; detail: string }) {
  return (
    <div className="rounded-xl border border-[#263247] bg-[#05070c] p-3">
      <div className="flex items-center justify-between gap-2">
        <p className="sv-num text-xs normal-case text-muted-foreground">{label}</p>
        <WorkstationToneIcon tone={tone} size={12} />
      </div>
      <p className={`mt-2 sv-num text-2xl font-semibold ${tone === 'ok' ? 'text-ok' : tone === 'warn' ? 'text-warn' : tone === 'error' ? 'text-fail' : 'text-slate-200'}`}>
        {value}
      </p>
      <MiniBar tone={tone} value={tone === 'error' ? 100 : tone === 'warn' ? 62 : 92} />
      <p className="mt-2 break-words text-xs text-muted-foreground">{detail}</p>
    </div>
  )
}

const GRAFANA_EXECUTION_QUALITY_URL = 'https://narrowpeacock3250.grafana.net/d/sv-health'

// FinLab 落地與資料來源品質改由 Grafana ② 執行品質呈現（舊卡週末 rows=0 仍標通過，已退役）。
function SourceQualityMovedNotice() {
  return (
    <p className="flex flex-wrap items-center gap-1 border border-[#263247] bg-[#05070c] px-3 py-2 text-xs text-muted-foreground">
      FinLab 落地與資料來源品質已移到
      <a href={GRAFANA_EXECUTION_QUALITY_URL} target="_blank" rel="noreferrer" className="inline-flex items-center gap-1 text-sky-300 hover:text-sky-200">
        Grafana ② 執行品質 <ExternalLink className="h-3 w-3" />
      </a>
    </p>
  )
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

function marketMaterializationItems(checks: DataQualityCheck[]): { check?: DataQualityCheck; items: MarketMaterializationItem[] } {
  const check = checks.find((row) => row.id === 'market_dashboard_materialization')
  const raw = check?.metrics?.materialization_checks
  return {
    check,
    items: Array.isArray(raw) ? raw as MarketMaterializationItem[] : [],
  }
}

function MarketMaterializationPanel({ checks }: { checks: DataQualityCheck[] }) {
  const { check, items } = marketMaterializationItems(checks)
  const tone = statusTone(check?.status)
  return (
    <WorkstationPanel title="Market Dashboard Materialization / 首頁資料匯入" kicker="canonical market sources used by the home dashboard">
      <div className="border-b border-[#263247] bg-[#05070c] p-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Database className="h-4 w-4 text-sky-300" />
            <p className="text-sm font-semibold text-slate-100">{check?.summary ? plainId(check.summary) : '尚未取得首頁資料匯入檢查'}</p>
          </div>
          <DqStatusPill tone={tone} raw={check?.status} />
        </div>
      </div>
      <div className="grid gap-px bg-[#263247] md:grid-cols-2 xl:grid-cols-4">
        {items.map((item) => {
          const itemTone = statusTone(item.status)
          const freshness = item.lag_days == null ? '落後天數未知' : `落後 ${item.lag_days} 天`
          const colorClass = itemTone === 'ok'
            ? 'text-ok'
            : itemTone === 'warn'
              ? 'text-warn'
              : itemTone === 'error'
                ? 'text-fail'
                : 'text-slate-300'
          return (
            <div key={item.key} className="min-w-0 bg-[#05070c] p-3">
              <div className="flex items-start justify-between gap-2">
                <div className="min-w-0">
                  <p className="break-words text-sm font-semibold text-slate-100">{item.label}</p>
                  <p className="mt-1 break-words text-xs text-muted-foreground">{plainId(item.scope)}</p>
                </div>
                <DqStatusPill tone={itemTone} raw={item.status} />
              </div>
              <p className={`mt-3 sv-num text-xl font-semibold ${colorClass}`}>{item.rows}</p>
              <MiniBar tone={itemTone} value={itemTone === 'ok' ? 92 : itemTone === 'warn' ? 58 : 100} />
              <p className="mt-2 break-words sv-num text-xs normal-case text-slate-400">{item.latest_date ?? 'no date'} / {freshness}</p>
              <p className="mt-1 break-words text-xs text-muted-foreground">{humanSource(item.source, '正式日資料')}</p>
              {item.root_cause && <p className="mt-1 break-words text-xs text-warn">{humanStatus(item.root_cause, plainId(item.root_cause))}</p>}
            </div>
          )
        })}
        {!items.length && (
          <div className="flex items-center gap-2 bg-[#05070c] p-4 text-sm text-warn">
            <StatusIcon tone="warn" />Data Quality report 尚未包含 market_dashboard_materialization。
          </div>
        )}
      </div>
    </WorkstationPanel>
  )
}

function CheckRow({ check, focused }: { check: DataQualityCheck; focused?: boolean }) {
  const tone = statusTone(check.status)
  return (
    <div id={`dq-${check.id}`} className={`scroll-mt-24 grid grid-cols-[minmax(0,1fr)] gap-3 border-b p-3 text-xs last:border-0 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1fr)_minmax(0,0.8fr)_auto] ${
      focused ? 'ring-1 ring-amber-300/60 ' : ''
    }${
      check.status === 'fail' ? 'border-fail/25 bg-fail/[0.06]'
        : check.status === 'warn' ? 'border-warn/25 bg-warn/[0.05]'
          : 'border-[#263247] bg-[#05070c]'
    }`}>
      <div className="min-w-0">
        <div className="flex flex-wrap items-center gap-2">
          <DqStatusPill tone={tone} raw={check.status} />
          <p className="min-w-0 break-words text-sm font-semibold text-slate-100">{check.label}</p>
        </div>
        <p className="mt-1 break-all sv-num text-xs normal-case text-muted-foreground">{plainId(check.id)}</p>
        <MiniBar tone={tone} value={check.status === 'ok' ? 96 : check.status === 'warn' ? 62 : 100} />
      </div>
      <p className="break-words leading-5 text-slate-400">{plainId(check.summary)}</p>
      <p className="break-all sv-num text-xs leading-5 text-muted-foreground">{metricSummary(check)}</p>
      <a href={`/data-quality?focus=${check.id}`} className="inline-flex items-start justify-end gap-1 sv-num text-xs normal-case text-sky-300 hover:text-sky-200">
        Inspect <ExternalLink className="h-3 w-3" />
      </a>
    </div>
  )
}

export default function DataQualityPage() {
  const quality = useQuery({
    queryKey: ['data-quality', 'drilldown'],
    queryFn: () => dataQualityApi.status(),
    staleTime: queryTtl.realtime,
  })

  const report = quality.data
  const checks = report?.checks ?? []
  const focusId = useMemo(() => {
    const raw = new URLSearchParams(window.location.search).get('focus')
    if (raw === 'price_data') return 'price_freshness'
    return raw ?? ''
  }, [])
  const gaps = useMemo(() => checks.filter((check) => check.status !== 'ok'), [checks])
  const okCount = checks.filter((check) => check.status === 'ok').length
  const warnCount = checks.filter((check) => check.status === 'warn').length
  const failCount = checks.filter((check) => check.status === 'fail').length
  const trustScore = scoreFromChecks(checks)
  // 解析失敗時 detail 退回原字串，不顯示「台北時間 -」。
  const generatedTw = formatTwDateTimeShort(report?.generated_at, '')
  const reportTone: WorkstationTone = !checks.length ? 'neutral' : failCount ? 'error' : warnCount ? 'warn' : 'ok'

  useEffect(() => {
    if (!focusId || !checks.length) return
    window.setTimeout(() => {
      document.getElementById(`dq-${focusId}`)?.scrollIntoView({ behavior: 'smooth', block: 'center' })
    }, 0)
  }, [checks.length, focusId])

  return (
    <AppShell>
      <div className="space-y-4 p-4 lg:p-5">
        <WorkstationPageTitle
          kicker="Data Quality"
          title="Data Quality Drilldown / 資料品質"
          description="專注 freshness、schema、train/serve parity；OBS 看總覽，這頁看每一個檢查項目的證據。"
          action={
            <div className="flex flex-wrap gap-2">
              <a href="/obs" className="inline-flex items-center gap-1 rounded-full border border-[#d6a85f]/30 px-2 py-1 sv-num text-xs normal-case text-[#f1c16f]">
                OBS <ExternalLink className="h-3 w-3" />
              </a>
              <button
                type="button"
                onClick={() => void quality.refetch()}
                className="inline-flex items-center gap-1 rounded-full border border-[#d6a85f]/30 px-2 py-1 sv-num text-xs normal-case text-[#f1c16f]"
              >
                <RefreshCw className={`h-3 w-3 ${quality.isFetching ? 'animate-spin' : ''}`} />
                Refresh
              </button>
            </div>
          }
        />

        {quality.error && (
          <div className={`flex items-center gap-2 border p-3 text-sm ${STATUS_CHIP.fail}`}>
            <StatusIcon tone="fail" />Data Quality API 載入失敗：{(quality.error as Error).message}
          </div>
        )}

        <section className="grid gap-3 md:grid-cols-4">
          <DataQualityMetric label="Trust Score" value={checks.length ? `${trustScore}%` : 'N/A'} tone={reportTone} detail={`date ${report?.date ?? '-'}`} />
          <DataQualityMetric label="Checks" value={String(checks.length)} tone={reportTone} detail={`ok ${okCount} / warn ${warnCount} / fail ${failCount}`} />
          <DataQualityMetric label="Actionable Gaps" value={String(gaps.length)} tone={!checks.length ? 'neutral' : gaps.length ? 'warn' : 'ok'} detail={gaps.length ? 'fail/warn first' : checks.length ? 'no active gap' : 'no report'} />
          <DataQualityMetric label="Generated" value={formatTwTime(report?.generated_at)} tone="info" detail={generatedTw ? `台北時間 ${generatedTw}` : report?.generated_at || 'not generated'} />
        </section>

        <Suspense fallback={<div className="min-h-80 rounded-2xl border border-[#3a3125] bg-[#171714]/86" />}>
          <DataQualityTrendChart
            report={report}
            loading={quality.isLoading}
            error={quality.error}
          />
        </Suspense>

        <SourceQualityMovedNotice />

        <MarketMaterializationPanel checks={checks} />

        <WorkstationPanel title="Actionable Data Gaps / 可處理缺口" kicker="fail and warn first">
          <div className="overflow-hidden">
            {gaps.length > 0 ? (
              gaps.map((check) => <CheckRow key={check.id} check={check} focused={check.id === focusId} />)
            ) : (
              <div className="flex items-center gap-2 p-4 text-sm text-ok">
                <StatusIcon tone="ok" size={14} /> 沒有未通過或需注意的資料品質缺口。
              </div>
            )}
          </div>
        </WorkstationPanel>

        <WorkstationPanel title="All Checks / 全部檢查" kicker="freshness, schema, parity">
          <div className="overflow-hidden">
            {checks.map((check) => <CheckRow key={check.id} check={check} focused={check.id === focusId} />)}
            {!checks.length && (
              <div className="flex items-center gap-2 p-4 text-sm text-warn">
                <StatusIcon tone="warn" size={14} /> 尚未取得 Data Quality checks。
              </div>
            )}
          </div>
        </WorkstationPanel>
      </div>
    </AppShell>
  )
}
