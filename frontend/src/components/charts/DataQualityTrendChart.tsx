import { useMemo } from 'react'
import type { DataQualityCheck, DataQualityReport, DataQualityStatus } from '@/lib/api'
import { STATUS_CHIP, TW_COLORS, type StatusTone } from '@/lib/colorTokens'
import { StatusIcon, STATUS_LABEL } from '@/components/ui/status'

type DataQualityTrendChartProps = {
  report?: DataQualityReport
  loading?: boolean
  error?: unknown
}

type StatusBarRow = {
  check: DataQualityCheck
  tone: Exclude<StatusTone, 'na'>
  score: number
  color: string
}

function statusScore(status: DataQualityStatus): number {
  if (status === 'ok') return 1
  if (status === 'warn') return 0.5
  return 0
}

// 只有明確的 fail 才畫失敗色；未知值或缺值當注意（琥珀色），不當失敗。
function statusTone(status: DataQualityStatus | undefined): Exclude<StatusTone, 'na'> {
  if (status === 'ok') return 'ok'
  if (status === 'fail') return 'fail'
  return 'warn'
}

// 後端摘要可能帶 snake_case 欄位名，換成空白分隔，長字串才能換行。
function plainText(value: unknown): string {
  return String(value ?? '').replace(/_/g, ' ')
}

const STATUS_ORDER: Record<Exclude<StatusTone, 'na'>, number> = { fail: 0, warn: 1, ok: 2 }

// 每個 check 一條長條；checks 之間沒有時間先後，所以照狀態（失敗→注意→通過）排序，同狀態保留後端順序。
function statusBarRows(report?: DataQualityReport): StatusBarRow[] {
  return (report?.checks ?? [])
    .map((check, index) => ({ check, index, tone: statusTone(check.status) }))
    .sort((a, b) => STATUS_ORDER[a.tone] - STATUS_ORDER[b.tone] || a.index - b.index)
    .map(({ check, tone }) => ({ check, tone, score: statusScore(check.status), color: TW_COLORS[tone] }))
}

function EmptyWorkbench({ message }: { message: string }) {
  const bars = [0.64, 0.42, 0.76, 0.58, 0.34, 0.69]

  return (
    <section className="overflow-hidden border border-[#263247] bg-[#0f151d]/96">
      <header className="grid grid-cols-1 gap-3 border-b border-[#263247] bg-[#070a10] p-4 lg:grid-cols-[minmax(0,1fr)_300px] lg:items-center">
        <div className="min-w-0">
          <p className="sv-num text-xs normal-case text-sky-300">Data Quality Visual Workbench</p>
          <h2 className="mt-1 text-xl font-semibold text-[#f2ead8]">資料品質圖面等待 checks</h2>
          <p className="mt-2 [overflow-wrap:anywhere] text-xs leading-5 text-[#9badbf]">{message}</p>
        </div>
        <div className="grid grid-cols-3 gap-2 sv-num text-xs">
          <div className={`border px-3 py-2 ${STATUS_CHIP.na}`}>檢查 0</div>
          <div className={`border px-3 py-2 ${STATUS_CHIP.na}`}>分數 N/A</div>
          <div className={`inline-flex items-center gap-1 border px-3 py-2 ${STATUS_CHIP.fail}`}><StatusIcon tone="fail" size={10} />API 異常</div>
        </div>
      </header>
      <div className="space-y-3 bg-[#070a10] p-4">
        {bars.map((width, index) => (
          <div key={index} className="space-y-1.5">
            <div className="h-2.5 w-1/3 bg-slate-500/15" />
            <div className="h-2 bg-slate-800">
              <div className="h-full border border-slate-500/25 bg-slate-500/10" style={{ width: `${width * 100}%` }} />
            </div>
          </div>
        ))}
      </div>
    </section>
  )
}

export default function DataQualityTrendChart({ report, loading, error }: DataQualityTrendChartProps) {
  const rows = useMemo(() => statusBarRows(report), [report])
  const okCount = rows.filter((row) => row.tone === 'ok').length
  const warnCount = rows.filter((row) => row.tone === 'warn').length
  const failCount = rows.filter((row) => row.tone === 'fail').length
  const trustScore = rows.length
    ? Math.round((rows.reduce((sum, row) => sum + row.score, 0) / rows.length) * 100)
    : 0
  const topGaps = rows.filter((row) => row.tone !== 'ok').slice(0, 5)

  if (loading) return <EmptyWorkbench message="Data Quality API 載入中，先保留資料品質圖面位置。" />
  if (error) return <EmptyWorkbench message={error instanceof Error ? error.message : 'Data Quality API failed.'} />
  if (!rows.length) return <EmptyWorkbench message="目前沒有 data-quality checks；請確認 Worker admin data-quality endpoint。" />

  return (
    <section className="overflow-hidden border border-[#263247] bg-[#0f151d]/96 shadow-[0_18px_60px_rgba(0,0,0,0.20)]">
      <header className="grid grid-cols-1 gap-3 border-b border-[#263247] bg-[#070a10] p-4 lg:grid-cols-[minmax(0,1fr)_420px] lg:items-center">
        <div className="min-w-0">
          <p className="sv-num text-xs normal-case text-sky-300">Data Quality Visual Workbench</p>
          <h2 className="mt-1 text-xl font-semibold text-[#f2ead8]">資料品質檢查狀態</h2>
          <p className="mt-2 max-w-2xl text-xs leading-5 text-[#9badbf]">
            每個檢查一條：顏色是狀態，長度是該項品質分數（通過 100、注意 50、失敗 0），下方是後端回報的關鍵數值。失敗排最前，其次是注意。這不是歷史趨勢，檢查之間沒有時間先後。
          </p>
        </div>
        <div className="grid grid-cols-2 gap-2 sv-num text-xs sm:grid-cols-4">
          <div className="border border-slate-500/25 bg-slate-500/10 px-3 py-2 text-foreground">分數 {trustScore}%</div>
          <div className={`inline-flex items-center gap-1 border px-3 py-2 ${STATUS_CHIP.ok}`}><StatusIcon tone="ok" size={10} />通過 {okCount}</div>
          <div className={`inline-flex items-center gap-1 border px-3 py-2 ${STATUS_CHIP.warn}`}><StatusIcon tone="warn" size={10} />注意 {warnCount}</div>
          <div className={`inline-flex items-center gap-1 border px-3 py-2 ${STATUS_CHIP.fail}`}><StatusIcon tone="fail" size={10} />未通過 {failCount}</div>
        </div>
      </header>

      <div className="grid grid-cols-1 gap-px bg-[#263247] lg:grid-cols-[minmax(0,1.45fr)_minmax(300px,0.55fr)]">
        <ol className="min-w-0 space-y-3 bg-[#0a0b0f] p-4" aria-label="資料品質檢查狀態長條圖">
          {rows.map((row) => (
            <li key={row.check.id} data-dq-status-bar={row.tone} className="min-w-0">
              <div className="flex items-start justify-between gap-2 text-xs">
                <span className="min-w-0 [overflow-wrap:anywhere] font-semibold text-slate-100">{row.check.label}</span>
                <span className="inline-flex shrink-0 items-center gap-1" style={{ color: row.color }}>
                  <StatusIcon tone={row.tone} size={10} />{STATUS_LABEL[row.tone]}
                </span>
              </div>
              <div className="mt-1.5 h-2 bg-slate-800" role="img" aria-label={`${row.check.label}：${STATUS_LABEL[row.tone]}，分數 ${Math.round(row.score * 100)}`}>
                <div className="h-full" style={{ width: `${Math.max(4, row.score * 100)}%`, backgroundColor: row.color }} />
              </div>
              <p className="mt-1 [overflow-wrap:anywhere] sv-num text-xs leading-4 text-[#8b9bab]">{plainText(row.check.summary) || '後端沒有回報數值'}</p>
            </li>
          ))}
        </ol>
        <aside className="min-w-0 bg-[#070a10] p-4">
          <p className="sv-num text-xs normal-case text-[#d6a85f]">gap focus</p>
          <div className="mt-3 space-y-2 text-xs">
            {topGaps.length ? topGaps.map((row) => (
              <a
                key={row.check.id}
                href={`/data-quality?focus=${row.check.id}`}
                className="block border border-[#263247] bg-[#0f151d] p-2 text-[#c8d3df] hover:border-[#d6a85f]/50"
              >
                <div className="flex items-start justify-between gap-2">
                  <span className="min-w-0 [overflow-wrap:anywhere] font-semibold">{row.check.label}</span>
                  <span className="inline-flex shrink-0 items-center gap-1 text-xs" style={{ color: row.color }}><StatusIcon tone={row.tone} size={10} />{STATUS_LABEL[row.tone]}</span>
                </div>
                <p className="mt-1 [overflow-wrap:anywhere] text-[#8b9bab]">{plainText(row.check.summary)}</p>
              </a>
            )) : (
              <div className={`flex items-center gap-1 border p-2 ${STATUS_CHIP.ok}`}>
                <StatusIcon tone="ok" size={10} />目前沒有未通過或需注意的檢查。
              </div>
            )}
          </div>
        </aside>
      </div>
    </section>
  )
}
