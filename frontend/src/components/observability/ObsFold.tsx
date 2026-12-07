import { useEffect, useRef, useState, type ReactNode } from 'react'
import { ChevronDown } from 'lucide-react'
import { formatNumber } from '@/lib/format'
import { WorkstationStatusPill, type WorkstationTone } from '@/components/workstation/WorkstationChrome'

export type FoldSegment = { label: string; count: number; tone: WorkstationTone }

export function foldTone(segments: FoldSegment[]): WorkstationTone {
  if (segments.some((item) => item.tone === 'error' && item.count > 0)) return 'error'
  if (segments.some((item) => item.tone === 'warn' && item.count > 0)) return 'warn'
  if (segments.some((item) => item.tone === 'ok' && item.count > 0)) return 'ok'
  return 'neutral'
}

// 由真實狀態算出的徽章文字，例如「9 通過 · 2 注意」；0 的段落不顯示。
export function foldBadgeText(segments: FoldSegment[], extra: string[] = []): string {
  const parts = segments.filter((item) => item.count > 0).map((item) => `${formatNumber(item.count)} ${item.label}`)
  return [...parts, ...extra].join(' · ') || '無資料'
}

export function toneSegments(tones: WorkstationTone[], labels: Partial<Record<WorkstationTone, string>> = {}): FoldSegment[] {
  const order: WorkstationTone[] = ['ok', 'info', 'warn', 'error', 'neutral']
  const fallback: Record<WorkstationTone, string> = { ok: '通過', info: '資訊', warn: '注意', error: '異常', neutral: '未定' }
  return order.map((tone) => ({ tone, label: labels[tone] ?? fallback[tone], count: tones.filter((item) => item === tone).length }))
}

// /obs 折疊帶（Wei 12/06 同意 /obs 例外）：預設收合；帶內有失敗或阻擋時預設展開。
// 使用者手動切換後，只有出現「新的」失敗（failureKeys 多了之前沒有的項目）才再自動展開；輪詢回來資料相同不跳動。
export default function ObsFold({
  title,
  subtitle,
  segments,
  extra,
  failureKeys,
  children,
}: {
  title: string
  subtitle: string
  segments: FoldSegment[]
  extra?: string[]
  failureKeys: string[]
  children: ReactNode | ((open: boolean) => ReactNode)
}) {
  const attention = failureKeys.length > 0
  const [open, setOpen] = useState(attention)
  const seenFailures = useRef(new Set(failureKeys))
  const failureSignature = [...failureKeys].sort().join('\n')
  useEffect(() => {
    const current = new Set(failureSignature ? failureSignature.split('\n') : [])
    const hasNewFailure = [...current].some((key) => !seenFailures.current.has(key))
    seenFailures.current = current
    if (hasNewFailure) setOpen(true)
    // 依內容（failureSignature）觸發，不依陣列參照：輪詢回來同一組失敗不會重跑。
  }, [failureSignature])
  const tone = attention ? 'error' : foldTone(segments)
  return (
    <details
      open={open}
      onToggle={(event) => {
        const next = event.currentTarget.open
        if (next !== open) setOpen(next)
      }}
      className="group min-w-0 overflow-hidden rounded-lg border border-border bg-card"
    >
      <summary className="flex cursor-pointer select-none list-none flex-wrap items-center justify-between gap-2.5 px-4 py-3 hover:bg-white/[0.025] [&::-webkit-details-marker]:hidden">
        <div className="min-w-0">
          <h2 className="break-words text-base font-semibold text-foreground">{title}</h2>
          <p className="mt-0.5 break-words text-xs text-muted-foreground">{subtitle}</p>
        </div>
        <span className="inline-flex items-center gap-1.5">
          <WorkstationStatusPill tone={tone}>{foldBadgeText(segments, extra)}</WorkstationStatusPill>
          <ChevronDown aria-hidden="true" className="h-4 w-4 text-muted-foreground transition-transform group-open:rotate-180" />
        </span>
      </summary>
      <div className="min-w-0 space-y-3 border-t border-border p-3">{typeof children === 'function' ? children(open) : children}</div>
    </details>
  )
}
