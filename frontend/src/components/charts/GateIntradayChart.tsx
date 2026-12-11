import { StatusIcon } from '@/components/ui/status'
import type { PaperGateCalibrationResponse } from '@/lib/api'
import { formatNumber } from '@/lib/format'
import {
  computeIntradayBarSegments,
  formatIntradayBucketTitle,
  gateIntradayView,
} from '@/lib/gateIntradayView'

// 沿用 BotDashboard GATE_BUCKET_COLOR（成交=--ok、等待=--warn、擋單=--fail、略過=--muted-foreground）。
const SEGMENT_STYLE: Record<'deferred' | 'blocked' | 'filled' | 'skipped', { fill: string; opacity: number }> = {
  deferred: { fill: 'var(--warn)', opacity: 0.72 },
  blocked: { fill: 'var(--fail)', opacity: 0.78 },
  filled: { fill: 'var(--ok)', opacity: 1 },
  skipped: { fill: 'var(--muted-foreground)', opacity: 0.65 },
}

const SVG_WIDTH = 380
const SVG_HEIGHT = 108
const PAD_X = 14
const BASELINE_Y = 88
const PLOT_TOP_Y = 24
const PLOT_HEIGHT = BASELINE_Y - PLOT_TOP_Y
const BAR_WIDTH = 13

export function GateIntradayChart({ data }: { data: PaperGateCalibrationResponse | undefined }) {
  const view = gateIntradayView(data)

  if (view.state === 'absent') {
    return <p className="mt-2 text-xs text-muted-foreground">分時資料尚未提供</p>
  }

  if (view.state === 'inconsistent') {
    return (
      <div
        className="mt-2 flex items-center gap-1.5 text-xs text-warn"
        title="Worker 回傳的分時加總與頂層事件總數不一致，分時圖暫不顯示"
      >
        <StatusIcon tone="warn" /> 口徑不一致：分時加總與總量不符，分時圖暫不顯示
      </div>
    )
  }

  const slotStep = (SVG_WIDTH - PAD_X * 2) / view.buckets.length
  const barOffset = (slotStep - BAR_WIDTH) / 2
  const { before, after, unknown } = view.outside

  return (
    <div className="mt-2.5">
      <svg
        viewBox={`0 0 ${SVG_WIDTH} ${SVG_HEIGHT}`}
        className="block h-[108px] w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-0)]"
        role="img"
        aria-label="盤中 09:00–13:30 進場卡控分時堆疊長條圖"
      >
        <text x="12" y="14" fill="var(--text-3)" fontSize="9">
          盤中 09:00–13:30 分時分布（紅＝擋單 · 黃＝等待 · 青＝成交 · 灰＝略過）
        </text>
        <line
          x1={PAD_X}
          y1={BASELINE_Y + 0.5}
          x2={SVG_WIDTH - PAD_X}
          y2={BASELINE_Y + 0.5}
          stroke="var(--border-subtle)"
          strokeWidth="1"
        />
        {view.buckets.map((bucket, idx) => {
          const x = PAD_X + idx * slotStep + barOffset
          const segments = computeIntradayBarSegments(bucket, view.maxTotal, BASELINE_Y, PLOT_HEIGHT)
          const showLabel = idx % 2 === 0
          return (
            <g key={bucket.start}>
              <title>{formatIntradayBucketTitle(bucket)}</title>
              <rect x={x} y={PLOT_TOP_Y} width={BAR_WIDTH} height={PLOT_HEIGHT} fill="transparent" />
              {segments.map((seg) => (
                <rect
                  key={seg.key}
                  x={x}
                  y={seg.y}
                  width={BAR_WIDTH}
                  height={seg.height}
                  fill={SEGMENT_STYLE[seg.key].fill}
                  fillOpacity={SEGMENT_STYLE[seg.key].opacity}
                />
              ))}
              {showLabel && (
                <text
                  x={x + BAR_WIDTH / 2}
                  y="102"
                  textAnchor="middle"
                  fill="var(--text-3)"
                  fontSize="8.5"
                  fontFamily="var(--font-mono)"
                >
                  {bucket.start}
                </text>
              )}
            </g>
          )
        })}
      </svg>
      <div className="mt-1 flex flex-wrap gap-x-2 text-xs sv-num text-muted-foreground">
        <span>盤前 {formatNumber(before.total)} · 盤後 {formatNumber(after.total)}</span>
        {unknown.total > 0 && <span>· 未歸類 {formatNumber(unknown.total)}</span>}
      </div>
    </div>
  )
}
