import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import { paperApi } from '@/lib/api'
import { paperOrdersFromPayload } from '@/lib/paperPayload'
import { buildRealizedPnlHistogram } from '@/lib/botWorkbenchView'
import { DataState } from '@/components/ui/data-state'

const SVG_W = 440
const SVG_H = 180
const PAD = { top: 32, right: 16, bottom: 28, left: 34 }
const PLOT_H = SVG_H - PAD.top - PAD.bottom

/** 已實現損益分佈直方圖：共用 ['paper', 'orders'] 快取，依真實賣單報酬百分比動態分組。 */
export function RealizedPnlHistogramCard() {
  const { data, isLoading, isError, refetch } = useQuery({
    queryKey: ['paper', 'orders'],
    queryFn: () => paperApi.orders(200),
    staleTime: 60_000,
  })

  const orders = useMemo(() => paperOrdersFromPayload(data), [data])
  const hist = useMemo(() => buildRealizedPnlHistogram(orders), [orders])

  if (isLoading) return <DataState kind="loading" title="已實現分佈載入中" minHeight={180} />
  if (isError && !data) {
    return <DataState kind="error" title="已實現分佈讀取失敗" onRetry={() => { void refetch() }} minHeight={180} />
  }
  if (hist.totalClosed === 0) {
    return (
      <DataState
        kind="empty"
        title="尚無具完整報酬率的已平倉紀錄"
        hint="需有賣出成交且含進場成本，才會繪製報酬分佈直方圖"
        minHeight={180}
      />
    )
  }

  const slotW = (SVG_W - PAD.left - PAD.right) / hist.bins.length
  const barW = Math.max(22, slotW - 18)
  const baselineY = PAD.top + PLOT_H
  const zeroSplitX = PAD.left + slotW * 3
  const midTick = Math.round(hist.maxCount / 2)
  const yTicks = [
    { value: 0, y: baselineY },
    ...(midTick > 0 && midTick < hist.maxCount
      ? [{ value: midTick, y: baselineY - (midTick / hist.maxCount) * PLOT_H }]
      : []),
    { value: hist.maxCount, y: PAD.top },
  ]

  return (
    <div className="space-y-2 px-4 py-3">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground sv-num">
        <span>最近 200 筆委託內賣單樣本 {hist.totalClosed} 筆（勝 {hist.winCount} · 負 {hist.lossCount}）</span>
        <span className="flex flex-wrap items-center gap-x-3 gap-y-0.5">
          <span>
            勝率{' '}
            <b className="text-foreground">
              {hist.winRatePct != null ? `${hist.winRatePct.toFixed(1)}%` : '—'}
            </b>
          </span>
          <span>
            盈虧比{' '}
            <b className="text-foreground">
              {hist.profitFactor != null ? hist.profitFactor.toFixed(2) : '—'}
            </b>
          </span>
        </span>
      </div>
      {hist.legacyCount > 0 && (
        <p
          className="text-xs text-muted-foreground sv-num"
          title="#126 之前的賣單：成本用首筆成交價、未含買進手續費；未回填"
        >
          含舊口徑 {hist.legacyCount} 筆
        </p>
      )}

      <div className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-0)] p-2">
        <svg
          viewBox={`0 0 ${SVG_W} ${SVG_H}`}
          className="block h-44 w-full"
          role="img"
          aria-label={`已實現損益分佈直方圖，共 ${hist.totalClosed} 筆`}
        >
          {/* 水平參考格線與左側 Y 軸筆數刻度 */}
          {yTicks.map((tick) => (
            <g key={`ytick-${tick.value}`}>
              <line
                x1={PAD.left}
                x2={SVG_W - PAD.right}
                y1={tick.y}
                y2={tick.y}
                stroke={tick.value === 0 ? 'rgba(255,255,255,0.16)' : 'rgba(255,255,255,0.07)'}
                strokeWidth={1}
              />
              <text
                x={PAD.left - 8}
                y={tick.y + 3.5}
                textAnchor="end"
                className="fill-muted-foreground sv-num text-xs"
                fontSize={10}
              >
                {tick.value}
              </text>
            </g>
          ))}

          {/* 0% 損益分界虛線與頂部標記 */}
          <line
            x1={zeroSplitX}
            x2={zeroSplitX}
            y1={PAD.top - 4}
            y2={baselineY}
            stroke="rgba(255,255,255,0.28)"
            strokeWidth={1}
            strokeDasharray="3 3"
          />
          <text
            x={zeroSplitX}
            y={12}
            textAnchor="middle"
            className="fill-muted-foreground sv-num text-xs"
            fontSize={10}
          >
            0%
          </text>

          {hist.bins.map((bin, idx) => {
            const cx = PAD.left + slotW * (idx + 0.5)
            const h = bin.count > 0 ? Math.max(4, (bin.count / hist.maxCount) * PLOT_H) : 0
            const barY = baselineY - h
            const countY = Math.max(15, barY - 6)
            return (
              <g key={bin.key}>
                {h > 0 && (
                  <rect
                    x={cx - barW / 2}
                    y={barY}
                    width={barW}
                    height={h}
                    rx={3}
                    fill={bin.isPositive ? 'var(--up)' : 'var(--down)'}
                    opacity={0.86}
                  />
                )}
                <text
                  x={cx}
                  y={countY}
                  textAnchor="middle"
                  className="fill-foreground sv-num text-xs"
                  fontSize={11}
                >
                  {bin.count}
                </text>
                <text
                  x={cx}
                  y={SVG_H - 8}
                  textAnchor="middle"
                  className="fill-muted-foreground sv-num text-xs"
                  fontSize={11}
                >
                  {bin.label}
                </text>
              </g>
            )
          })}
        </svg>
      </div>
    </div>
  )
}
