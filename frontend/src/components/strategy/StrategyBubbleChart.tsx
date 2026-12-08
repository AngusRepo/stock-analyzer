import { useMemo, type KeyboardEvent } from 'react'
import { buildStrategyBubbleGeometry, type StrategyBubbleInput } from '@/lib/pipelineWorkbenchView'

interface StrategyBubbleChartProps {
  items: StrategyBubbleInput[]
  selectedKey: string | null
  onSelect: (key: string) => void
}

/** 策略全景互動氣泡散點圖：勝率（X）× 滾動 Alpha（Y）× 成熟樣本數（半徑）；點氣泡聯動策略明細。 */
export function StrategyBubbleChart({ items, selectedKey, onSelect }: StrategyBubbleChartProps) {
  const geom = useMemo(() => buildStrategyBubbleGeometry(items), [items])

  if (!geom.points.length) {
    return (
      <div className="mx-3 mt-2 rounded border border-border/70 bg-muted/20 px-3 py-2 text-xs text-muted-foreground">
        目前尚無具成熟報酬之策略可繪製「勝率 × Alpha × 樣本數」氣泡散點圖。
      </div>
    )
  }

  const selectedPoint = geom.points.find((pt) => pt.key === selectedKey) ?? null
  const onBubbleKeyDown = (key: string) => (event: KeyboardEvent<SVGGElement>) => {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault()
      onSelect(key)
    }
  }

  return (
    <div className="mx-3 mt-2 rounded-md border border-white/[0.08] bg-white/[0.02] px-3 py-2">
      <div className="mb-1.5 flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
        <span className="font-medium text-foreground/90">
          策略全景氣泡圖（勝率 × 滾動 Alpha × 樣本數 · {geom.points.length} 組）
        </span>
        <span className="flex flex-wrap items-center gap-x-3 gap-y-0.5">
          <span className="inline-flex items-center gap-1">
            <i className="inline-block h-2.5 w-2.5 rounded-full" style={{ background: 'var(--ok)' }} />
            正式策略
          </span>
          <span className="inline-flex items-center gap-1">
            <i className="inline-block h-2.5 w-2.5 rounded-full" style={{ background: 'var(--primary)' }} />
            候選策略
          </span>
          <span>圓大小＝樣本數 · 點氣泡看右側明細</span>
        </span>
      </div>

      <svg
        viewBox={`0 0 ${geom.width} ${geom.height}`}
        className="block h-52 w-full"
        role="img"
        aria-label={`策略勝率與滾動 Alpha 氣泡散點圖，共 ${geom.points.length} 組`}
      >
        {/* 水平格線與 Y 軸刻度 */}
        {geom.yTicks.map((tick, idx) => (
          <g key={`y-${idx}`}>
            <line
              x1={geom.plot.left}
              x2={geom.plot.right}
              y1={tick.y}
              y2={tick.y}
              className="stroke-border"
              strokeWidth={1}
              strokeOpacity={0.55}
            />
            <text
              x={geom.plot.left - 8}
              y={tick.y + 4}
              textAnchor="end"
              className="fill-muted-foreground sv-num text-xs"
              fontSize={10}
            >
              {tick.label}
            </text>
          </g>
        ))}

        {/* Alpha = 0% 基準虛線 */}
        <line
          x1={geom.plot.left}
          x2={geom.plot.right}
          y1={geom.zeroY}
          y2={geom.zeroY}
          stroke="var(--muted-foreground)"
          strokeWidth={1}
          strokeDasharray="4 3"
          strokeOpacity={0.85}
        />

        {/* X 軸底線與勝率刻度 */}
        <line
          x1={geom.plot.left}
          x2={geom.plot.right}
          y1={geom.plot.bottom}
          y2={geom.plot.bottom}
          className="stroke-border"
          strokeWidth={1}
        />
        {geom.xTicks.map((tick, idx) => (
          <g key={`x-${idx}`}>
            <line
              x1={tick.x}
              x2={tick.x}
              y1={geom.plot.bottom}
              y2={geom.plot.bottom + 4}
              className="stroke-border"
              strokeWidth={1}
            />
            <text
              x={tick.x}
              y={geom.plot.bottom + 16}
              textAnchor="middle"
              className="fill-muted-foreground sv-num text-xs"
              fontSize={10}
            >
              {tick.label}
            </text>
          </g>
        ))}
        <text
          x={(geom.plot.left + geom.plot.right) / 2}
          y={geom.height - 4}
          textAnchor="middle"
          className="fill-muted-foreground text-xs"
          fontSize={10}
        >
          滾動勝率（%）
        </text>

        {/* 未選中氣泡先畫，選中氣泡置頂不遮擋 */}
        {geom.points
          .slice()
          .sort((a, b) => Number(a.key === selectedKey) - Number(b.key === selectedKey))
          .map((pt) => {
            const isSelected = pt.key === selectedKey
            return (
              <g
                key={pt.key}
                role="button"
                tabIndex={0}
                aria-label={`${pt.name}：勝率 ${pt.hitRatePct.toFixed(1)}%、Alpha ${pt.alphaPct >= 0 ? '+' : ''}${pt.alphaPct.toFixed(2)}%、樣本 ${pt.samples}`}
                onClick={() => onSelect(pt.key)}
                onKeyDown={onBubbleKeyDown(pt.key)}
                className="cursor-pointer outline-none"
              >
                {isSelected && (
                  <circle
                    cx={pt.x}
                    cy={pt.y}
                    r={pt.r + 3.5}
                    fill="none"
                    stroke="var(--foreground)"
                    strokeWidth={1.75}
                  />
                )}
                <circle
                  cx={pt.x}
                  cy={pt.y}
                  r={pt.r}
                  fill={pt.color}
                  fillOpacity={isSelected ? 0.92 : 0.62}
                  stroke={pt.color}
                  strokeWidth={isSelected ? 1.5 : 1}
                />
                <title>
                  {`${pt.name}（${pt.lane === 'active' ? '正式' : '候選'}）· 勝率 ${pt.hitRatePct.toFixed(1)}% · Alpha ${pt.alphaPct >= 0 ? '+' : ''}${pt.alphaPct.toFixed(2)}% · 樣本 ${pt.samples}`}
                </title>
              </g>
            )
          })}

        {/* 選中策略座標標示（自動防邊界與防重疊） */}
        {selectedPoint && (() => {
          const anchor = selectedPoint.x > geom.plot.right - 130 ? 'end' : selectedPoint.x < geom.plot.left + 130 ? 'start' : 'middle'
          const labelY = selectedPoint.y - selectedPoint.r - 8 < geom.plot.top + 8
            ? selectedPoint.y + selectedPoint.r + 14
            : selectedPoint.y - selectedPoint.r - 7
          return (
            <text
              x={selectedPoint.x}
              y={labelY}
              textAnchor={anchor}
              className="fill-foreground sv-num text-xs font-medium pointer-events-none"
              fontSize={11}
              paintOrder="stroke"
              stroke="var(--card)"
              strokeWidth={4}
            >
              {`${selectedPoint.name} (${selectedPoint.hitRatePct.toFixed(0)}% / ${selectedPoint.alphaPct >= 0 ? '+' : ''}${selectedPoint.alphaPct.toFixed(2)}%)`}
            </text>
          )
        })()}
      </svg>

      {geom.skippedCount > 0 && (
        <p className="mt-1 text-xs text-muted-foreground">
          另有 {geom.skippedCount} 組策略報酬尚未成熟或採 R 倍數口徑，未畫入此百分比散點圖（完整列表見下表）。
        </p>
      )}
    </div>
  )
}
