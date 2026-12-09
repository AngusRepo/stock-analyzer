import { useMemo } from 'react'
import { buildCpcvComparisonGeometry, type CpcvModelInput } from '@/lib/modelPoolWorkbenchView'

interface ModelCpcvCompareChartProps {
  models: CpcvModelInput[]
  selectedModelId: string | null
  onSelect: (modelId: string) => void
  evidencePending?: boolean
}

/** 多模型 × N 折 CPCV 穩定度並排對比折線圖：選中模型加粗高亮，點擊圖例即可切換明細。 */
export function ModelCpcvCompareChart({
  models,
  selectedModelId,
  onSelect,
  evidencePending = false,
}: ModelCpcvCompareChartProps) {
  const geom = useMemo(() => buildCpcvComparisonGeometry(models), [models])

  return (
    <div className="mp-panel">
      <div className="mp-ph">
        <h2>模型 × CPCV 折穩定度對比</h2>
        <span>
          {geom.maxFolds > 0
            ? `${geom.series.length} 模型 · ${geom.maxFolds} 折 Outer Purged Walk-Forward Rank IC（實心圓＝正、空心圓＝負）`
            : '以最新 retrain 的真實 CPCV 折 IC 並排比較'}
        </span>
      </div>

      {evidencePending && !geom.series.length ? (
        <div className="px-3 py-4 text-xs text-muted-foreground">CPCV 折證據載入中…</div>
      ) : !geom.series.length ? (
        <div className="px-3 py-4 text-xs text-muted-foreground">
          目前尚無符合 V5 契約之逐折 CPCV 數值可繪製對比折線圖。
        </div>
      ) : (
        <div className="px-3 pb-2.5 pt-2">
          <svg
            viewBox={`0 0 ${geom.width} ${geom.height}`}
            className="block h-48 w-full"
            role="img"
            aria-label={`${geom.series.length} 個模型 ${geom.maxFolds} 折 CPCV 穩定度對比折線圖`}
          >
            {geom.yTicks.map((tick, idx) => (
              <g key={`y-${idx}`}>
                <line
                  x1={geom.plot.left}
                  x2={geom.plot.right}
                  y1={tick.y}
                  y2={tick.y}
                  stroke="#292c37"
                  strokeWidth={1}
                />
                <text
                  x={geom.plot.left - 8}
                  y={tick.y + 4}
                  textAnchor="end"
                  fill="#8992a3"
                  fontSize="11"
                >
                  {tick.label}
                </text>
              </g>
            ))}

            {/* IC = 0 基準虛線 */}
            <line
              x1={geom.plot.left}
              x2={geom.plot.right}
              y1={geom.zeroY}
              y2={geom.zeroY}
              stroke="#8992a3"
              strokeWidth={1.2}
              strokeDasharray="4 3"
            />

            {/* X 軸折數刻度 */}
            {geom.xTicks.map((tick, idx) => (
              <text
                key={`x-${idx}`}
                x={tick.x}
                y={geom.plot.bottom + 18}
                textAnchor="middle"
                fill="#8992a3"
                fontSize="11"
              >
                {tick.label}
              </text>
            ))}

            {/* 未選中模型先畫，選中模型置頂加粗 */}
            {geom.series
              .slice()
              .sort((a, b) => Number(a.id === selectedModelId) - Number(b.id === selectedModelId))
              .map((s) => {
                const isSelected = s.id === selectedModelId
                return (
                  <g key={s.id} opacity={selectedModelId && !isSelected ? 0.48 : 1}>
                    <polyline
                      points={s.polyline}
                      fill="none"
                      stroke={s.color}
                      strokeWidth={isSelected ? 2.6 : 1.5}
                      strokeLinejoin="round"
                      strokeLinecap="round"
                    />
                    {s.points.map((pt) => (
                      <circle
                        key={`${s.id}-${pt.foldIndex}`}
                        cx={pt.x}
                        cy={pt.y}
                        r={isSelected ? 3.8 : 2.6}
                        fill={pt.ic >= 0 ? s.color : '#15161c'}
                        stroke={pt.ic >= 0 ? '#15161c' : 'var(--fail)'}
                        strokeWidth={isSelected ? 1.8 : 1.3}
                      >
                        <title>{`${s.id} 折 ${pt.foldIndex + 1}：${pt.ic >= 0 ? '+' : ''}${pt.ic.toFixed(3)}`}</title>
                      </circle>
                    ))}
                  </g>
                )
              })}
          </svg>

          <div className="mt-1.5 flex flex-wrap items-center gap-1.5 text-xs">
            {geom.series.map((s) => {
              const isSelected = s.id === selectedModelId
              return (
                <button
                  key={s.id}
                  type="button"
                  onClick={() => onSelect(s.id)}
                  aria-pressed={isSelected}
                  className={`inline-flex items-center gap-1.5 rounded border px-2 py-0.5 transition-colors ${
                    isSelected
                      ? 'border-foreground/40 bg-muted text-foreground'
                      : 'border-border bg-transparent text-muted-foreground hover:text-foreground'
                  }`}
                >
                  <i className="inline-block h-2 w-2 rounded-full" style={{ background: s.color }} />
                  <span className="font-medium">{s.id}</span>
                  <span className="sv-num text-muted-foreground">
                    均 {s.meanIc >= 0 ? '+' : ''}{s.meanIc.toFixed(3)} · {s.positiveCount}/{s.totalFolds} 正
                  </span>
                </button>
              )
            })}
          </div>
        </div>
      )}
    </div>
  )
}
