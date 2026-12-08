export const MODEL_POOL_REFRESH_TIMEOUT_MS = 65_000

/** 避免模型池刷新請求掛死導致「重新整理」永久停用；逾時自動釋放並回傳可重試錯誤。 */
export async function withRefreshTimeout<T>(
  promise: Promise<T>,
  timeoutMs = MODEL_POOL_REFRESH_TIMEOUT_MS,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`模型池快照刷新逾時（超過 ${Math.round(timeoutMs / 1000)} 秒），請重試`))
        }, timeoutMs)
      }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}

/** 週 Live IC 0 樣本自動收合判定（Wei 精簡 #6）：無最近樣本且 12 週皆無數值時收合為單行狀態。 */
export function shouldCollapseLiveIc(
  samples: number | null | undefined,
  weekly: Array<number | null>,
): boolean {
  const hasSamples = typeof samples === 'number' && Number.isFinite(samples) && samples > 0
  const hasWeeklyValues = Array.isArray(weekly) && weekly.some((v) => v != null && Number.isFinite(v))
  return !hasSamples && !hasWeeklyValues
}

export interface CpcvModelInput {
  id: string
  foldIcs: number[]
}

export interface CpcvComparePoint {
  foldIndex: number
  ic: number
  x: number
  y: number
}

export interface CpcvCompareSeries {
  id: string
  color: string
  meanIc: number
  positiveCount: number
  totalFolds: number
  points: CpcvComparePoint[]
  polyline: string
}

export interface CpcvCompareGeometry {
  width: number
  height: number
  plot: { left: number; right: number; top: number; bottom: number }
  maxFolds: number
  zeroY: number
  xTicks: Array<{ label: string; x: number }>
  yTicks: Array<{ value: number; y: number; label: string }>
  series: CpcvCompareSeries[]
}

const CPCV_SERIES_COLORS = ['#38bdf8', '#a78bfa', '#f59e0b', '#60a5fa', '#c084fc', '#94a3b8']

/** 4 模型 × N 折 CPCV 穩定度並排對比折線圖幾何計算（純函式，動態配合實際折數）。 */
export function buildCpcvComparisonGeometry(
  models: CpcvModelInput[],
  width = 560,
  height = 192,
  pad = { top: 20, right: 20, bottom: 32, left: 48 },
): CpcvCompareGeometry {
  const plot = {
    left: pad.left,
    right: width - pad.right,
    top: pad.top,
    bottom: height - pad.bottom,
  }
  const plotW = Math.max(1, plot.right - plot.left)
  const plotH = Math.max(1, plot.bottom - plot.top)

  const valid = models.filter((m) => Array.isArray(m.foldIcs) && m.foldIcs.length > 0)
  const maxFolds = valid.reduce((acc, m) => Math.max(acc, m.foldIcs.length), 0)

  if (!valid.length || maxFolds === 0) {
    return {
      width,
      height,
      plot,
      maxFolds: 0,
      zeroY: plot.top + plotH / 2,
      xTicks: [],
      yTicks: [],
      series: [],
    }
  }

  const allIcs = valid.flatMap((m) => m.foldIcs)
  const rawMin = Math.min(0, ...allIcs)
  const rawMax = Math.max(0, ...allIcs)
  const span = rawMax - rawMin
  const yPad = span > 0 ? Math.max(0.01, span * 0.14) : 0.05
  const yMin = rawMin - yPad
  const yMax = rawMax + yPad

  const toX = (foldIdx: number) =>
    maxFolds === 1 ? plot.left + plotW / 2 : plot.left + (foldIdx / (maxFolds - 1)) * plotW
  const toY = (ic: number) => plot.bottom - ((ic - yMin) / (yMax - yMin)) * plotH

  const series: CpcvCompareSeries[] = valid.map((m, idx) => {
    const points: CpcvComparePoint[] = m.foldIcs.map((ic, foldIndex) => ({
      foldIndex,
      ic,
      x: toX(foldIndex),
      y: toY(ic),
    }))
    const meanIc = m.foldIcs.reduce((sum, v) => sum + v, 0) / m.foldIcs.length
    const positiveCount = m.foldIcs.filter((v) => v > 0).length
    return {
      id: m.id,
      color: CPCV_SERIES_COLORS[idx % CPCV_SERIES_COLORS.length],
      meanIc,
      positiveCount,
      totalFolds: m.foldIcs.length,
      points,
      polyline: points.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(' '),
    }
  })

  const xTicks = Array.from({ length: maxFolds }, (_, foldIdx) => ({
    label: `折 ${foldIdx + 1}`,
    x: toX(foldIdx),
  }))

  const tickCount = 4
  const yTicks = Array.from({ length: tickCount + 1 }, (_, i) => {
    const value = yMin + ((yMax - yMin) * i) / tickCount
    return {
      value,
      y: toY(value),
      label: `${value > 0 ? '+' : ''}${value.toFixed(2)}`,
    }
  })

  return {
    width,
    height,
    plot,
    maxFolds,
    zeroY: toY(0),
    xTicks,
    yTicks,
    series,
  }
}
