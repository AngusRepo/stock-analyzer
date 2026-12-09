import { evAxisPct, type EvAxis, type EvCalibrationGroup } from './evCalibrationView'

export interface StrategyBubbleInput {
  key: string
  id: string
  name: string
  lane: 'active' | 'candidate'
  hitRate: number | null
  alpha: number | null
  samples: number
  weight: number | null
  unit: 'return_fraction' | 'r_multiple'
}

export interface StrategyBubblePoint {
  key: string
  id: string
  name: string
  lane: 'active' | 'candidate'
  hitRatePct: number
  alphaPct: number
  samples: number
  weight: number | null
  x: number
  y: number
  r: number
  color: string
}

export interface StrategyBubbleGeometry {
  width: number
  height: number
  plot: { left: number; right: number; top: number; bottom: number }
  points: StrategyBubblePoint[]
  xTicks: Array<{ value: number; x: number; label: string }>
  yTicks: Array<{ value: number; y: number; label: string }>
  zeroY: number
  skippedCount: number
}

function niceTicks(min: number, max: number, count = 4): number[] {
  if (!(max > min)) return [min]
  const step = (max - min) / count
  const ticks: number[] = []
  for (let i = 0; i <= count; i += 1) {
    ticks.push(min + step * i)
  }
  return ticks
}

/** 策略全景「勝率 × Alpha × 樣本數」氣泡散點圖座標正規化（純函式，不依賴 DOM）。 */
export function buildStrategyBubbleGeometry(
  inputs: StrategyBubbleInput[],
  width = 640,
  height = 220,
  pad = { top: 22, right: 24, bottom: 38, left: 54 },
): StrategyBubbleGeometry {
  const plot = {
    left: pad.left,
    right: width - pad.right,
    top: pad.top,
    bottom: height - pad.bottom,
  }
  const plotW = Math.max(1, plot.right - plot.left)
  const plotH = Math.max(1, plot.bottom - plot.top)

  const valid = inputs.filter(
    (item) =>
      item.unit === 'return_fraction' &&
      item.hitRate != null &&
      Number.isFinite(item.hitRate) &&
      item.alpha != null &&
      Number.isFinite(item.alpha),
  )
  const skippedCount = Math.max(0, inputs.length - valid.length)

  if (!valid.length) {
    const zeroY = plot.top + plotH / 2
    return { width, height, plot, points: [], xTicks: [], yTicks: [], zeroY, skippedCount }
  }

  const hitRates = valid.map((v) => (v.hitRate as number) * 100)
  const alphas = valid.map((v) => (v.alpha as number) * 100)
  const maxSamples = Math.max(1, ...valid.map((v) => Math.max(0, v.samples)))

  const rawXMin = Math.min(...hitRates)
  const rawXMax = Math.max(...hitRates)
  const xSpan = rawXMax - rawXMin
  const xPad = xSpan > 0 ? Math.max(3, xSpan * 0.12) : 8
  const xMin = Math.max(0, Math.floor((rawXMin - xPad) / 5) * 5)
  const xMax = Math.min(100, Math.ceil((rawXMax + xPad) / 5) * 5)
  const safeXMax = xMax > xMin ? xMax : Math.min(100, xMin + 10)

  const rawYMin = Math.min(0, ...alphas)
  const rawYMax = Math.max(0, ...alphas)
  const ySpan = rawYMax - rawYMin
  const yPad = ySpan > 0 ? Math.max(0.25, ySpan * 0.16) : 1
  const yMin = rawYMin - yPad
  const yMax = rawYMax + yPad

  const toX = (hitPct: number) => plot.left + ((hitPct - xMin) / (safeXMax - xMin)) * plotW
  const toY = (alphaPct: number) => plot.bottom - ((alphaPct - yMin) / (yMax - yMin)) * plotH

  const points: StrategyBubblePoint[] = valid.map((item) => {
    const hitRatePct = (item.hitRate as number) * 100
    const alphaPct = (item.alpha as number) * 100
    const sampleRatio = Math.sqrt(Math.max(0, item.samples) / maxSamples)
    const r = 4.5 + sampleRatio * 8.5
    return {
      key: item.key,
      id: item.id,
      name: item.name,
      lane: item.lane,
      hitRatePct,
      alphaPct,
      samples: item.samples,
      weight: item.weight,
      x: toX(hitRatePct),
      y: toY(alphaPct),
      r,
      color: item.lane === 'active' ? 'var(--ok)' : 'var(--primary)',
    }
  })

  const xTicks = niceTicks(xMin, safeXMax, 4).map((value) => ({
    value,
    x: toX(value),
    label: `${Math.round(value)}%`,
  }))

  const yTicks = niceTicks(yMin, yMax, 4).map((value) => ({
    value,
    y: toY(value),
    label: `${value > 0 ? '+' : ''}${value.toFixed(1)}%`,
  }))

  return {
    width,
    height,
    plot,
    points,
    xTicks,
    yTicks,
    zeroY: toY(0),
    skippedCount,
  }
}

export interface EvSvgRowCoords {
  predictedX: number
  actualX: number
  ciStartX: number | null
  ciEndX: number | null
  zeroX: number
}

/** 五日 EV 90% 區間 SVG 水平座標轉換（保留左右內距避免圓點被 viewBox 裁切）。 */
export function computeEvSvgRowCoords(
  group: EvCalibrationGroup,
  axis: EvAxis,
  width = 360,
  padX = 8,
): EvSvgRowCoords {
  const usable = Math.max(1, width - padX * 2)
  const mapX = (value: number) => padX + (evAxisPct(value, axis) / 100) * usable
  const ci = group.actual_ci90
  return {
    predictedX: mapX(group.predicted_mean),
    actualX: mapX(group.actual_mean),
    ciStartX: ci ? mapX(ci[0]) : null,
    ciEndX: ci ? mapX(ci[1]) : null,
    zeroX: mapX(0),
  }
}
