export type StrategyRewardUnit = 'return_fraction' | 'r_multiple'

export type StrategyTrendInputPoint = {
  date: string
  date_return: number
}

export type StrategyTrendPoint = {
  date: string
  equity: number
}

export function formatStrategyRewardMetric(
  value: number | null | undefined,
  unit: StrategyRewardUnit,
  digits = 2,
): string {
  if (value == null || !Number.isFinite(Number(value))) return '—'
  const numeric = Number(value)
  const sign = numeric > 0 ? '+' : ''
  return unit === 'r_multiple' ? `${sign}${numeric.toFixed(3)}R` : `${sign}${(numeric * 100).toFixed(digits)}%`
}

export const DEFAULT_STRATEGY_TREND_HORIZON_DAYS = 5

/**
 * Exact H-tranche equal-weight overlapping portfolio equity curve (matches Worker maxDrawdownFromDateReturns
 * & CANONICAL_SELECTION_HORIZON_DAYS = 5 fallback):
 * - return_fraction: H = Math.round(horizonDays) when finite and >= 1, else DEFAULT_STRATEGY_TREND_HORIZON_DAYS (5);
 *   non-finite date_return entries are skipped (not plotted, do not advance tranche index);
 *   finite entry k compounds tranche (k % H) by Math.max(0, 1 + date_return), daily equity = mean(tranches).
 * - r_multiple: additive accumulation from origin 0 (trancheCount = 1), skipping non-finite date_return entries.
 */
export function buildStrategyTrendPoints(
  series: StrategyTrendInputPoint[],
  unit: StrategyRewardUnit,
  horizonDays?: number | null,
): { origin: number; points: StrategyTrendPoint[]; trancheCount: number } {
  const additive = unit === 'r_multiple'
  const origin = additive ? 0 : 1
  const numericHorizon = horizonDays == null ? Number.NaN : Number(horizonDays)
  const trancheCount = additive
    ? 1
    : (!Number.isFinite(numericHorizon) || numericHorizon < 1
      ? DEFAULT_STRATEGY_TREND_HORIZON_DAYS
      : Math.round(numericHorizon))
  const points: StrategyTrendPoint[] = []
  if (additive) {
    let equity = origin
    for (const point of series) {
      if (!Number.isFinite(point.date_return)) continue
      equity += point.date_return
      points.push({ date: point.date, equity })
    }
    return { origin, points, trancheCount }
  }
  const tranches = new Array<number>(trancheCount).fill(1)
  let step = 0
  for (let i = 0; i < series.length; i += 1) {
    const dateReturn = series[i].date_return
    if (!Number.isFinite(dateReturn)) continue
    tranches[step % trancheCount] *= Math.max(0, 1 + dateReturn)
    step += 1
    const equity = tranches.reduce((sum, value) => sum + value, 0) / trancheCount
    points.push({ date: series[i].date, equity })
  }
  return { origin, points, trancheCount }
}

export function formatStrategyTrendTooltip(
  date: string,
  equity: number,
  origin: number,
  unit: StrategyRewardUnit,
): string {
  return `${date} 累積 ${formatStrategyRewardMetric(equity - origin, unit)}`
}

export type StrategyTrendGeometry = {
  width: number
  height: number
  padX: number
  padY: number
  originY: number
  path: string
  areaPath: string
  dots: Array<{ x: number; y: number; r: number }>
}

export function buildStrategyTrendGeometry(
  points: Array<{ date: string; equity: number }>,
  origin: number,
  opts?: { width?: number; height?: number; padX?: number; padY?: number },
): StrategyTrendGeometry {
  const width = opts?.width ?? 360
  const height = opts?.height ?? 108
  const padX = opts?.padX ?? 6
  const padY = opts?.padY ?? 10
  const values = [origin, ...points.map((point) => point.equity)]
  const min = Math.min(...values)
  const max = Math.max(...values)
  const span = max - min || 0.001
  const xAt = (index: number) =>
    points.length <= 1 ? width / 2 : padX + (index / (points.length - 1)) * (width - 2 * padX)
  const yAt = (value: number) =>
    height - padY - ((value - min) / span) * (height - 2 * padY)
  const originY = yAt(origin)
  const dots = points.map((point, index) => ({
    x: xAt(index),
    y: yAt(point.equity),
    r: index === points.length - 1 ? 3 : 1.6,
  }))
  const path = dots
    .map((dot, index) => `${index ? 'L' : 'M'}${dot.x.toFixed(1)},${dot.y.toFixed(1)}`)
    .join(' ')
  const areaPath = dots.length > 1
    ? `${path} L${dots[dots.length - 1].x.toFixed(1)},${originY.toFixed(1)} L${dots[0].x.toFixed(1)},${originY.toFixed(1)} Z`
    : ''
  return { width, height, padX, padY, originY, path, areaPath, dots }
}
