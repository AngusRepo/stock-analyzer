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

/**
 * Exact H-tranche equal-weight overlapping portfolio equity curve (matches Worker maxDrawdownFromDateReturns):
 * - return_fraction: H = Math.max(1, Math.round(horizonDays)) (fallback 1 if missing/non-finite);
 *   day i compounds tranche (i % H) by Math.max(0, 1 + date_return), daily equity = mean(tranches).
 * - r_multiple: additive accumulation from origin 0 (trancheCount = 1).
 */
export function buildStrategyTrendPoints(
  series: StrategyTrendInputPoint[],
  unit: StrategyRewardUnit,
  horizonDays?: number | null,
): { origin: number; points: StrategyTrendPoint[]; trancheCount: number } {
  const additive = unit === 'r_multiple'
  const origin = additive ? 0 : 1
  const numericHorizon = horizonDays == null ? Number.NaN : Number(horizonDays)
  const trancheCount = additive || !Number.isFinite(numericHorizon)
    ? 1
    : Math.max(1, Math.round(numericHorizon))
  const points: StrategyTrendPoint[] = []
  if (additive) {
    let equity = origin
    for (const point of series) {
      equity += point.date_return
      points.push({ date: point.date, equity })
    }
    return { origin, points, trancheCount }
  }
  const tranches = new Array<number>(trancheCount).fill(1)
  for (let i = 0; i < series.length; i += 1) {
    tranches[i % trancheCount] *= Math.max(0, 1 + series[i].date_return)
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
