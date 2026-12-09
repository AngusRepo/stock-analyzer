const MISSING = '—'

export function globalEventMetricText(value: number | null, isReady: boolean): string {
  if (!isReady || value == null || !Number.isFinite(value)) return MISSING
  return `${Math.round(value * 100)}%`
}
