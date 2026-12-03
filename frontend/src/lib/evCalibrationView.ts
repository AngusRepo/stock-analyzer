/**
 * 「五日 EV 準不準」點狀圖（流程與策略頁，五日 EV 旁）的資料型別與純計算。
 * 後端：GET /api/dashboard/v4/pipeline/ev-calibration（worker/src/lib/pipelineEvCalibration.ts）。
 * 數值全是小數（0.0123＝+1.23%），0＝同日候選池平均。
 */
import type { StatusTone } from './colorTokens'

export type EvCalibrationGroup = {
  group: number
  n: number
  days: number
  predicted_mean: number
  predicted_min: number
  predicted_max: number
  actual_mean: number
  actual_ci90: [number, number] | null
}

export type EvCalibrationVerdict = 'effective' | 'ineffective' | 'inconclusive' | 'insufficient' | 'preliminary_aligned' | 'preliminary_misaligned'

export type EvCalibrationPacket = {
  schema_version: 'pipeline-ev-calibration-v1'
  as_of: string
  definition: { prediction: string; actual: string; horizon: string; grouping: string; interval: string }
  window: {
    target_days: number
    days: number
    first_signal_date: string | null
    last_signal_date: string | null
    pending_signal_dates: string[]
    excluded: Array<{ signal_date: string; reason: string; missing?: number }>
    ehat_ties: Array<{ signal_date: string; n: number; distinct_ehat: number; top_tie_share: number }>
  }
  tie_note: string
  total_n: number
  sufficient: boolean
  insufficient_reasons: string[]
  groups: EvCalibrationGroup[]
  verdict: EvCalibrationVerdict
  conclusion: string
}

/** 組別名稱：依當天 Ê 名次切五等分，1＝最低。 */
export function evGroupLabel(group: number): string {
  return group === 5 ? 'Ê 最高 20%' : group === 1 ? 'Ê 最低 20%' : `Ê 第 ${(group - 1) * 20}–${group * 20}%`
}

export function evSignedPct(value: number | null | undefined, digits = 2): string {
  if (value == null || !Number.isFinite(value)) return '—'
  const text = Math.abs(value * 100).toFixed(digits)
  return `${value > 0 && Number(text) !== 0 ? '+' : value < 0 && Number(text) !== 0 ? '−' : ''}${text}%`
}

export type EvAxis = { min: number; max: number; ticks: number[] }

const NICE_STEPS = [0.001, 0.002, 0.0025, 0.005, 0.01, 0.02, 0.025, 0.05, 0.1, 0.2, 0.25, 0.5]

/** 橫軸：含 0、所有預測／實際平均與 90% 區間端點；取最細、但不超過 7 格的整齊刻度。 */
export function evCalibrationAxis(groups: EvCalibrationGroup[]): EvAxis {
  const values = [0]
  for (const g of groups) {
    values.push(g.predicted_mean, g.actual_mean)
    if (g.actual_ci90) values.push(...g.actual_ci90)
  }
  const finite = values.filter((v) => Number.isFinite(v))
  const lo = Math.min(...finite)
  const hi = Math.max(...finite)
  const cells = (s: number) => Math.ceil(hi / s - 1e-9) - Math.floor(lo / s + 1e-9)
  const step = NICE_STEPS.find((s) => cells(s) <= 7) ?? NICE_STEPS[NICE_STEPS.length - 1]
  let first = Math.floor(lo / step + 1e-9)
  let last = Math.ceil(hi / step - 1e-9)
  if (first === last) { first -= 1; last += 1 }
  const ticks: number[] = []
  for (let k = first; k <= last; k++) ticks.push(Number((k * step).toFixed(6)))
  return { min: ticks[0], max: ticks[ticks.length - 1], ticks }
}

/** 值在軸上的位置（0–100%）。 */
export function evAxisPct(value: number, axis: EvAxis): number {
  const span = axis.max - axis.min
  if (!(span > 0)) return 50
  return Math.min(100, Math.max(0, ((value - axis.min) / span) * 100))
}

/** 刻度字：整數百分比不帶小數。 */
export function evTickText(value: number): string {
  const pct = Math.round(value * 1000) / 10
  if (pct === 0) return '0'
  return `${pct > 0 ? '+' : '−'}${Number.isInteger(pct) ? Math.abs(pct) : Math.abs(pct).toFixed(1)}%`
}

/** 結論狀態：滿 20 個決策日後排序無效才是要處理的（fail）、有效 ok；初步、不確定、樣本不足都是 na（不下結論）。 */
export function evVerdictTone(verdict: EvCalibrationVerdict): StatusTone {
  return verdict === 'effective' ? 'ok' : verdict === 'ineffective' ? 'fail' : 'na'
}

/** 未計入的白話原因。 */
export function evExcludedText(entry: { reason: string; missing?: number }): string {
  if (entry.reason === 'unscored_in_pool') return `${entry.missing ?? '?'} 檔未評分`
  if (entry.reason === 'labels_incomplete') return `${entry.missing ?? '?'} 檔結果未出`
  return EV_EXCLUDED_REASON[entry.reason] ?? '資料不完整'
}

export const EV_EXCLUDED_REASON: Record<string, string> = {
  semantic_mismatch: 'Ê 不是相對池平均的口徑',
  pool_too_small: '候選池不到 5 檔',
}
