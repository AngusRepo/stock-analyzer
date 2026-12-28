import { formatDailyReviewReasons } from './orderReason'

export interface DailyReviewDisplay {
  changed: boolean
  originalWeight: number | null
  todayWeight: number | null
  tradingRoomLabel: string | null
  pipelineTodayLabel: string | null
  reasons: string[]
  reasonText: string | null
}

/** 0 顯示 0%，其餘一位小數（e.g. 0.1789 → 17.9%）。 */
export function formatReviewWeightPct(weight: number): string {
  if (!Number.isFinite(weight) || Math.abs(weight) < 1e-9) return '0%'
  return `${(weight * 100).toFixed(1)}%`
}

function finiteNumber(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

function cleanReasons(reasons: unknown): string[] {
  if (!Array.isArray(reasons)) return []
  return reasons.filter((r): r is string => typeof r === 'string' && r.trim().length > 0)
}

/**
 * 交易室（pending-buys planned_allocation）與流程追蹤（maturity daily_review / planned_allocation）
 * 共用的當日覆核權重變動投影：兩頁對同一檔給出一致的原權重、今日權重與中文原因；未改動時回 changed=false。
 */
export function resolveDailyReviewDisplay(input: {
  originalWeight: unknown
  todayWeight: unknown
  reasons?: unknown
}): DailyReviewDisplay {
  const originalWeight = finiteNumber(input.originalWeight)
  const todayWeight = finiteNumber(input.todayWeight)
  const reasons = cleanReasons(input.reasons)
  if (originalWeight == null || todayWeight == null || Math.abs(originalWeight - todayWeight) <= 1e-6) {
    return {
      changed: false,
      originalWeight,
      todayWeight,
      tradingRoomLabel: null,
      pipelineTodayLabel: null,
      reasons,
      reasonText: null,
    }
  }
  const origPct = formatReviewWeightPct(originalWeight)
  const todayPct = formatReviewWeightPct(todayWeight)
  return {
    changed: true,
    originalWeight,
    todayWeight,
    tradingRoomLabel: `計畫 ${origPct} → 今日 ${todayPct}`,
    pipelineTodayLabel: `今日已改為 ${todayPct}`,
    reasons,
    reasonText: formatDailyReviewReasons(reasons) ?? '當日覆核調整',
  }
}

export function resolvePipelineSymbolDailyReview(input: {
  symbol: string
  planId: string | null | undefined
  planWeight: unknown
  pendingAllocation?: {
    plan_id?: string
    target_weight?: number
    original_target_weight?: number
    review_reasons?: string[]
    review_revision?: number
  } | null
  dailyReview?: {
    revision?: number
    weights?: Record<string, number>
    reasons?: Record<string, string[]>
  } | null
}): DailyReviewDisplay {
  const pa = input.pendingAllocation && (!input.planId || input.pendingAllocation.plan_id === input.planId)
    ? input.pendingAllocation
    : null
  const dr = input.dailyReview ?? null
  const paRev = typeof pa?.review_revision === 'number' ? pa.review_revision : -1
  const drRev = typeof dr?.revision === 'number' ? dr.revision : -1
  const drHasSymbol = Boolean(dr?.weights && Object.prototype.hasOwnProperty.call(dr.weights, input.symbol))

  // Prefer whichever source has the newer revision; on ties prefer pendingAllocation (shorter poll interval).
  if (pa && (!drHasSymbol || paRev >= drRev)) {
    return resolveDailyReviewDisplay({
      originalWeight: pa.original_target_weight ?? input.planWeight,
      todayWeight: pa.target_weight,
      reasons: pa.review_reasons,
    })
  }
  if (drHasSymbol) {
    return resolveDailyReviewDisplay({
      originalWeight: input.planWeight,
      todayWeight: dr!.weights![input.symbol],
      reasons: dr!.reasons?.[input.symbol],
    })
  }
  return resolveDailyReviewDisplay({
    originalWeight: input.planWeight,
    todayWeight: input.planWeight,
    reasons: [],
  })
}
