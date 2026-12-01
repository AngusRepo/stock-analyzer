/**
 * 「流程與策略」③ 今日命中：流程 API（recommendations/daily?view=pipeline）的 strategy_summary
 * 以 strategy_id 對齊策略 API 的 row.id（Worker strategyLearning.ts 以 row.strategy_id 當 id）。
 * 正式矩陣（canonical_v4）以外一律未知（不是 0）；讀取中／失敗也是未知。
 */
import { strategyDisplayLabel } from '@/lib/humanLabels'

/** 今日命中（流程 API strategy_summary）：以 strategy_id 對齊策略表 row.id。 */
export type StrategyHits =
  | { kind: 'loading' }
  | { kind: 'error'; onRetry: () => void }
  | { kind: 'unknown' }
  | {
    kind: 'canonical'
    /** 命中數由多到少；顏色依這個順序取 STRATEGY_PALETTE。 */
    hits: Array<{ id: string; name: string; count: number; observed: boolean; color: string }>
    byId: Map<string, number>
    truncated: boolean
    listedCount: number
    totalCount: number | null
    totalHits: number
    l0Passed: number | null
  }

export const STRATEGY_PALETTE = ['#1d4ed8', '#0e7490', '#3730a3', '#155e75', '#2563eb', '#0891b2', '#4338ca', '#1e40af', '#0f766e', '#334155', '#3f3f46', '#374151', '#4b5563']
export const NO_HIT_COLOR = '#334155'

/** 流程 API 的 strategy_summary → 今日命中；非 canonical 一律未知（不是 0）。 */
export function strategyHitsFromSummary(summary: any, state: { loading: boolean; error: boolean; onRetry: () => void; canonical: boolean; l0Passed: number | null }): StrategyHits {
  if (state.loading) return { kind: 'loading' }
  if (state.error) return { kind: 'error', onRetry: state.onRetry }
  // 呼叫端以 raw_matrix_status === 'canonical_v4' 判斷；這裡再守一次，避免把 legacy fallback 的 0 當真。
  if (!state.canonical || summary?.raw_matrix_status !== 'canonical_v4') return { kind: 'unknown' }
  const strategies: any[] = Array.isArray(summary?.strategies) ? summary.strategies : []
  const byId = new Map<string, number>()
  const hits: Array<{ id: string; name: string; count: number; observed: boolean; color: string }> = []
  for (const row of strategies) {
    const id = typeof row?.strategy_id === 'string' ? row.strategy_id : null
    const count = Number(row?.selected_count)
    if (!id || !Number.isFinite(count) || count < 0) continue
    byId.set(id, count)
    hits.push({ id, name: strategyDisplayLabel(id, row.display_name), count, observed: row.status === 'observed', color: NO_HIT_COLOR })
  }
  hits.sort((left, right) => right.count - left.count || left.id.localeCompare(right.id))
  hits.forEach((hit, index) => { if (hit.count > 0) hit.color = STRATEGY_PALETTE[index % STRATEGY_PALETTE.length] })
  const totalCount = Number(summary?.strategies_total_count)
  return {
    kind: 'canonical',
    hits,
    byId,
    truncated: summary?.strategies_truncated === true,
    listedCount: strategies.length,
    totalCount: Number.isFinite(totalCount) ? totalCount : null,
    totalHits: hits.reduce((sum, hit) => sum + hit.count, 0),
    l0Passed: state.l0Passed ?? (Number.isFinite(Number(summary?.candidate_count)) ? Number(summary.candidate_count) : null),
  }
}
