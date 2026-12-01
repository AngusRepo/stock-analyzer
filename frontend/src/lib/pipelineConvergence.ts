/**
 * 流程追蹤「母體怎麼收斂」：把 API 回傳的各層數量轉成階梯帶的段落。
 * 層別與數字全部來自 API；不可用的層略過並列出，不補 0。
 */

export type FunnelLayerInput = {
  layer: string
  label?: string | null
  availability?: string | null
  input_count?: number | null
  passed?: number | null
  evaluated?: number | null
  reason_counts?: Record<string, number> | null
}

export type ConvergenceReason = { code: string; label: string; count: number }

export type ConvergenceSegment = {
  key: string
  names: string[]
  count: number
  /** 進入這一步的母體；第一段（起點）為 null。 */
  input: number | null
  /** 這一步刷掉幾檔；連續段＝上一段 − 本段，母體換掉的段＝本段母體 − 本段。 */
  drop: number | null
  /** null＝原因分布未知（後端沒給或對不上總數）；[]＝沒有刷掉。 */
  reasons: ConvergenceReason[] | null
  /** 母體不是上一段的延續（例如訊號層用 L1 seed、L4 用完整候選池）。 */
  gap: boolean
  gapNote: string | null
}

type Step = {
  key: string
  name: string
  count: number | null
  input: number | null
  reasonCounts?: Record<string, number> | null
  /** 這一步自己的母體說明；母體與上一段不同時顯示。 */
  population?: string
}

export const DROP_REASON_LABELS: Record<string, string> = {
  // L0（run metadata l0DropReasonConservation.primary_reason_counts）
  median_daily_traded_value_below_min: '成交值不足',
  price_out_of_range: '股價不在範圍',
  insufficient_price_history: '價格歷史不足',
  hard_trading_restriction_block: '交易限制（處置／全額交割）',
  etf_excluded: 'ETF 排除',
  zero_volume: '零成交量',
  l05_liquidity_observations_insufficient: '流動性觀測不足',
  // L1（策略矩陣命中拆分）
  no_strategy_hit: '沒有策略命中',
  non_production_strategy_only: '只命中非正式策略',
  l15_observe_only: '僅觀察（未入選 ML）',
  // 交易訊號
  HOLD: '觀望（HOLD）',
  SELL: '賣出（SELL）',
  OTHER: '未決／無訊號',
  // 明日待買（前端由 L4 目標與待買批次比對）
  already_held: '已持有，不需新買',
  not_in_pending_batch: '未列入待買批次',
  unknown: '未標原因',
}

export function dropReasonLabel(code: string): string {
  return DROP_REASON_LABELS[code] ?? `其他：${code}`
}

function finiteCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : null
}

function reasonList(counts: Record<string, number> | null | undefined): ConvergenceReason[] | null {
  if (counts == null) return null
  return Object.entries(counts)
    .filter(([, n]) => Number.isFinite(n) && n > 0)
    .map(([code, count]) => ({ code, label: dropReasonLabel(code), count }))
    .sort((a, b) => b.count - a.count || a.code.localeCompare(b.code))
}

/** 把 funnel_summary.layers 轉成步驟；不可用的層回傳在 skipped。 */
export function funnelSteps(layers: FunnelLayerInput[]): { steps: Step[]; skipped: string[] } {
  const steps: Step[] = []
  const skipped: string[] = []
  for (const layer of layers) {
    const available = layer.availability === 'available'
    const input = finiteCount(layer.input_count)
    const passed = finiteCount(layer.passed)
    if (!available || passed == null) {
      skipped.push(layer.layer === '交易訊號' ? '交易訊號' : `${layer.layer}${layer.label ? ` ${layer.label}` : ''}`)
      continue
    }
    switch (layer.layer) {
      case 'L0':
        steps.push({ key: 'l0-universe', name: 'L0 母體', count: input, input: null })
        steps.push({ key: 'l0-pass', name: 'L0 通過', count: passed, input, reasonCounts: layer.reason_counts })
        break
      case 'L1':
        steps.push({ key: 'l1', name: 'L1 入選 ML', count: passed, input, reasonCounts: layer.reason_counts })
        break
      case 'L2':
        steps.push({ key: 'l2', name: 'L2 入列', count: passed, input, reasonCounts: layer.reason_counts })
        break
      case 'L3': {
        const evaluated = finiteCount(layer.evaluated)
        steps.push({ key: 'l3-evaluated', name: 'L3 評估', count: evaluated, input, reasonCounts: {} })
        steps.push({ key: 'l3-pass', name: 'L3 合格', count: passed, input: evaluated, reasonCounts: layer.reason_counts })
        break
      }
      case '交易訊號':
        steps.push({ key: 'signal', name: '訊號 BUY', count: passed, input, reasonCounts: layer.reason_counts, population: 'L1 seed 名單的當日訊號' })
        break
      default:
        steps.push({ key: `layer-${layer.layer}`, name: layer.label ? `${layer.layer} ${layer.label}` : layer.layer, count: passed, input, reasonCounts: layer.reason_counts })
    }
  }
  return { steps, skipped }
}

/**
 * 依序串接步驟成段落：
 * - 母體（input）等於上一段數量＝連續；否則畫虛線台階並說明母體換成什麼。
 * - 連續且數量相同（沒刷掉）的相鄰步驟合併成一段（例：L2 入列＝L3 評估）。
 * - 數量未知的步驟略過並列入 skipped。
 */
export function buildConvergenceSegments(steps: Step[]): { segments: ConvergenceSegment[]; skipped: string[] } {
  const segments: ConvergenceSegment[] = []
  const skipped: string[] = []
  for (const step of steps) {
    if (step.count == null) { skipped.push(step.name); continue }
    const prev = segments[segments.length - 1]
    if (!prev) {
      segments.push({ key: step.key, names: [step.name], count: step.count, input: null, drop: null, reasons: [], gap: false, gapNote: null })
      continue
    }
    const gap = step.input == null || step.input !== prev.count
    const drop = gap ? (step.input == null ? null : step.input - step.count) : prev.count - step.count
    if (!gap && drop === 0) {
      prev.names.push(step.name)
      continue
    }
    const reasons = reasonList(step.reasonCounts)
    const reasonTotal = reasons?.reduce((sum, r) => sum + r.count, 0)
    segments.push({
      key: step.key,
      names: [step.name],
      count: step.count,
      input: step.input,
      drop,
      // 原因總數對不上這一步刷掉的量 → 未知，不畫局部分布。
      reasons: reasons != null && drop != null && reasonTotal === drop ? reasons : null,
      gap,
      gapNote: gap
        ? step.input == null
          ? '這層母體數量未知，不是上一段的延續'
          : `這層母體換成${step.population ? ` ${step.population}` : ''}（${step.input.toLocaleString()} 檔），不是上一段的延續`
        : null,
    })
  }
  return { segments, skipped }
}

/** L4 配置與明日待買兩步（資料來自 L4 計畫與待買批次，不在 pipeline view 內）。 */
export function downstreamSteps(input: {
  l4Pool: number | null
  l4Selected: number | null
  batchCount: number | null
  batchReasonCounts: Record<string, number> | null
  batchPopulation?: string
}): Step[] {
  return [
    { key: 'l4', name: 'L4 配置', count: input.l4Selected, input: input.l4Pool, population: 'L4 完整候選池', reasonCounts: null },
    { key: 'pending', name: '明日待買', count: input.batchCount, input: input.l4Selected, reasonCounts: input.batchReasonCounts, population: input.batchPopulation },
  ]
}

/** 平方根刻度高度（2000 檔與 4 檔能同框）。 */
export function ribbonHeight(count: number, max: number, maxHeight: number, minHeight = 12): number {
  if (!(max > 0)) return minHeight
  return Math.max(minHeight, Math.sqrt(Math.max(0, count) / max) * maxHeight)
}
