/**
 * 流程與策略「① 今天怎麼收斂」：把 API 回傳的各層數量轉成逐層橫條的段落。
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
  /** 母體不是上一段的延續（例如明日待買用另一天的推薦批次）。 */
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
  /** 母體是這一步自己的（例如待買批次含 L4 以外的股票），即使數量剛好相同也不當成上一段的延續。 */
  ownPopulation?: boolean
}

export const DROP_REASON_LABELS: Record<string, string> = {
  // L0（run metadata l0DropReasonConservation.primary_reason_counts）
  median_daily_traded_value_below_min: '成交值不足',
  price_out_of_range: '股價不在範圍',
  insufficient_price_history: '價格歷史不足',
  hard_trading_restriction_block: '交易限制（處置／全額交割）',
  disposition_precursor_block: '處置前兆（連續注意）',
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
  // L4 未配置（前端由 L4 計畫 targets／forbidden_buys／forbidden_buy_reasons／opb.effective_constraints 算）
  l4_held_not_kept: '既有持股，L4 未續配',
  l4_forbidden_buy: '禁買清單',
  l4_not_allocated: '未禁買，最佳化未配置',
  l4_below_cost: 'Ê 不足成本',
  l4_above_cost_unallocated: '過成本但未配置',
  l4_forbidden_buys_halted: '禁買：暫停新買',
  l4_forbidden_beta_reference_halt: '禁買：Beta 參考資料不可用',
  l4_forbidden_halted_holding: '禁買：停牌持股',
  l4_forbidden_held_no_add: '禁買：既有持股不加碼',
  l4_forbidden_trading_restriction: '禁買：處置／停牌',
  l4_forbidden_disposition_precursor: '禁買：處置前兆',
  l4_forbidden_post_exit_cooldown: '禁買：出場冷卻期',
  l4_forbidden_unfillable: '禁買：連續買不到',
  l4_forbidden_liquidity: '禁買：流動性不足',
  l4_forbidden_extreme_volatility: '禁買：極端波動',
  l4_forbidden_risk_history_insufficient: '禁買：風險歷史不足',
  l4_forbidden_beta_unavailable: '禁買：個股無法計算 Beta',
  l4_forbidden_prediction_unavailable: '禁買：ML 證據缺漏',
  l4_forbidden_held_outside_pool: '禁買：池外持股不加碼',
  l4_forbidden_not_eligible: '禁買：不符合待買資格',
  l4_forbidden_unknown_source: '禁買：來源未標',
  l4_forbidden_veto: '禁買：風控否決',
  // 明日待買（前端由 L4 目標與待買批次比對）
  already_held: '已持有，不需新買',
  not_in_pending_batch: '未列入待買批次',
  unknown: '未標原因',
}

export function dropReasonLabel(code: string): string {
  if (DROP_REASON_LABELS[code]) return DROP_REASON_LABELS[code]
  if (code.startsWith('l4_forbidden_')) return `禁買：${code.slice('l4_forbidden_'.length)}`
  return `其他：${code}`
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

/** 舊交易訊號（daily_recommendations）：L4 不使用，不畫在主線，只在圖下註記。 */
export type SignalSideNote = { buy: number; population: number | null }

/** 把 funnel_summary.layers 轉成步驟；不可用的層回傳在 skipped，交易訊號另外回傳。 */
export function funnelSteps(layers: FunnelLayerInput[]): { steps: Step[]; skipped: string[]; signal: SignalSideNote | null } {
  const steps: Step[] = []
  const skipped: string[] = []
  let signal: SignalSideNote | null = null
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
        // L4 的母體是 L3 合格（final_selection），不是這份訊號；排進主線會在 L3→L4 之間造出假斷層。
        signal = { buy: passed, population: input }
        break
      default:
        steps.push({ key: `layer-${layer.layer}`, name: layer.label ? `${layer.layer} ${layer.label}` : layer.layer, count: passed, input, reasonCounts: layer.reason_counts })
    }
  }
  return { steps, skipped, signal }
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
    const gap = step.ownPopulation === true || step.input == null || step.input !== prev.count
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

type L4PlanLike = {
  targets: Record<string, { weight: number; current_weight: number; expected_return_gross?: number | null }>
  forbidden_buys?: string[] | null
  forbidden_buy_reasons?: Record<string, string> | null
  opb?: {
    effective_constraints?: {
      buy_cost?: number | null
      sell_cost?: number | null
    } | null
  } | null
}

export const L4_SELECTED_MIN_WEIGHT = 1e-7

function planDecisionCostRate(plan: L4PlanLike): number | null {
  const ec = plan.opb?.effective_constraints
  if (!ec) return null
  const buy = ec.buy_cost
  const sell = ec.sell_cost
  if (typeof buy !== 'number' || !Number.isFinite(buy) || buy < 0) return null
  if (typeof sell !== 'number' || !Number.isFinite(sell) || sell < 0) return null
  return buy + sell
}

/**
 * L4 候選池（plan.targets）中沒配置的檔、各自原因，以及配置裡有幾檔是維持既有持股。
 * 既有持股也在 forbidden_buys（不能再加碼），所以先判「既有持股未續配」再判禁買。
 * 有 forbidden_buy_reasons 時把禁買依原因拆開；有 opb.effective_constraints 成本率時把未禁買的拆成
 * 「Ê 不足成本」（Ê ≤ buy_cost + sell_cost）與「過成本但未配置」（Ê > buy_cost + sell_cost）。
 * 前端不寫死門檻；舊計畫沒有對應欄位時照現況顯示。
 */
export function l4AllocationBreakdown(plan: L4PlanLike): { reasonCounts: Record<string, number> | null; kept: number; added: number } {
  const forbidden = Array.isArray(plan.forbidden_buys) ? new Set(plan.forbidden_buys) : null
  const rawReasons = plan.forbidden_buy_reasons
  const hasValidReasonMap = Boolean(
    forbidden
    && rawReasons
    && typeof rawReasons === 'object'
    && !Array.isArray(rawReasons)
    && [...forbidden].every((symbol) => {
      const code = rawReasons[symbol]
      return typeof code === 'string' && code.trim().length > 0
    }),
  )
  const costRate = planDecisionCostRate(plan)
  const counts: Record<string, number> = {}
  const bump = (key: string) => { counts[key] = (counts[key] ?? 0) + 1 }
  let kept = 0, added = 0
  for (const [symbol, target] of Object.entries(plan.targets)) {
    const held = target.current_weight > 0
    if (target.weight > L4_SELECTED_MIN_WEIGHT) { if (held) kept += 1; else added += 1; continue }
    if (held) {
      bump('l4_held_not_kept')
    } else if (forbidden?.has(symbol)) {
      if (hasValidReasonMap) {
        bump(`l4_forbidden_${rawReasons![symbol].trim()}`)
      } else {
        bump('l4_forbidden_buy')
      }
    } else if (costRate !== null && typeof target.expected_return_gross === 'number' && Number.isFinite(target.expected_return_gross)) {
      bump(target.expected_return_gross <= costRate ? 'l4_below_cost' : 'l4_above_cost_unallocated')
    } else {
      bump('l4_not_allocated')
    }
  }
  // 計畫沒帶 forbidden_buys（舊版）就分不出禁買：原因未知，不畫局部分布。
  return { reasonCounts: forbidden ? counts : null, kept, added }
}

/** L4 配置與明日待買兩步（資料來自 L4 計畫與待買批次，不在 pipeline view 內）。L4 的母體是 L3 合格。 */
export function downstreamSteps(input: {
  l4Pool: number | null
  l4Selected: number | null
  l4ReasonCounts?: Record<string, number> | null
  batchCount: number | null
  batchReasonCounts: Record<string, number> | null
  batchPopulation?: string
  /** 待買批次不是 L4 選中的子集（含 L4 以外的股票或訊號日不同）：母體改成批次自己，不算成 L4 的減少。 */
  batchOwnPopulation?: boolean
}): Step[] {
  return [
    { key: 'l4', name: 'L4 配置', count: input.l4Selected, input: input.l4Pool, population: 'L4 候選池（與 L3 合格數不同）', reasonCounts: input.l4ReasonCounts ?? null },
    input.batchOwnPopulation
      ? { key: 'pending', name: '明日待買', count: input.batchCount, input: input.batchCount, reasonCounts: null, population: input.batchPopulation, ownPopulation: true }
      : { key: 'pending', name: '明日待買', count: input.batchCount, input: input.l4Selected, reasonCounts: input.batchReasonCounts, population: input.batchPopulation },
  ]
}

/** 逐層橫條長度（%）：平方根刻度、相對第一段，最小 0.6%（2000 檔與 4 檔能同框）。 */
export function funnelBarWidthPct(count: number, max: number, minPct = 0.6): number {
  if (!(max > 0)) return minPct
  return Math.min(100, Math.max(minPct, Math.sqrt(Math.max(0, count) / max) * 100))
}

/** 留 %：本段 count / 本段母體（input）；連續段母體＝上一段 count。第一段、母體未知的換母體段沒有比較對象。 */
export function funnelKeepText(segment: ConvergenceSegment, prev: ConvergenceSegment | null): string {
  if (!prev) return '—'
  if (segment.gap && segment.input == null) return '—'
  const base = segment.input ?? prev.count
  if (!(base > 0)) return '—'
  const ratio = segment.count / base
  return ratio > 0 && ratio < 0.005 ? '<1%' : `${Math.round(ratio * 100)}%`
}
