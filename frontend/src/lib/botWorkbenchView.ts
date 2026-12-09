export interface CapitalWaterlineSegment {
  key: 'position' | 'cash' | 'unsettled'
  label: string
  amount: number
  signedAmount: number
  pct: number
}

export interface CapitalWaterlineView {
  hasData: boolean
  totalBasis: number
  segments: CapitalWaterlineSegment[]
}

/**
 * 帳戶資金水位條：依持倉市值、可用現金與未交割在途計算比例（以真實 NAV 為分母）。
 * - 未交割為正（應收）：分母 = 持倉市值 + 可用現金 + 未交割應收。
 * - 未交割為負（待付，已包含於帳戶現金並於 NAV 扣除）：現金改列「淨可用現金 = max(0, cash + unsettled)」，
 *   分母 = 持倉市值 + 淨可用現金（等於真實 NAV，與組合風險「總曝險」口徑一致），待付款單獨標註扣抵（pct = 0，不重複加進分母）。
 */
export function computeCapitalWaterline(input: {
  positionValue: number
  cash: number
  netUnsettledSettlement: number
  totalAssets: number | null
}): CapitalWaterlineView {
  const positionAmt = Number.isFinite(input.positionValue) ? Math.max(0, input.positionValue) : 0
  const cashAmt = Number.isFinite(input.cash) ? Math.max(0, input.cash) : 0
  const unsettledSigned = Number.isFinite(input.netUnsettledSettlement) ? input.netUnsettledSettlement : 0
  const isPayable = unsettledSigned < 0
  const unsettledAmt = Math.abs(unsettledSigned)
  const effectiveCash = isPayable ? Math.max(0, cashAmt + unsettledSigned) : cashAmt
  const totalBasis = positionAmt + effectiveCash + (isPayable ? 0 : unsettledAmt)

  if (totalBasis <= 0 || input.totalAssets == null) {
    return { hasData: false, totalBasis: 0, segments: [] }
  }

  const segments: CapitalWaterlineSegment[] = [
    {
      key: 'position',
      label: '持倉市值',
      amount: positionAmt,
      signedAmount: positionAmt,
      pct: (positionAmt / totalBasis) * 100,
    },
    {
      key: 'cash',
      label: isPayable ? '淨可用現金' : '可用現金',
      amount: effectiveCash,
      signedAmount: effectiveCash,
      pct: (effectiveCash / totalBasis) * 100,
    },
  ]

  if (unsettledAmt > 0) {
    segments.push({
      key: 'unsettled',
      label: isPayable ? '未交割待付' : '未交割應收',
      amount: unsettledAmt,
      signedAmount: unsettledSigned,
      pct: isPayable ? 0 : (unsettledAmt / totalBasis) * 100,
    })
  }

  return { hasData: true, totalBasis, segments }
}

export interface PositionPriceRulerView {
  min: number
  max: number
  stopPct: number | null
  entryPct: number
  currentPct: number
  targetPct: number | null
  distToStopPct: number | null
  distToTargetPct: number | null
}

function clamp(v: number, lo: number, hi: number): number {
  return Math.max(lo, Math.min(hi, v))
}

/** 持倉停損←成本／現價→目標價格尺幾何：無停損且無目標時回傳 null，不捏造數值。 */
export function computePositionPriceRuler(input: {
  stop: number | null
  entry: number
  current: number
  target: number | null
}): PositionPriceRulerView | null {
  const { stop, entry, current, target } = input
  if (!Number.isFinite(entry) || entry <= 0 || !Number.isFinite(current) || current <= 0) return null
  const validStop = stop != null && Number.isFinite(stop) && stop > 0 ? stop : null
  const validTarget = target != null && Number.isFinite(target) && target > 0 ? target : null
  if (validStop == null && validTarget == null) return null

  const anchors = [entry, current, ...(validStop != null ? [validStop] : []), ...(validTarget != null ? [validTarget] : [])]
  const rawMin = Math.min(...anchors)
  const rawMax = Math.max(...anchors)
  const span = rawMax - rawMin
  const pad = span > 0 ? span * 0.06 : Math.max(entry * 0.03, 0.5)
  const min = rawMin - pad
  const max = rawMax + pad
  const toPct = (price: number) => clamp(((price - min) / (max - min)) * 100, 3, 97)

  return {
    min,
    max,
    stopPct: validStop != null ? toPct(validStop) : null,
    entryPct: toPct(entry),
    currentPct: toPct(current),
    targetPct: validTarget != null ? toPct(validTarget) : null,
    distToStopPct: validStop != null ? ((current - validStop) / current) * 100 : null,
    distToTargetPct: validTarget != null ? ((validTarget - current) / current) * 100 : null,
  }
}

export interface GroupedOrderFill {
  groupKey: string
  symbol: string
  name: string
  side: string
  latestCreatedAt: string | null
  earliestCreatedAt: string | null
  totalShares: number
  weightedAvgPrice: number
  isGrouped: boolean
  fillCount: number
  primaryOrder: any
  children: any[]
}

function twDateKey(createdAt?: string | null): string {
  if (!createdAt || typeof createdAt !== 'string') return 'unknown'
  const parsed = Date.parse(createdAt.includes('T') || createdAt.endsWith('Z') ? createdAt : `${createdAt.replace(' ', 'T')}Z`)
  if (!Number.isFinite(parsed)) return createdAt.slice(0, 10)
  return new Date(parsed + 8 * 3600_000).toISOString().slice(0, 10)
}

function parseNoteObject(note: unknown): Record<string, any> {
  if (!note) return {}
  if (typeof note === 'object') return note as Record<string, any>
  if (typeof note !== 'string') return {}
  try {
    const parsed = JSON.parse(note)
    return parsed && typeof parsed === 'object' ? parsed : {}
  } catch {
    return {}
  }
}

/**
 * 成交明細拆單聚合（Wei 定案 #3）：
 * 同一筆委託（同 parent/pending_buy_id，或同台灣交易日＋同標的＋同買賣方向）拆成多筆部分成交時，
 * 預設聚合為 1 列（顯示總股數、加權均價、筆數），點開再展開各細筆。
 */
export function groupSplitOrderFills(orders: any[]): GroupedOrderFill[] {
  if (!Array.isArray(orders) || orders.length === 0) return []
  const buckets = new Map<string, any[]>()
  const orderedKeys: string[] = []

  for (const order of orders) {
    const note = parseNoteObject(order?.note)
    const refId = order?.parent_order_id ?? order?.pending_buy_id ?? order?.execution_batch_id ?? note.parent_order_id ?? note.pending_buy_id ?? null
    const dateKey = twDateKey(order?.created_at)
    const side = String(order?.side ?? '').toLowerCase()
    const symbol = String(order?.symbol ?? '')
    const key = refId != null && String(refId).trim() !== ''
      ? `${dateKey}|${side}|${symbol}|ref:${String(refId)}`
      : `${dateKey}|${side}|${symbol}`
    const existing = buckets.get(key)
    if (existing) {
      existing.push(order)
    } else {
      buckets.set(key, [order])
      orderedKeys.push(key)
    }
  }

  return orderedKeys.map((groupKey) => {
    const children = buckets.get(groupKey) ?? []
    const primary = children[0]
    const last = children[children.length - 1]
    let totalShares = 0
    let weightedNotional = 0
    for (const child of children) {
      const shares = Number(child?.shares ?? 0)
      const price = Number(child?.price ?? 0)
      if (Number.isFinite(shares) && shares > 0) {
        totalShares += shares
        if (Number.isFinite(price) && price > 0) {
          weightedNotional += shares * price
        }
      }
    }
    const fallbackPrice = Number(primary?.price ?? 0)
    const weightedAvgPrice = totalShares > 0 && weightedNotional > 0
      ? weightedNotional / totalShares
      : Number.isFinite(fallbackPrice) ? fallbackPrice : 0

    return {
      groupKey,
      symbol: String(primary?.symbol ?? ''),
      name: String(primary?.name ?? ''),
      side: String(primary?.side ?? '').toLowerCase(),
      latestCreatedAt: primary?.created_at ?? null,
      earliestCreatedAt: last?.created_at ?? null,
      totalShares,
      weightedAvgPrice,
      isGrouped: children.length > 1,
      fillCount: children.length,
      primaryOrder: primary,
      children,
    }
  })
}

export interface RealizedHistogramBin {
  key: string
  label: string
  count: number
  isPositive: boolean
}

export interface RealizedPnlHistogramView {
  totalClosed: number
  winCount: number
  lossCount: number
  flatCount: number
  winRatePct: number | null
  profitFactor: number | null
  maxCount: number
  bins: RealizedHistogramBin[]
}

const HISTOGRAM_DEFS: Array<{ key: string; label: string; isPositive: boolean; match: (pct: number) => boolean }> = [
  { key: 'lt-6', label: '<-6%', isPositive: false, match: (p) => p < -6 },
  { key: '-6to-3', label: '-6~-3%', isPositive: false, match: (p) => p >= -6 && p < -3 },
  { key: '-3to0', label: '-3~0%', isPositive: false, match: (p) => p >= -3 && p < 0 },
  { key: '0to3', label: '0~+3%', isPositive: true, match: (p) => p >= 0 && p < 3 },
  { key: '3to6', label: '+3~+6%', isPositive: true, match: (p) => p >= 3 && p < 6 },
  { key: 'gt6', label: '>+6%', isPositive: true, match: (p) => p >= 6 },
]

function finiteOrNull(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

/** 依已平倉賣單動態計算報酬分佈直方圖與勝率／盈虧比；無資料時回傳 totalClosed=0。 */
export function buildRealizedPnlHistogram(orders: any[]): RealizedPnlHistogramView {
  const bins: RealizedHistogramBin[] = HISTOGRAM_DEFS.map((d) => ({
    key: d.key,
    label: d.label,
    count: 0,
    isPositive: d.isPositive,
  }))

  let totalClosed = 0
  let winCount = 0
  let lossCount = 0
  let flatCount = 0
  let grossProfit = 0
  let grossLoss = 0

  if (Array.isArray(orders)) {
    for (const order of orders) {
      if (String(order?.side ?? '').toLowerCase() !== 'sell') continue
      const note = parseNoteObject(order?.note)
      let pnl = finiteOrNull(order?.realized_pnl ?? note.realized_pnl)
      let pct = finiteOrNull(order?.realized_pnl_pct ?? note.realized_pnl_pct)

      if (pnl == null || pct == null) {
        const entryPrice = finiteOrNull(note.entry_price)
        const exitPrice = finiteOrNull(order?.price)
        const shares = finiteOrNull(order?.shares)
        if (entryPrice != null && entryPrice > 0 && exitPrice != null && shares != null && shares > 0) {
          const commission = finiteOrNull(order?.commission) ?? 0
          const tax = finiteOrNull(order?.tax) ?? 0
          if (pnl == null) pnl = Math.round((exitPrice - entryPrice) * shares - commission - tax)
          if (pct == null) pct = Math.round(((pnl / (entryPrice * shares)) * 100) * 100) / 100
        }
      }

      if (pct == null) continue
      totalClosed += 1
      const defIdx = HISTOGRAM_DEFS.findIndex((d) => d.match(pct!))
      if (defIdx >= 0) bins[defIdx].count += 1

      const metric = pnl ?? pct
      if (metric > 0) {
        winCount += 1
        if (pnl != null) grossProfit += pnl
      } else if (metric < 0) {
        lossCount += 1
        if (pnl != null) grossLoss += Math.abs(pnl)
      } else {
        flatCount += 1
      }
    }
  }

  const maxCount = Math.max(1, ...bins.map((b) => b.count))
  const winRatePct = totalClosed > 0 ? (winCount / totalClosed) * 100 : null
  const profitFactor = grossLoss > 0 ? grossProfit / grossLoss : null

  return {
    totalClosed,
    winCount,
    lossCount,
    flatCount,
    winRatePct,
    profitFactor,
    maxCount,
    bins,
  }
}

export interface IntradayGateBucket {
  label: string
  filled: number
  deferred: number
  blocked: number
  skipped: number
}

/** 讀取 /api/paper/gate-calibration 可能帶來的分時桶陣列；未提供時回傳空陣列（優雅降級，不捏造）。 */
export function parseIntradayGateBuckets(data: any): IntradayGateBucket[] {
  const raw = data?.intraday_buckets ?? data?.hourly ?? data?.slots
  if (!Array.isArray(raw) || raw.length === 0) return []
  const result: IntradayGateBucket[] = []
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue
    const label = String(item.label ?? item.slot ?? item.hour ?? '').trim()
    if (!label) continue
    const filled = Math.max(0, Number(item.filled ?? 0) || 0)
    const deferred = Math.max(0, Number(item.deferred ?? 0) || 0)
    const blocked = Math.max(0, Number(item.blocked ?? 0) || 0)
    const skipped = Math.max(0, Number(item.skipped ?? 0) || 0)
    result.push({ label, filled, deferred, blocked, skipped })
  }
  return result
}
