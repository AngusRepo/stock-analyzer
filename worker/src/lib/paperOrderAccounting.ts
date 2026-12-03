export const REALIZED_PNL_BASIS = 'position_vwap_net_v2' as const
/** Marks a note whose position had no usable avg_cost, so the first-fill price stood in (pre-v2 semantics). */
export const REALIZED_PNL_FALLBACK_BASIS = 'entry_price_sell_fees_v1' as const

export interface RealizedPnlInput {
  /** Position first-fill price; kept in the note for display, not used as the cost basis when avg_cost is valid. */
  entryPrice: number
  /** paper_positions.avg_cost: average of (fill value + buy commission) over every buy fill of the position. */
  costBasisPerShare: number | null | undefined
  exitPrice: number
  shares: number
  /** Sell-side commission of this order. */
  commission?: number | null
  /** Sell-side transaction tax of this order. */
  tax?: number | null
}

export interface RealizedPnlSnapshot {
  entry_price: number
  exit_price: number
  shares: number
  cost_basis_per_share: number
  cost_basis: number
  gross_pnl: number
  fees: number
  realized_pnl: number
  realized_pnl_pct: number
  realized_pnl_basis: typeof REALIZED_PNL_BASIS | typeof REALIZED_PNL_FALLBACK_BASIS
}

export interface SellOrderRowForPnl {
  price: number
  shares: number
  commission?: number | null
  tax?: number | null
  note?: unknown
}

/**
 * Net realized P&L of one sell against the position's fee-inclusive average cost:
 * shares sold carry their pro-rata share of every buy fill and buy commission, and
 * this order's commission + tax are subtracted, so the child sells of one position
 * sum to the position-level result. gross_pnl is before sell-side fees only.
 */
export function calcRealizedPnlSnapshot(input: RealizedPnlInput): RealizedPnlSnapshot {
  const shares = Math.max(0, Math.floor(input.shares))
  const entryPrice = Number(input.entryPrice)
  const exitPrice = Number(input.exitPrice)
  const commission = Number(input.commission ?? 0)
  const tax = Number(input.tax ?? 0)
  const avgCost = Number(input.costBasisPerShare)
  const hasAvgCost = Number.isFinite(avgCost) && avgCost > 0
  const costBasisPerShare = hasAvgCost ? avgCost : entryPrice
  const costBasis = costBasisPerShare * shares
  const grossPnl = exitPrice * shares - costBasis
  const fees = commission + tax
  const realizedPnl = grossPnl - fees

  return {
    entry_price: entryPrice,
    exit_price: exitPrice,
    shares,
    cost_basis_per_share: costBasisPerShare,
    cost_basis: Math.round(costBasis * 100) / 100,
    gross_pnl: Math.round(grossPnl),
    fees: Math.round(fees),
    realized_pnl: Math.round(realizedPnl),
    realized_pnl_pct: costBasis > 0 ? Math.round((realizedPnl / costBasis * 100) * 100) / 100 : 0,
    realized_pnl_basis: hasAvgCost ? REALIZED_PNL_BASIS : REALIZED_PNL_FALLBACK_BASIS,
  }
}

export function parseSellOrderNote(note: unknown): Record<string, unknown> {
  if (!note) return {}
  if (typeof note === 'object' && !Array.isArray(note)) return note as Record<string, unknown>
  if (typeof note !== 'string') return {}
  try {
    const parsed = JSON.parse(note)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed as Record<string, unknown> : {}
  } catch {
    return { memo: note }
  }
}

export function buildSellOrderNote(
  base: Record<string, unknown>,
  pnlInput: RealizedPnlInput,
): string {
  return JSON.stringify({
    ...base,
    ...calcRealizedPnlSnapshot(pnlInput),
  })
}

export function estimateSellOrderRealizedPnl(row: SellOrderRowForPnl): number | null {
  const note = parseSellOrderNote(row.note)
  const notePnl = Number(note.realized_pnl)
  if (Number.isFinite(notePnl)) return notePnl

  const entryPrice = Number(note.entry_price)
  if (!Number.isFinite(entryPrice) || entryPrice <= 0) return null

  return calcRealizedPnlSnapshot({
    entryPrice,
    costBasisPerShare: Number(note.cost_basis_per_share),
    exitPrice: Number(row.price),
    shares: Number(row.shares),
    commission: row.commission,
    tax: row.tax,
  }).realized_pnl
}

export function summarizeSellOrderLosses(rows: SellOrderRowForPnl[]): { losses: number; total: number } {
  let losses = 0
  let total = 0
  for (const row of rows) {
    const pnl = estimateSellOrderRealizedPnl(row)
    if (pnl == null) continue
    total += 1
    if (pnl < 0) losses += 1
  }
  return { losses, total }
}
