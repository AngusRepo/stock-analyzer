export interface PortfolioDeRiskHolding {
  symbol: string
  shares: number
  price: number
  weakness: number
  /** Expected gross return (Ê) from today's L4 plan (`plan.targets[symbol]?.expected_return_gross`).
   * Never recomputed here. When `orderingMode === 'plan_ehat'`, null/missing/non-finite maps to `0.0`,
   * matching `ml-controller/services/l4_distribution_runtime.py:371` and
   * `ml-controller/services/l4_sealed_execution.py:150,163`. */
  expectedReturnGross?: number | null
}

export type PortfolioDeRiskOrderingMode = 'plan_ehat' | 'weakness_fallback'

export interface PortfolioDeRiskPlan {
  required: boolean
  orderingMode: PortfolioDeRiskOrderingMode
  currentExposure: number
  targetExposure: number
  currentPositionsValue: number
  targetPositionsValue: number
  projectedPositionsValue: number
  deductedAllocatorSellValue: number
  fullExitSymbols: string[]
  reductions: Record<string, number>
}

function finiteNonNegative(value: unknown): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0
}

function compareAscii(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

/** Allocator-aligned Ê value: missing/null/non-finite -> 0.0 (`l4_distribution_runtime.py:371`). */
export function allocatorEffectiveEhat(value: number | null | undefined): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : 0
}

export function buildPortfolioDeRiskPlan(params: {
  totalPortfolio: number
  targetExposure: number
  holdings: PortfolioDeRiskHolding[]
  /** trading:config position.minPositionValue (the L4 min_trade_value owner): a partial reduction worth less is
   * not sold; a full exit always is, as in the L4 target exit (otherwise a 0 target could never empty a small
   * holding). */
  minTradeValue: number
  /** Card #208 §2.3: locked (e.g. confirmed halted) symbols are counted in total positions value / exposure,
   * never reduced, and enforce effective_target = max(target, locked_value). */
  lockedSymbols?: ReadonlySet<string>
  /** Card #1013 A.3: 'plan_ehat' sorts unlocked holdings by lowest L4 plan Ê ascending (tie-break symbol ASCII),
   * matching `l4_sealed_execution.py:150,163`; 'weakness_fallback' sorts by weakness descending (tie-break symbol ASCII). */
  orderingMode?: PortfolioDeRiskOrderingMode
  /** Card #1013 A.4: allocator's pending/unfilled planned sell shares for today's round (symbol -> shares).
   * Deducted ONLY when `targetExposure > 0` (lamp/exposure de-risk); NEVER applied to P9 full liquidation (`targetExposure === 0`).
   * If risk needs additional shares on a symbol that already has pending allocator shares, `reductions[symbol]` holds
   * the combined shares (`l4Shares + extraShares`) so `resolvePositionExit` executes the full reduction in one order. */
  pendingAllocatorSells?: Readonly<Record<string, number>>
}): PortfolioDeRiskPlan {
  const minTradeValue = Number(params.minTradeValue)
  if (!Number.isFinite(minTradeValue) || minTradeValue < 0) throw new Error('portfolio_derisk_min_trade_value_invalid')
  const totalPortfolio = finiteNonNegative(params.totalPortfolio)
  const targetExposure = Math.max(0, Math.min(1, Number(params.targetExposure) || 0))
  const locked = params.lockedSymbols
  const orderingMode: PortfolioDeRiskOrderingMode = params.orderingMode ?? 'weakness_fallback'
  const holdings = params.holdings
    .map((holding) => ({
      ...holding,
      shares: Math.max(0, Math.floor(finiteNonNegative(holding.shares))),
      price: finiteNonNegative(holding.price),
      weakness: Number.isFinite(Number(holding.weakness)) ? Number(holding.weakness) : 0,
      effectiveEhat: allocatorEffectiveEhat(holding.expectedReturnGross),
    }))
    .filter((holding) => holding.shares > 0 && holding.price > 0)
  const currentPositionsValue = holdings.reduce((sum, holding) => sum + holding.shares * holding.price, 0)
  const lockedPositionsValue = locked && locked.size > 0
    ? holdings.filter((holding) => locked.has(holding.symbol)).reduce((sum, holding) => sum + holding.shares * holding.price, 0)
    : 0
  const targetPositionsValue = totalPortfolio * targetExposure
  const effectiveTargetPositionsValue = Math.max(targetPositionsValue, lockedPositionsValue)

  // Card #1013 A.4: deduct allocator's pending/unfilled planned sells for de-risk ONLY (never when targetExposure === 0 / P9).
  const l4PlannedBySymbol = new Map<string, number>()
  let deductedAllocatorSellValue = 0
  if (targetExposure > 0 && params.pendingAllocatorSells) {
    for (const holding of holdings) {
      if (locked?.has(holding.symbol)) continue
      const planned = Math.min(holding.shares, Math.floor(finiteNonNegative(params.pendingAllocatorSells[holding.symbol])))
      if (planned > 0) {
        l4PlannedBySymbol.set(holding.symbol, planned)
        deductedAllocatorSellValue += planned * holding.price
      }
    }
  }

  let projectedPositionsValue = Math.max(0, currentPositionsValue - deductedAllocatorSellValue)
  const fullExitSymbols: string[] = []
  const reductions: Record<string, number> = {}

  if (totalPortfolio > 0 && projectedPositionsValue > effectiveTargetPositionsValue) {
    const orderedHoldings = holdings
      .filter((holding) => !locked?.has(holding.symbol))
      .sort((a, b) => (
        orderingMode === 'plan_ehat'
          ? (a.effectiveEhat - b.effectiveEhat || compareAscii(a.symbol, b.symbol))
          : (b.weakness - a.weakness || compareAscii(a.symbol, b.symbol))
      ))
    for (const holding of orderedHoldings) {
      if (projectedPositionsValue <= effectiveTargetPositionsValue) break
      const l4Shares = l4PlannedBySymbol.get(holding.symbol) ?? 0
      const availableShares = holding.shares - l4Shares
      if (availableShares <= 0) continue
      // Odd lots are legal. Sell only the remaining excess, rounded up by one share.
      const extraShares = Math.min(availableShares, Math.ceil((projectedPositionsValue - effectiveTargetPositionsValue) / holding.price))
      if (extraShares <= 0) continue
      const combinedShares = l4Shares + extraShares
      if (combinedShares < holding.shares && combinedShares * holding.price < minTradeValue) continue
      projectedPositionsValue -= extraShares * holding.price
      reductions[holding.symbol] = combinedShares
      if (combinedShares === holding.shares) fullExitSymbols.push(holding.symbol)
    }
  }

  return {
    required: Object.keys(reductions).length > 0,
    orderingMode,
    currentExposure: totalPortfolio > 0 ? currentPositionsValue / totalPortfolio : 0,
    targetExposure,
    currentPositionsValue,
    targetPositionsValue,
    projectedPositionsValue: Math.max(0, projectedPositionsValue),
    deductedAllocatorSellValue,
    fullExitSymbols,
    reductions,
  }
}
