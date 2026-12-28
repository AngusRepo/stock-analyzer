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
  let projectedPositionsValue = currentPositionsValue
  const fullExitSymbols: string[] = []
  const reductions: Record<string, number> = {}

  if (totalPortfolio > 0 && currentPositionsValue > effectiveTargetPositionsValue) {
    const orderedHoldings = holdings
      .filter((holding) => !locked?.has(holding.symbol))
      .sort((a, b) => (
        orderingMode === 'plan_ehat'
          ? (a.effectiveEhat - b.effectiveEhat || compareAscii(a.symbol, b.symbol))
          : (b.weakness - a.weakness || compareAscii(a.symbol, b.symbol))
      ))
    for (const holding of orderedHoldings) {
      if (projectedPositionsValue <= effectiveTargetPositionsValue) break
      // Odd lots are legal. Sell only the excess, rounded up by one share.
      const shares = Math.min(holding.shares, Math.ceil((projectedPositionsValue - effectiveTargetPositionsValue) / holding.price))
      if (shares < holding.shares && shares * holding.price < minTradeValue) continue
      projectedPositionsValue -= shares * holding.price
      reductions[holding.symbol] = shares
      if (shares === holding.shares) fullExitSymbols.push(holding.symbol)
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
    fullExitSymbols,
    reductions,
  }
}
