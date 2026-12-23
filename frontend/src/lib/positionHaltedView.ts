export interface PositionHaltedView {
  halted: boolean
  badgeLabel: string
  valuationLabel: string
  valuationDate: string | null
  startDate: string | null
  tradingDays: number | null
}

/**
 * Display model for confirmed halted holdings on Today's positions list (Card #208 §2.5).
 * Returns null when the holding is not confirmed halted so normal rows remain untouched.
 */
export function positionHaltedView(position: {
  halted?: boolean | null
  price_source?: string | null
  halted_valuation_date?: string | null
  halted_start_date?: string | null
  halted_trading_days?: number | null
} | null | undefined): PositionHaltedView | null {
  if (!position) return null
  const isHalted = position.halted === true || position.price_source === 'halted_last_close'
  if (!isHalted) return null
  const valuationDate = typeof position.halted_valuation_date === 'string' && position.halted_valuation_date.trim()
    ? position.halted_valuation_date.trim()
    : null
  const startDate = typeof position.halted_start_date === 'string' && position.halted_start_date.trim()
    ? position.halted_start_date.trim()
    : null
  const tradingDays = typeof position.halted_trading_days === 'number' && Number.isFinite(position.halted_trading_days)
    ? position.halted_trading_days
    : null
  return {
    halted: true,
    badgeLabel: '停牌',
    valuationLabel: valuationDate ? `停牌估值 · ${valuationDate}` : '停牌估值',
    valuationDate,
    startDate,
    tradingDays,
  }
}
