import {
  REALIZED_PNL_BASIS,
  REALIZED_PNL_FALLBACK_BASIS,
  parseSellOrderNote,
  type SellOrderRowForPnl,
} from './paperOrderAccounting'

export const REALIZED_PNL_LEGACY_UNVERSIONED = 'legacy_unversioned' as const

export type RealizedPnlBasisLabel =
  | typeof REALIZED_PNL_BASIS
  | typeof REALIZED_PNL_FALLBACK_BASIS
  | typeof REALIZED_PNL_LEGACY_UNVERSIONED

const KNOWN_BASIS_VALUES: ReadonlySet<string> = new Set([
  REALIZED_PNL_BASIS,
  REALIZED_PNL_FALLBACK_BASIS,
])

/**
 * Classifies the realized_pnl calculation basis of a sell order on read without mutating D1.
 * Follows the exact same note-parsing path as estimateSellOrderRealizedPnl:
 * 1. Explicit known realized_pnl_basis -> return it; unknown string -> warn + legacy_unversioned.
 * 2. Finite note.realized_pnl without basis -> legacy_unversioned.
 * 3. No stored realized_pnl, positive note.entry_price -> entry_price_sell_fees_v1.
 * 4. Otherwise -> null (matching estimateSellOrderRealizedPnl returning null).
 */
export function sellOrderRealizedPnlBasis(row: SellOrderRowForPnl): RealizedPnlBasisLabel | null {
  const note = parseSellOrderNote(row.note)
  const rawBasis = note.realized_pnl_basis
  if (typeof rawBasis === 'string' && rawBasis.trim().length > 0) {
    const normalized = rawBasis.trim()
    if (KNOWN_BASIS_VALUES.has(normalized)) {
      return normalized as typeof REALIZED_PNL_BASIS | typeof REALIZED_PNL_FALLBACK_BASIS
    }
    console.warn(`[realizedPnlBasis] unknown realized_pnl_basis=${normalized}; classifying as ${REALIZED_PNL_LEGACY_UNVERSIONED}`)
    return REALIZED_PNL_LEGACY_UNVERSIONED
  }

  const notePnl = Number(note.realized_pnl)
  if (Number.isFinite(notePnl)) {
    return REALIZED_PNL_LEGACY_UNVERSIONED
  }

  const entryPrice = Number(note.entry_price)
  if (Number.isFinite(entryPrice) && entryPrice > 0) {
    return REALIZED_PNL_FALLBACK_BASIS
  }

  return null
}

/** Anything other than position_vwap_net_v2 is treated as legacy (fail-closed, never v2). */
export function isLegacyRealizedPnlBasis(basis: RealizedPnlBasisLabel | null): boolean {
  return basis !== REALIZED_PNL_BASIS
}
