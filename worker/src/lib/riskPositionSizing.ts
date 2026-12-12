export interface RiskNameCapInput {
  /** trading:risk_config.position.maxSingleNamePct: the single-name cap at the green exposure, and its ceiling. */
  configuredSingleNameCap: unknown
  /** trading:risk_config.portfolio.greenTargetExposure: the E at which the cap is maxSingleNamePct. */
  greenTargetExposure: unknown
  /** The total exposure E the caller sizes against (riskChain targetExposurePct; the packet's market-level E). */
  totalExposure: unknown
  halt: boolean
  /** riskChain newBuyNameScale (P7). New-buy sizers only; omitted means 1. */
  newBuyScale?: unknown
  /**
   * Minimum position value and NAV (trading:config position.minPositionValue and the NAV sized against).
   * Used by both the E-layer 30k cliff (Wei 12/11, board#602: when E x NAV >= minPositionValue but
   * share x E x NAV < minPositionValue, raise the single-name cap to min(minPositionValue / NAV, E, maxSingleNamePct)
   * so the portfolio buys fewer names instead of 0 without breaching maxSingleNamePct; when E x NAV < minPositionValue,
   * return 0) and the P7 new-buy floor (Wei 12/07, when newBuyScale < 1). Omitted means neither floor is applied.
   */
  newBuyMinValue?: { minPositionValue: unknown; nav: unknown }
}

/**
 * Single-name cap (Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是唯一降風險 owner).
 *   share    = min(1, maxSingleNamePct / greenTargetExposure)
 *   name_cap = min(maxSingleNamePct, share x E)
 * E (market level target x P1/P5/P6, riskChain mergeTotalExposure) is the only de-risk owner: the circuit gauge
 * does not shrink the cap a second time, so a layer outside E (P3/P4 high-vol) leaves it where E puts it.
 * Wei 12/11 (board#602): when `newBuyMinValue` (`minPositionValue`, `nav`) is supplied:
 *   - If min(1, E) x NAV < minPositionValue: even one minimum-sized position does not fit -> return 0.
 *   - If min(1, E) x NAV >= minPositionValue and cap x NAV < minPositionValue: raise cap to min(floor, min(1, E), ceiling),
 *     where floor is the smallest weight with floor x NAV >= minPositionValue and ceiling = min(1, maxSingleNamePct);
 *     E still caps total exposure and maxSingleNamePct still bounds concentration, so the plan and sizers buy/keep fewer
 *     names (<= floor(E x NAV / minPositionValue)) instead of 0.
 * `newBuyScale` (riskChain newBuyNameScale, P7) is passed only by the new-buy sizers and multiplies on top
 * (Wei 11/30: P7 只影響新買); the L4 plan's name_cap leaves it out, because the plan also caps holdings.
 * Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. When cap x NAV reaches minPositionValue and P7 takes it
 * below, the new-buy cap floors at min(cap, floor), never amplifying above cap or floor.
 * A halt, or any invalid or non-positive input (E, greenTargetExposure, maxSingleNamePct, scale), fails closed (0).
 */
export function riskNameCap(input: RiskNameCapInput): number {
  const configured = Number(input.configuredSingleNameCap)
  const green = Number(input.greenTargetExposure)
  const exposure = input.totalExposure === null ? Number.NaN : Number(input.totalExposure)
  const scale = input.newBuyScale === undefined ? 1 : Number(input.newBuyScale)
  if (input.halt || ![configured, green, exposure, scale].every(v => Number.isFinite(v) && v > 0)) return 0
  const ceiling = Math.min(1, configured)
  // min(ceiling, share x E), written so that E = green gives exactly maxSingleNamePct.
  let cap = ceiling < green ? ceiling * Math.min(1, exposure / green) : Math.min(ceiling, exposure)

  const minValue = input.newBuyMinValue ? Number(input.newBuyMinValue.minPositionValue) : Number.NaN
  const nav = input.newBuyMinValue ? Number(input.newBuyMinValue.nav) : Number.NaN
  const hasMinFloor = Number.isFinite(minValue) && minValue > 0 && Number.isFinite(nav) && nav > 0
  let floor = Number.NaN
  if (hasMinFloor) {
    const effExposure = Math.min(1, exposure)
    if (effExposure * nav < minValue) return 0
    // The share whose x NAV is at least minPositionValue: one ulp up when the division rounds down, so the sizer's
    // share x NAV never lands a fraction under the minimum and turns into allocator_budget_below_min.
    floor = minValue / nav
    if (floor * nav < minValue) floor *= 1 + Number.EPSILON
    if (cap * nav < minValue) cap = Math.min(floor, effExposure, ceiling)
  }

  const scaled = cap * Math.min(1, scale)
  if (scale >= 1 || !hasMinFloor || cap * nav < minValue) return scaled
  return Math.max(scaled, Math.min(cap, floor))
}
