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
   * The new-buy floor under P7 (Wei 12/07): trading:config position.minPositionValue and the NAV the new buy is
   * sized against. Read only with newBuyScale below 1; omitted means no floor.
   */
  newBuyMinValue?: { minPositionValue: unknown; nav: unknown }
}

/**
 * Single-name cap (Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是唯一降風險 owner).
 *   share    = min(1, maxSingleNamePct / greenTargetExposure)
 *   name_cap = min(maxSingleNamePct, share x E)
 * E (market level target x P1/P5/P6, riskChain mergeTotalExposure) is the only de-risk owner: the circuit gauge
 * does not shrink the cap a second time, so a layer outside E (P3/P4 high-vol) leaves it where E puts it.
 * `newBuyScale` (riskChain newBuyNameScale, P7) is passed only by the new-buy sizers and multiplies on top
 * (Wei 11/30: P7 只影響新買); the L4 plan's name_cap leaves it out, because the plan also caps holdings.
 * Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. When the cap without P7 x NAV reaches
 * minPositionValue (`newBuyMinValue`) and P7 takes it below, the new-buy cap is the share worth minPositionValue.
 * A cap already below minPositionValue without P7 is E's decision and stays as it is; the floor never lifts the cap
 * above the cap without P7, so E and the exposure cap still bound the buy.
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
  const cap = ceiling < green ? ceiling * Math.min(1, exposure / green) : Math.min(ceiling, exposure)
  const scaled = cap * Math.min(1, scale)
  if (scale >= 1 || !input.newBuyMinValue) return scaled
  const minValue = Number(input.newBuyMinValue.minPositionValue)
  const nav = Number(input.newBuyMinValue.nav)
  if (![minValue, nav].every(v => Number.isFinite(v) && v > 0) || cap * nav < minValue) return scaled
  // The share whose x NAV is at least minPositionValue: one ulp up when the division rounds down, so the sizer's
  // share x NAV never lands a fraction under the minimum and turns into allocator_budget_below_min.
  let floor = minValue / nav
  if (floor * nav < minValue) floor *= 1 + Number.EPSILON
  return Math.max(scaled, Math.min(cap, floor))
}
