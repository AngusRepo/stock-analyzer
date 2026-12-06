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
}

/**
 * Single-name cap (Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是唯一降風險 owner).
 *   share    = min(1, maxSingleNamePct / greenTargetExposure)
 *   name_cap = min(maxSingleNamePct, share x E)
 * E (market level target x P1/P5/P6, riskChain mergeTotalExposure) is the only de-risk owner: the circuit gauge
 * does not shrink the cap a second time, so a layer outside E (P3/P4 high-vol) leaves it where E puts it.
 * `newBuyScale` (riskChain newBuyNameScale, P7) is passed only by the new-buy sizers and multiplies on top
 * (Wei 11/30: P7 只影響新買); the L4 plan's name_cap leaves it out, because the plan also caps holdings.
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
  return cap * Math.min(1, scale)
}
