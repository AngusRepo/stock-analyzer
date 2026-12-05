/**
 * Single-name cap owner (merge A, Wei 11/30): trading:risk_config.position.maxSingleNamePct, fixed. The circuit
 * gauge no longer converts into a per-name cap; account and market risk act on the total exposure E instead
 * (riskChain mergeTotalExposure). A halt closes new buying, so the cap is 0.
 * `newBuyScale` (riskChain newBuyNameScale, P7) is passed only by the new-buy sizers; the L4 plan's name_cap
 * leaves it out, because the plan also caps holdings and P7 must not trim them. An invalid scale fails closed.
 */
export function riskNameCap(configuredSingleNameCap: unknown, halt: boolean, newBuyScale: unknown = 1): number {
  const configured = Number(configuredSingleNameCap)
  const scale = Number(newBuyScale)
  if (halt || !Number.isFinite(configured) || configured <= 0 || !Number.isFinite(scale) || scale <= 0) return 0
  return Math.min(1, configured) * Math.min(1, scale)
}
