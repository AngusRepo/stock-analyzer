/**
 * p4Breadth.ts — Layer 4: canonical same-date market breadth gate.
 */
import type { TradingConfig } from '../tradingConfig'
import type { LegacyLayerDeps, LegacyLayerResult } from '../riskTypes'
import type { CanonicalMarketRiskContext } from '../marketRiskRuntime'
import { circuitPositionScales } from '../circuitPositionScales'
import { failClosedRiskCheck } from './failClosed'

export async function checkP4Breadth(
  marketRisk: CanonicalMarketRiskContext,
  cfg: TradingConfig,
  deps: LegacyLayerDeps,
): Promise<LegacyLayerResult> {
  const cc = cfg.circuit
  const { defaults } = deps
  const scales = circuitPositionScales(cc)

  if (marketRisk.status === 'blocked') {
    const breadthBlockers = marketRisk.blockers.filter((item) => item.includes('breadth'))
    if (!breadthBlockers.length) return null
    return {
      ...defaults,
      halt: true,
      dataUnavailable: true,
      reason: `P4 risk check unavailable: ${breadthBlockers.join(',')}`,
      maxPositionPct: 0,
      buyConfThreshold: 1,
      sellConfThreshold: 1,
      targetExposurePct: null,
      deRiskExistingPositions: false,
    }
  }

  if (!marketRisk.breadthLevel) return null

  if (!scales) return failClosedRiskCheck('P4', new Error('circuit_position_scales_missing'), deps)
  const severe = marketRisk.breadthLevel === 'red' || marketRisk.breadthLevel === 'black'
  return {
    ...defaults,
    maxPositionPct: Math.min(
      defaults.maxPositionPct,
      defaults.maxPositionPct * scales.highVol * (severe ? scales.severeHighVol : 1),
    ),
    targetExposurePct: marketRisk.targetExposureCap,
    deRiskExistingPositions: marketRisk.deRiskExistingPositions,
    reason: `breadth ${marketRisk.breadthLevel}: advance_ratio=${marketRisk.advanceRatio?.toFixed(4) ?? 'na'}`,
  }
}
