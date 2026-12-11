import { DEFAULT_RISK_CONFIG, type RiskConfig } from './riskConfig'

/** A complete `trading:risk_config`. The KV-owned fields have no program default (K16a, C28-01, Card #589). */
export const RISK_CONFIG_FIXTURE: RiskConfig = {
  ...DEFAULT_RISK_CONFIG,
  portfolio: { ...DEFAULT_RISK_CONFIG.portfolio, drawdownHalt: 0.15 },
  position: { ...DEFAULT_RISK_CONFIG.position, maxSingleNamePct: 0.25, minCorrelationOverlap: 20 },
}
