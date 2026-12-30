import { paperAccountId } from '../paperExecutionScope'
/**
 * p1Mdd.ts — Layer 1: 30d rolling drawdown gate (P1-9 MDD-based sizing)
 *
 * Extracted from paper.ts `checkCircuitBreakers()` L1 (2026-04-21, R1).
 * Phase 3 (Wei 10/28 NEW-H1e, Card #589, board#688): P1 drawdownHalt is solely owned by
 * `trading:risk_config.portfolio.drawdownHalt`; legacy trading:config read is retired.
 */
import type { RiskConfig } from '../riskConfig'
import type { TradingConfig } from '../tradingConfig'
import type { CircuitBreakerState, LegacyLayerDeps, LegacyLayerResult } from '../riskTypes'
import { failClosedRiskCheck } from './failClosed'

export const RISK_CONFIG_DRAWDOWN_HALT_SOURCE = 'trading:risk_config.portfolio.drawdownHalt'

function isValidDrawdownFraction(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 && value < 1
}

export function resolveDrawdownHalt(
  circuit: (Partial<Pick<TradingConfig['circuit'], 'drawdownScaleStart'>> & { drawdownHalt?: unknown }) | null | undefined,
  portfolio: Partial<Pick<RiskConfig['portfolio'], 'drawdownHalt'>> | null | undefined,
): { value: number; source: typeof RISK_CONFIG_DRAWDOWN_HALT_SOURCE } {
  if (circuit && circuit.drawdownHalt !== undefined) {
    throw new Error('p1_drawdown_halt_owner_conflict:trading_config_present')
  }

  const r = portfolio?.drawdownHalt
  if (r === undefined || r === null) {
    throw new Error('p1_drawdown_halt_owner_missing')
  }
  if (!isValidDrawdownFraction(r)) {
    throw new Error('p1_drawdown_halt_owner_invalid:risk_config')
  }

  const scaleStart = circuit?.drawdownScaleStart
  if (scaleStart !== undefined && scaleStart !== null && (typeof scaleStart !== 'number' || !Number.isFinite(scaleStart) || scaleStart >= r)) {
    throw new Error(`p1_drawdown_bounds_invalid:drawdownScaleStart=${scaleStart},halt=${r}`)
  }

  return { value: r, source: RISK_CONFIG_DRAWDOWN_HALT_SOURCE }
}

export async function checkP1Mdd(
  db: D1Database,
  cfg: TradingConfig,
  deps: LegacyLayerDeps,
  snapshotsBefore: string | null = null,
  riskCfg?: Pick<RiskConfig, 'portfolio'>,
): Promise<LegacyLayerResult> {
  const cc = cfg.circuit
  const { defaults, effectiveBuy } = deps

  let halt: number
  let haltSource: string
  try {
    const resolved = resolveDrawdownHalt(cc, riskCfg?.portfolio)
    halt = resolved.value
    haltSource = resolved.source
  } catch (error) {
    return failClosedRiskCheck('P1', error, deps)
  }

  // In session the account layers see only what existed at today's open (riskChain accountRiskAsOf).
  let snapshots: any[] | undefined
  try {
    const res = await (snapshotsBefore == null
      ? db.prepare('SELECT total_value FROM paper_daily_snapshots WHERE account_id=? ORDER BY date DESC LIMIT 30')
        .bind(paperAccountId())
      : db.prepare('SELECT total_value FROM paper_daily_snapshots WHERE account_id=? AND date<? ORDER BY date DESC LIMIT 30')
        .bind(paperAccountId(), snapshotsBefore)).all<any>()
    snapshots = res.results
  } catch (error) {
    console.error('[CircuitBreaker] Layer1 check failed; fail closed:', error)
    return failClosedRiskCheck('P1', error, deps)
  }

  if (!snapshots || snapshots.length < 3) return null

  const values = snapshots.map((s: any) => s.total_value as number)
  const current = values[0]
  const maxValue = Math.max(...values)
  const drawdown = maxValue > 0 ? (maxValue - current) / maxValue : 0

  if (drawdown > halt) {
    console.warn(`[CircuitBreaker] Layer1 HALT: drawdown ${(drawdown * 100).toFixed(1)}% > ${(halt * 100).toFixed(0)}% (${haltSource})`)
    const haltConf = Math.max(effectiveBuy, cc.drawdownRaisedConf)
    const out: CircuitBreakerState = {
      halt: true,
      reason: `30日回撤 ${(drawdown * 100).toFixed(1)}% 超過 ${(halt * 100).toFixed(0)}% 上限 (${haltSource})`,
      maxPositionPct: 0,
      buyConfThreshold: haltConf,
      sellConfThreshold: haltConf,
      // The drawdown halt stops new buys; for the exposure E it is the deepest point of the scale, not a release
      // (the scale reaches mddMultFloor just before the halt, so E must not jump back up past it).
      haltExposureScale: cc.mddMultFloor,
    }
    return out
  }

  if (drawdown > cc.drawdownScaleStart) {
    // CPPI-style linear scaling (Black & Perold 1992 JEDC):
    // mult=1.0 at drawdownScaleStart, mult=0.0 at drawdownHalt, linear between.
    const mddMultiplier = Math.max(
      cc.mddMultFloor,
      (halt - drawdown) / (halt - cc.drawdownScaleStart)
    )
    const adjustedPosPct = cc.maxPositionPct * mddMultiplier
    const adjustedConf = drawdown > halt * cc.drawdownConfTriggerRatio
      ? Math.max(cc.drawdownRaisedConf, effectiveBuy)
      : effectiveBuy
    console.log(`[CircuitBreaker] Layer1 SCALE: drawdown ${(drawdown * 100).toFixed(1)}% → posPct ${(adjustedPosPct * 100).toFixed(1)}% (mult=${mddMultiplier.toFixed(2)})`)
    return {
      ...defaults,
      maxPositionPct: adjustedPosPct,
      buyConfThreshold: adjustedConf,
      reason: `MDD ${(drawdown * 100).toFixed(1)}% 動態縮減`,
    }
  }

  return null
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
export const PAPER_P1_MDD_RECENT_SNAPSHOTS_PG_SQL =
  'SELECT total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 ORDER BY date DESC LIMIT 30'

export const PAPER_P1_MDD_SNAPSHOTS_BEFORE_PG_SQL =
  'SELECT total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date < $2 ORDER BY date DESC LIMIT 30'
