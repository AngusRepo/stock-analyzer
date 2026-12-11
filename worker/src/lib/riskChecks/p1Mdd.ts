import { paperAccountId } from '../paperExecutionScope'
/**
 * p1Mdd.ts — Layer 1: 30d rolling drawdown gate (P1-9 MDD-based sizing)
 *
 * Extracted from paper.ts `checkCircuitBreakers()` L1 (2026-04-21, R1).
 * Phase 2 (Wei 10/28 NEW-H1e, Card #589): P1 drawdownHalt owner moved to
 * `trading:risk_config.portfolio.drawdownHalt` with fail-closed transition resolver.
 */
import type { RiskConfig } from '../riskConfig'
import type { TradingConfig } from '../tradingConfig'
import type { CircuitBreakerState, LegacyLayerDeps, LegacyLayerResult } from '../riskTypes'
import { failClosedRiskCheck } from './failClosed'

export const RISK_CONFIG_DRAWDOWN_HALT_SOURCE = 'trading:risk_config.portfolio.drawdownHalt'
export const TRADING_CONFIG_DRAWDOWN_HALT_SOURCE = 'trading:config.circuit.drawdownHalt'

function isValidDrawdownFraction(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 && value < 1
}

export function resolveDrawdownHalt(
  circuit: Partial<Pick<TradingConfig['circuit'], 'drawdownHalt' | 'drawdownScaleStart'>> | null | undefined,
  portfolio: Partial<Pick<RiskConfig['portfolio'], 'drawdownHalt'>> | null | undefined,
): { value: number; source: string } {
  const r = portfolio?.drawdownHalt
  const t = circuit?.drawdownHalt
  const hasR = r !== undefined && r !== null
  const hasT = t !== undefined && t !== null

  let value: number
  let source: string
  if (hasR) {
    if (!isValidDrawdownFraction(r)) {
      throw new Error('p1_drawdown_halt_owner_invalid:risk_config')
    }
    if (hasT) {
      if (!isValidDrawdownFraction(t)) {
        throw new Error('p1_drawdown_halt_owner_invalid:trading_config')
      }
      if (t !== r) {
        throw new Error(`p1_drawdown_halt_owner_conflict:risk=${r},trading=${t}`)
      }
    }
    value = r
    source = RISK_CONFIG_DRAWDOWN_HALT_SOURCE
  } else if (hasT) {
    if (!isValidDrawdownFraction(t)) {
      throw new Error('p1_drawdown_halt_owner_invalid:trading_config')
    }
    value = t
    source = TRADING_CONFIG_DRAWDOWN_HALT_SOURCE
  } else {
    throw new Error('p1_drawdown_halt_owner_missing')
  }

  const scaleStart = circuit?.drawdownScaleStart
  if (scaleStart !== undefined && scaleStart !== null && (!Number.isFinite(scaleStart) || scaleStart >= value)) {
    throw new Error(`p1_drawdown_bounds_invalid:drawdownScaleStart=${scaleStart},halt=${value}`)
  }

  return { value, source }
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
  const { results: snapshots } = await (snapshotsBefore == null
    ? db.prepare('SELECT total_value FROM paper_daily_snapshots WHERE account_id=? ORDER BY date DESC LIMIT 30')
      .bind(paperAccountId())
    : db.prepare('SELECT total_value FROM paper_daily_snapshots WHERE account_id=? AND date<? ORDER BY date DESC LIMIT 30')
      .bind(paperAccountId(), snapshotsBefore)).all<any>()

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
