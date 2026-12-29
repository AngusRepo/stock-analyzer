/**
 * p6Momentum.ts — Layer 6: Momentum Crash Zone gate (Daniel & Moskowitz 2016)
 * Checks 36-month percentile rank of candidate-pool crowding.
 * RED (rank>P90) × 0.3 / YELLOW (P70-P90) × 0.7 / GREEN pass-through.
 * 2026-04-21 R1 extract from paper.ts L6.
 */
import type { LegacyLayerDeps, LegacyLayerResult, MomentumZone } from '../riskTypes'
import { failClosedRiskCheck } from './failClosed'
import { circuitPositionScales } from '../circuitPositionScales'
import { sendDiscordNotification } from '../discordWebhook'
import { paperExecutionNow } from '../paperExecutionScope'

export interface P6MomentumOptions {
  expectedDates?: readonly string[]
  resolveExpectedDates?: () => Promise<readonly string[]>
  kv?: KVNamespace
  discordWebhookUrl?: string
}

/**
 * SA #2 (Card #1018): Once-per-day Discord alert when P6 momentum snapshot is unreadable, corrupt, or stale.
 * Dedup marker is written ONLY AFTER webhook delivery succeeds so a failed webhook is retried next round.
 */
export async function notifyP6RiskDataUnavailable(
  opts: { kv?: KVNamespace; discordWebhookUrl?: string },
  reason: string,
  tradeDate = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10),
): Promise<boolean> {
  const detailReason = String(reason || 'unknown').slice(0, 240)
  const dedupKey = `paper:alert:p6_risk_data_unavailable:${tradeDate}`
  let shouldSend = true
  if (opts.kv) {
    try {
      shouldSend = !(await opts.kv.get(dedupKey))
    } catch {
      // KV unavailable: best-effort send alert anyway.
    }
  }
  if (!shouldSend) return false
  const sent = await sendDiscordNotification(
    opts.discordWebhookUrl,
    `⚠️ [風控] P6 動能擁擠快照無法讀取／異常／過期，本輪暫停新買（賣出照常，${tradeDate}）：${detailReason}`,
  )
  // Dedup only a delivered alert, so a failed webhook is retried next round.
  if (sent && opts.kv) {
    await opts.kv.put(dedupKey, detailReason, { expirationTtl: 86400 }).catch(() => {})
  }
  return sent
}

export async function checkP6Momentum(
  db: D1Database,
  deps: LegacyLayerDeps,
  circuit?: { positionScales?: unknown },
  options?: P6MomentumOptions,
): Promise<LegacyLayerResult> {
  const { defaults } = deps

  try {
    const { readCurrentZone, MOMENTUM_POOL_DEFINITION, ZONE_MULTIPLIER } = await import('../momentumZone')
    const expectedDates = options?.resolveExpectedDates
      ? await options.resolveExpectedDates()
      : options?.expectedDates
    const zoneInfo = await readCurrentZone(
      db,
      MOMENTUM_POOL_DEFINITION,
      expectedDates && expectedDates.length > 0 ? { expectedDates } : undefined,
    )
    if (zoneInfo.zone === 'GREEN') return null

    const zone = zoneInfo.zone as MomentumZone
    const scales = circuitPositionScales(circuit)
    const mult = scales ? scales.momentumZone[zone as 'RED' | 'YELLOW'] : ZONE_MULTIPLIER[zone]
    const adjusted = defaults.maxPositionPct * mult
    console.warn(
      `[CircuitBreaker] Layer6: momentum zone ${zone} ` +
      `(date=${zoneInfo.date}, rank=${zoneInfo.percentile_rank?.toFixed(3) ?? 'n/a'}) ` +
      `→ posPct ${(adjusted * 100).toFixed(1)}% (× ${mult})`
    )
    return {
      ...defaults,
      maxPositionPct: adjusted,
      momentumZone: zone,
      reason: `動能擁擠 ${zone}（rank ${((zoneInfo.percentile_rank ?? 0) * 100).toFixed(0)}%）`,
    }
  } catch (e) {
    console.error('[CircuitBreaker] Layer6 check failed; fail closed:', e)
    const reason = e instanceof Error ? e.message : String(e)
    await notifyP6RiskDataUnavailable(
      { kv: options?.kv, discordWebhookUrl: options?.discordWebhookUrl },
      reason,
    ).catch(() => {})
    return failClosedRiskCheck('P6', e, deps)
  }
}
