/**
 * s1KillSwitch.ts — Level 1 S1: emergency halt (2026-04-21 R3)
 *
 * Read-only fast-path check against trading:risk_config.system.killSwitch.
 * Must be evaluated BEFORE every buy order in the live trading path.
 */
import { readKillSwitchState } from '../riskConfig'
import type { CircuitBreakerState, LegacyLayerDeps, LegacyLayerResult } from '../riskTypes'

export async function checkS1KillSwitch(
  kv: KVNamespace | undefined,
  deps: LegacyLayerDeps,
): Promise<LegacyLayerResult> {
  const killSwitch = await readKillSwitchState(kv)
  if (killSwitch === 'inactive') return null

  // An unreadable switch halts every round like an active one, but it is missing data: the premarket must retry it
  // instead of recording a day-long halt (one failed KV read also takes out P1 and P3).
  const unavailable = killSwitch === 'unavailable'
  console.warn(unavailable ? '[S1] Kill switch unreadable → halt' : '[S1] Kill switch ACTIVE → halt all trading')
  const { defaults } = deps
  const state: CircuitBreakerState = {
    halt: true,
    ...(unavailable ? { dataUnavailable: true } : {}),
    reason: unavailable ? 'S1 risk check unavailable: kill_switch_unreadable'
      : '【S1】Kill switch active (manual emergency stop)',
    maxPositionPct: 0,
    buyConfThreshold: Math.max(defaults.buyConfThreshold, 1.0),
    sellConfThreshold: defaults.sellConfThreshold,
  }
  return state
}
