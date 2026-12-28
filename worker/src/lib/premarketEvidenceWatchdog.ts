import type { Bindings } from '../types'
import { ensurePremarketEventChain, premarketClock } from './premarketEventChain'
import { maybeKeepWarmExecutionGateway } from './executionGatewayKeepWarm'

/** Recovery wakes durable incomplete stages; it never rebuilds completed work. */
export async function runPremarketEvidenceWatchdog(env: Bindings): Promise<string> {
  const now = Date.now()
  const clock = premarketClock(now)
  if (clock.minutes < 420 || clock.minutes >= 540) return 'status=skipped premarket_recovery_outside_window'
  const summary = await ensurePremarketEventChain(env, clock.date, now)
  // board#236 PR-B: wake the IAM-private execution gateway at 08:45-08:59 TW (after ml-controller
  // warms at 08:40 TW) so the first 09:00 shadow validation does not hit a ~4.4s cold start.
  await maybeKeepWarmExecutionGateway(env, { phase: 'premarket', nowMs: now }).catch(() => {})
  return summary
}
