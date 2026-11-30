import { swingExitRules, type SwingPositionState } from './paperSwingPolicy'
import { recordedClosure } from './twRecordedClosure'

/** What the swing runtime (paperSwingRuntime / assessSwingExit / closeSwingSession) will enforce,
 * projected for display. The UI reads this instead of re-deriving a stop or a holding limit. */
export type SwingExitView = {
  mode: 'r33_decay' | 'orl'
  stop_price: number
  stop_pct: number
  max_hold_sessions: number
  /** Sessions after the entry session up to today (closeSwingSession's age); null when a day is unknown. */
  sessions_held: number | null
  /** Only the ORL mode exits on a close below the entry OR low. */
  orl_price: number | null
  decay_checked_signal_date: string | null
  pending_exit: { reason: string; not_before_ms: number } | null
} | { error: string }

type Cfg = Parameters<typeof swingExitRules>[0]

/** Shared per-request memo so several positions read each closure key once. */
export function closureMemo(kv: KVNamespace) {
  const seen = new Map<string, Promise<boolean>>()
  return (date: string) => {
    if (!seen.has(date)) seen.set(date, recordedClosure(kv, date))
    return seen.get(date)!
  }
}

export async function swingSessionsHeld(entryDate: string, today: string, closed: (d: string) => Promise<boolean>) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(entryDate) || today < entryDate) return null
  const days: string[] = []
  for (let ms = Date.parse(entryDate + 'T00:00:00Z') + 86400000; ms <= Date.parse(today + 'T00:00:00Z'); ms += 86400000)
    days.push(new Date(ms).toISOString().slice(0, 10))
  if (days.length > 120) return null
  const flags = await Promise.all(days.map(closed))
  return flags.filter(c => !c).length
}

export async function swingExitView(state: SwingPositionState, cfg: Cfg, today: string,
  closed: (d: string) => Promise<boolean>): Promise<SwingExitView> {
  let rules
  try { rules = swingExitRules(cfg) } catch (error) { return { error: String(error instanceof Error ? error.message : error) } }
  const held = await swingSessionsHeld(state.entryDate, today, closed).catch(() => null)
  return {
    mode: rules.decay ? 'r33_decay' : 'orl',
    stop_price: state.entryPrice * rules.hardStopMultiplier,
    stop_pct: rules.hardStopMultiplier - 1,
    max_hold_sessions: rules.maxHoldSessions,
    sessions_held: held,
    orl_price: rules.decay ? null : state.entryOrLow,
    decay_checked_signal_date: rules.decay ? state.decayCheckedSignalDate ?? null : null,
    pending_exit: state.pendingExit ? { reason: state.pendingExit.reason, not_before_ms: state.pendingExit.notBeforeMs } : null,
  }
}
