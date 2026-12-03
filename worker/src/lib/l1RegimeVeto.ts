// The regime the L1 hard veto (supportedRegimes) uses. trading:config.regimePolicy.l1VetoConfirmSessions = N
// (Wei 2026-12-02): N=1 is today's HMM family (no history read, the behaviour before the KV field); N>1 is a
// hysteresis: the veto regime switches only after a family repeats on N consecutive sessions. A session without a
// verified HMM state is a gap (neither confirms nor resets). The state machine runs over the prior
// L1_VETO_HISTORY_SESSIONS sessions plus today and starts from the first family it sees. Only the veto uses it;
// regime-keyed evidence lookups keep today's family.
import { HMM_INPUT_CONTRACT } from './marketRiskRuntime'
import { readHmmRegimeFamiliesBefore } from './marketRegimeState'

export const L1_VETO_HISTORY_SESSIONS = 40

export function confirmL1VetoRegime(
  todayFamily: string | null,
  priorFamilies: Array<string | null> | null,
  sessions: number,
): string | null {
  if (sessions <= 1) return todayFamily
  let state: string | null = null
  let previous: string | null = null
  let run = 0
  for (const family of [...(priorFamilies ?? []), todayFamily]) {
    if (family == null) continue
    run = family === previous ? run + 1 : 1
    previous = family
    if (state == null || run >= sessions) state = family
  }
  return state ?? todayFamily
}

export async function resolveL1VetoRegime(
  marketDb: D1Database,
  runDate: string,
  todayFamily: string | null,
  sessions: number,
): Promise<{ regime: string | null; sessions: number; history: 'not_read' | 'read' | 'unavailable' }> {
  if (sessions <= 1) return { regime: todayFamily, sessions, history: 'not_read' }
  const history = await readHmmRegimeFamiliesBefore(marketDb, runDate, L1_VETO_HISTORY_SESSIONS, HMM_INPUT_CONTRACT)
    .catch(() => null)
  return {
    regime: confirmL1VetoRegime(todayFamily, history?.map((row) => row.family) ?? null, sessions),
    sessions,
    history: history ? 'read' : 'unavailable',
  }
}
