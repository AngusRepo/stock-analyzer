import type { Bindings } from '../types'

/**
 * Dispatch fence for a daily native L4 closure that failed verification for a non-transient reason
 * (new_l4_daily_closure_unverified). Re-running the OOF job against the same inputs rebuilds the same plan
 * closure, so every remaining watchdog slot would spend a Cloud Run execution on the same failure. Not a
 * repair receipt: it only decides whether another dispatch can change the outcome.
 */
export const active8DailyClosureFenceKey = (day: string) => `active8:oof:daily:closure-unverified:${day}`
const SCHEMA = 'active8-daily-closure-unverified-v1'
const TTL_SECONDS = 14 * 86400
const REASON_CHARS = 300

type ClosureFence = {
  schema_version: typeof SCHEMA
  business_date: string
  reason: string
  /** Head plan and configured model at the failure; null when they could not be read. */
  closure_inputs: string | null
  receipt: Record<string, unknown>
  run_id: string | null
  attempt_id: string | null
  recorded_at: string
}

/**
 * The inputs a re-run builds its closure from. A new head (e.g. D+1 activated after D failed) makes the job
 * write a superseded receipt instead, so a different fingerprint always means another dispatch can differ.
 */
async function closureInputs(env: Bindings): Promise<string | null> {
  try {
    const { readL4PortfolioPlan } = await import('./l4PortfolioPlan')
    const head = await readL4PortfolioPlan(env)
    const cfg = await env.KV.get('trading:config', 'json') as { l4Distribution?: { artifact?: { model_checksum?: string } } } | null
    return `head=${head?.plan_id ?? 'none'}@${head?.signal_date ?? 'none'};model=${cfg?.l4Distribution?.artifact?.model_checksum ?? 'none'}`
  } catch (error) {
    console.warn('[active8-daily] closure inputs unreadable:', error)
    return null
  }
}

export async function recordActive8DailyClosureUnverified(
  env: Bindings,
  day: string,
  input: { receipt: Record<string, unknown>; reason: string; runId?: string; attemptId?: string },
): Promise<void> {
  const fence: ClosureFence = {
    schema_version: SCHEMA,
    business_date: day,
    reason: input.reason.slice(0, REASON_CHARS),
    closure_inputs: await closureInputs(env),
    receipt: input.receipt,
    run_id: input.runId ?? null,
    attempt_id: input.attemptId ?? null,
    recorded_at: new Date().toISOString(),
  }
  await env.KV.put(active8DailyClosureFenceKey(day), JSON.stringify(fence), { expirationTtl: TTL_SECONDS })
}

export async function clearActive8DailyClosureUnverified(kv: Pick<KVNamespace, 'delete'>, day: string): Promise<void> {
  await kv.delete(active8DailyClosureFenceKey(day))
}

/**
 * Re-runs the callback's closure verification on the recorded receipt (no Cloud Run, no job) before a
 * daily dispatch. The slot dispatches nothing only while the closure inputs are unchanged and the receipt
 * still fails for the recorded reason. A new head plan or model, a different failure reason, a verified or
 * transient re-check, or an unreadable fence (or inputs) all dispatch: the fence only skips a slot whose
 * outcome is already known.
 */
export async function assertActive8DailyClosureRedispatchable(env: Bindings, day: string): Promise<void> {
  let fence: ClosureFence | null
  try {
    fence = await env.KV.get(active8DailyClosureFenceKey(day), 'json') as ClosureFence | null
  } catch (error) {
    console.warn(`[active8-daily] closure fence read failed for ${day}; dispatch proceeds:`, error)
    return
  }
  if (fence == null) return
  if (fence.schema_version !== SCHEMA || fence.business_date !== day || typeof fence.reason !== 'string'
    || typeof fence.closure_inputs !== 'string'
    || !fence.receipt || typeof fence.receipt !== 'object' || Array.isArray(fence.receipt)) {
    console.warn(`[active8-daily] closure fence unreadable for ${day}; dispatch proceeds`)
    return
  }
  if (await closureInputs(env) !== fence.closure_inputs) return
  const { verifyL4DailyClosureWithRetry } = await import('./l4DistributionClosure')
  const verification = await verifyL4DailyClosureWithRetry(env, fence.receipt, day)
  if (verification.status !== 'failed' || verification.reason.slice(0, REASON_CHARS) !== fence.reason) return
  throw new Error(`active8_daily_blocked:new_l4_daily_closure_unverified:${day}:${verification.reason}`
    + `:recorded_run=${fence.run_id ?? 'unknown'}:awaiting=closure_input_change`)
}
